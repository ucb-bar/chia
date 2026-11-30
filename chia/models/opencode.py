"""opencode CLI LLM backend.

:class:`OpenCodeLLM` wraps the ``opencode`` CLI (https://opencode.ai) as an LLM
backend, opencode is provider-agnostic: the model is given as ``provider/model`` (e.g.
``anthropic/claude-sonnet-4-6``) and opencode runs its own server-side agentic
tool loop, so there is no client-side MCP loop here.

WARNING: experimental. Only exercised by the tests in
chia/models/tests/test_opencode.py (mocked unit tests, plus opt-in live tests).
Not validated in production. Auth is environment-driven: opencode uses its own
stored credentials (``opencode auth login``) or provider env vars.
"""

from __future__ import annotations

import io
import json
import logging
import os
import re
import subprocess
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import TYPE_CHECKING, Dict, List, Optional, Union

import ray

from chia.base.ChiaFunction import ChiaFunction, ObjectRefCallback
from chia.base.chia_log import chia_log
from chia.base.llm_call import QueryResult, LLMCallBase

if TYPE_CHECKING:
    from chia.base.tools.ChiaTool import ChiaTool


# ---------------------------------------------------------------------------
# Exceptions
#
# A parallel taxonomy to claude.py. Kept separate so this module stands alone;
# each carries ``__reduce__`` for Ray serialization.
# ---------------------------------------------------------------------------


class OpenCodeError(Exception):
    """Base for all opencode CLI errors."""

    def __init__(
        self,
        node_id: str,
        error_type: str,
        exit_code: int = -1,
        raw_message: str = "",
    ):
        self.node_id = node_id
        self.error_type = error_type
        self.exit_code = exit_code
        self.raw_message = raw_message
        super().__init__(f"{error_type} on {node_id}: {raw_message[:200]}")

    def __reduce__(self):
        return (
            self.__class__,
            (self.node_id, self.error_type, self.exit_code, self.raw_message),
        )


class RateLimitError(OpenCodeError):
    """The provider behind opencode reported a usage/rate limit."""

    def __init__(
        self,
        node_id: str,
        reset_time: datetime,
        raw_message: str = "",
        exit_code: int = -1,
    ):
        self.reset_time = reset_time
        super().__init__(node_id, "rate_limit", exit_code, raw_message)

    def __reduce__(self):
        return (
            self.__class__,
            (self.node_id, self.reset_time, self.raw_message, self.exit_code),
        )


class AuthenticationError(OpenCodeError):
    """opencode has no/invalid credentials for the selected provider."""

    def __init__(self, node_id: str, exit_code: int = -1, raw_message: str = ""):
        super().__init__(node_id, "authentication_failed", exit_code, raw_message)

    def __reduce__(self):
        return (self.__class__, (self.node_id, self.exit_code, self.raw_message))


class BillingError(OpenCodeError):
    """The provider account has a billing/payment problem."""

    def __init__(self, node_id: str, exit_code: int = -1, raw_message: str = ""):
        super().__init__(node_id, "billing_error", exit_code, raw_message)

    def __reduce__(self):
        return (self.__class__, (self.node_id, self.exit_code, self.raw_message))


class InvalidRequestError(OpenCodeError):
    """Malformed request — bad model string, invalid config, unknown agent, etc."""

    def __init__(self, node_id: str, exit_code: int = -1, raw_message: str = ""):
        super().__init__(node_id, "invalid_request", exit_code, raw_message)

    def __reduce__(self):
        return (self.__class__, (self.node_id, self.exit_code, self.raw_message))


class ServerError(OpenCodeError):
    """Transient provider/server-side failure (5xx, overloaded, connection)."""

    def __init__(
        self,
        node_id: str,
        exit_code: int = -1,
        raw_message: str = "",
        retry_after: Optional[int] = None,
    ):
        self.retry_after = retry_after
        super().__init__(node_id, "server_error", exit_code, raw_message)

    def __reduce__(self):
        return (
            self.__class__,
            (self.node_id, self.exit_code, self.raw_message, self.retry_after),
        )


class MaxOutputTokensError(OpenCodeError):
    """The response was truncated at the output token limit."""

    def __init__(
        self,
        node_id: str,
        exit_code: int = -1,
        raw_message: str = "",
        partial_text: str = "",
    ):
        self.partial_text = partial_text
        super().__init__(node_id, "max_output_tokens", exit_code, raw_message)

    def __reduce__(self):
        return (
            self.__class__,
            (self.node_id, self.exit_code, self.raw_message, self.partial_text),
        )


class UnknownOpenCodeError(OpenCodeError):
    """Unclassified opencode CLI error."""

    def __init__(
        self,
        node_id: str,
        exit_code: int = -1,
        raw_message: str = "",
        stderr: str = "",
    ):
        self.stderr = stderr
        super().__init__(node_id, "unknown", exit_code, raw_message)

    def __reduce__(self):
        return (
            self.__class__,
            (self.node_id, self.exit_code, self.raw_message, self.stderr),
        )


# ---------------------------------------------------------------------------
# Session-id parser
# ---------------------------------------------------------------------------

_SESSION_ID_RE = re.compile(r"\bses_[A-Za-z0-9]+\b")


def parse_session_id(stdout: str) -> Optional[str]:
    """Pull the opencode session id out of ``run --format json`` stdout.

    Each event is ``{type, sessionID, part:{sessionID, ...}}``; the opening
    ``step_start`` line reliably carries it. Falls back to a regex scan if the
    JSON shape changes.
    """
    for line in stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        sid = event.get("sessionID") or (event.get("part") or {}).get("sessionID")
        if sid:
            return sid
    m = _SESSION_ID_RE.search(stdout)
    return m.group(0) if m else None


def parse_run_error(stdout: str) -> Optional[dict]:
    """Pull the first structured error out of ``run --format json`` stdout.

    opencode emits ``{"type":"error", "sessionID":..., "error":{name, data}}``
    events for failures that happen before/around the model request — notably an
    unknown model id, which surfaces as ``{"name":"UnknownError","data":{"message":
    "Model not found: ..."}}``. These never reach the session export's
    ``messages[].info.error`` because no assistant message is ever created, so
    the run stream is the *only* place they appear (confirmed against opencode
    1.15.13). Returns the first such ``error`` dict (``{name, data}``), or
    ``None``. Genuine provider errors (e.g. APIError 401) appear in *both* the run
    stream and the export; the export copy is richer (full ``responseHeaders``),
    so callers prefer it and use this only as a fallback.
    """
    for line in stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if event.get("type") == "error":
            err = event.get("error")
            if isinstance(err, dict) and "name" in err:
                return err
    return None


# ---------------------------------------------------------------------------
# Custom model providers
# ---------------------------------------------------------------------------


@dataclass
class AdditionalModelProvider:
    """A custom model provider to inject into the opencode config's ``provider`` block.

    opencode is provider-agnostic: beyond its built-in providers you can declare a
    custom or self-hosted one — an OpenAI-compatible endpoint, a private gateway, a
    local vLLM/Ollama server, etc. — directly in the config under ``provider.<id>``.
    Each entry names the AI-SDK loader package (``npm``), a display ``name``, the SDK
    ``options`` (notably ``base_url`` / ``api_key``), and the ``models`` the provider
    serves. See https://opencode.ai/docs/providers (Custom providers) for the schema.

    Once declared, select one of its models by passing ``model="<id>/<model-id>"`` to
    :class:`OpenCodeLLM` — e.g. ``AdditionalModelProvider(id="my-vllm", ...)`` exposes
    its models as ``my-vllm/<model-id>``.

    Attributes:
        id: Provider key. Used both as the key under ``provider`` in the config and
            as the ``provider`` half of ``provider/model``. Must be unique.
        models: Either a list of model-id strings (each expands to a bare ``{}``
            entry) or a dict mapping model-id -> model config, e.g.
            ``{"name": ..., "limit": {...}, "cost": {...}, "options": {...}}``.
        npm: The AI-SDK package opencode loads to talk to this provider. Defaults to
            ``@ai-sdk/openai-compatible``, which fits any OpenAI-compatible endpoint.
        name: Human-readable display name (defaults to ``id`` when omitted).
        base_url: Endpoint URL; written to ``options.baseURL``. Optional if supplied
            via ``options`` instead.
        api_key: Credential; written to ``options.apiKey``. May be a literal secret
            or an opencode ``{env:NAME}`` template that opencode expands at runtime
            (preferred — keeps the secret out of the on-disk config file).
        options: Extra SDK options merged into the provider's ``options`` block
            (e.g. ``headers``, custom timeouts). On conflict these win over
            ``base_url`` / ``api_key``.
    """

    id: str
    models: Union[List[str], Dict[str, dict]]
    npm: str = "@ai-sdk/openai-compatible"
    name: Optional[str] = None
    base_url: Optional[str] = None
    api_key: Optional[str] = None
    options: Optional[Dict[str, object]] = None

    def to_config_entry(self) -> dict:
        """Render this provider as an opencode ``provider.<id>`` config value."""
        options: dict = {}
        if self.base_url is not None:
            options["baseURL"] = self.base_url
        if self.api_key is not None:
            options["apiKey"] = self.api_key
        if self.options:
            options.update(self.options)

        # A list of ids -> bare ``{id: {}}`` entries; a dict is passed through.
        if isinstance(self.models, dict):
            models = dict(self.models)
        else:
            models = {model_id: {} for model_id in self.models}

        entry: dict = {"npm": self.npm, "name": self.name or self.id, "models": models}
        if options:
            entry["options"] = options
        return entry


@dataclass
class OpenCodeQueryResult(QueryResult):
    """:class:`QueryResult` specialised for the opencode CLI.

    ``usage`` holds the run's summed metrics from ``opencode export`` (the same
    dict pushed to the profiler as ``_last_metadata``): ``input_tokens``,
    ``output_tokens``, ``reasoning_tokens``, ``cache_read``, ``cache_write``,
    ``cost_usd`` (from opencode's model price table) and ``num_turns``.
    ``session_id`` is opencode's id for the session the run created.

    ``session_transcript`` (``resume_session=True`` only) is the raw ``opencode
    export`` JSON of the session after this call, so the caller can continue the
    conversation from another worker (see :class:`OpenCodeLLM`); it is the
    same field :class:`~chia.models.claude.ClaudeCodeQueryResult` carries.
    ``session_transcript_path`` is kept for parity and is always ``None``.
    """

    usage: Optional[dict] = None
    session_id: Optional[str] = None
    session_transcript: Optional[bytes] = None
    session_transcript_path: Optional[str] = None


# ---------------------------------------------------------------------------
# Session-tracking decorator (same shape as chia.models.claude._session_tracked;
# kept local so this module stands alone)
# ---------------------------------------------------------------------------


def _session_tracked(chia_fn):
    """Stack ABOVE ``@ChiaFunction`` on ``prompt`` to auto-attach session sync.

    Remote dispatch still targets the inner ``@ChiaFunction`` (the CLI runs on a
    worker). This outer layer only changes what ``chia_remote`` *returns*: when
    the instance tracks its session (``resume_session=True``) it wraps the
    ObjectRef in an :class:`ObjectRefCallback` carrying ``_sync_transcript``, so
    ``get(ref)`` harvests the session id + transcript onto the instance with no
    explicit ``callback=``. Otherwise it returns the plain ObjectRef unchanged.
    """

    def _wrap(instance, ref):
        if instance._resume_session:
            return ObjectRefCallback(ref, instance._sync_transcript)
        return ref

    class _TrackedHandle:
        def __init__(self, inner_handle, instance):
            self._inner = inner_handle
            self._instance = instance

        def chia_remote(self, *args, **kwargs):
            return _wrap(self._instance, self._inner.chia_remote(*args, **kwargs))

        def remote(self, *args, **kwargs):
            return self.chia_remote(*args, **kwargs)

    class _BoundTracked:
        def __init__(self, instance):
            self._instance = instance

        def __call__(self, *args, **kwargs):
            # Local, in-process call: prompt() runs here and updates self directly.
            return chia_fn(self._instance, *args, **kwargs)

        def chia_remote(self, *args, **kwargs):
            return _wrap(self._instance, chia_fn.chia_remote(*args, **kwargs))

        def options(self, **opts):
            return _TrackedHandle(chia_fn.options(**opts), self._instance)

        def __getattr__(self, name):
            return getattr(chia_fn, name)

    class _TrackedDescriptor:
        def __get__(self, obj, objtype=None):
            if obj is None:
                return chia_fn  # class access -> raw ChiaFunction
            return _BoundTracked(obj)

        def __getattr__(self, name):
            return getattr(chia_fn, name)

    return _TrackedDescriptor()


class OpenCodeLLM(LLMCallBase):
    """Wraps the ``opencode`` CLI as an LLM backend.

    Each :meth:`prompt` call runs ``opencode run`` (to create a session and get
    its id) then ``opencode export`` (to read the assistant response + usage
    from opencode's local DB). Returns the same :class:`QueryResult` shape as the
    other backends; ``returncode`` is the ``run`` exit code.

    **Session resume across workers** (``resume_session=True``): opencode keeps
    sessions in a per-machine SQLite DB, and :meth:`prompt` may land on a
    different worker each call, so the conversation is carried in-process the
    way :class:`~chia.models.claude.ClaudeCodeLLM` carries its transcript: after
    every call the session's ``opencode export`` JSON rides back on the result
    (``session_transcript``) and, via :func:`_session_tracked`, onto this
    instance on ``get()``; before the next call it is ``opencode import``ed on
    whichever worker runs it (the import keeps the session id; verified on
    opencode 1.18.34) and the run continues it with ``--session <id>``. Session
    ids are minted by opencode on the first run, so unlike claude the caller
    never picks one; set ``_session_transcript`` on a fresh instance to resume a
    conversation some other instance started.
    """

    # Honors both --dangerously-skip-permissions and a `permission` config block.
    supports_dangerously_skip_permissions = True
    supports_config = True

    def __init__(
        self,
        model: Optional[str] = None,
        system_message: str = "",
        timeout_seconds: int = 600,
        retries: int = 3,
        logging_name: str = "opencode",
        logging_level: int = logging.DEBUG,
        log_dir: Optional[str] = None,
        logging_resource: Optional[str] = None,
        opencode_bin: str = "opencode",
        agent_name: str = "chia",
        work_dir: Optional[str] = None,
        extra_cli_args: Optional[List[str]] = None,
        additional_providers: Optional[List[AdditionalModelProvider]] = None,
        dangerously_skip_permissions: bool = True,
        config: Optional[dict] = None,
        resume_session: bool = False,
    ):
        super().__init__(system_message=system_message,
                         dangerously_skip_permissions=dangerously_skip_permissions,
                         config=config)
        # Session threading (see class docstring). ``_call_counter`` > 0 means the
        # next run continues ``_session_id`` (``--session``) instead of starting
        # a new session; ``_sync_transcript`` / ``_restore_transcript`` advance it.
        self._resume_session = resume_session
        self._session_id: Optional[str] = None
        self._session_transcript: Optional[bytes] = None
        self._session_transcript_path: Optional[str] = None
        self._call_counter = 0
        self._last_export_raw = ""
        self.logging_level = logging_level
        self.logging_name = logging_name
        self.retries = retries
        self.timeout_seconds = timeout_seconds
        self.model = model
        self.opencode_bin = opencode_bin
        self.agent_name = agent_name
        self.work_dir = work_dir
        self.extra_cli_args = extra_cli_args or []
        self.additional_providers = additional_providers or []
        self.logger = logging.getLogger(logging_name)
        self._last_metadata: dict = {}
        self._last_export_error: Optional[dict] = None

        self.logger.warning(
            "OpenCodeLLM is experimental: only exercised by unit tests so far, "
            "not validated in production."
        )

        # opencode falls back to its own configured default model when none is
        # passed on the CLI, so model is optional here — just say so.
        if self.model is None:
            self.logger.info(
                "OpenCodeLLM: no model specified; opencode will use its "
                "configured default model."
            )

        self._log_dir = log_dir
        self._logging_resource = logging_resource
        if log_dir is not None:
            run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
            self._log_prefix = os.path.join(log_dir, f"{logging_name}_{run_id}")
        else:
            self._log_prefix = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @_session_tracked
    @ChiaFunction(resources={"opencode_creds": 0.01})
    def prompt(
        self,
        user_message: str,
        tools: Optional[List[ChiaTool]] = [],
    ) -> QueryResult:
        """Send *user_message* to opencode and return the response.

        Returns:
            :class:`QueryResult` with ``success=True`` when opencode ran cleanly,
            or ``success=False`` when every retry attempt failed.

        Raises:
            RateLimitError / AuthenticationError / BillingError /
            InvalidRequestError: propagate immediately.
            ServerError: after all retries with exponential backoff.
            MaxOutputTokensError: after one retry attempt.
        """
        import time as _time

        from chia.trace.profiler import get_profiler

        profiler = get_profiler()

        for attempt in range(self.retries):
            try:
                self._last_metadata = {}
                self._last_export_error = None
                cli = self._run_opencode(user_message, tools)
                self._last_metadata["model"] = self.model or "<opencode default>"
                self._last_metadata["tools"] = [
                    {"name": t.name, "hostname": getattr(t, "hostname", None),
                     "port": getattr(t, "port", None),
                     "node_id": getattr(t, "node_id", None)}
                    for t in tools
                ]
                if profiler.enabled and self._last_metadata:
                    profiler.add_info(self._last_metadata)

                self._classify_error(
                    cli, export_error=getattr(self, "_last_export_error", None),
                )

                cli.success = True
                return cli

            # -- Never retry: propagate immediately --
            except (RateLimitError, AuthenticationError, BillingError, InvalidRequestError):
                raise

            # -- Retry once: stochastic generation may produce shorter output --
            except MaxOutputTokensError:
                if attempt == 0:
                    self.logger.warning(
                        "Max output tokens on attempt %d/%d, retrying once",
                        attempt + 1, self.retries,
                    )
                    continue
                raise

            # -- Retry with exponential backoff: transient service issue --
            except ServerError:
                backoff = min(5 * 2 ** attempt, 60)
                self.logger.warning(
                    "Server error on attempt %d/%d, backing off %ds",
                    attempt + 1, self.retries, backoff,
                )
                _time.sleep(backoff)

            except UnknownOpenCodeError as exc:
                self.logger.warning(
                    "Unknown error on attempt %d/%d: %s",
                    attempt + 1, self.retries, exc,
                )

            except subprocess.TimeoutExpired:
                self.logger.warning(
                    "Timeout on attempt %d/%d", attempt + 1, self.retries,
                )

            except Exception as exc:
                self.logger.warning(
                    "Unexpected error on attempt %d/%d: %s",
                    attempt + 1, self.retries, exc,
                )
        return OpenCodeQueryResult(result="", returncode=-1, stderr="", stream_result="", success=False)

    def _sync_transcript(self, cli: QueryResult) -> QueryResult:
        """Copy the worker-captured session id + transcript off *cli* onto this instance.

        When ``resume_session=True``, ``prompt.chia_remote`` returns an
        :class:`ObjectRefCallback` carrying this method, so ``get(ref)`` runs it
        automatically. The remote worker's own ``self`` mutations are discarded,
        so the session must be harvested in the process that calls ``get``; the
        next dispatch of this instance then continues the session wherever it
        lands. Guarded so a transcript-less result (error path) doesn't clobber a
        prior capture. Returns *cli* (a pass-through callback).
        """
        if self._resume_session:
            self._call_counter += 1
            if getattr(cli, "session_id", None):
                self._session_id = cli.session_id
            if getattr(cli, "session_transcript", None):
                self._session_transcript = cli.session_transcript
                self._session_transcript_path = cli.session_transcript_path
        return cli

    def _restore_transcript(self, env: dict) -> None:
        """``opencode import`` a carried session onto this machine before a resume run.

        No-op unless ``resume_session=True`` and a transcript is held. Importing
        a session that already exists here (the call landed on the worker that
        ran it) is harmless. The id printed by ``import`` becomes
        ``_session_id`` (it matches the transcript's ``info.id``) and the next
        run is forced into ``--session`` mode.

        Raises :class:`UnknownOpenCodeError` when the import fails: continuing
        without it would silently start a fresh conversation.
        """
        if not self._resume_session or not self._session_transcript:
            return
        tmp = tempfile.NamedTemporaryFile(
            mode="wb", suffix=".json", prefix="opencode_session_", delete=False
        )
        tmp.write(self._session_transcript)
        tmp.close()
        try:
            proc = self._capture([self.opencode_bin, "import", tmp.name], env)
        finally:
            try:
                os.unlink(tmp.name)
            except OSError:
                pass
        m = _SESSION_ID_RE.search(proc.stdout or "")
        if proc.returncode != 0 or m is None:
            raise UnknownOpenCodeError(
                self._get_node_id(), proc.returncode,
                f"opencode import of the carried session failed: {(proc.stderr or proc.stdout)[:300]}",
                stderr=proc.stderr,
            )
        self._session_id = m.group(0)
        if self._call_counter == 0:
            self._call_counter = 1
        self.logger.info("Resuming opencode session %s (imported)", self._session_id)

    def _get_node_id(self) -> str:
        try:
            return ray.get_runtime_context().get_node_id()
        except Exception:
            return "unknown"

    def _classify_error(self, cli: QueryResult,
                        export_error: Optional[dict] = None) -> None:
        """Inspect *cli* and *export_error* and raise a typed error if wrong.

        ``opencode run`` almost always exits 0 even on failure (opencode bug
        #14551), so the exit code alone is not trustworthy. Logic:

        1. Clean run (exit 0, non-empty result, no structured error) -> return.
        2. Structured ``export_error`` (a ``{name, data}`` object from the
           session export or run stream) -> map to a typed error. This is the
           only reliable signal and the only thing we classify on.
        3. Any other failure (no structured error: a CLI/process-level failure
           on stderr, or an empty response) -> :class:`UnknownOpenCodeError`
           with the raw stderr attached. We deliberately do NOT keyword-match
           stderr: opencode emits its real errors as structured JSON (handled by
           (2)), so stderr only carries CLI/usage text, and guessing a type from
           it was imprecise — better to surface it honestly as unknown.

        Note the guard requires ``not export_error``: a structured error is
        honored even on an exit-0 run that returned partial text.
        """
        if cli.returncode == 0 and cli.result and not export_error:
            return

        node_id = self._get_node_id()

        # -- Path A: structured error from the session export (preferred) --
        if export_error:
            name = export_error.get("name", "")
            data = export_error.get("data", {}) or {}
            message = data.get("message", "") or ""
            status = data.get("statusCode")

            # Rate limit — honor the provider's Retry-After when present.
            if status == 429:
                headers = data.get("responseHeaders", {}) or {}
                retry_after = headers.get("retry-after") or headers.get("Retry-After")
                reset_time = datetime.now(timezone.utc) + timedelta(seconds=60)
                if retry_after:
                    try:
                        reset_time = datetime.now(timezone.utc) + timedelta(
                            seconds=int(retry_after),
                        )
                    except (ValueError, TypeError):
                        pass
                raise RateLimitError(
                    node_id=node_id,
                    reset_time=reset_time,
                    raw_message=message,
                    exit_code=cli.returncode,
                )

            # Authentication.
            if name == "ProviderAuthError" or status in (401, 403):
                raise AuthenticationError(node_id, cli.returncode, message)

            # Billing / quota — APIError whose message names a billing problem.
            if name == "APIError" and message:
                if any(kw in message.lower() for kw in (
                    "billing", "quota", "payment", "credit", "subscription", "plan",
                )):
                    raise BillingError(node_id, cli.returncode, message)

            # Output token limit / context overflow.
            if name in ("ContextOverflowError", "MessageOutputLengthError"):
                raise MaxOutputTokensError(
                    node_id, cli.returncode, message, partial_text=cli.result,
                )

            # Server error (5xx or explicitly retryable) vs. invalid request.
            if name == "APIError":
                if (status and status >= 500) or data.get("isRetryable"):
                    raise ServerError(
                        node_id, exit_code=cli.returncode, raw_message=message,
                    )
                raise InvalidRequestError(node_id, cli.returncode, message)

            # Any other structured error (MessageAbortedError, UnknownError, ...).
            raise UnknownOpenCodeError(
                node_id, cli.returncode, message or str(export_error),
                stderr=cli.stderr,
            )

        # No structured error: a CLI/process-level failure (its message is on
        # stderr) or an empty response. opencode surfaces its real errors as
        # structured JSON (handled above), so there's nothing reliable to
        # classify here — report it honestly as unknown with the stderr attached.
        raise UnknownOpenCodeError(
            node_id, cli.returncode, cli.stderr[:300] or "empty response",
            stderr=cli.stderr,
        )

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _build_config(self, tools: List[ChiaTool]) -> dict:
        """Build the opencode config (written to OPENCODE_CONFIG).

        Defines the ``chia`` agent carrying our system prompt, one remote MCP
        server per ChiaTool, and any custom model providers passed at construction.
        """
        cfg: dict = {
            "$schema": "https://opencode.ai/config.json",
            "agent": {
                self.agent_name: {
                    "mode": "primary",
                    "prompt": self.system_message or "You are a helpful assistant.",
                }
            },
        }
        if tools:
            mcp: dict = {}
            for tool in tools:
                port = getattr(tool, "port", 8000)
                mcp[tool.name] = {
                    "type": "remote",
                    "url": f"http://{tool.hostname}:{port}/{tool.name}/mcp",
                    "enabled": True,
                }
            cfg["mcp"] = mcp

        # Config block. Defaults to allowing all tools — notably
        # external_directory, whose "ask" default blocks a non-interactive run
        # (the --dangerously-skip-permissions flag does NOT cover it).
        # Override via the `permission` kwarg.
        cfg["permission"] = self.config if self.config is not None else {
            "edit": "allow",
            "bash": "allow",
            "webfetch": "allow",
            "external_directory": "allow",
        }
        if self.additional_providers:
            provider_cfg: dict = cfg.setdefault("provider", {})
            for provider in self.additional_providers:
                provider_cfg[provider.id] = provider.to_config_entry()
        return cfg

    def _build_run_cmd(self, user_message: str) -> list:
        """Build the ``opencode run`` command list (message is a positional arg)."""
        cmd = [
            self.opencode_bin,
            "run",
            "--format", "json",
            "--agent", self.agent_name,
        ]
        if self.dangerously_skip_permissions:
            cmd.append("--dangerously-skip-permissions")
        if self.model:  # omit --model so opencode uses its configured default
            cmd += ["--model", self.model]
        if self._resume_session and self._session_id and self._call_counter > 0:
            cmd += ["--session", self._session_id]   # continue the carried session
        if self.work_dir:
            cmd += ["--dir", self.work_dir]
        if self.extra_cli_args:
            cmd += self.extra_cli_args
        # The message itself travels on STDIN (see _run_opencode), not as the
        # positional argument: a single argv element is capped at 128 KiB on
        # Linux (MAX_ARG_STRLEN), and agentic prompts with tables/history blow
        # past that ([Errno 7] Argument list too long, 2026-10-21). opencode
        # reads a non-TTY stdin to EOF as the message (verified 1.18/1.19).
        return cmd

    def _run_opencode(
        self,
        user_message: str,
        tools: Optional[List[ChiaTool]] = None,
    ) -> QueryResult:
        """Run ``opencode run`` then ``opencode export`` and assemble a QueryResult."""
        tools = tools or []
        cfg = self._build_config(tools)

        tmp = tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", prefix="opencode_cfg_", delete=False
        )
        json.dump(cfg, tmp)
        tmp.close()
        cfg_path = tmp.name

        # opencode picks up our config via OPENCODE_CONFIG; disable project
        # config so a stray opencode.json in cwd can't shadow it. Stored
        # credentials / provider env vars in the inherited environment provide
        # auth (we don't touch them).
        env = dict(os.environ)
        env["OPENCODE_CONFIG"] = cfg_path
        env["OPENCODE_DISABLE_PROJECT_CONFIG"] = "1"

        try:
            # Paste a carried session onto this machine so --session can continue it.
            self._restore_transcript(env)
            run_cmd = self._build_run_cmd(user_message)
            self.logger.info("Running: %s ...", " ".join(run_cmd[:6]))
            # Capture via a file, not a pipe: a large run stream would otherwise
            # be truncated at 64 KiB (see _capture / module docstring), which can
            # drop the trailing error events parse_run_error looks for.
            run = self._capture(run_cmd, env, stdin_text=user_message)
        finally:
            try:
                os.unlink(cfg_path)
            except OSError:
                pass

        session_id = parse_session_id(run.stdout)
        # Errors that happen before an assistant message exists (e.g. unknown
        # model) only appear as `type:"error"` events in the run stream, never
        # in the export — capture them here so they can be classified too.
        run_error = parse_run_error(run.stdout)

        # A failed run (non-zero, or no session created) → return so the caller
        # classifies. Surface any run-stream error so it isn't lost. Don't
        # attempt an export without a session id.
        if run.returncode != 0 or session_id is None:
            if run.returncode != 0:
                self.logger.warning(
                    "opencode run exited %d: %s", run.returncode, run.stderr[:500]
                )
            self._last_export_error = run_error
            return OpenCodeQueryResult(
                result="",
                returncode=run.returncode if run.returncode != 0 else -1,
                stderr=run.stderr or "no session id in opencode output",
                stream_result=run.stdout,
            )

        export = self._run_export(session_id, env)
        final_text, meta, stream, export_error = self._extract_from_export(export)
        self._last_metadata = meta
        # Prefer the export's error (richer — full responseHeaders); fall back to
        # the run-stream error for pre-request failures the export never records.
        self._last_export_error = export_error or run_error

        if self._log_prefix is not None:
            # Best-effort only: a logging hiccup must never fail an otherwise-successful
            # call. The transcript is always returned in stream_result regardless.
            try:
                truncated = user_message[:500] + ("..." if len(user_message) > 500 else "")
                with io.StringIO() as f:
                    f.write("=" * 80 + "\n")
                    f.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] session {session_id}\n")
                    f.write("=" * 80 + "\n\n")
                    f.write(f"[User Message]\n{truncated}\n\n")
                    f.write(stream)
                    f.write("-" * 80 + "\n\n")
                    chia_log(f.getvalue(), f"{self._log_prefix}.log", self._logging_resource)
            except OSError as exc:
                self.logger.warning(
                    "Could not write opencode log %s.log: %s", self._log_prefix, exc
                )

        return OpenCodeQueryResult(
            result=final_text,
            returncode=0,
            stderr=run.stderr,
            stream_result=stream,
            # A copy: prompt() extends _last_metadata (model, tools) afterwards
            # and usage must stay the pure token/cost totals.
            usage=dict(meta) if meta else None,
            session_id=session_id,
            # The session as it stands after this call, so a later call can
            # continue it from any worker (resume_session only; see class doc).
            session_transcript=(self._last_export_raw.encode() if self._resume_session
                                and self._last_export_raw else None),
        )

    def _capture(self, cmd: list, env: dict,
                 stdin_text: Optional[str] = None) -> SimpleNamespace:
        """Run *cmd* capturing stdout to a temp FILE and return it.

        Returns a ``SimpleNamespace(returncode, stdout, stderr)`` (the same shape
        ``subprocess.run`` would, so callers read ``.stdout`` etc. unchanged).

        Why a file instead of ``capture_output=True``: opencode truncates its
        stdout at the OS pipe buffer (64 KiB on Linux) and still exits 0 when
        stdout is a pipe, so large ``run`` streams / ``export`` payloads come back
        cut mid-JSON and unparseable. A regular file has no such limit. stderr is
        small, so it stays on a pipe. ``stdin_text`` (the ``run`` message) is
        handed over as a temp FILE on stdin, which opencode reads to EOF —
        no argv size limit, and the pipe closes by itself; without it
        ``stdin=DEVNULL`` because ``run`` blocks on
        an open stdin pipe. ``subprocess.TimeoutExpired`` propagates to the caller.
        """
        tmp = tempfile.NamedTemporaryFile(
            mode="w", suffix=".out", prefix="opencode_out_", delete=False
        )
        out_path = tmp.name
        tmp.close()
        in_path = None
        if stdin_text is not None:
            tmp_in = tempfile.NamedTemporaryFile(
                mode="w", suffix=".txt", prefix="opencode_msg_", delete=False
            )
            tmp_in.write(stdin_text)
            tmp_in.close()
            in_path = tmp_in.name
        try:
            with open(out_path, "w") as out_fh, \
                    (open(in_path, "r") if in_path else open(os.devnull, "r")) as in_fh:
                proc = subprocess.run(
                    cmd,
                    stdin=in_fh,
                    stdout=out_fh,
                    stderr=subprocess.PIPE,
                    text=True,
                    timeout=self.timeout_seconds,
                    env=env,
                )
            with open(out_path, "r") as in_fh:
                stdout = in_fh.read()
            return SimpleNamespace(
                returncode=proc.returncode, stdout=stdout, stderr=proc.stderr or ""
            )
        finally:
            for path in (out_path, in_path):
                if path:
                    try:
                        os.unlink(path)
                    except OSError:
                        pass

    def _run_export(self, session_id: str, env: dict) -> dict:
        """``opencode export <id>`` → parsed session JSON (``{}`` on failure)."""
        cmd = [self.opencode_bin, "export", session_id]
        try:
            proc = self._capture(cmd, env)
        except subprocess.TimeoutExpired:
            self.logger.warning("opencode export timed out for %s", session_id)
            return {}
        if proc.returncode != 0:
            self.logger.warning(
                "opencode export exited %d: %s", proc.returncode, proc.stderr[:300]
            )
            return {}
        try:
            export = json.loads(proc.stdout)
        except json.JSONDecodeError:
            self.logger.warning("opencode export returned non-JSON for %s", session_id)
            return {}
        self._last_export_raw = proc.stdout
        return export

    def _extract_from_export(self, export: dict):
        """Pull final assistant text, usage metadata, a stream trace, and any error.

        Export shape::

            {info, messages: [{info:{role, tokens, cost, error}, parts: [...]}]}

        Parts: ``{type:"text", text}``, ``{type:"reasoning", text}``,
        ``{type:"tool", tool, state:{status, input, output}}``, plus
        ``step-start``/``step-finish`` — the latter carrying that model step's
        ``tokens``, ``cost`` and stop ``reason``, rendered as a ``[Usage]`` block
        so the transcript shows per-step metrics (same shape as the Antigravity
        backend's). The final answer is the text of the last assistant message;
        tokens/cost are summed across assistant messages and appended as a
        closing ``[Result]`` line.

        Returns:
            ``(text, metadata, stream, export_error)`` where *export_error* is the
            ``{name, data}`` dict from the first assistant message carrying an
            ``info.error`` (opencode's discriminated error object), or ``None``.
            This matters because ``opencode run`` almost always exits 0 even on
            failure (opencode bug #14551), so the exit code alone can't be trusted
            — the structured error in the export is the reliable signal.
        """
        stream_parts: list[str] = []
        meta = {"input_tokens": 0, "output_tokens": 0, "reasoning_tokens": 0,
                "cache_read": 0, "cache_write": 0, "cost_usd": 0.0, "num_turns": 0}
        last_assistant_text = ""
        export_error = None

        for msg in export.get("messages", []) or []:
            info = msg.get("info", {}) if isinstance(msg, dict) else {}
            role = info.get("role")
            parts = msg.get("parts", []) if isinstance(msg, dict) else []

            if role == "assistant":
                if export_error is None:
                    err = info.get("error")
                    if isinstance(err, dict) and "name" in err:
                        export_error = err

                meta["num_turns"] += 1
                tok = info.get("tokens") or {}
                meta["input_tokens"] += tok.get("input", 0) or 0
                meta["output_tokens"] += tok.get("output", 0) or 0
                meta["reasoning_tokens"] += tok.get("reasoning", 0) or 0
                cache = tok.get("cache") or {}
                meta["cache_read"] += cache.get("read", 0) or 0
                meta["cache_write"] += cache.get("write", 0) or 0
                meta["cost_usd"] += info.get("cost", 0) or 0

                turn_text: list[str] = []
                for p in parts:
                    if not isinstance(p, dict):
                        continue
                    ptype = p.get("type")
                    if ptype == "text":
                        txt = p.get("text", "")
                        turn_text.append(txt)
                        stream_parts.append(f"[Response]\n{txt}\n\n")
                    elif ptype == "reasoning":
                        stream_parts.append(f"[Thinking]\n{p.get('text', '')}\n\n")
                    elif ptype == "tool":
                        state = p.get("state") or {}
                        args = json.dumps(state.get("input", {}))
                        if len(args) > 2000:
                            args = args[:2000] + "\n... [truncated]"
                        stream_parts.append(
                            f"[Tool Call: {p.get('tool', 'unknown')}]\nArgs: {args}\n\n"
                        )
                        out = state.get("output", "")
                        if not isinstance(out, str):
                            out = json.dumps(out)
                        if len(out) > 2000:
                            out = out[:2000] + "\n... [truncated]"
                        if out:
                            stream_parts.append(f"[Tool Result]\n{out}\n\n")
                    elif ptype == "step-finish":
                        step = dict(p.get("tokens") or {})
                        if p.get("cost") is not None:
                            step["cost_usd"] = p["cost"]
                        if p.get("reason"):
                            step["reason"] = p["reason"]
                        if step:
                            stream_parts.append(f"[Usage]\n{json.dumps(step)}\n\n")
                if turn_text:
                    last_assistant_text = "".join(turn_text)

        meta = {k: v for k, v in meta.items() if v}
        if meta:
            stream_parts.append(f"[Result]\n{json.dumps(meta)}\n\n")
        return last_assistant_text, meta, "".join(stream_parts), export_error

"""Run a prebuilt GSIM model with a RISC-V workload."""

from __future__ import annotations

import logging
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
from urllib.parse import urlparse
import uuid

from chia.base.ChiaFunction import ChiaFunction
from chia.chipyard.gsim_build_node import (
    GSIM_CYCLE_TIMEOUT_RETURN_CODE,
    GSIM_TARGET,
)
from chia.chipyard.gsim_state_def import GsimBuildArtifact
from chia.chipyard.state_def import BuildArtifact, RunResult, WaveWindow


_WAVEFORMS_SUBDIR = "waveforms"


# The emulator's own default is 10 cycles, which is a bare settling time. For a
# Chipyard TestHarness the right value is TestDriver.v's RESET_DELAY expressed
# in chip-clock cycles (777.7ns / 2ns), which is what mk/chipyard.mk uses. It is
# not only settling: it sets the phase of every slower clock domain at reset
# release, which with a stateful DRAM model moves total cycles by ~2%. Running
# the binary directly, as this node does, would otherwise silently disagree with
# `make -f mk/chipyard.mk run`.
DEFAULT_RESET_CYCLES = 388


class GsimRunNode:
    """Materialize a GSIM executable and run one RISC-V ELF.

    The bundled Chia GSIM runtime accepts both legacy positional args
    (``<elf> [cycle-limit]``) and new-style ``getopt_long`` flags
    (``--cycles``, ``--vcd``, ``--wf-*``).  When VCD support was compiled
    in (``GsimBuildArtifact.vcd_support``), temporal windowing via
    ``--wf-pc-<i>`` / ``--wf-cyc-<i>`` / ``--wf-n-<i>`` is available.

    ``max_instructions`` stops the run on committed instructions rather than
    cycles, and ``dump_tma`` prints BOOM's TMA performance counters at exit on
    every exit path.  Both require the corresponding build-time support.

    ``test_binary_s3_uri`` fetches the workload from S3 into the run's own task
    directory instead of taking ``test_binary_content`` (which is then ignored),
    for workloads too large to ship through Ray. The copy is deleted with the
    task directory. Credentials come from the ``aws_*`` arguments when given,
    else from boto3's default chain (environment, instance profile).

    ``pipeline_trace_prefix`` (e.g. ``"PT "``, BOOM's WithBoomPipelineTrace)
    splits a pipeline trace off stderr: the emulator writes to files instead of
    pipes, the lines starting with the prefix go through ``spike-dasm`` into a
    gzipped file uploaded to ``pipeline_trace_s3_uri`` (``s3://.../<name>.gz``;
    the same credentials as the workload download), or are dropped when that is
    None. ``RunResult.out`` keeps the rest, plus one ``[GSIM] pipeline trace:``
    line with the trace's line count and where it went.

    ``trace_splits`` does the same for any number of traces at once, as
    ``(name, prefix, s3_uri)``: e.g. ``("bus", "BT ", "s3://.../x.bt.gz")`` for
    chipyard's TLBusTracer. Each gets its own gzipped file and its own
    ``[GSIM] <name> trace:`` line; ``pipeline_trace_prefix`` is shorthand for a
    ``("pipeline", prefix, pipeline_trace_s3_uri)`` entry. Only a trace whose
    lines carry ``DASM(...)`` tokens goes through ``spike-dasm``.
    """

    logging_name = "GsimRunNode"

    def __init__(self, logging_level: int = logging.DEBUG):
        self.logger = logging.getLogger(self.logging_name)
        self.logger.setLevel(logging_level)

    @staticmethod
    def _s3_client(
        aws_access_key_id: str = "",
        aws_secret_access_key: str = "",
        aws_session_token: str = "",
        aws_region: str = "",
    ):
        client_kwargs: dict = {}
        if aws_access_key_id and aws_secret_access_key:
            client_kwargs["aws_access_key_id"] = aws_access_key_id
            client_kwargs["aws_secret_access_key"] = aws_secret_access_key
            if aws_session_token:
                client_kwargs["aws_session_token"] = aws_session_token
        elif aws_access_key_id or aws_secret_access_key:
            raise ValueError(
                "aws_access_key_id and aws_secret_access_key must both be set"
            )
        if aws_region:
            client_kwargs["region_name"] = aws_region

        import boto3
        return boto3.client("s3", **client_kwargs)

    def _download_file_from_s3(self, s3_uri: str, local_path: Path, **aws) -> None:
        """Fetch ``s3_uri`` to ``local_path``. Raises on failure: unlike an
        upload, a run cannot go ahead without its workload."""
        parsed = urlparse(s3_uri)
        if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.lstrip("/"):
            raise ValueError(f"test_binary_s3_uri must be s3://bucket/key, got: {s3_uri!r}")
        self._s3_client(**aws).download_file(
            parsed.netloc, parsed.path.lstrip("/"), str(local_path))
        self.logger.info(
            f"Downloaded {s3_uri} ({local_path.stat().st_size} bytes) -> {local_path}")

    def _upload_file_to_s3(
        self,
        local_path: str,
        s3_path: str,
        aws_access_key_id: str = "",
        aws_secret_access_key: str = "",
        aws_session_token: str = "",
        aws_region: str = "",
    ) -> tuple[str, int]:
        if not local_path or not os.path.exists(local_path):
            self.logger.warning(f"File not found for upload at {local_path}; skipping")
            return "", 0
        if not s3_path.startswith("s3://"):
            raise ValueError(f"s3_path must start with 's3://', got: {s3_path!r}")

        size = os.path.getsize(local_path)
        parsed = urlparse(s3_path)
        bucket = parsed.netloc
        prefix = parsed.path.lstrip("/").rstrip("/")
        filename = os.path.basename(local_path)
        key = f"{prefix}/{filename}" if prefix else filename

        try:
            client = self._s3_client(
                aws_access_key_id=aws_access_key_id,
                aws_secret_access_key=aws_secret_access_key,
                aws_session_token=aws_session_token,
                aws_region=aws_region,
            )
            client.upload_file(local_path, bucket, key)
            uri = f"s3://{bucket}/{key}"
            self.logger.info(f"Uploaded {filename} ({size} bytes) -> {uri}")
            return uri, size
        except ValueError:
            raise  # half-set credentials: a caller bug, not a transient failure
        except Exception as e:
            self.logger.warning(f"S3 upload of {filename} failed: {e}; s3_path will be empty")
            return "", size

    @ChiaFunction(resources={"verilator_run": 1})
    def run(
        self,
        artifact: GsimBuildArtifact | BuildArtifact,
        test_binary_content: bytes,
        test_binary_name: str,
        work_dir: str,
        *,
        timeout_cycles: int | None = None,
        timeout_seconds: int | None = None,
        simulator_args: tuple[str, ...] | list[str] = (),
        cleanup_task_dir: bool = True,
        capture_waveform: bool = False,
        wave_windows: list[WaveWindow] = (),
        dump_all_waveform: bool = False,
        upload_to_s3: bool = False,
        s3_path: str = "",
        aws_access_key_id: str = "",
        aws_secret_access_key: str = "",
        aws_session_token: str = "",
        aws_region: str = "",
        keep_waveform: bool = False,
        use_dramsim: bool = False,
        dramsim_ini_files: dict[str, bytes] | None = None,
        reset_cycles: int | None = DEFAULT_RESET_CYCLES,
        max_instructions: int | None = None,
        dump_tma: bool = False,
        test_binary_s3_uri: str | None = None,
        pipeline_trace_prefix: str | None = None,
        pipeline_trace_s3_uri: str | None = None,
        trace_splits: list[tuple[str, str, str | None]] | None = None,
    ) -> RunResult:
        if timeout_cycles is not None and timeout_cycles < 1:
            raise ValueError("timeout_cycles must be positive")
        if timeout_seconds is not None and timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if reset_cycles is not None and reset_cycles < 0:
            raise ValueError("reset_cycles must be non-negative")
        if max_instructions is not None and max_instructions < 1:
            raise ValueError("max_instructions must be positive")
        splits = list(trace_splits or [])
        if pipeline_trace_prefix:
            splits.append(("pipeline", pipeline_trace_prefix, pipeline_trace_s3_uri))
        prefixes = [prefix for _, prefix, _ in splits]
        if any(not prefix for prefix in prefixes) or len(set(prefixes)) != len(prefixes):
            raise ValueError(f"trace prefixes must be non-empty and distinct, got {prefixes!r}")
        if artifact.target != GSIM_TARGET:
            raise ValueError("artifact target must be gsim")
        if not artifact.success or not artifact.simulator_binary_content:
            raise ValueError("artifact must contain a successful GSIM build")
        if (
            not artifact.simulator_binary_name
            or Path(artifact.simulator_binary_name).name
            != artifact.simulator_binary_name
        ):
            raise ValueError("simulator binary name must be a basename")
        if not test_binary_name or Path(test_binary_name).name != test_binary_name:
            raise ValueError("test binary name must be a basename")

        wave_windows = list(wave_windows)
        for i, w in enumerate(wave_windows):
            if not isinstance(w, WaveWindow):
                raise TypeError(f"wave_windows[{i}] must be WaveWindow, got {type(w).__name__}")
            if w.pc <= 0 or w.cyc <= 0 or w.n < 1:
                raise ValueError(
                    f"WaveWindow[{i}] invalid: pc=0x{w.pc:x}, n={w.n}, cyc={w.cyc} "
                    "(require pc>0, n>=1, cyc>0)"
                )

        if (wave_windows or dump_all_waveform or keep_waveform) and not capture_waveform:
            capture_waveform = True

        has_vcd = getattr(artifact, "vcd_support", False)
        if capture_waveform and not has_vcd:
            self.logger.warning(
                "capture_waveform requested but artifact was not built with "
                "VCD support; VCD output will not be generated"
            )

        task_dir = Path(work_dir) / uuid.uuid4().hex[:8]
        task_dir.mkdir(parents=True, exist_ok=True)
        simulator = task_dir / artifact.simulator_binary_name
        test_binary = task_dir / test_binary_name
        simulator.write_bytes(artifact.simulator_binary_content)
        if test_binary_s3_uri:
            try:
                self._download_file_from_s3(
                    test_binary_s3_uri, test_binary,
                    aws_access_key_id=aws_access_key_id,
                    aws_secret_access_key=aws_secret_access_key,
                    aws_session_token=aws_session_token,
                    aws_region=aws_region,
                )
            except Exception:
                # The run's own cleanup has not started yet; a partial multi-GB
                # download must not outlive the failure.
                if cleanup_task_dir:
                    shutil.rmtree(task_dir, ignore_errors=True)
                raise
        else:
            test_binary.write_bytes(test_binary_content)
        simulator.chmod(
            simulator.stat().st_mode
            | stat.S_IXUSR
            | stat.S_IXGRP
            | stat.S_IXOTH
        )

        basename = os.path.splitext(test_binary_name)[0]
        vcd_local = str(task_dir / f"{basename}.vcd")

        argv = [str(simulator)]
        if reset_cycles is not None:
            argv += ["--reset-cycles", str(reset_cycles)]
        if timeout_cycles is not None:
            argv += ["--cycles", str(timeout_cycles)]
        if max_instructions is not None:
            # Stops on committed instructions instead of cycles. Needs commit
            # slots bound at build time; the emulator exits 2 and says so if not.
            argv += ["--insts", str(max_instructions)]
        if dump_tma:
            # BOOM TMA counters at exit, on whichever exit path is taken --
            # including the cycle limit and --insts, not just a clean exit.
            argv.append("--dump-tma")
        if capture_waveform and has_vcd:
            argv += ["--vcd", vcd_local]
            if dump_all_waveform:
                argv.append("--wf-dump-all")
            for i, w in enumerate(wave_windows):
                argv += [f"--wf-pc-{i}", f"{w.pc:x}"]
                argv += [f"--wf-cyc-{i}", str(w.cyc)]
                argv += [f"--wf-n-{i}", str(w.n)]

        # SimDRAM plusargs. The binary must have been built with
        # enable_dramsim=True, otherwise these are inert: a SimAXIMem model has
        # no SimDRAM extmodule to consume them.
        if use_dramsim or dramsim_ini_files:
            if not getattr(artifact, "dramsim_support", False):
                self.logger.warning(
                    "DRAMSim requested but %s was built without enable_dramsim; "
                    "plusargs will have no effect",
                    artifact.simulator_binary_name,
                )
            ini_dir = task_dir / "dramsim2_ini"
            ini_dir.mkdir(parents=True, exist_ok=True)
            for ini_name, ini_content in (dramsim_ini_files or {}).items():
                (ini_dir / os.path.basename(ini_name)).write_bytes(ini_content)
            if use_dramsim:
                argv.append("+dramsim")
            argv.append(f"+dramsim_ini_dir={ini_dir}")

        argv.append(f"+loadmem={test_binary}")

        argv.extend(str(argument) for argument in simulator_args)
        argv.append(str(test_binary))

        process: subprocess.Popen[str] | None = None
        stdout = ""
        stderr = ""
        returncode = -1
        _emu_env = dict(os.environ)
        _conda_lib = os.environ.get(
            "CHIA_GSIM_LD_PATH", "/home/ray/chipyard/.conda-env/lib")
        if _conda_lib:
            _emu_env["LD_LIBRARY_PATH"] = (
                _conda_lib + os.pathsep + _emu_env["LD_LIBRARY_PATH"]
                if _emu_env.get("LD_LIBRARY_PATH") else _conda_lib)
        # With traces to split off, the emulator's output goes to files rather
        # than pipes: a trace is GBs of stderr, which must neither sit in this
        # process's memory nor travel back in the RunResult.
        split_trace = bool(splits)
        stdout_raw = task_dir / f"{basename}.stdout.raw"
        stderr_raw = task_dir / f"{basename}.stderr.raw"
        try:
            if split_trace:
                with open(stdout_raw, "w") as out_f, open(stderr_raw, "w") as err_f:
                    process = subprocess.Popen(
                        argv,
                        cwd=task_dir,
                        stdin=subprocess.DEVNULL,
                        stdout=out_f,
                        stderr=err_f,
                        start_new_session=True,
                        env=_emu_env,
                    )
            else:
                process = subprocess.Popen(
                    argv,
                    cwd=task_dir,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    start_new_session=True,
                    env=_emu_env,
                )
            if split_trace:
                timed_out = False
                try:
                    returncode = process.wait(timeout=timeout_seconds)
                except subprocess.TimeoutExpired:
                    timed_out = True
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait()
                    returncode = -1
                stdout = stdout_raw.read_text(errors="replace")
                stderr = self._split_traces(
                    stderr_raw, task_dir, splits,
                    aws_access_key_id=aws_access_key_id,
                    aws_secret_access_key=aws_secret_access_key,
                    aws_session_token=aws_session_token,
                    aws_region=aws_region,
                )
                if timed_out:
                    stderr += (
                        f"\n[GSIM] wall-clock timeout after {timeout_seconds}s\n"
                    )
            else:
                try:
                    stdout, stderr = process.communicate(timeout=timeout_seconds)
                    returncode = process.returncode
                except subprocess.TimeoutExpired as exc:
                    stdout = self._text(exc.stdout)
                    stderr = self._text(exc.stderr)
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    final_stdout, final_stderr = process.communicate()
                    if final_stdout:
                        stdout = final_stdout
                    if final_stderr:
                        stderr = final_stderr
                    stderr += (
                        f"\n[GSIM] wall-clock timeout after {timeout_seconds}s\n"
                    )
                    returncode = -1


            # Dump results to files in the task dir, mirroring VerilatorRunNode:
            # stdout -> <stem>.log, stderr -> <stem>.out (piped through spike-dasm
            # when available, so DASM(...) commit-log tokens get disassembled;
            # plain lines -- SimDRAM logs, "target exit code ..." -- pass through
            # unchanged). The captured strings still populate RunResult.log/out.
            dasm_out = stderr
            if shutil.which("spike-dasm"):
                try:
                    dasm = subprocess.run(
                        ["spike-dasm"],
                        input=stderr,
                        capture_output=True,
                        text=True,
                        timeout=300,
                    )
                    if dasm.returncode == 0:
                        dasm_out = dasm.stdout
                except Exception:
                    pass  # spike-dasm is best-effort; fall back to raw stderr

            log_path = task_dir / f"{basename}.log"
            out_path = task_dir / f"{basename}.out"
            try:
                log_path.write_text(stdout, errors="replace")
                out_path.write_text(dasm_out, errors="replace")
            except OSError as exc:
                self.logger.warning("could not write .log/.out: %s", exc)

            cycles_match = re.search(
                r"(?:target exit code \d+|target cycle limit reached|"
                r"instruction limit reached: \d+ committed) after (\d+) cycles",
                stderr,
            )
            run_info = {"test_binary": test_binary_name}
            if cycles_match:
                run_info["simulation_cycles"] = int(cycles_match.group(1))
            try:
                from chia.trace.profiler import get_profiler
                get_profiler().add_info(run_info)
            except Exception:
                pass

            vcd_s3_path = ""
            vcd_size_bytes = 0
            out_s3_path = ""
            log_s3_path = ""
            if upload_to_s3 and s3_path:
                aws_kwargs = dict(
                    aws_access_key_id=aws_access_key_id,
                    aws_secret_access_key=aws_secret_access_key,
                    aws_session_token=aws_session_token,
                    aws_region=aws_region,
                )
                vcd_s3_path, vcd_size_bytes = self._upload_file_to_s3(
                    vcd_local, s3_path, **aws_kwargs)
                out_s3_path, _ = self._upload_file_to_s3(
                    str(out_path), s3_path, **aws_kwargs)
                log_s3_path, _ = self._upload_file_to_s3(
                    str(log_path), s3_path, **aws_kwargs)

            vcd_kept_path = ""
            vcd_node_id = ""
            if keep_waveform and os.path.isfile(vcd_local):
                import ray
                keep_dir = str(Path(work_dir) / _WAVEFORMS_SUBDIR)
                os.makedirs(keep_dir, exist_ok=True)
                vcd_kept_path = os.path.join(
                    keep_dir, f"{uuid.uuid4().hex[:8]}-{basename}.vcd")
                shutil.move(vcd_local, vcd_kept_path)
                vcd_node_id = ray.get_runtime_context().get_node_id()
                vcd_size_bytes = os.path.getsize(vcd_kept_path)
                self.logger.info(
                    f"Kept waveform at {vcd_kept_path} ({vcd_size_bytes} bytes)")

            return RunResult(
                test_binary_name=test_binary_name,
                log=stdout,
                out=dasm_out,
                returncode=returncode,
                success=returncode == 0,
                vcd_s3_path=vcd_s3_path,
                vcd_size_bytes=vcd_size_bytes,
                vcd_path=vcd_kept_path,
                vcd_node_id=vcd_node_id,
                out_s3_path=out_s3_path,
                log_s3_path=log_s3_path,
                wave_windows=wave_windows,
            )
        finally:
            if process is not None and process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
            if cleanup_task_dir:
                shutil.rmtree(task_dir, ignore_errors=True)

    def _split_traces(
        self,
        stderr_raw: Path,
        task_dir: Path,
        splits: list[tuple[str, str, str | None]],
        **aws_kwargs,
    ) -> str:
        """Split a run's stderr file. For each ``(name, prefix, s3_uri)``, the
        lines starting with ``prefix`` go into a gzipped file uploaded to
        ``s3_uri`` (through ``spike-dasm`` when they carry ``DASM(...)`` and it
        is available) -- or are dropped when ``s3_uri`` is None. Returns the
        remaining stderr, with one ``[GSIM] <name> trace: ...`` line per split
        saying how many lines it had and where they went (``upload FAILED``
        when the upload did not succeed).
        """
        import shlex

        raw = shlex.quote(str(stderr_raw))
        pats = [shlex.quote("^" + re.escape(prefix)) for _, prefix, _ in splits]
        rest = task_dir / f"{stderr_raw.stem}.rest"
        # grep exits 1 when nothing matches; that is not an error here.
        excludes = " ".join(f"-e {pat}" for pat in pats)
        subprocess.run(
            ["bash", "-c", f"{{ grep -v {excludes} -- {raw} || true; }} > {shlex.quote(str(rest))}"],
            check=True,
        )
        notes = []
        for (name, prefix, s3_uri), pat in zip(splits, pats):
            count = subprocess.run(
                ["bash", "-c", f"grep -c -- {pat} {raw} || true"],
                capture_output=True, text=True,
            ).stdout.strip() or "0"
            note = f"[GSIM] {name} trace: {count} lines"
            if s3_uri:
                parsed = urlparse(s3_uri)
                gz_name = os.path.basename(parsed.path)
                if not s3_uri.startswith("s3://") or not gz_name.endswith(".gz"):
                    raise ValueError(f"{name} trace s3_uri must be s3://.../<name>.gz, got {s3_uri!r}")
                gz = task_dir / gz_name
                has_dasm = subprocess.run(
                    ["bash", "-c", f"grep -m1 -q -- {shlex.quote('^' + re.escape(prefix) + '.*DASM[(]')} {raw}"],
                ).returncode == 0
                dasm = " | spike-dasm" if has_dasm and shutil.which("spike-dasm") else ""
                subprocess.run(
                    ["bash", "-o", "pipefail", "-c",
                     f"{{ grep -- {pat} {raw} || true; }}{dasm} | gzip -1 > {shlex.quote(str(gz))}"],
                    check=True,
                )
                uri, size = self._upload_file_to_s3(
                    str(gz), s3_uri[: -len(gz_name)].rstrip("/"), **aws_kwargs)
                note += f", {size} bytes gzipped -> {uri or 'upload FAILED'}"
                gz.unlink(missing_ok=True)
            else:
                note += " (dropped)"
            notes.append(note)
        text = rest.read_text(errors="replace")
        stderr_raw.unlink(missing_ok=True)
        rest.unlink(missing_ok=True)
        return text + ("" if text.endswith("\n") or not text else "\n") + "".join(n + "\n" for n in notes)

    @staticmethod
    def _text(value: str | bytes | None) -> str:
        if isinstance(value, bytes):
            return value.decode("utf-8", errors="replace")
        return value or ""


__all__ = ["GSIM_CYCLE_TIMEOUT_RETURN_CODE", "GsimRunNode"]

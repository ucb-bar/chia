"""Poll a process (and its children) on a background thread while it runs.

:class:`PIDListener` is the base class for anything that watches a process
over time -- memory, CPU, open files, GPU use. It owns the polling thread and
the target ``pid`` / ``interval_s``; a subclass only says what one sample does
(:meth:`PIDListener.sample`) and what it reports at the end
(:meth:`PIDListener.summary`). :class:`chia.base.memory_sampler.MemorySampler`
is one.

Two ways to use one:

* On a ``@ChiaFunction``, via the ``pid_listeners`` option. The worker sets
  each listener's ``pid`` to its own process, starts it just before the
  function runs, stops it just after, and files each summary in the task's
  profiler event under :attr:`PIDListener.key`::

      @ChiaFunction(resources={"verilator_run": 1},
                    pid_listeners=[MemorySampler()], pid_listener_interval_s=5.0)
      def run(...): ...

* Directly, around any process you launched::

      with MemorySampler(pid=proc.pid, interval_s=1.0) as s:
          proc.wait()
      print(s.summary())

A listener is a template when passed to ``@ChiaFunction``: each call gets its
own copy (pickled to the worker for a remote call, deep-copied for a direct
in-process call), so calls never share state and the instance you passed is
never started (its :meth:`summary` stays empty). Results come back only
through the profiler event, or the log when profiling is off.

Linux only: :meth:`PIDListener.pids` reads ``/proc``.
"""

from __future__ import annotations

import logging
import os
import random
import threading
import time

logger = logging.getLogger(__name__)


def _parent_pid(pid: int) -> int | None:
    """The parent PID from ``/proc/<pid>/stat``, or None if the process is gone.

    ``comm`` is in parentheses and may itself contain spaces or parentheses,
    so split after the last ``)``: state is then the first field, ppid the
    second.
    """
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            data = f.read()
    except OSError:
        return None
    rparen = data.rfind(b")")
    if rparen == -1:
        return None
    try:
        return int(data[rparen + 2:].split()[1])
    except (IndexError, ValueError):
        return None


def process_tree(root: int) -> list[int]:
    """``root`` followed by every live descendant, found by scanning ``/proc``.

    ``root`` is always first, even if it has already exited; descendants are
    only those still running when the scan happens.
    """
    try:
        entries = os.listdir("/proc")
    except OSError:
        return [root]
    children: dict[int, list[int]] = {}
    for entry in entries:
        if not entry.isdigit():
            continue
        pid = int(entry)
        ppid = _parent_pid(pid)
        if ppid is not None:
            children.setdefault(ppid, []).append(pid)
    tree, frontier = [root], [root]
    while frontier:
        nxt = []
        for pid in frontier:
            nxt.extend(children.get(pid, ()))
        tree.extend(nxt)
        frontier = nxt
    return tree


class PIDListener:
    """Base class: poll ``pid`` every ``interval_s`` seconds until :meth:`stop`.

    Subclasses implement :meth:`sample` (one poll; read :meth:`pids` for the
    processes to look at) and :meth:`summary` (the result, a JSON-serializable
    dict), and may override :meth:`on_start` / :meth:`on_stop` for setup and
    teardown -- resetting accumulators in :meth:`on_start` lets one instance be
    started more than once.

    :meth:`start` calls :meth:`on_start`, takes one sample immediately, then
    polls on a daemon thread. :meth:`stop` ends the polling, then calls
    :meth:`on_stop`. A :meth:`sample` that raises is logged and polling goes
    on; a listener never fails the work it watches.

    Each instance gets a random 4-digit :attr:`listener_id`; :attr:`key`
    (``"<ClassName>_<id>"``) is where ``@ChiaFunction`` files its summary.
    """

    def __init__(self, pid: int | None = None, interval_s: float = 5.0,
                 include_children: bool = True):
        self._pid: int | None = None
        self._interval_s = 5.0
        if pid is not None:
            self.pid = pid
        self.interval_s = interval_s
        self.include_children = include_children
        self.listener_id = random.randint(1000, 9999)
        self._init_runtime()

    # -- runtime state (threads and locks are not picklable) ----------------

    def _init_runtime(self) -> None:
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._running = False
        self._t0 = 0.0

    def __getstate__(self) -> dict:
        state = self.__dict__.copy()
        for name in ("_lock", "_stop_event", "_thread", "_running", "_t0"):
            state.pop(name, None)
        return state

    def __setstate__(self, state: dict) -> None:
        self.__dict__.update(state)
        self._init_runtime()

    # -- target and interval ------------------------------------------------

    @property
    def pid(self) -> int | None:
        """The process to watch (the root of the tree when
        ``include_children``)."""
        return self._pid

    @pid.setter
    def pid(self, value: int) -> None:
        self._check_not_running("pid")
        if not isinstance(value, int) or value <= 0:
            raise ValueError(f"pid must be a positive int, got {value!r}")
        self._pid = value

    @property
    def interval_s(self) -> float:
        """Seconds between samples."""
        return self._interval_s

    @interval_s.setter
    def interval_s(self, value: float) -> None:
        self._check_not_running("interval_s")
        if not isinstance(value, (int, float)) or value <= 0:
            raise ValueError(f"interval_s must be > 0, got {value!r}")
        self._interval_s = float(value)

    @property
    def key(self) -> str:
        """``"<ClassName>_<listener_id>"``: the profiler key for this
        listener's summary."""
        return f"{type(self).__name__}_{self.listener_id}"

    @property
    def running(self) -> bool:
        return self._running

    def elapsed_s(self) -> float:
        """Seconds since :meth:`start` (0 before it)."""
        return time.monotonic() - self._t0 if self._t0 else 0.0

    def _check_not_running(self, name: str) -> None:
        if getattr(self, "_running", False):
            raise RuntimeError(f"cannot set {name} while {self.key} is running")

    def pids(self) -> list[int]:
        """:attr:`pid` plus, when ``include_children``, its live descendants."""
        if self._pid is None:
            return []
        return process_tree(self._pid) if self.include_children else [self._pid]

    # -- lifecycle ----------------------------------------------------------

    def start(self) -> "PIDListener":
        """Begin polling. Raises if :attr:`pid` is unset or already running."""
        if self._running:
            raise RuntimeError(f"{self.key} is already running")
        if self._pid is None:
            raise ValueError(f"{self.key}: set pid before start()")
        self._stop_event = threading.Event()
        self._t0 = time.monotonic()
        self.on_start()
        self._safe_sample()
        self._running = True
        self._thread = threading.Thread(
            target=self._loop, name=f"{self.key}-pid{self._pid}", daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        """Stop polling and call :meth:`on_stop`. Idempotent, and a no-op if
        :meth:`start` never ran."""
        if not self._running:
            return
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=max(5.0, 2 * self._interval_s))
        self._thread = None
        self._running = False
        self.on_stop()

    def __enter__(self) -> "PIDListener":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()

    def _loop(self) -> None:
        while not self._stop_event.wait(self._interval_s):
            self._safe_sample()

    def _safe_sample(self) -> None:
        try:
            self.sample()
        except Exception:  # noqa: BLE001 -- a listener must not fail its task
            logger.warning("%s: sample() raised; continuing", self.key, exc_info=True)

    # -- subclass interface ---------------------------------------------------

    def on_start(self) -> None:
        """Called by :meth:`start` before the first sample."""

    def on_stop(self) -> None:
        """Called by :meth:`stop` after the last sample."""

    def sample(self) -> None:
        """Take one sample. Runs on the polling thread; guard shared state
        with ``self._lock``."""
        raise NotImplementedError

    def summary(self) -> dict:
        """The result so far, as a JSON-serializable dict."""
        raise NotImplementedError

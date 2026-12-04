"""Sample a process tree's memory and the memory pressure around it.

High-water marks (``ru_maxrss``, ``VmHWM``) overstate what a workload really
needs: they count clean file-backed pages the kernel can drop at will, such as
an ELF being read while it is copied into simulated DRAM. What can push a host
into OOM is the memory the kernel cannot reclaim without swap -- anonymous plus
shared-memory pages -- so that is what :class:`MemorySampler` tracks as
``unreclaimable``, summed over the watched process and its descendants. It
also reports PSI memory-stall time over the run, from the enclosing cgroup's
``memory.pressure`` (falling back to the host's ``/proc/pressure/memory``):
time any task in that cgroup spent stalled waiting for memory, which is the
direct measure of pressure. In a container that owns its host, that is
effectively host-wide pressure, not this process's alone.

Linux only; every read is best-effort, so on a system without these files the
corresponding fields come back as None.
"""

from __future__ import annotations

import re
from pathlib import Path

from chia.base.pid_listener import PIDListener

_KIB = 1024
_STATUS_FIELDS = ("RssAnon", "RssShmem", "RssFile", "VmHWM")
_PSI_TOTAL = re.compile(r"^(some|full)\b.*\btotal=(\d+)", re.MULTILINE)

_CGROUP_PRESSURE = Path("/sys/fs/cgroup/memory.pressure")
_HOST_PRESSURE = Path("/proc/pressure/memory")
_CGROUP_CURRENT = Path("/sys/fs/cgroup/memory.current")
_CGROUP_MAX = Path("/sys/fs/cgroup/memory.max")
_MEMINFO = Path("/proc/meminfo")


def _read(path: Path) -> str | None:
    try:
        return path.read_text()
    except OSError:
        return None


def read_status(pid: int) -> dict[str, int] | None:
    """The memory fields of ``/proc/<pid>/status``, in bytes, or None once the
    process is gone."""
    text = _read(Path(f"/proc/{pid}/status"))
    if text is None:
        return None
    out: dict[str, int] = {}
    for line in text.splitlines():
        key, _, value = line.partition(":")
        if key in _STATUS_FIELDS:
            out[key] = int(value.split()[0]) * _KIB
    return out


def read_psi_totals() -> dict[str, int] | None:
    """Cumulative memory-stall microseconds, ``{"some": .., "full": ..}``."""
    text = _read(_CGROUP_PRESSURE) or _read(_HOST_PRESSURE)
    if text is None:
        return None
    return {kind: int(total) for kind, total in _PSI_TOTAL.findall(text)}


def read_available_bytes() -> int | None:
    """Memory still available: the cgroup's headroom under a numeric
    ``memory.max``, else the host's ``MemAvailable``, whichever is smaller."""
    candidates = []
    current, limit = _read(_CGROUP_CURRENT), _read(_CGROUP_MAX)
    if current and limit and limit.strip().isdigit():
        candidates.append(int(limit) - int(current))
    meminfo = _read(_MEMINFO)
    if meminfo:
        m = re.search(r"^MemAvailable:\s+(\d+) kB", meminfo, re.MULTILINE)
        if m:
            candidates.append(int(m.group(1)) * _KIB)
    return min(candidates) if candidates else None


def ray_reserved_memory_bytes() -> int | None:
    """The Ray ``memory`` resource the current task reserved, or None outside
    a Ray task (or when it reserved none)."""
    try:
        import ray
        if not ray.is_initialized():  # get_runtime_context() would start one
            return None
        memory = ray.get_runtime_context().get_assigned_resources().get("memory")
        return int(memory) if memory is not None else None
    except Exception:  # noqa: BLE001 -- best-effort
        return None


class MemorySampler(PIDListener):
    """Track the memory of :attr:`pid` and its descendants.

    :meth:`summary` returns (bytes and seconds; None where nothing could be
    read):

    * ``peak_unreclaimable_bytes`` / ``unreclaimable_at_exit_bytes`` -- max and
      last sample of ``RssAnon + RssShmem`` summed over the tree;
      ``time_to_peak_s`` is when the max was first seen, from :meth:`start`.
    * ``peak_rss_bytes`` -- the largest single process's ``VmHWM`` (high-water
      marks of different processes do not add up), and ``peak_file_bytes`` --
      max ``RssFile`` summed over the tree: the reclaimable side, kept separate.
    * ``mem_stall_some_s`` / ``mem_stall_full_s`` -- PSI stall time accumulated
      over the run.
    * ``min_mem_available_bytes`` -- the least memory left at any sample.
    * ``peak_tree_procs`` -- the most processes seen in one sample.
    * ``ray_memory_reserved_bytes`` -- the Ray ``memory`` the task reserved.

    The last sample can be up to one interval older than the exit; peak memory
    is reached long before the end of a run, so this loses nothing that matters.
    """

    def on_start(self) -> None:
        with self._lock:
            self._samples = 0
            self._peak_unrecl: int | None = None
            self._last_unrecl: int | None = None
            self._time_to_peak: float | None = None
            self._peak_rss: int | None = None
            self._peak_file: int | None = None
            self._min_available: int | None = None
            self._peak_procs = 0
            self._psi_end: dict[str, int] | None = None
        self._psi_start = read_psi_totals()
        self._ray_reserved = ray_reserved_memory_bytes()

    def on_stop(self) -> None:
        self._psi_end = read_psi_totals()

    def sample(self) -> None:
        statuses = [s for s in (read_status(p) for p in self.pids()) if s]
        available = read_available_bytes()
        with self._lock:
            if available is not None:
                self._min_available = (available if self._min_available is None
                                       else min(self._min_available, available))
            if not statuses:
                return
            self._samples += 1
            self._peak_procs = max(self._peak_procs, len(statuses))
            unrecl = sum(s.get("RssAnon", 0) + s.get("RssShmem", 0) for s in statuses)
            self._last_unrecl = unrecl
            if self._peak_unrecl is None or unrecl > self._peak_unrecl:
                self._peak_unrecl = unrecl
                self._time_to_peak = round(self.elapsed_s(), 1)
            hwm = [s["VmHWM"] for s in statuses if "VmHWM" in s]
            if hwm:
                self._peak_rss = max(self._peak_rss or 0, max(hwm))
            if any("RssFile" in s for s in statuses):
                file_bytes = sum(s.get("RssFile", 0) for s in statuses)
                self._peak_file = max(self._peak_file or 0, file_bytes)

    def summary(self) -> dict:
        if not hasattr(self, "_samples"):  # never started
            return {}

        def stall_s(kind: str) -> float | None:
            start, end = self._psi_start, self._psi_end
            if not start or not end or kind not in start or kind not in end:
                return None
            return round((end[kind] - start[kind]) / 1e6, 3)

        with self._lock:
            return {
                "memory_samples": self._samples,
                "memory_sample_interval_s": self.interval_s,
                "peak_unreclaimable_bytes": self._peak_unrecl,
                "unreclaimable_at_exit_bytes": self._last_unrecl,
                "time_to_peak_s": self._time_to_peak,
                "peak_rss_bytes": self._peak_rss,
                "peak_file_bytes": self._peak_file,
                "peak_tree_procs": self._peak_procs,
                "mem_stall_some_s": stall_s("some"),
                "mem_stall_full_s": stall_s("full"),
                "min_mem_available_bytes": self._min_available,
                "ray_memory_reserved_bytes": self._ray_reserved,
            }

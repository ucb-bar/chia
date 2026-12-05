"""Tests for PIDListener, MemorySampler and ChiaFunction's ``pid_listeners``.

The unit tests need no Ray. The Ray tests start a local instance with a
profile collector, so each remote call's ``complete`` event can be checked for
the listener summaries filed under ``"<ClassName>_<id>"``.

Run:
  python -m pytest chia/base/test/test_pid_listener.py -v
"""

from __future__ import annotations

import os
import pickle
import subprocess
import sys
import threading
import time
import unittest
from unittest import mock

import ray

from chia.base.ChiaFunction import ChiaFunction, _split_chia_options, get
from chia.base.memory_sampler import MemorySampler
from chia.base.pid_listener import PIDListener, process_tree
from chia.trace import profiler as _profiler_mod
from chia.trace.profiler import _COLLECTOR_ACTOR_NAME, ProfileCollectorActor

_MIB = 1 << 20

# A child that holds ~200 MiB of anonymous memory for a moment.
_ALLOC_CHILD = [
    sys.executable, "-c",
    "import time; b = bytearray(200 * (1 << 20)); time.sleep(1.5)",
]


class CountingListener(PIDListener):
    """Counts samples; optionally raises on the first one after start."""

    def __init__(self, *args, fail_once: bool = False, **kwargs):
        super().__init__(*args, **kwargs)
        self.fail_once = fail_once

    def on_start(self):
        self.samples = 0
        self.stopped = False
        self._failed = False

    def on_stop(self):
        self.stopped = True

    def sample(self):
        if self.fail_once and not self._failed:
            self._failed = True
            raise RuntimeError("boom")
        with self._lock:
            self.samples += 1

    def summary(self):
        return {"samples": self.samples, "pid": self.pid}


# ---------------------------------------------------------------------------
# PIDListener
# ---------------------------------------------------------------------------

class TestPIDListener(unittest.TestCase):

    def test_start_samples_and_stops(self):
        listener = CountingListener(pid=os.getpid(), interval_s=0.05)
        listener.start()
        self.assertTrue(listener.running)
        time.sleep(0.3)
        listener.stop()
        self.assertFalse(listener.running)
        self.assertTrue(listener.stopped)
        self.assertGreaterEqual(listener.summary()["samples"], 3)

    def test_stop_is_idempotent_and_safe_before_start(self):
        listener = CountingListener(pid=os.getpid())
        listener.stop()  # never started
        listener.start()
        listener.stop()
        listener.stop()

    def test_restart_resets(self):
        listener = CountingListener(pid=os.getpid(), interval_s=10)
        with listener:
            pass
        with listener:
            pass
        self.assertEqual(listener.summary()["samples"], 1)  # the immediate one

    def test_setters_validate_and_lock_while_running(self):
        listener = CountingListener()
        with self.assertRaises(ValueError):
            listener.interval_s = 0
        with self.assertRaises(ValueError):
            listener.pid = -1
        listener.pid = os.getpid()
        listener.interval_s = 0.5
        self.assertEqual((listener.pid, listener.interval_s), (os.getpid(), 0.5))
        with listener:
            with self.assertRaises(RuntimeError):
                listener.pid = 1
            with self.assertRaises(RuntimeError):
                listener.interval_s = 1.0

    def test_start_without_pid_raises(self):
        with self.assertRaises(ValueError):
            CountingListener().start()

    def test_start_twice_raises(self):
        with CountingListener(pid=os.getpid(), interval_s=10) as listener:
            with self.assertRaises(RuntimeError):
                listener.start()

    def test_sample_error_does_not_stop_polling(self):
        listener = CountingListener(pid=os.getpid(), interval_s=0.05, fail_once=True)
        with listener:
            time.sleep(0.3)
        self.assertGreaterEqual(listener.summary()["samples"], 2)

    def test_key_is_class_name_and_four_digit_id(self):
        listener = CountingListener()
        self.assertTrue(1000 <= listener.listener_id <= 9999)
        self.assertEqual(listener.key, f"CountingListener_{listener.listener_id}")

    def test_pickles_without_runtime_state(self):
        listener = CountingListener(pid=os.getpid(), interval_s=0.05)
        copy = pickle.loads(pickle.dumps(listener))
        self.assertEqual((copy.pid, copy.interval_s, copy.listener_id),
                         (listener.pid, listener.interval_s, listener.listener_id))
        self.assertFalse(copy.running)
        with copy:
            pass

    def test_pids_include_children(self):
        child = subprocess.Popen(["sleep", "5"])
        try:
            self.assertIn(child.pid, process_tree(os.getpid()))
            self.assertIn(child.pid, CountingListener(pid=os.getpid()).pids())
            self.assertEqual(
                CountingListener(pid=os.getpid(), include_children=False).pids(),
                [os.getpid()])
        finally:
            child.kill()
            child.wait()


# ---------------------------------------------------------------------------
# MemorySampler
# ---------------------------------------------------------------------------

class TestMemorySampler(unittest.TestCase):

    def test_summary_math_with_fake_proc(self):
        statuses = iter([
            {1: {"RssAnon": 100, "RssShmem": 10, "RssFile": 5, "VmHWM": 200},
             2: {"RssAnon": 50, "RssShmem": 0, "RssFile": 7, "VmHWM": 300}},
            {1: {"RssAnon": 20, "RssShmem": 0, "RssFile": 1, "VmHWM": 250}},
        ])
        current = {}
        sampler = MemorySampler(pid=1, interval_s=10)
        with mock.patch("chia.base.memory_sampler.read_status",
                        side_effect=lambda pid: current.get(pid)), \
             mock.patch.object(MemorySampler, "pids", lambda self: [1, 2]), \
             mock.patch("chia.base.memory_sampler.read_available_bytes",
                        side_effect=[1000, 400]), \
             mock.patch("chia.base.memory_sampler.read_psi_totals",
                        side_effect=[{"some": 1_000_000, "full": 0},
                                     {"some": 3_500_000, "full": 500_000}]):
            current.update(next(statuses))
            sampler.start()   # first sample
            current.clear()
            current.update(next(statuses))
            sampler.sample()  # second sample
            sampler.stop()
        s = sampler.summary()
        self.assertEqual(s["memory_samples"], 2)
        self.assertEqual(s["peak_unreclaimable_bytes"], 160)   # 110 + 50
        self.assertEqual(s["unreclaimable_at_exit_bytes"], 20)
        self.assertEqual(s["peak_rss_bytes"], 300)             # largest single VmHWM
        self.assertEqual(s["peak_file_bytes"], 12)             # 5 + 7
        self.assertEqual(s["peak_tree_procs"], 2)
        self.assertEqual(s["min_mem_available_bytes"], 400)
        self.assertEqual(s["mem_stall_some_s"], 2.5)
        self.assertEqual(s["mem_stall_full_s"], 0.5)

    def test_summary_empty_before_start(self):
        self.assertEqual(MemorySampler(pid=os.getpid()).summary(), {})

    def test_sees_child_allocation(self):
        with MemorySampler(pid=os.getpid(), interval_s=0.1) as sampler:
            subprocess.run(_ALLOC_CHILD, check=True)
        s = sampler.summary()
        self.assertGreaterEqual(s["peak_unreclaimable_bytes"], 200 * _MIB)
        self.assertGreaterEqual(s["peak_tree_procs"], 2)


# ---------------------------------------------------------------------------
# ChiaFunction option handling (no Ray)
# ---------------------------------------------------------------------------

class TestSplitChiaOptions(unittest.TestCase):

    def test_strips_chia_options_from_ray_options(self):
        sampler = MemorySampler()
        ray_opts, chia_opts = _split_chia_options(
            {"num_cpus": 1, "pid_listeners": sampler, "pid_listener_interval_s": 2})
        self.assertEqual(ray_opts, {"num_cpus": 1})
        self.assertEqual(chia_opts["pid_listeners"], [sampler])  # one -> list
        self.assertEqual(chia_opts["pid_listener_interval_s"], 2)

    def test_decorator_keeps_ray_options_clean(self):
        @ChiaFunction(num_cpus=1, pid_listeners=[MemorySampler()])
        def f():
            return 1
        self.assertEqual(f._chia_options, {"num_cpus": 1})

    def test_rejects_bad_values(self):
        with self.assertRaises(TypeError):
            _split_chia_options({"pid_listeners": [object()]})
        sampler = MemorySampler()
        with self.assertRaises(ValueError):
            _split_chia_options({"pid_listeners": [sampler, sampler]})
        with self.assertRaises(ValueError):
            _split_chia_options({"pid_listener_interval_s": 0})


@ChiaFunction(pid_listeners=[CountingListener(interval_s=0.05)])
def local_sleep(x: int) -> int:
    time.sleep(0.2)
    return x * 2


@ChiaFunction(pid_listeners=[CountingListener(interval_s=0.05)])
def local_fail() -> None:
    raise ValueError("local failure")


class TestDirectCallListeners(unittest.TestCase):
    """Direct (in-process) calls, profiling off: listeners run on copies and
    their summaries are logged."""

    def test_runs_listener_on_a_copy(self):
        template = local_sleep._chia_pid_listeners[0]
        with self.assertLogs("chia.base.ChiaFunction", level="INFO") as logs:
            self.assertEqual(local_sleep(3), 6)
        self.assertTrue(any(template.key in line and str(os.getpid()) in line
                            for line in logs.output))
        self.assertFalse(template.running)
        self.assertIsNone(template.pid)  # the template itself was never used

    def test_concurrent_direct_calls(self):
        results, errors = [], []

        def call(i):
            try:
                results.append(local_sleep(i))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=call, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(sorted(results), [0, 2, 4, 6])

    def test_failure_propagates(self):
        with self.assertRaises(ValueError):
            local_fail()


# ---------------------------------------------------------------------------
# ChiaFunction on a local Ray instance
# ---------------------------------------------------------------------------

@ChiaFunction(num_cpus=1, pid_listeners=[MemorySampler()], pid_listener_interval_s=0.1)
def allocate_in_child() -> int:
    subprocess.run(_ALLOC_CHILD, check=True)
    return os.getpid()


@ChiaFunction(num_cpus=1)
def plain(x: int) -> int:
    time.sleep(0.3)
    return x + 1


@ChiaFunction(num_cpus=1, pid_listeners=[CountingListener(interval_s=0.05)])
def fails() -> None:
    time.sleep(0.2)
    raise ValueError("expected failure")


class TestChiaFunctionPidListeners(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        if ray.is_initialized():
            ray.shutdown()
        repo_root = os.path.dirname(os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__)))))
        ray.init(address="local", ignore_reinit_error=True, num_cpus=2,
                 namespace="chia", runtime_env={"working_dir": repo_root})
        cls._collector = ray.remote(ProfileCollectorActor).options(
            name=_COLLECTOR_ACTOR_NAME, num_cpus=0).remote()
        ray.get(cls._collector.get_events.remote())

    @classmethod
    def tearDownClass(cls):
        _profiler_mod._collector_override = None
        try:
            ray.kill(cls._collector)
        except Exception:
            pass
        ray.shutdown()

    def setUp(self):
        ray.get(self._collector.clear.remote())
        _profiler_mod._collector_override = self._collector
        _profiler_mod.get_profiler.reset()
        for fn in (allocate_in_child, plain, fails):
            fn._chia_remote_func = None
            fn._chia_remote_profiled = False

    def tearDown(self):
        _profiler_mod.get_profiler.reset()
        _profiler_mod._collector_override = None

    def _completes(self, func_name: str) -> list[dict]:
        time.sleep(1.0)  # profiler events are fire-and-forget
        events = ray.get(self._collector.get_events.remote())
        return [e for e in events
                if e["type"] == "complete" and e.get("func") == func_name]

    def test_summary_filed_under_listener_key(self):
        template = allocate_in_child._chia_pid_listeners[0]
        worker_pid = get(allocate_in_child.chia_remote())
        self.assertNotEqual(worker_pid, os.getpid())
        (event,) = self._completes("allocate_in_child")
        summary = event["extra"][template.key]
        self.assertGreaterEqual(summary["peak_unreclaimable_bytes"], 200 * _MIB)
        self.assertEqual(summary["memory_sample_interval_s"], 0.1)
        self.assertEqual(template.summary(), {})  # the driver's copy never ran

    def test_direct_call_files_summary_in_local_end(self):
        template = local_sleep._chia_pid_listeners[0]
        self.assertEqual(local_sleep(2), 4)
        time.sleep(1.0)
        events = ray.get(self._collector.get_events.remote())
        (event,) = [e for e in events
                    if e["type"] == "local_end" and e.get("func") == "local_sleep"]
        summary = event["extra"][template.key]
        self.assertEqual(summary["pid"], os.getpid())
        self.assertGreaterEqual(summary["samples"], 2)

    def test_options_override_and_multiple_listeners(self):
        a, b = CountingListener(interval_s=0.05), CountingListener(interval_s=0.05)
        b.listener_id = a.listener_id  # force a clash; the worker re-draws one
        self.assertEqual(get(plain.options(pid_listeners=[a, b]).chia_remote(1)), 2)
        (event,) = self._completes("plain")
        keys = [k for k in event.get("extra", {}) if k.startswith("CountingListener_")]
        self.assertEqual(len(keys), 2)
        for key in keys:
            self.assertGreaterEqual(event["extra"][key]["samples"], 2)
            self.assertNotEqual(event["extra"][key]["pid"], os.getpid())

    def test_no_listeners_no_extra(self):
        self.assertEqual(get(plain.chia_remote(1)), 2)
        (event,) = self._completes("plain")
        self.assertFalse(any("_" in k and k.split("_")[-1].isdigit()
                             for k in event.get("extra", {})))

    def test_failing_function_raises_its_own_error(self):
        with self.assertRaises(Exception) as ctx:
            get(fails.chia_remote())
        self.assertIn("expected failure", str(ctx.exception))
        # The next task on that worker gets no stale listener summary.
        get(plain.chia_remote(1))
        (event,) = self._completes("plain")
        self.assertFalse(any(k.startswith("CountingListener_")
                             for k in event.get("extra", {})))

    def test_works_with_profiling_off(self):
        _profiler_mod._collector_override = None
        _profiler_mod.get_profiler.reset()
        with mock.patch.object(_profiler_mod.ChiaProfiler, "enabled",
                               new_callable=mock.PropertyMock, return_value=False):
            allocate_in_child._chia_remote_func = None
            allocate_in_child._chia_remote_profiled = False
            self.assertIsInstance(get(allocate_in_child.chia_remote()), int)


if __name__ == "__main__":
    unittest.main()

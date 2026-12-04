"""Live end-to-end gsim test: build a real simulator, then run a workload.

Both stages are dispatched onto a Ray cluster with ``.chia_remote()`` and
collected with ``get()`` -- exactly how the DSE loop schedules them:

  * ``GsimBuildNode.build`` carries ``resources={"chipyard": 1}``  -> a build
    worker elaborates MegaBoomMGBigCacheConfig and links the emulator (via
    gsim's ``mk/chipyard.mk``), then returns the binary as bytes.
  * ``GsimRunNode.run`` carries ``resources={"verilator_run": 1}``  -> a run
    worker materialises that binary and executes the RISC-V ELF.

The cluster workers use ``ghcr.io/ucb-bar/chia-gsim:latest`` (see
``cluster_gsim.yaml``), so ``CHIPYARD`` / ``GSIM`` are container paths. The
workload is the one driver-local input: it is read here and shipped as bytes.

Every setting is a constant below. Set ``WORKLOAD`` to a RISC-V ELF on the
driver to enable the test; while it is None, or no cluster is reachable, the
test skips, so it never runs during ordinary unit-test collection:

    ray up chia/chipyard/test/cluster/cluster_gsim.yaml
    pytest chia/chipyard/test/test_gsim_live.py -s

The MegaBoomMGBigCacheConfig build is large; keep ``BUILD_TIMEOUT_SECONDS``
generous. Pass ``-s`` to watch build/run progress.
"""

from __future__ import annotations

import os
import shlex
from pathlib import Path

import pytest

from chia.chipyard.gsim_build_node import GsimBuildNode
from chia.chipyard.gsim_run_node import GsimRunNode

# ── Settings ──────────────────────────────────────────────────────────────────

# Driver-local RISC-V (.riscv) ELF to run; read here and shipped to the run
# node. None skips the test.
WORKLOAD: str | None = None

# Ray head to connect to. "auto" honours $RAY_ADDRESS, else finds a local head.
RAY_ADDRESS = "auto"
# Seconds to wait for ray.init before skipping.
RAY_CONNECT_TIMEOUT_SECONDS = 60.0
NAMESPACE = "gsim_live_test"
# chia repo root (holding chia/) whose package is shipped to the workers via
# py_modules. None ships the imported chia package.
CHIA_SRC_ROOT: str | None = None

# Paths inside the worker container (the image's layout).
CHIPYARD = "/home/ray/chipyard"   # Chipyard checkout to elaborate from
GSIM = "/opt/gsim"                # gsim checkout with mk/chipyard.mk (GSIM_PATH)
WORK_DIR = "/tmp/gsim-live"       # worker-local scratch dir for the run node

# What to build.
CONFIG = "MegaBoomMGBigCacheConfig"
CONFIG_PACKAGE = "chipyard"
DUT = "large-boom"                # gsim dutName selecting codegen tuning
# Parallel make jobs for the emulator compile on the worker.
JOBS = 32
# Extra gsim codegen flags (GSIM_FLAGS_EXTRA): split the emitted C++ so a large
# design compiles in parallel instead of as one giant translation unit.
EXTRA_GSIM_FLAGS = "--supernode-max-size=65 --cpp-max-size-KB=4096"
CLEAN = True                      # wipe the build tree first (False: fast re-run)
ELABORATE = True                  # force Chipyard re-elaboration (False: reuse FIRRTL)
BUILD_TIMEOUT_SECONDS = 60_000

# How to run it.
RUN_CYCLES = 100_000_000
RESET_CYCLES = 388
RUN_TIMEOUT_SECONDS = 3_600
# Build and run with SimDRAM/DRAMSim2. A WithBlackBoxSimMem design gets its
# program loaded this way (the run node adds +loadmem on this path).
DRAMSIM = True
# Driver-local DRAMSim2 .ini files, shipped to the run node.
DRAMSIM_INI_DIR = Path(__file__).resolve().parent / "dramsim_ini"


def _gsim_runtime_env(src_root: str | None) -> dict:
    """runtime_env shipping THIS checkout's ``chia`` package to Ray workers via
    ``py_modules``.

    Workers must run the chia code from this checkout rather than whatever the
    worker image happens to install -- otherwise the dispatched
    ``GsimBuildNode``/``GsimRunNode`` (and the ``RunResult`` schema they build)
    can drift from the driver. ``py_modules`` uploads the package directory and
    prepends it on the worker, so imports resolve to the shipped copy. Same
    pattern as ``chia/models/tests/conftest.py``.

    The package is the one ``chia`` was imported from, unless ``src_root`` (a
    chia repo root, holding ``chia/``) overrides it.
    """
    import warnings

    import chia as _chia

    if src_root:
        pkg = os.path.join(os.path.abspath(os.path.expanduser(src_root)), "chia")
    else:
        pkg = os.path.abspath(list(_chia.__path__)[0])
    if not os.path.isdir(pkg):
        warnings.warn(f"{pkg} not found; Ray workers will not be able to import it")
        return {}
    return {"py_modules": [pkg]}


@pytest.fixture(scope="session")
def ray_cx():
    """Connect to the Ray cluster once per session (or reuse an existing
    connection). Skips the live test if there is no workload to run or no
    cluster is reachable. The connect is bounded by RAY_CONNECT_TIMEOUT_SECONDS
    so a stale/unreachable head skips rather than hanging."""
    # Nothing to schedule without a workload -- skip before touching Ray, so
    # ordinary `pytest` runs never try to connect to a cluster.
    if not WORKLOAD:
        pytest.skip("live test needs WORKLOAD set in test_gsim_live.py")

    ray = pytest.importorskip("ray")
    address = RAY_ADDRESS
    if ray.is_initialized():
        yield ray
        return

    runtime_env = _gsim_runtime_env(CHIA_SRC_ROOT) or None

    # ray.init has no timeout argument and can block on a stale head, so run it
    # in a worker thread and skip if it does not return in time.
    import threading

    outcome: dict = {}

    def _connect():
        try:
            ray.init(
                address=address,
                namespace=NAMESPACE,
                runtime_env=runtime_env,
                log_to_driver=True,
            )
            outcome["ok"] = True
        except Exception as exc:  # noqa: BLE001 -- reported as a skip below
            outcome["err"] = exc

    connect_timeout = RAY_CONNECT_TIMEOUT_SECONDS
    thread = threading.Thread(target=_connect, daemon=True)
    thread.start()
    thread.join(connect_timeout)
    if thread.is_alive():
        pytest.skip(
            f"ray.init(address={address!r}) did not connect within "
            f"{connect_timeout}s (cluster down? try `ray up cluster_gsim.yaml`)"
        )
    if "err" in outcome:
        pytest.skip(f"cannot connect to Ray at {address!r}: {outcome['err']}")

    yield ray
    ray.shutdown()


@pytest.fixture
def workload() -> Path:
    if not WORKLOAD:
        pytest.skip("live test needs WORKLOAD set in test_gsim_live.py")
    path = Path(WORKLOAD).expanduser().resolve()
    if not path.is_file():
        pytest.skip(f"workload not found: {path}")
    return path


def test_build_megaboom_mg_and_run_workload(ray_cx, workload):
    from chia.base.ChiaFunction import get

    chipyard, gsim, work_dir = CHIPYARD, GSIM, WORK_DIR
    config, config_package, dut = CONFIG, CONFIG_PACKAGE, DUT
    run_cycles, reset_cycles = RUN_CYCLES, RESET_CYCLES
    build_timeout, run_timeout = BUILD_TIMEOUT_SECONDS, RUN_TIMEOUT_SECONDS
    jobs = JOBS
    extra_gsim_flags = tuple(shlex.split(EXTRA_GSIM_FLAGS))
    dramsim, dramsim_ini_dir = DRAMSIM, DRAMSIM_INI_DIR

    # This config (MegaBoomMGBigCacheConfig) uses WithBlackBoxSimMem, so memory
    # lives in the SimDRAM backing store and the program must be preloaded with
    # +loadmem -- which the run node emits on its dramsim path. Ship the .ini
    # files from the driver so the run worker can find them.
    dramsim_ini_files = None
    if dramsim:
        if not dramsim_ini_dir.is_dir():
            pytest.skip(f"no DRAMSim2 ini dir at {dramsim_ini_dir}")
        dramsim_ini_files = {p.name: p.read_bytes() for p in dramsim_ini_dir.glob("*.ini")}
        if not dramsim_ini_files:
            pytest.skip(f"no .ini files under {dramsim_ini_dir}")

    # ── Build (dispatched onto a "chipyard" worker) ────────────────────────────
    print(f"\n[live] dispatching build of {config} (dut={dut}) to a chipyard worker")
    build_node = GsimBuildNode(
        chipyard,
        config,
        dut_name=dut,
        config_package=config_package,
        gsim_path=gsim,
        make_jobs=jobs,
        timeout_seconds=build_timeout,
        extra_gsim_flags=extra_gsim_flags,
        enable_dramsim=dramsim,
        clean=CLEAN,
        elaborate=ELABORATE,
    )
    # chia_remote dispatches the *unbound* method, so the node instance is
    # passed explicitly as the first arg (self) -- same as firemarshal_node.
    artifact = get(build_node.build.chia_remote(build_node))

    assert artifact is not None, "build dispatch returned None (worker died?)"
    assert artifact.success, (
        "gsim build failed\n"
        f"--- returncode {artifact.returncode} ---\n"
        f"{artifact.stdout}\n{artifact.stderr}"
    )
    assert artifact.simulator_binary_content, "build produced an empty binary"
    print(
        f"[live] built {artifact.simulator_binary_name} "
        f"({len(artifact.simulator_binary_content)} bytes) "
        f"in {artifact.build_seconds:.0f}s"
    )

    # ── Run (dispatched onto a "verilator_run" worker) ─────────────────────────
    workload_bytes = workload.read_bytes()
    print(
        f"[live] dispatching run of {workload.name} "
        f"({len(workload_bytes)} bytes) to a verilator_run worker"
    )
    run_node = GsimRunNode()
    result = get(
        run_node.run.chia_remote(
            run_node,  # explicit self, as above
            artifact,
            workload_bytes,
            workload.name,
            work_dir,
            timeout_cycles=run_cycles,
            timeout_seconds=run_timeout,
            cleanup_task_dir=False,
            simulator_args=("--reset-cycles", str(reset_cycles)),
            use_dramsim=dramsim,
            dramsim_ini_files=dramsim_ini_files,
        )
    )

    assert result is not None, "run dispatch returned None (worker died?)"
    print(
        f"[live] run finished rc={result.returncode} success={result.success}\n"
        f"--- stdout ---\n{result.log}\n--- stderr ---\n{result.out}"
    )
    assert result.returncode == 0, (
        f"workload {workload.name} exited non-zero (rc={result.returncode}); "
        "see captured output above"
    )

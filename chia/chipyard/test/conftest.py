"""Pytest options for the gsim node tests (test_gsim_*.py).

The live end-to-end test (``test_gsim_live.py``) dispatches the gsim build and
run nodes onto a Ray cluster via ``.chia_remote()`` -- the cluster's workers use
the ``ghcr.io/ucb-chia/chia-gsim-build:latest`` image (see
``cluster_gsim.yaml``).  Paths like ``--chipyard`` / ``--gsim`` therefore refer
to locations *inside the worker container*, not the driver host.  Only the
workload is a driver-local file: it is read and shipped to the run node as
bytes.

    ray up chia/chipyard/test/cluster/cluster_gsim.yaml       # bring up cluster
    RAY_ADDRESS=auto pytest chia/chipyard/test/test_gsim_live.py -s \
        --workload /path/to/hello.riscv

Only ``--workload`` is required; the rest default to the image's layout.
"""

from __future__ import annotations

import os
from pathlib import Path

# Default for the DRAMSim2 .ini files: the fixtures next to this file, so it
# travels with the checkout instead of pointing at an absolute site path.
_DEFAULT_DRAMSIM_INI = Path(__file__).resolve().parent / "dramsim_ini"


def pytest_addoption(parser):
    group = parser.getgroup("gsim", "gsim live-simulation test options")
    group.addoption(
        "--workload",
        action="store",
        default=None,
        help="Driver-local path to a RISC-V (.riscv) ELF to run; required for "
        "the live test. Read on the driver and shipped to the run node.",
    )
    group.addoption(
        "--ray-address",
        action="store",
        default=os.environ.get("RAY_ADDRESS", "auto"),
        help="Ray head address to connect to (default: $RAY_ADDRESS or auto).",
    )
    group.addoption(
        "--ray-connect-timeout",
        action="store",
        type=float,
        default=60.0,
        help="Seconds to wait for ray.init before skipping (default: 60).",
    )
    group.addoption(
        "--chia-src-root",
        action="store",
        default=None,
        help="chia repo root whose chia/ package is shipped to Ray workers "
        "via py_modules (default: the imported chia package).",
    )
    group.addoption(
        "--chipyard",
        action="store",
        default="/home/ray/chipyard",
        help="Chipyard checkout to elaborate from, inside the worker container "
        "(default: /home/ray/chipyard).",
    )
    group.addoption(
        "--gsim",
        action="store",
        default="/opt/gsim",
        help="gsim checkout with mk/chipyard.mk, inside the worker container "
        "(default: /opt/gsim, matching the image's GSIM_PATH).",
    )
    group.addoption(
        "--gsim-work-dir",
        action="store",
        default="/tmp/gsim-live",
        help="Worker-local scratch dir for the run node (default: /tmp/gsim-live).",
    )
    group.addoption(
        "--gsim-config",
        action="store",
        default="MegaBoomMGBigCacheConfig",
        help="Chipyard config to build (default: MegaBoomMGBigCacheConfig).",
    )
    group.addoption(
        "--gsim-config-package",
        action="store",
        default="chipyard",
        help="Scala package for the config (default: chipyard).",
    )
    group.addoption(
        "--gsim-dut",
        action="store",
        default="large-boom",
        help="gsim dutName selecting codegen tuning (default: large-boom).",
    )
    group.addoption(
        "--gsim-run-cycles",
        action="store",
        type=int,
        default=100_000_000,
        help="Cycle limit for the run (default: 100000000).",
    )
    group.addoption(
        "--gsim-reset-cycles",
        action="store",
        type=int,
        default=388,
        help="Reset-hold cycles passed to the emulator (default: 388).",
    )
    group.addoption(
        "--gsim-build-timeout",
        action="store",
        type=int,
        default=60_000,
        help="Wall-clock seconds allowed for the build (default: 60000).",
    )
    group.addoption(
        "--gsim-run-timeout",
        action="store",
        type=int,
        default=3_600,
        help="Wall-clock seconds allowed for the run (default: 3600).",
    )
    group.addoption(
        "--gsim-jobs",
        action="store",
        type=int,
        default=32,
        help="Parallel make jobs (JOBS) for the emu compile on the worker "
        "(default: 32). This drives the inner build's -j so the many generated "
        "model TUs compile in parallel.",
    )
    group.addoption(
        "--gsim-clean",
        action="store",
        default="1",
        help="1 (default) wipes the build tree first; 0 reuses it (fast re-run).",
    )
    group.addoption(
        "--gsim-elaborate",
        action="store",
        default="1",
        help="1 (default) forces Chipyard re-elaboration; 0 reuses existing FIRRTL.",
    )
    group.addoption(
        "--gsim-extra-flags",
        action="store",
        default="--supernode-max-size=65 --cpp-max-size-KB=4096",
        help="Extra gsim codegen flags (GSIM_FLAGS_EXTRA) for model generation. "
        "The defaults split the emitted C++ so a large design (e.g. MegaBoom) "
        "compiles in parallel instead of as one giant translation unit.",
    )
    group.addoption(
        "--dramsim",
        action="store",
        default="1",
        help="1 (default) to build/run with the SimDRAM/DRAMSim2 path. This is "
        "how a WithBlackBoxSimMem design gets its program loaded (the run node "
        "adds +loadmem into the DRAM backing store on this path); 0 disables it.",
    )
    group.addoption(
        "--dramsim-ini-dir",
        action="store",
        default=str(_DEFAULT_DRAMSIM_INI),
        help="Driver-local dir with DRAMSim2 .ini files; shipped to the run node. "
        "Defaults to chia/chipyard/test/dramsim_ini in this checkout.",
    )


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "live: end-to-end test that builds and runs a real gsim simulator on a "
        "Ray cluster.",
    )

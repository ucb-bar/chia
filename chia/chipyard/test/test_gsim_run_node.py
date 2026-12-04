import tempfile
from pathlib import Path

import pytest

from chia.chipyard.gsim_build_node import GSIM_CYCLE_TIMEOUT_RETURN_CODE
from chia.chipyard.gsim_run_node import GsimRunNode
from chia.chipyard.gsim_state_def import GsimBuildArtifact


def _artifact(script: str) -> GsimBuildArtifact:
    return GsimBuildArtifact(
        name="test",
        simulator_binary_content=script.encode(),
        simulator_binary_name="simulator-gsim-test",
        config="TestConfig",
        config_package="chipyard",
        model="TestHarness",
        model_package="chipyard",
        dut_name="large-boom",
        target="gsim",
        success=True,
        stdout="",
        stderr="",
        returncode=0,
    )


def test_returns_target_status_and_captured_streams():
    artifact = _artifact(
        "#!/bin/sh\n"
        "printf 'program output\\n'\n"
        "printf 'target exit code 7 after 99 cycles\\n' >&2\n"
        "exit 7\n"
    )
    with tempfile.TemporaryDirectory() as work_dir:
        result = GsimRunNode().run(
            artifact,
            b"ELF",
            "probe.riscv",
            work_dir,
            timeout_cycles=100,
        )

    assert not result.success
    assert result.returncode == 7
    assert result.log == "program output\n"
    assert "after 99 cycles" in result.out


def test_cycle_limit_and_additional_arguments_are_positional():
    artifact = _artifact(
        "#!/bin/sh\n"
        "printf 'arg2=%s arg3=%s\\n' \"$2\" \"$3\" >&2\n"
        "printf 'target cycle limit reached after %s cycles\\n' \"$2\" >&2\n"
        f"exit {GSIM_CYCLE_TIMEOUT_RETURN_CODE}\n"
    )
    with tempfile.TemporaryDirectory() as work_dir:
        result = GsimRunNode().run(
            artifact,
            b"ELF",
            "probe.riscv",
            work_dir,
            timeout_cycles=123,
            simulator_args=("custom",),
        )

    assert result.returncode == GSIM_CYCLE_TIMEOUT_RETURN_CODE
    assert "arg2=123 arg3=custom" in result.out
    assert "123 cycles" in result.out


def test_wall_timeout_is_distinct_and_kills_process_group():
    artifact = _artifact("#!/bin/sh\nsleep 30\n")
    with tempfile.TemporaryDirectory() as work_dir:
        result = GsimRunNode().run(
            artifact,
            b"ELF",
            "probe.riscv",
            work_dir,
            timeout_seconds=0.01,
        )

    assert not result.success
    assert result.returncode == -1
    assert "wall-clock timeout" in result.out


def test_can_keep_isolated_task_directory(tmp_path):
    result = GsimRunNode().run(
        _artifact("#!/bin/sh\nexit 0\n"),
        b"ELF",
        "probe.riscv",
        str(tmp_path),
        cleanup_task_dir=False,
    )

    assert result.success
    task_dirs = list(tmp_path.iterdir())
    assert len(task_dirs) == 1
    assert (task_dirs[0] / "simulator-gsim-test").is_file()
    assert (task_dirs[0] / "probe.riscv").read_bytes() == b"ELF"


@pytest.mark.parametrize("cycles", [0, -1])
def test_rejects_nonpositive_cycle_limit(cycles):
    with pytest.raises(ValueError, match="positive"):
        GsimRunNode().run(
            _artifact("#!/bin/sh\nexit 0\n"),
            b"ELF",
            "probe.riscv",
            "/tmp",
            timeout_cycles=cycles,
        )


def test_rejects_path_traversal(tmp_path):
    with pytest.raises(ValueError, match="basename"):
        GsimRunNode().run(
            _artifact("#!/bin/sh\nexit 0\n"),
            b"ELF",
            "../probe.riscv",
            str(tmp_path),
        )


def test_rejects_non_gsim_artifact(tmp_path):
    artifact = _artifact("#!/bin/sh\nexit 0\n")
    artifact.target = "verilator"

    with pytest.raises(ValueError, match="target must be gsim"):
        GsimRunNode().run(
            artifact,
            b"ELF",
            "probe.riscv",
            str(tmp_path),
        )

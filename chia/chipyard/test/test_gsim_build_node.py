import contextlib
import hashlib
from pathlib import Path
import subprocess

import pytest

from chia.chipyard.gsim_build_node import (
    GsimBuildNode,
    find_chipyard_firrtl,
)


def _tree(root: Path, *, with_firrtl: bool = True):
    chipyard = root / "chipyard"
    (chipyard / "build.sbt").parent.mkdir(parents=True)
    (chipyard / "build.sbt").write_text("// fixture\n")
    (chipyard / "sims/verilator").mkdir(parents=True)

    fir_dir = (
        chipyard
        / "sims/verilator/generated-src/chipyard.harness.TestHarness.TestConfig"
    )
    fir = fir_dir / f"{fir_dir.name}.fir"
    if with_firrtl:
        fir.parent.mkdir(parents=True)
        fir.write_text("circuit TestHarness :\n  parameter PERIOD = 2.0\n")

    gsim = root / "gsim"
    gsim.mkdir()
    (gsim / "Makefile").write_text("compile:\n\t@true\nbuild-emu:\n\t@true\n")

    csrc = chipyard / "generators/testchipip/src/main/resources/testchipip/csrc"
    csrc.mkdir(parents=True)
    for filename in ("testchip_tsi.cc", "testchip_htif.cc"):
        (csrc / filename).write_text("// fixture\n")
    riscv = chipyard / ".conda-env/riscv-tools"
    (riscv / "include/fesvr").mkdir(parents=True)
    (riscv / "include/fesvr/htif.h").write_text("// fixture\n")
    (riscv / "lib").mkdir(parents=True)
    (riscv / "lib/libfesvr.a").write_bytes(b"archive")
    return chipyard, gsim, fir


def _node(chipyard: Path, gsim: Path, **kwargs) -> GsimBuildNode:
    return GsimBuildNode(
        str(chipyard),
        "TestConfig",
        dut_name="large-boom",
        gsim_path=str(gsim),
        make_jobs=7,
        **kwargs,
    )


def test_find_chipyard_firrtl_ignores_derived_files(tmp_path):
    chipyard, _, fir = _tree(tmp_path)
    (fir.parent / f"{fir.parent.name}.model.mems.fir").write_text("derived\n")
    (fir.parent / "stale.fir").write_text("stale\n")

    assert find_chipyard_firrtl(chipyard, "TestConfig") == fir


def test_default_build_elaborates_and_uses_generic_runtime(
    tmp_path, monkeypatch
):
    chipyard, gsim, fir = _tree(tmp_path, with_firrtl=False)
    task_tmp = tmp_path / "task"
    task_tmp.mkdir()
    commands = []

    def fake_run(command, **_kwargs):
        commands.append(command)
        if "firrtl" in command:
            fir.parent.mkdir(parents=True, exist_ok=True)
            fir.write_text("circuit TestHarness :\n  parameter PERIOD = 2.0\n")
        if command[-1] == "build-emu":
            build_dir = Path(
                next(arg.split("=", 1)[1] for arg in command if arg.startswith("BUILD_DIR="))
            )
            runtime_sources = next(
                arg.split("=", 1)[1]
                for arg in command
                if arg.startswith("EMU_MAIN_SRCS=")
            )
            runtime = Path(runtime_sources.split()[0]).read_text()
            assert "void SimTSI(" in runtime
            assert "CHIA_GSIM_DUT_MEMORY" in runtime
            output = build_dir / "large-boom/STestHarness"
            output.parent.mkdir(parents=True)
            output.write_bytes(b"gsim executable")
        return subprocess.CompletedProcess(command, 0, "ok\n", "")

    monkeypatch.delenv("RISCV", raising=False)
    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(
        "chia.chipyard.gsim_build_node.tempfile.TemporaryDirectory",
        lambda **_kwargs: contextlib.nullcontext(str(task_tmp)),
    )

    artifact = _node(chipyard, gsim).build()

    assert artifact.success, artifact.stderr
    assert artifact.simulator_binary_content == b"gsim executable"
    assert artifact.simulator_binary_name == (
        "simulator-gsim-chipyard.harness.TestHarness-TestConfig"
    )
    assert artifact.firrtl_sha256 == hashlib.sha256(fir.read_bytes()).hexdigest()
    assert commands[0][-1] == "clean"
    assert "firrtl" in commands[1]
    assert "CONFIG=TestConfig" in commands[1]
    assert commands[2][-1] == "compile"
    assert commands[3][-1] == "build-emu"


def test_explicit_firrtl_skips_chipyard_elaboration(tmp_path, monkeypatch):
    chipyard, gsim, fir = _tree(tmp_path)
    commands = []

    def fake_run(command, **_kwargs):
        commands.append(command)
        if command[-1] == "build-emu":
            build_dir = Path(
                next(arg.split("=", 1)[1] for arg in command if arg.startswith("BUILD_DIR="))
            )
            output = build_dir / "large-boom/STestHarness"
            output.parent.mkdir(parents=True)
            output.write_bytes(b"binary")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.delenv("RISCV", raising=False)
    monkeypatch.setattr(subprocess, "run", fake_run)

    artifact = _node(chipyard, gsim, firrtl_path=str(fir)).build()

    assert artifact.success, artifact.stderr
    assert [command[-1] for command in commands] == ["compile", "build-emu"]


def test_compile_failure_returns_provenance(tmp_path, monkeypatch):
    chipyard, gsim, fir = _tree(tmp_path)

    def fake_run(command, **_kwargs):
        return subprocess.CompletedProcess(command, 9, "compiler out", "compiler err")

    monkeypatch.delenv("RISCV", raising=False)
    monkeypatch.setattr(subprocess, "run", fake_run)

    artifact = _node(chipyard, gsim, firrtl_path=str(fir)).build()

    assert not artifact.success
    assert artifact.returncode == 9
    assert artifact.firrtl_sha256 == hashlib.sha256(fir.read_bytes()).hexdigest()
    assert "compiler out" in artifact.stdout
    assert "compiler err" in artifact.stderr


def test_custom_runtime_can_omit_testchip_fesvr(tmp_path, monkeypatch):
    chipyard, gsim, fir = _tree(tmp_path)

    def fake_run(command, **_kwargs):
        assert not any(arg.startswith("CPATH=") for arg in command)
        if command[-1] == "build-emu":
            assert not any("testchip_tsi.cc" in arg for arg in command)
            build_dir = Path(
                next(arg.split("=", 1)[1] for arg in command if arg.startswith("BUILD_DIR="))
            )
            output = build_dir / "large-boom/STestHarness"
            output.parent.mkdir(parents=True)
            output.write_bytes(b"custom")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(subprocess, "run", fake_run)
    artifact = _node(
        chipyard,
        gsim,
        firrtl_path=str(fir),
        emu_source_content="int main() { return 0; }\n",
        use_testchip_fesvr=False,
    ).build()

    assert artifact.success, artifact.stderr

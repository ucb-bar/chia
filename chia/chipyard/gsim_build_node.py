"""Build GSIM models from Chipyard configs.

``GsimBuildNode`` is the GSIM-side sibling of ``ChiselBuildNode``.  It is a thin
wrapper around gsim's own Chipyard makefile (``mk/chipyard.mk``): that makefile
owns the entire pipeline -- elaboration, FIRRTL preprocessing, clock-domain
inference, model compilation, SimDRAM shim generation, and the emulator link --
and all of the host collateral (runtime, blackboxes, SimDRAM adapter) lives in
the gsim repo.  This node only invokes the makefile and returns the resulting
executable, so there is a single source of truth for how a model is built.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import os
from pathlib import Path
import subprocess
import time

from chia.base.ChiaFunction import ChiaFunction


GSIM_TARGET = "gsim"
GSIM_CYCLE_TIMEOUT_RETURN_CODE = 124
DEFAULT_GSIM_PATH = "/opt/gsim"
CHIPYARD_MAKEFILE_RELATIVE = Path("mk/chipyard.mk")


@dataclass
class GsimBuildArtifact:
    """Result of :meth:`GsimBuildNode.build`.

    GSIM consumes an already-elaborated CHIRRTL file and emits a native model
    executable.  The source path/hash and exact commands are retained so a
    caller can prove which elaboration produced the model and reproduce a
    failed compiler invocation.
    """

    name: str
    simulator_binary_content: bytes
    simulator_binary_name: str
    config: str
    config_package: str
    model: str
    model_package: str
    dut_name: str
    target: str
    success: bool
    stdout: str
    stderr: str
    returncode: int
    build_seconds: float = 0.0
    firrtl_path: str = ""
    firrtl_sha256: str = ""
    commands: list[list[str]] = field(default_factory=list)
    vcd_support: bool = False
    dramsim_support: bool = False


def find_chipyard_firrtl(
    chipyard_path: str | Path,
    config: str,
    *,
    config_package: str = "chipyard",
    model: str = "TestHarness",
    model_package: str = "chipyard.harness",
) -> Path:
    """Find the canonical CHIRRTL for one Chipyard config.

    This is the same file ``mk/chipyard.mk`` derives and elaborates.  The node
    uses it only to record build provenance (path + hash); the makefile is what
    actually produces and consumes it.  A complete Verilator/elaboration build
    leaves derived ``*.mems.fir`` files beside the authoritative
    ``<generated-directory>.fir``, so selecting that exact name avoids treating
    generated collateral or stale files as another design.
    """

    generated_src = Path(chipyard_path) / "sims/verilator/generated-src"
    candidate_names = (
        f"{model_package}.{model}.{config}",
        f"{config_package}.harness.{model}.{config}",
    )
    config_dirs = tuple(
        generated_src / name for name in dict.fromkeys(candidate_names)
    )
    candidates = [
        directory / f"{directory.name}.fir"
        for directory in config_dirs
        if (directory / f"{directory.name}.fir").is_file()
    ]
    if not candidates:
        raise FileNotFoundError(
            "no canonical CHIRRTL file found under: "
            + ", ".join(str(path) for path in config_dirs)
        )
    if len(candidates) != 1:
        raise RuntimeError(
            "expected one canonical CHIRRTL file, found "
            f"{len(candidates)}: {', '.join(str(path) for path in candidates)}"
        )
    return candidates[0]


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class GsimBuildNode:
    """Elaborate a Chipyard config and compile it into a GSIM executable.

    Everything the build needs is contained in the gsim repo; this node passes
    the config (and optional knobs) to ``mk/chipyard.mk`` and returns the
    linked ``S<MODEL>`` executable.  DRAMSim and VCD support are makefile knobs.

    Commit-slot bindings (used by ``--insts`` and by PC-triggered wave windows)
    are auto-discovered by the makefile from the emitted model header; override
    ``commit_valid_regex`` / ``commit_pc_regex`` only for a core whose signal
    names differ from BOOM v3's.
    """

    logging_name = "GsimBuildNode"

    def __init__(
        self,
        chipyard_path: str,
        config: str,
        *,
        dut_name: str,
        config_package: str = "chipyard",
        model: str = "TestHarness",
        model_package: str = "chipyard.harness",
        gsim_path: str = DEFAULT_GSIM_PATH,
        make_jobs: int = 16,
        timeout_seconds: int = 60_000,
        extra_make_args: dict[str, object] | None = None,
        extra_gsim_flags: tuple[str, ...] | list[str] = (),
        clean: bool = True,
        elaborate: bool = True,
        firrtl_path: str | None = None,
        emit_vcd_support: bool = False,
        vcd_scopes: tuple[str, ...] | list[str] = (),
        commit_valid_regex: str = "",
        commit_pc_regex: str = "",
        enable_dramsim: bool = False,
        dramsim_dir: str | None = None,
        name: str = "gsim",
    ) -> None:
        if not config or not model or not dut_name:
            raise ValueError("config, model, and dut_name must be non-empty")
        if make_jobs < 1:
            raise ValueError("make_jobs must be positive")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if firrtl_path is not None and elaborate:
            elaborate = False

        self.chipyard_path = chipyard_path
        self.config = config
        self.config_package = config_package
        self.model = model
        self.model_package = model_package
        self.dut_name = dut_name
        self.gsim_path = gsim_path
        self.make_jobs = make_jobs
        self.timeout_seconds = timeout_seconds
        self.extra_make_args = dict(extra_make_args or {})
        self.extra_gsim_flags = tuple(extra_gsim_flags)
        self.clean = clean
        self.elaborate = elaborate
        self.firrtl_path = firrtl_path
        self.emit_vcd_support = emit_vcd_support
        self.vcd_scopes = tuple(vcd_scopes)
        self.commit_valid_regex = commit_valid_regex
        self.commit_pc_regex = commit_pc_regex
        self.enable_dramsim = enable_dramsim
        self.dramsim_dir = dramsim_dir
        self.name = name

    @ChiaFunction(resources={"chipyard": 1})
    def build(self) -> GsimBuildArtifact:
        started = time.monotonic()
        commands: list[list[str]] = []
        stdout_parts: list[str] = []
        stderr_parts: list[str] = []
        source_firrtl = ""
        firrtl_sha256 = ""
        binary_name = (
            f"simulator-gsim-{self.model_package}.{self.model}-{self.config}"
        )

        def artifact(
            *,
            success: bool,
            returncode: int,
            binary_content: bytes = b"",
        ) -> GsimBuildArtifact:
            return GsimBuildArtifact(
                name=self.name,
                simulator_binary_content=binary_content,
                simulator_binary_name=binary_name,
                config=self.config,
                config_package=self.config_package,
                model=self.model,
                model_package=self.model_package,
                dut_name=self.dut_name,
                target=GSIM_TARGET,
                success=success,
                stdout="\n".join(stdout_parts),
                stderr="\n".join(stderr_parts),
                returncode=returncode,
                build_seconds=time.monotonic() - started,
                firrtl_path=source_firrtl,
                firrtl_sha256=firrtl_sha256,
                commands=[list(command) for command in commands],
                vcd_support=self.emit_vcd_support,
                dramsim_support=self.enable_dramsim,
            )

        def run_stage(stage: str, command: list[str]) -> int:
            commands.append(list(command))
            elapsed = int(time.monotonic() - started)
            remaining = max(1, self.timeout_seconds - elapsed)
            try:
                result = subprocess.run(
                    command,
                    capture_output=True,
                    text=True,
                    timeout=remaining,
                )
                stdout_parts.append(f"--- {stage} stdout ---\n{result.stdout}")
                stderr_parts.append(f"--- {stage} stderr ---\n{result.stderr}")
                return result.returncode
            except subprocess.TimeoutExpired as exc:
                stage_stdout = (
                    exc.stdout.decode(errors="replace")
                    if isinstance(exc.stdout, bytes)
                    else (exc.stdout or "")
                )
                stage_stderr = (
                    exc.stderr.decode(errors="replace")
                    if isinstance(exc.stderr, bytes)
                    else (exc.stderr or "")
                )
                stdout_parts.append(f"--- {stage} stdout ---\n{stage_stdout}")
                stderr_parts.append(f"--- {stage} stderr ---\n{stage_stderr}")
                stderr_parts.append(
                    f"GsimBuildNode timed out during {stage} after "
                    f"{self.timeout_seconds}s total"
                )
                return -1
            except OSError as exc:
                stderr_parts.append(f"--- {stage} stderr ---\n{exc}")
                return 127

        chipyard_dir = Path(self.chipyard_path).expanduser().resolve()
        gsim_dir = Path(self.gsim_path).expanduser().resolve()
        makefile = gsim_dir / CHIPYARD_MAKEFILE_RELATIVE
        if not (chipyard_dir / "build.sbt").is_file():
            stderr_parts.append(
                f"Chipyard checkout not found at {chipyard_dir} (missing build.sbt)"
            )
            return artifact(success=False, returncode=2)
        if not makefile.is_file():
            stderr_parts.append(
                f"gsim Chipyard makefile not found at {makefile}"
            )
            return artifact(success=False, returncode=2)

        explicit_firrtl: Path | None = None
        if self.firrtl_path is not None:
            explicit_firrtl = Path(self.firrtl_path).expanduser().resolve()
            if not explicit_firrtl.is_file():
                stderr_parts.append(
                    f"explicit FIRRTL file does not exist: {explicit_firrtl}"
                )
                return artifact(success=False, returncode=2)

        try:
            from chia.trace.profiler import get_profiler

            get_profiler().add_info(
                {
                    "config": self.config,
                    "model": self.model,
                    "dut_name": self.dut_name,
                    "clean": self.clean,
                    "elaborate": self.elaborate,
                }
            )
        except Exception:
            pass

        # A fresh output tree per build keeps concurrent builds isolated and
        # means the gsim side is always compiled from scratch; the binary is
        # returned by value, so nothing needs to survive in place.
        out_dir = gsim_dir / "build" / "chipyard-node" / binary_name

        make = ["make", "-f", str(makefile)]
        make_vars = [
            f"CONFIG={self.config}",
            f"CONFIG_PACKAGE={self.config_package}",
            f"MODEL={self.model}",
            f"MODEL_PACKAGE={self.model_package}",
            f"DUT={self.dut_name}",
            f"CHIPYARD={chipyard_dir}",
            f"OUT={out_dir}",
            f"DRAMSIM={1 if self.enable_dramsim else 0}",
            f"JOBS={self.make_jobs}",
        ]
        _cxx_gsim = os.environ.get(
            "CHIA_GSIM_CXX",
            "clang++-19 --gcc-install-dir="
            "/home/ray/chipyard/.conda-env/lib/gcc/x86_64-conda-linux-gnu/13.2.0",
        )
        if _cxx_gsim:
            make_vars.append(f"CXX_GSIM={_cxx_gsim}")
        if explicit_firrtl is not None:
            make_vars.append(f"FIR_SRC={explicit_firrtl}")
        if self.enable_dramsim and self.dramsim_dir:
            make_vars.append(
                f"DRAMSIM_DIR={Path(self.dramsim_dir).expanduser().resolve()}"
            )
        if self.emit_vcd_support:
            make_vars.append("EMIT_VCD=1")
            if self.vcd_scopes:
                make_vars.append(f"VCD_SCOPES={' '.join(self.vcd_scopes)}")
        if self.extra_gsim_flags:
            make_vars.append(
                f"GSIM_FLAGS_EXTRA={' '.join(self.extra_gsim_flags)}"
            )
        # Commit-slot bindings are discovered by the makefile from the model
        # header gsim emits; only the search patterns come from here. They must
        # not be passed as -D flags: gsim names members by their `$`-separated
        # FIRRTL path, and make expands `$s`/`$t`/`$c` inside a variable value,
        # so -DCHIA_GSIM_COMMIT_PC_0=chiptop0$system$tile$core arrives as
        # chiptop0ystemileore. The regexes contain no `$` and survive intact.
        if self.commit_valid_regex:
            make_vars.append(f"COMMIT_VALID_REGEX={self.commit_valid_regex}")
        if self.commit_pc_regex:
            make_vars.append(f"COMMIT_PC_REGEX={self.commit_pc_regex}")
        make_vars.extend(
            f"{key}={value}" for key, value in self.extra_make_args.items()
        )

        # Wipe any prior output tree so the gsim build starts clean. A clean
        # failure is non-fatal -- the emu build recreates OUT regardless.
        if self.clean:
            run_stage("gsim-clean", [*make, *make_vars, "clean"])

        # Force a (Chipyard-incremental) re-elaboration when we own elaboration
        # and no explicit FIRRTL was supplied, so a source change propagates.
        if self.elaborate and explicit_firrtl is None:
            rc = run_stage("gsim-elaborate", [*make, *make_vars, "elaborate"])
            if rc != 0:
                return artifact(success=False, returncode=rc)

        rc = run_stage("gsim-emu", [*make, *make_vars, "emu"])
        if rc != 0:
            return artifact(success=False, returncode=rc)

        # Record which elaboration produced the model.
        try:
            source_path = (
                explicit_firrtl
                if explicit_firrtl is not None
                else find_chipyard_firrtl(
                    chipyard_dir,
                    self.config,
                    config_package=self.config_package,
                    model=self.model,
                    model_package=self.model_package,
                )
            )
            source_firrtl = str(source_path)
            firrtl_sha256 = _sha256_file(source_path)
        except (OSError, RuntimeError):
            # Provenance is best-effort; a successful build without a locatable
            # source .fir still returns the binary.
            pass

        output_path = out_dir / self.dut_name / f"S{self.model}"
        if not output_path.is_file():
            stderr_parts.append(
                "gsim build reported success but the expected output is "
                f"missing: {output_path}"
            )
            return artifact(success=False, returncode=2)
        binary_content = output_path.read_bytes()
        if not binary_content:
            stderr_parts.append(f"gsim output is empty: {output_path}")
            return artifact(success=False, returncode=2)

        return artifact(success=True, returncode=0, binary_content=binary_content)

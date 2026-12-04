from dataclasses import dataclass, field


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

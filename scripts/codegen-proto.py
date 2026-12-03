import re
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"


def generate(project, config):
    sources = list(
        dict.fromkeys(
            source
            for pattern in config["sources"]
            for source in sorted(CONTRACTS.glob(pattern))
        )
    )
    if not sources:
        raise ValueError(f"No protobuf sources selected by {project}")
    command = ["protoc", f"-I{CONTRACTS}"]
    if "descriptor" in config:
        output = project / config["descriptor"]
        output.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            [
                *command,
                "--include_imports",
                f"--descriptor_set_out={output}",
                *map(str, sources),
            ],
            check=True,
        )
    if "python-package" in config:
        package = config["python-package"]
        output = project.joinpath(*package.split("."))
        output.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            [
                *command,
                f"--python_out={output}",
                f"--pyi_out={output}",
                *map(str, sources),
            ],
            check=True,
        )
        roots = {source.relative_to(CONTRACTS).parts[0] for source in sources}
        for path in [*output.rglob("*_pb2.py"), *output.rglob("*_pb2.pyi")]:
            directory = path.parent
            while directory.is_relative_to(output):
                (directory / "__init__.py").touch()
                directory = directory.parent
            text = path.read_text()
            for namespace in sorted(roots):
                text = re.sub(
                    rf"\bfrom {re.escape(namespace)}\.",
                    f"from {package}.{namespace}.",
                    text,
                )
                text = text.replace(f"'{namespace}.", f"'{package}.{namespace}.")
            path.write_text(text)


def protobuf_projects():
    manifests = (
        subprocess.check_output(
            ["git", "ls-files", "-z", "src/**/pyproject.toml"], cwd=ROOT
        )
        .decode()
        .split("\0")
    )
    for name in filter(None, manifests):
        manifest = ROOT / name
        config = tomllib.loads(manifest.read_text()).get("tool", {}).get("protobuf")
        if config:
            yield manifest.parent, config


def normalized(relative, data):
    if relative.suffix not in (".py", ".pyi"):
        return data
    return subprocess.run(
        ["ruff", "format", "--stdin-filename", str(relative), "-"],
        input=data,
        cwd=ROOT,
        capture_output=True,
        check=True,
    ).stdout


def matches(relative, generated, tracked):
    if not tracked.is_file():
        return False
    return normalized(relative, generated.read_bytes()) == normalized(
        relative, tracked.read_bytes()
    )


def check():
    stale = []
    with tempfile.TemporaryDirectory() as scratch:
        scratch = Path(scratch)
        for project, config in protobuf_projects():
            generate(scratch / project.relative_to(ROOT), config)
        for generated in sorted(p for p in scratch.rglob("*") if p.is_file()):
            relative = generated.relative_to(scratch)
            if not matches(relative, generated, ROOT / relative):
                stale.append(str(relative))
        tracked = subprocess.check_output(
            ["git", "ls-files", "--", "src/**/*_pb2.py*"], cwd=ROOT, text=True
        )
        for name in tracked.split():
            if not (scratch / name).exists():
                stale.append(name)
    if stale:
        print("Protobuf bindings do not match contracts; run codegen-proto.py:")
        print("\n".join(stale))
        return 1
    return 0


if __name__ == "__main__":
    if "--check" in sys.argv[1:]:
        sys.exit(check())
    for project, config in protobuf_projects():
        generate(project, config)

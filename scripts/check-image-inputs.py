import json
import posixpath
import shlex
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / ".github" / "service-images.json"


def logical_lines(text):
    pending = ""
    for raw in text.splitlines():
        line = raw.strip()
        if not pending and (not line or line.startswith("#")):
            continue
        if line.endswith("\\"):
            pending += line[:-1] + " "
            continue
        yield pending + line
        pending = ""


def expand(source, arguments, dockerfile):
    for name, value in arguments.items():
        source = source.replace(f"${{{name}}}", value)
    if "$" in source:
        raise ValueError(f"{dockerfile}: cannot resolve COPY source {source!r}")
    return posixpath.normpath(source)


def copy_sources(line, arguments, dockerfile):
    words = shlex.split(line)
    if any(word.startswith("--from=") for word in words[1:]):
        return []
    operands = [word for word in words[1:] if not word.startswith("--")]
    if operands and operands[0].startswith("["):
        raise ValueError(f"{dockerfile}: JSON-form {words[0]} is not supported")
    return [expand(source, arguments, dockerfile) for source in operands[:-1]]


def covered(source, paths):
    return any(source == path or source.startswith(path + "/") for path in paths)


def main():
    images = json.loads(MANIFEST.read_text())["include"]
    failures = []
    for image in images:
        dockerfile = image["dockerfile"]
        arguments = dict(
            line.split("=", 1) for line in image.get("build-args", "").splitlines()
        )
        paths = [posixpath.normpath(path) for path in image["paths"]]
        for line in logical_lines((ROOT / dockerfile).read_text()):
            if line.split(None, 1)[0].upper() not in ("COPY", "ADD"):
                continue
            for source in copy_sources(line, arguments, dockerfile):
                if not covered(source, paths):
                    failures.append(
                        f"{image['service']}: {dockerfile} copies {source}, "
                        "which is not in its service-images.json paths"
                    )
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

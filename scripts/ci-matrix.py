import json
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def tracked(pattern):
    output = subprocess.check_output(
        ["git", "ls-files", "-z", "--", pattern], cwd=ROOT, text=True
    )
    return [Path(name) for name in output.split("\0") if name]


def go_entries():
    return [
        {"project": manifest.parent.as_posix()} for manifest in tracked("src/**/go.mod")
    ]


def python_entries():
    entries = []
    for manifest in tracked("src/**/pyproject.toml"):
        project = manifest.parent
        if not (ROOT / project / "tests").is_dir():
            continue
        ci = tomllib.loads((ROOT / manifest).read_text()).get("tool", {}).get("ci", {})
        for marker in ci.get("test-markers", [""]):
            entries.append({"project": project.as_posix(), "marker": marker})
    return entries


ENTRIES = {"go": go_entries, "python": python_entries}

if __name__ == "__main__":
    print(json.dumps({"include": ENTRIES[sys.argv[1]]()}, separators=(",", ":")))

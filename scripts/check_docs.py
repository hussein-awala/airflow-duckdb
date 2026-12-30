"""Execute each fenced Python example in the selected trusted project guides."""

from __future__ import annotations

import sys
from pathlib import Path


def check_examples(path: Path) -> None:
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    start = None
    count = 0
    for index, line in enumerate(lines):
        if start is None:
            if line.rstrip() == "```python":
                start = index + 1
        elif line.rstrip() == "```":
            # Keep line numbers aligned with the guide in tracebacks. No snippet
            # can rely on another snippet's imports or local variables.
            code = "\n" * start + "".join(lines[start:index])
            print(f"Running {path} line {start + 1}", flush=True)
            exec(compile(code, str(path), "exec", dont_inherit=True), {"__name__": "__main__"})
            count += 1
            start = None
    if start is not None:
        raise ValueError(f"{path} has an unclosed Python block at line {start}")
    if not count:
        raise ValueError(f"{path} has no Python examples")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("Pass one or more Markdown file paths")
    for filename in sys.argv[1:]:
        check_examples(Path(filename))

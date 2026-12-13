"""Distribute module-local lint runs across a bounded number of CI workers."""

import json
import subprocess
import sys
from pathlib import Path


def batches(root, workers=6):
    modules = sorted(str(p.parent.relative_to(root)) for p in root.rglob("go.mod")
                     if ".git" not in p.relative_to(root).parts)
    if not modules:
        raise ValueError("no Go modules discovered")
    return [{"batch": i + 1, "modules": modules[i::workers]}
            for i in range(min(workers, len(modules)))]


def lint(modules):
    failures = []
    for module in modules:
        print(f"::group::{module}", flush=True)
        result = subprocess.run(["golangci-lint", "run", "--path-mode=abs", "./..."],
                                cwd=module, check=False)
        print("::endgroup::", flush=True)
        if result.returncode:
            failures.append(module)
    if failures:
        print("Lint failed in " + ", ".join(failures), file=sys.stderr)
    return int(bool(failures))


if __name__ == "__main__":
    if sys.argv[1:] == ["--matrix"]:
        print(json.dumps({"include": batches(Path.cwd())}))
    else:
        sys.exit(lint(json.loads(sys.argv[1])))

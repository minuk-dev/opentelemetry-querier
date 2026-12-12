"""Prepare and verify the standalone release consumer without changing the example."""

import re
import sys
from pathlib import Path

ROOT = "github.com/minuk-dev/opentelemetry-querier/"
CORE = re.compile(r"^(\s*core_version:\s*)v[\w.+-]+", re.M)
COMPONENT = re.compile(r"(" + re.escape(ROOT) + r"[\w./-]+)@v[\w.+-]+")


def prepare(manifest, version):
    if not re.fullmatch(r"v[01]\.[0-9]+\.[0-9]+(-[A-Za-z0-9.-]+)?", version):
        raise ValueError(f"expected a pinned Go module release, got {version!r}")
    updated, count = CORE.subn(lambda match: match[1] + version, manifest)
    if count != 1 or not COMPONENT.search(updated):
        raise ValueError("expected a core pin and first-party components in the example")
    return COMPONENT.sub(lambda match: match[1] + "@" + version, updated)


def verify(manifest, version, modules):
    missing = set(COMPONENT.findall(manifest)) | {ROOT + "querier"}
    for line in modules:
        fields = line.split()
        if not fields or not fields[0].startswith(ROOT):
            continue
        if fields[1:] != [version]:
            raise ValueError(f"expected {version}, resolved {line.strip()}")
        missing.discard(fields[0])
    if missing:
        raise ValueError(f"missing first-party modules: {sorted(missing)}")


if __name__ == "__main__":
    action, release, path = sys.argv[1:]
    source = Path(path).read_text()
    if action == "prepare":
        print(prepare(source, release), end="")
    elif action == "verify":
        verify(source, release, sys.stdin)
    else:
        raise SystemExit("expected prepare or verify")

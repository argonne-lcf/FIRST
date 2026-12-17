"""Validate the single site-owned Minerva fragment, or bootstrap it once."""

import argparse
import os
import tempfile
from pathlib import Path

DEPLOY = Path(__file__).resolve().parents[1] / "deploy"
ORIGINS = (
    "minerva-login-01.minerva.alcf.anl.gov",
    "minerva-login-02.minerva.alcf.anl.gov",
)


def render(origin: str) -> bytes:
    template = (DEPLOY / "minerva-compute.template").read_bytes()
    if origin not in ORIGINS or template.count(b"@MINERVA_ORIGIN@") != 6:
        raise ValueError("unreviewed Minerva origin or template")
    return template.replace(b"@MINERVA_ORIGIN@", origin.encode())


def check(directory: Path, initial: str | None) -> str:
    path = directory / "minerva-compute.yml"
    if path.is_symlink():
        raise ValueError("refusing linked Minerva fragment")
    if initial:
        # Never overwrite a previous selection, including a concurrent bootstrap.
        data = render(initial)
        with tempfile.NamedTemporaryFile(dir=directory) as tmp:
            tmp.write(data)
            tmp.flush()
            os.fchmod(tmp.fileno(), 0o644)
            os.link(tmp.name, path)
    if not path.is_file():
        raise ValueError("missing minerva-compute.yml; see Minerva monitoring runbook")
    data = path.read_bytes()
    for origin in ORIGINS:
        if data == render(origin):
            return origin
    raise ValueError("unrecognized Minerva fragment; reconcile before rollout")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "bootstrap"))
    parser.add_argument("--origin", choices=ORIGINS)
    parser.add_argument("--directory", type=Path)
    args = parser.parse_args()
    if (args.command == "bootstrap") != bool(args.origin):
        parser.error("only bootstrap requires --origin")
    custom = os.environ.get("FIRST_PROMETHEUS_SCRAPE_DIR")
    directory = args.directory or DEPLOY / (custom or "prometheus-scrape.d")
    if custom and not args.directory and args.command == "check":
        if directory.is_dir() and not list(directory.glob("minerva-*")):
            print("External site directory without Minerva jobs")
            return
    print(check(directory, args.origin))


if __name__ == "__main__":
    main()

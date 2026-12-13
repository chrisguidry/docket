"""Check the Python distribution or prepare Cargo's workspace for a joint release."""

import argparse
import re
from pathlib import Path


def check_python(version: str) -> None:
    # hatch-vcs derives the version independently from the checkout. Refuse
    # to publish anything else if another tag won git describe.
    expected = {
        f"pydocket-{version}.tar.gz",
        f"pydocket-{version}-py3-none-any.whl",
    }
    files = {path.name for path in Path("dist").iterdir() if path.is_file()}
    files.discard(".gitignore")  # uv creates it alongside the distributions.
    if files != expected:
        raise SystemExit(f"Expected {sorted(expected)}, found {sorted(files)}")


def prepare_rust(version: str) -> None:
    # Only the workspace version, exact macros pin and three local packages
    # change. Leave registry packages and checksums untouched for --locked.
    manifest = Path("Cargo.toml")
    lock = Path("Cargo.lock")
    cargo = manifest.read_text()
    locked = lock.read_text()
    for prefix in ('version = "', 'docket-rs-macros = { version = "='):
        field = prefix + '0.0.0-dev"'
        if cargo.count(field) != 1:
            raise SystemExit(f"Expected one {field} in {manifest}")
        cargo = cargo.replace(field, f'{prefix}{version}"')
    for name in ("docket-rs", "docket-rs-macros", "docket-conformance-agent"):
        entry = f'name = "{name}"\nversion = "0.0.0-dev"'
        if locked.count(entry) != 1:
            raise SystemExit(f"Expected one development version of {name} in {lock}")
        locked = locked.replace(entry, f'name = "{name}"\nversion = "{version}"')
    manifest.write_text(cargo)
    lock.write_text(locked)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("language", choices=["python", "rust"])
    parser.add_argument("tag")
    args = parser.parse_args()
    number = r"(?:0|[1-9][0-9]*)"
    if not re.fullmatch(rf"v{number}\.{number}\.{number}", args.tag):
        parser.error(f"Expected vX.Y.Z, got {args.tag!r}")
    version = args.tag.removeprefix("v")
    if args.language == "python":
        check_python(version)
    else:
        prepare_rust(version)

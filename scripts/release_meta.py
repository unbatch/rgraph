#!/usr/bin/env python3
"""Release metadata validator and release-notes generator for rgraph.

Uses only the Python 3 standard library.
- Validates that a release tag (`vX.Y.Z`) matches the versions declared in:
  * root `Cargo.toml` (`[workspace.package].version` and `rgraph-core` workspace dep)
  * `crates/rgraph-py/Cargo.toml` (`[package].version` and `rgraph-core` dep)
  * `crates/rgraph-py/pyproject.toml` (`[project].version`, if static)
- Extracts the matching release section from `CHANGELOG.md` and combines it with `SHA256SUMS`.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from typing import Final

WORKSPACE_CARGO_TOML: Final[Path] = Path("Cargo.toml")
PY_CARGO_TOML: Final[Path] = Path("crates/rgraph-py/Cargo.toml")
PY_PYPROJECT_TOML: Final[Path] = Path("crates/rgraph-py/pyproject.toml")
CHANGELOG_MD: Final[Path] = Path("CHANGELOG.md")


def read_toml_section_value(path: Path, section: str, key: str) -> str | None:
    text = path.read_text(encoding="utf-8")
    in_sec = False
    pattern = re.compile(rf'^{re.escape(key)}\s*=\s*"([^"]+)"')
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("["):
            in_sec = stripped == f"[{section}]"
            continue
        if in_sec:
            m = pattern.match(stripped)
            if m:
                return m.group(1)
    return None


def read_dep_version(path: Path, section: str, dep: str) -> str | None:
    text = path.read_text(encoding="utf-8")
    in_sec = False
    pattern = re.compile(rf'^{re.escape(dep)}\s*=\s*\{{[^}}]*version\s*=\s*"([^"]+)"')
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("["):
            in_sec = stripped == f"[{section}]"
            continue
        if in_sec:
            m = pattern.match(stripped)
            if m:
                return m.group(1)
    return None


def verify_tag_versions(tag: str) -> str:
    tag = tag.strip()
    if not tag.startswith("v") or len(tag) < 2:
        raise RuntimeError(f"expected tag starting with 'v', got: {tag!r}")
    version = tag[1:]

    checks: list[tuple[str, str | None]] = [
        ("Cargo.toml [workspace.package].version", read_toml_section_value(WORKSPACE_CARGO_TOML, "workspace.package", "version")),
        ("Cargo.toml [workspace.dependencies].rgraph-core", read_dep_version(WORKSPACE_CARGO_TOML, "workspace.dependencies", "rgraph-core")),
        ("crates/rgraph-py/Cargo.toml [package].version", read_toml_section_value(PY_CARGO_TOML, "package", "version")),
        ("crates/rgraph-py/Cargo.toml [dependencies].rgraph-core", read_dep_version(PY_CARGO_TOML, "dependencies", "rgraph-core")),
    ]
    pyproject_ver = read_toml_section_value(PY_PYPROJECT_TOML, "project", "version")
    if pyproject_ver is not None:
        checks.append(("crates/rgraph-py/pyproject.toml [project].version", pyproject_ver))

    mismatches: list[str] = []
    for label, found in checks:
        if found != version:
            mismatches.append(f"  - {label}: found {found!r}, expected {version!r}")
    if mismatches:
        raise RuntimeError(f"tag {tag!r} does not match repository manifests:\n" + "\n".join(mismatches))
    return version


def extract_changelog_section(changelog_path: Path, version: str) -> str:
    if not changelog_path.is_file():
        return ""
    lines = changelog_path.read_text(encoding="utf-8").splitlines()
    header_re = re.compile(rf"^##\s+\[?v?{re.escape(version)}\]?(?:\s|\(|$)")
    capturing = False
    captured: list[str] = []
    for line in lines:
        if capturing:
            if line.startswith("## "):
                break
            captured.append(line)
        elif header_re.match(line):
            capturing = True
    return "\n".join(captured).strip()


def build_release_notes(tag: str, version: str, sums_path: Path | None) -> str:
    body = extract_changelog_section(CHANGELOG_MD, version)
    if not body:
        body = f"Release `{tag}` of `rgraph`."
    parts = [body]
    if sums_path is not None and sums_path.is_file():
        sums = sums_path.read_text(encoding="utf-8").strip()
        if sums:
            parts.append(f"### SHA256 Checksums\n\n```text\n{sums}\n```")
    return "\n\n".join(parts) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate rgraph release tag metadata and generate release notes.")
    parser.add_argument("--tag", required=True, help="Release tag (e.g. v0.1.1)")
    parser.add_argument("--verify", action="store_true", help="Verify all Cargo/Python manifests and CHANGELOG match --tag")
    parser.add_argument("--sums", type=Path, default=None, help="Path to combined SHA256SUMS file")
    parser.add_argument("--out", type=Path, default=None, help="Write generated Markdown release notes to this path")
    args = parser.parse_args()
    tag: str = str(args.tag)
    verify: bool = bool(args.verify)
    sums_path: Path | None = args.sums
    out_path: Path | None = args.out

    version = verify_tag_versions(tag)
    changelog_body = extract_changelog_section(CHANGELOG_MD, version)
    if verify and not changelog_body:
        raise RuntimeError(f"no section for [{version}] found in {CHANGELOG_MD}")

    notes = build_release_notes(tag, version, sums_path)
    if out_path is not None:
        out_path.write_text(notes, encoding="utf-8")
        print(f"Wrote release notes for {tag} -> {out_path}", flush=True)
    else:
        print(f"OK: tag={tag} matches all manifests (CHANGELOG section: {len(changelog_body)} chars)", flush=True)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc

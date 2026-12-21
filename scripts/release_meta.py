#!/usr/bin/env python3
"""Release metadata validator, release-notes generator, and Homebrew renderer for rgraph.

Uses only the Python 3 standard library.
- Validates that a release tag (`vX.Y.Z`) matches the versions declared in:
  * root `Cargo.toml` (`[workspace.package].version` and `rgraph-core` workspace dep)
  * `crates/rgraph-py/Cargo.toml` (`[package].version` and `rgraph-core` dep)
  * `crates/rgraph-py/pyproject.toml` (`[project].version`, if static)
- Extracts the matching release section from `CHANGELOG.md` and combines it with `SHA256SUMS`.
- Renders `packaging/homebrew/rgraph.rb.tmpl` from verified `SHA256SUMS` (fail-closed on missing sums).
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from typing import Any, Final

if sys.version_info >= (3, 11):
    import tomllib
else:
    tomllib = None

WORKSPACE_CARGO_TOML: Final[Path] = Path("Cargo.toml")
PY_CARGO_TOML: Final[Path] = Path("crates/rgraph-py/Cargo.toml")
PY_PYPROJECT_TOML: Final[Path] = Path("crates/rgraph-py/pyproject.toml")
CHANGELOG_MD: Final[Path] = Path("CHANGELOG.md")
HOMEBREW_TEMPLATE: Final[Path] = Path("packaging/homebrew/rgraph.rb.tmpl")

SHA256_LINE_RE: Final[re.Pattern[str]] = re.compile(r"^([0-9a-fA-F]{64})\s+\*?(.+)$")
UNRESOLVED_PLACEHOLDER_RE: Final[re.Pattern[str]] = re.compile(r"\{\{[^}]+\}\}")

HOMEBREW_TARGETS: Final[tuple[tuple[str, str], ...]] = (
    ("SHA256_MACOS_ARM64", "macos-arm64"),
    ("SHA256_MACOS_X86_64", "macos-x86_64"),
    ("SHA256_LINUX_ARM64", "linux-arm64"),
    ("SHA256_LINUX_X86_64", "linux-x86_64"),
)


def _load_toml(path: Path) -> dict[str, Any] | None:
    if tomllib is None:
        return None
    return tomllib.loads(path.read_text(encoding="utf-8"))


def _get_nested(data: dict[str, Any], *keys: str) -> Any:
    cur: Any = data
    for key in keys:
        if not isinstance(cur, dict) or key not in cur:
            return None
        cur = cur[key]
    return cur


def read_toml_section_value(path: Path, section: str, key: str) -> str | None:
    parsed = _load_toml(path)
    if parsed is not None:
        val = _get_nested(parsed, *section.split("."), key)
        return val if isinstance(val, str) else None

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
    parsed = _load_toml(path)
    if parsed is not None:
        entry = _get_nested(parsed, *section.split("."), dep)
        if isinstance(entry, str):
            return entry
        if isinstance(entry, dict):
            ver = entry.get("version")
            return ver if isinstance(ver, str) else None
        return None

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
    if sums_path is not None:
        parse_sha256sums(sums_path)
        sums = sums_path.read_text(encoding="utf-8").strip()
        parts.append(f"### SHA256 Checksums\n\n```text\n{sums}\n```")
    return "\n\n".join(parts) + "\n"


def parse_sha256sums(sums_path: Path) -> dict[str, str]:
    if not sums_path.is_file():
        raise RuntimeError(f"SHA256SUMS file not found: {sums_path}")
    sums: dict[str, str] = {}
    for lineno, raw_line in enumerate(sums_path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        match = SHA256_LINE_RE.match(line)
        if not match:
            raise RuntimeError(f"malformed SHA256SUMS entry at {sums_path}:{lineno}: {raw_line!r}")
        digest = match.group(1).lower()
        filename = Path(match.group(2).strip()).name
        if filename in sums and sums[filename] != digest:
            raise RuntimeError(f"conflicting SHA256SUMS entries for {filename!r} in {sums_path}")
        sums[filename] = digest
    if not sums:
        raise RuntimeError(f"SHA256SUMS file is empty: {sums_path}")
    return sums


def render_homebrew_formula(template_path: Path, version: str, sums_path: Path) -> str:
    if not template_path.is_file():
        raise RuntimeError(f"Homebrew formula template not found: {template_path}")
    sums = parse_sha256sums(sums_path)

    replacements: dict[str, str] = {"VERSION": version}
    missing: list[str] = []
    for placeholder, target_label in HOMEBREW_TARGETS:
        archive = f"rgraph-v{version}-{target_label}.tar.gz"
        digest = sums.get(archive)
        if digest is None:
            missing.append(archive)
        else:
            replacements[placeholder] = digest
    if missing:
        raise RuntimeError(
            f"cannot render Homebrew formula: missing SHA256SUMS entries for: {', '.join(missing)}"
        )

    rendered = template_path.read_text(encoding="utf-8")
    for key, value in replacements.items():
        rendered = rendered.replace(f"{{{{{key}}}}}", value)

    unresolved = sorted(set(UNRESOLVED_PLACEHOLDER_RE.findall(rendered)))
    if unresolved:
        raise RuntimeError(f"unresolved Homebrew template placeholders: {', '.join(unresolved)}")
    return rendered


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validate rgraph release tag metadata, generate release notes, and render Homebrew formula."
    )
    parser.add_argument("--tag", required=True, help="Release tag (e.g. v1.0.0)")
    parser.add_argument("--verify", action="store_true", help="Verify all Cargo/Python manifests and CHANGELOG match --tag")
    parser.add_argument("--sums", type=Path, default=None, help="Path to combined SHA256SUMS file")
    parser.add_argument("--out", type=Path, default=None, help="Write generated Markdown release notes to this path")
    parser.add_argument(
        "--homebrew-out",
        type=Path,
        default=None,
        help="Render packaging/homebrew/rgraph.rb.tmpl using --sums and write formula to this path",
    )
    parser.add_argument(
        "--homebrew-template",
        type=Path,
        default=HOMEBREW_TEMPLATE,
        help="Path to Homebrew formula template (default: packaging/homebrew/rgraph.rb.tmpl)",
    )
    args = parser.parse_args()
    tag: str = str(args.tag)
    verify: bool = bool(args.verify)
    sums_path: Path | None = args.sums
    out_path: Path | None = args.out
    homebrew_out: Path | None = args.homebrew_out
    homebrew_template: Path = args.homebrew_template

    version = verify_tag_versions(tag)
    changelog_body = extract_changelog_section(CHANGELOG_MD, version)
    if verify and not changelog_body:
        raise RuntimeError(f"no section for [{version}] found in {CHANGELOG_MD}")

    if sums_path is not None:
        parse_sha256sums(sums_path)

    notes = build_release_notes(tag, version, sums_path)
    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(notes, encoding="utf-8")
        print(f"Wrote release notes for {tag} -> {out_path}", flush=True)

    if homebrew_out is not None:
        if sums_path is None:
            raise RuntimeError("--homebrew-out requires --sums pointing to a valid SHA256SUMS file")
        formula = render_homebrew_formula(homebrew_template, version, sums_path)
        homebrew_out.parent.mkdir(parents=True, exist_ok=True)
        homebrew_out.write_text(formula, encoding="utf-8")
        print(f"Wrote Homebrew formula for {tag} -> {homebrew_out}", flush=True)

    if out_path is None and homebrew_out is None:
        print(f"OK: tag={tag} matches all manifests (CHANGELOG section: {len(changelog_body)} chars)", flush=True)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc

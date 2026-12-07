#!/usr/bin/env python3
"""Publish release artifacts to the GitLab Generic Package Registry and create a GitLab Release.

Uses only the Python 3 standard library plus `curl` (for streaming binary uploads),
authenticating with the built-in `CI_JOB_TOKEN`.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

WORKSPACE_CARGO_TOML = Path("Cargo.toml")
CHANGELOG_MD = Path("CHANGELOG.md")
PACKAGE_NAME = "rgraph"


def read_workspace_version(cargo_toml: Path) -> str:
    text = cargo_toml.read_text(encoding="utf-8")
    in_ws_pkg = False
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("["):
            in_ws_pkg = stripped == "[workspace.package]"
            continue
        if in_ws_pkg:
            m = re.match(r'^version\s*=\s*"([^"]+)"', stripped)
            if m:
                return m.group(1)
    raise RuntimeError(f"could not find [workspace.package] version in {cargo_toml}")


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


def discover_assets(dist_dir: Path, tag: str) -> list[Path]:
    if not dist_dir.is_dir():
        raise RuntimeError(f"dist directory not found: {dist_dir}")
    tarball_name = f"rgraph-{tag}-linux-x86_64.tar.gz"
    preferred_order = [
        tarball_name,
        "SHA256SUMS",
        "rgraph",
        "rgraphd",
        "rgraph-mcp",
        "librgraph_ffi.so",
        "rgraph.h",
    ]
    found: list[Path] = []
    seen: set[str] = set()
    for name in preferred_order:
        p = dist_dir / name
        if p.is_file():
            found.append(p)
            seen.add(name)
    for p in sorted(dist_dir.iterdir()):
        if p.is_file() and p.name not in seen:
            found.append(p)
    if not found:
        raise RuntimeError(f"no release files found in {dist_dir}")
    return found


def package_file_url(api_v4_url: str, project_id: str, version: str, filename: str) -> str:
    base = api_v4_url.rstrip("/")
    enc_ver = urllib.parse.quote(version, safe="")
    enc_file = urllib.parse.quote(filename, safe="")
    return f"{base}/projects/{project_id}/packages/generic/{PACKAGE_NAME}/{enc_ver}/{enc_file}"


def upload_package_file(url: str, token: str, file_path: Path) -> None:
    cmd = [
        "curl",
        "--fail-with-body",
        "--silent",
        "--show-error",
        "--header",
        f"JOB-TOKEN: {token}",
        "--upload-file",
        str(file_path),
        url,
    ]
    print(f"Uploading {file_path.name} -> {url}", flush=True)
    subprocess.run(cmd, check=True)


def build_release_description(tag: str, version: str, changelog_body: str, dist_dir: Path) -> str:
    parts: list[str] = []
    if changelog_body:
        parts.append(changelog_body)
    else:
        parts.append(f"Release `{tag}` of `rgraph`.")

    sums_path = dist_dir / "SHA256SUMS"
    if sums_path.is_file():
        sums = sums_path.read_text(encoding="utf-8").strip()
        if sums:
            parts.append("### SHA256 Checksums (Linux x86_64)\n\n```text\n" + sums + "\n```")
    return "\n\n".join(parts) + "\n"


def api_json_request(
    method: str,
    url: str,
    token: str,
    payload: dict | None = None,
) -> tuple[int, str]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("JOB-TOKEN", token)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as err:
        body = err.read().decode("utf-8", errors="replace")
        return err.code, body


def publish_release(
    api_v4_url: str,
    project_id: str,
    token: str,
    tag: str,
    description: str,
    links: list[dict[str, str]],
) -> None:
    base = api_v4_url.rstrip("/")
    releases_url = f"{base}/projects/{project_id}/releases"
    payload = {
        "name": f"rgraph {tag}",
        "tag_name": tag,
        "description": description,
        "assets": {"links": links},
    }
    status, body = api_json_request("POST", releases_url, token, payload)
    if status in (200, 201):
        print(f"Created GitLab Release for {tag}.", flush=True)
        return
    if status != 409:
        raise RuntimeError(f"GitLab Release creation failed (HTTP {status}): {body}")

    # Idempotent update if this tag's release already exists (e.g. retried CI job).
    enc_tag = urllib.parse.quote(tag, safe="")
    release_url = f"{releases_url}/{enc_tag}"
    update_status, update_body = api_json_request(
        "PUT",
        release_url,
        token,
        {"name": f"rgraph {tag}", "description": description},
    )
    if update_status not in (200, 201):
        raise RuntimeError(f"GitLab Release update failed (HTTP {update_status}): {update_body}")

    # Refresh asset links cleanly without leaving duplicates.
    links_url = f"{release_url}/assets/links"
    get_status, get_body = api_json_request("GET", links_url, token)
    if get_status == 200:
        existing = json.loads(get_body)
        for item in existing:
            link_id = item.get("id")
            if link_id is not None:
                api_json_request("DELETE", f"{links_url}/{link_id}", token)
    for link in links:
        l_status, l_body = api_json_request("POST", links_url, token, link)
        if l_status not in (200, 201):
            raise RuntimeError(f"Failed to attach link {link['name']} (HTTP {l_status}): {l_body}")
    print(f"Updated existing GitLab Release for {tag}.", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Upload packages and publish a GitLab Release.")
    parser.add_argument("--dist", type=Path, default=Path("dist"), help="Directory containing release artifacts")
    parser.add_argument("--tag", default=os.environ.get("CI_COMMIT_TAG", ""), help="Release tag (e.g. v0.1.0)")
    parser.add_argument("--dry-run", action="store_true", help="Validate metadata and print planned actions only")
    args = parser.parse_args()

    tag = args.tag.strip()
    if not tag.startswith("v"):
        raise RuntimeError(f"expected tag starting with 'v', got: {tag!r}")
    tag_version = tag[1:]

    ws_version = read_workspace_version(WORKSPACE_CARGO_TOML)
    if ws_version != tag_version:
        raise RuntimeError(
            f"tag/version mismatch: tag is {tag!r} ({tag_version}) but Cargo.toml workspace version is {ws_version!r}"
        )

    changelog_body = extract_changelog_section(CHANGELOG_MD, tag_version)
    if not changelog_body:
        print(f"Warning: no section for {tag_version} found in {CHANGELOG_MD}", file=sys.stderr)

    api_v4_url = os.environ.get("CI_API_V4_URL", "https://gitlab.example/api/v4")
    project_id = os.environ.get("CI_PROJECT_ID", "0")

    if args.dry_run:
        assets = discover_assets(args.dist, tag) if args.dist.is_dir() else []
        description = build_release_description(tag, tag_version, changelog_body, args.dist)
        print(f"DRY RUN OK: tag={tag}, workspace_version={ws_version}, assets={[a.name for a in assets]}")
        print("--- Release Description Preview ---")
        print(description)
        return 0

    token = os.environ.get("CI_JOB_TOKEN", "")
    if not token:
        raise RuntimeError("CI_JOB_TOKEN environment variable is required")
    if not os.environ.get("CI_API_V4_URL") or not os.environ.get("CI_PROJECT_ID"):
        raise RuntimeError("CI_API_V4_URL and CI_PROJECT_ID environment variables are required")

    assets = discover_assets(args.dist, tag)
    links: list[dict[str, str]] = []
    for asset in assets:
        url = package_file_url(api_v4_url, project_id, tag_version, asset.name)
        upload_package_file(url, token, asset)
        links.append(
            {
                "name": asset.name,
                "url": url,
                "filepath": f"/{asset.name}",
                "link_type": "package",
            }
        )

    description = build_release_description(tag, tag_version, changelog_body, args.dist)
    publish_release(api_v4_url, project_id, token, tag, description, links)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc

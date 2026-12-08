#!/usr/bin/env sh
# Download, optionally verify SHA-256, decompress (.rgraph.gz or raw .rgraph),
# and structurally verify an RGRAPH01 snapshot with `rgraph inspect --verify`.
# Zero external dependencies beyond POSIX sh, curl, gzip, sha256sum/shasum, and rgraph.

set -eu

URL="${RGRAPH_SNAPSHOT_URL:-}"
SHA256="${RGRAPH_SNAPSHOT_SHA256:-}"
OUT=""
RGRAPH_BIN="${RGRAPH_BIN:-rgraph}"
RGRAPH_EXPLICIT=0
SKIP_VERIFY=0

usage() {
  cat <<'EOF'
Usage: fetch-dataset.sh --url <URL> --out <path.rgraph> [--sha256 <hex>] [--rgraph <bin>] [--no-verify]

Environment fallbacks:
  RGRAPH_SNAPSHOT_URL     Default for --url
  RGRAPH_SNAPSHOT_SHA256  Default for --sha256
  RGRAPH_BIN              Default for --rgraph (default: rgraph)
EOF
}

require_arg() {
  if [ "$2" -lt 2 ]; then
    echo "error: option '$1' requires a value" >&2
    usage >&2
    exit 2
  fi
}

while [ $# -gt 0 ]; do
  case "$1" in
    --url)
      require_arg "$1" "$#"
      URL="$2"
      shift 2
      ;;
    --sha256)
      require_arg "$1" "$#"
      SHA256="$2"
      shift 2
      ;;
    --out|-o)
      require_arg "$1" "$#"
      OUT="$2"
      shift 2
      ;;
    --rgraph)
      require_arg "$1" "$#"
      RGRAPH_BIN="$2"
      RGRAPH_EXPLICIT=1
      shift 2
      ;;
    --no-verify)
      SKIP_VERIFY=1
      shift 1
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown argument '$1'" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [ -z "$URL" ] || [ -z "$OUT" ]; then
  echo "error: --url and --out are required" >&2
  usage >&2
  exit 2
fi

OUT_DIR="$(dirname -- "$OUT")"
mkdir -p -- "$OUT_DIR"

TMP_DL="${OUT}.download.$$"
TMP_OUT="${OUT}.tmp.$$"
cleanup() {
  rm -f -- "$TMP_DL" "$TMP_OUT"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Disallow HTTPS -> HTTP downgrade on redirects.
PROTO_REDIR='=https,http'
case "$URL" in
  https://*|HTTPS://*) PROTO_REDIR='=https' ;;
esac

echo "[fetch] Downloading $URL ..."
curl -fsSL --connect-timeout 30 --proto '=https,http' --proto-redir "$PROTO_REDIR" --retry 3 --retry-delay 2 -o "$TMP_DL" -- "$URL"

compute_sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -- "$1" | awk '{print tolower($1)}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 -- "$1" | awk '{print tolower($1)}'
  else
    echo "error: neither sha256sum nor shasum found in PATH" >&2
    exit 1
  fi
}

EXPECTED="$(printf '%s' "$SHA256" | LC_ALL=C tr '[:upper:]' '[:lower:]' | awk '{print $1}')"
if [ -n "$EXPECTED" ]; then
  ACTUAL="$(compute_sha256 "$TMP_DL")"
  if [ "$ACTUAL" != "$EXPECTED" ]; then
    echo "error: SHA-256 mismatch for downloaded artifact" >&2
    echo "  expected: $EXPECTED" >&2
    echo "  actual:   $ACTUAL" >&2
    exit 1
  fi
  echo "[fetch] SHA-256 verified ($ACTUAL)"
else
  echo "[fetch] Warning: --sha256 / RGRAPH_SNAPSHOT_SHA256 not set; skipping archive SHA-256 check"
fi

# Detect gzip by URL path (ignoring query string) or 2-byte gzip magic header (0x1f 0x8b).
URL_NO_QUERY="${URL%%\?*}"
IS_GZIP=0
case "$URL_NO_QUERY" in
  *.gz|*.GZ) IS_GZIP=1 ;;
esac
if [ "$IS_GZIP" -eq 0 ] && command -v od >/dev/null 2>&1; then
  MAGIC="$(od -An -tx1 -N2 -- "$TMP_DL" | tr -d '[:space:]')"
  if [ "$MAGIC" = "1f8b" ]; then
    IS_GZIP=1
  fi
fi

if [ "$IS_GZIP" -eq 1 ]; then
  echo "[fetch] Decompressing gzip archive -> $OUT"
  gzip -dc -- "$TMP_DL" > "$TMP_OUT"
  rm -f -- "$TMP_DL"
else
  mv -f -- "$TMP_DL" "$TMP_OUT"
fi

if [ "$SKIP_VERIFY" -eq 0 ]; then
  if command -v "$RGRAPH_BIN" >/dev/null 2>&1; then
    echo "[fetch] Verifying RGRAPH01 checksums & structure..."
    "$RGRAPH_BIN" inspect "$TMP_OUT" --verify >/dev/null
  elif [ "$RGRAPH_EXPLICIT" -eq 1 ]; then
    echo "error: explicit --rgraph binary '$RGRAPH_BIN' not found" >&2
    exit 1
  else
    echo "[fetch] Warning: '$RGRAPH_BIN' not found; skipping RGRAPH01 verification"
  fi
fi

mv -f -- "$TMP_OUT" "$OUT"
echo "[fetch] Snapshot ready: $OUT"

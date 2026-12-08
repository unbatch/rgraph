#!/usr/bin/env sh
# Container entrypoint for rgraphd.
# - When RGRAPH_SNAPSHOT_URL is set and the target snapshot file is absent
#   (or RGRAPH_SNAPSHOT_FORCE=1), downloads, optionally SHA-256 checks,
#   decompresses, and verifies the snapshot via rgraph-fetch-dataset.
# - Otherwise, when RGRAPH_AUTO_DEMO=1 and the target snapshot is absent,
#   generates a 5,000-node demo snapshot.
# - Finally execs /usr/local/bin/rgraphd with all passed arguments unchanged.
#   See /usr/share/rgraph/rgraphd.toml.example for a sample production config.

set -eu

# Bypass bootstrap when caller only asks for help or version anywhere in args.
for arg in "$@"; do
  case "$arg" in
    -h|--help|-V|--version)
      exec /usr/local/bin/rgraphd "$@"
      ;;
  esac
done

SNAP_PATH="${RGRAPHD_SNAPSHOT:-}"
if [ -z "$SNAP_PATH" ]; then
  PREV=""
  for arg in "$@"; do
    if [ "$PREV" = "--snapshot" ]; then
      SNAP_PATH="$arg"
      break
    fi
    case "$arg" in
      --snapshot=*)
        SNAP_PATH="${arg#--snapshot=}"
        break
        ;;
    esac
    PREV="$arg"
  done
fi
if [ -z "$SNAP_PATH" ]; then
  SNAP_PATH="/var/lib/rgraph/data/graph.rgraph"
fi

if [ -n "${RGRAPH_SNAPSHOT_URL:-}" ]; then
  if [ ! -f "$SNAP_PATH" ] || [ "${RGRAPH_SNAPSHOT_FORCE:-0}" = "1" ]; then
    if [ -n "${RGRAPH_SNAPSHOT_SHA256:-}" ]; then
      /usr/local/bin/rgraph-fetch-dataset \
        --url "$RGRAPH_SNAPSHOT_URL" \
        --sha256 "$RGRAPH_SNAPSHOT_SHA256" \
        --out "$SNAP_PATH" \
        --rgraph /usr/local/bin/rgraph
    else
      /usr/local/bin/rgraph-fetch-dataset \
        --url "$RGRAPH_SNAPSHOT_URL" \
        --out "$SNAP_PATH" \
        --rgraph /usr/local/bin/rgraph
    fi
  fi
elif [ "${RGRAPH_AUTO_DEMO:-0}" = "1" ] && [ ! -f "$SNAP_PATH" ]; then
  echo "No snapshot found; generating 5,000-node demo snapshot -> $SNAP_PATH"
  mkdir -p -- "$(dirname -- "$SNAP_PATH")"
  /usr/local/bin/rgraph generate \
    --nodes 5000 \
    --avg-degree 6 \
    --hubs 4 \
    --seed 42 \
    --schema /etc/rgraph/schema.toml \
    --dataset demo \
    --out "$SNAP_PATH"
fi

exec /usr/local/bin/rgraphd "$@"

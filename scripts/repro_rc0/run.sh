#!/usr/bin/env bash
set -euo pipefail

# One-command runner for the v0.42.0-rc.0 Store copies / IDONTWANT factorial lab
# and forced-saturation state-machine proofs.
#
# Usage:
#   bash scripts/repro_rc0/run.sh [exp1|exp2|combo|verify|all]
#
# Requires an existing nimbledeps setup (run `make deps` once if nimbledeps/ is absent).

MODE="${1:-verify}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

if [ ! -f nimble.paths ] || [ ! -d nimbledeps/pkgs2 ]; then
  echo "nimbledeps/ not found; run 'make deps' first." >&2
  exit 1
fi

LIBP2P_SRC="$(ls -1d nimbledeps/pkgs2/libp2p-2.5.2-* 2>/dev/null | head -n 1 || true)"
if [ -z "$LIBP2P_SRC" ]; then
  echo "Expected nimbledeps/pkgs2/libp2p-2.5.2-* to exist." >&2
  exit 1
fi

NIM_BIN="$(ls -1 nimbledeps/pkgs2/nim-*/bin/nim 2>/dev/null | head -n 1 || command -v nim)"
STAGE="$ROOT/build/repro_rc0"
LOCAL_LP="$STAGE/local_libp2p"

mkdir -p "$STAGE"
rm -rf "$LOCAL_LP"
cp -a "$LIBP2P_SRC" "$LOCAL_LP"
cp scripts/repro_rc0/repro_hooks.nim "$LOCAL_LP/libp2p/repro_hooks.nim"
(cd "$LOCAL_LP" && patch -p0 --batch --quiet < "$ROOT/scripts/repro_rc0/libp2p-2.5.2-hooks.patch")

sed "s|.*pkgs2/libp2p-2\.5\.2-[^\"]*\"|--path:\"$LOCAL_LP\"|g" nimble.paths > "$STAGE/nimble.paths"

echo "Building exp_repro_rc0 with $NIM_BIN..."
"$NIM_BIN" c \
  --out:"$STAGE/exp_repro_rc0" \
  --nimcache:"$STAGE/nimcache" \
  --mm:orc \
  --threads:on \
  -p:"$ROOT" \
  -d:repro_rc0 \
  -d:metrics \
  -d:metricsTest \
  -d:chronicles_log_level=FATAL \
  -d:chronicles_line_numbers \
  -d:chronicles_runtime_filtering=on \
  -d:chronicles_sinks="textlines,json" \
  -d:chronicles_default_output_device=dynamic \
  -d:discv5_protocol_id=d5waku \
  -d:disable_rln \
  --noNimblePath $(cat "$STAGE/nimble.paths") \
  scripts/repro_rc0/exp_repro_rc0.nim

echo "Running exp_repro_rc0 $MODE..."
"$STAGE/exp_repro_rc0" "$MODE"

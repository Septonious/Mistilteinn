#!/usr/bin/env bash
# Full real-world workflow: the worker provisions a fleet of rooms across both accounts, then the
# native carrier runs a tunnel over each room and measures bandwidth + RTT at 1% packet loss.
#
#   source ./env && worker/fleet-measure.sh [vp8|datachannel] [seq|concurrent]
#
# Defaults: vp8, seq. "concurrent" boots every room's tunnel at once (the real multi-tunnel load);
# "seq" runs them one at a time for clean per-room numbers. Rooms come from worker/fleet.cjs (login
# + discovery). Each room is driven by two anonymous endpoints via the kontur_live test.
set -euo pipefail
cd "$(dirname "$0")/.."

MODE="${1:-vp8}"
SCHED="${2:-seq}"
LOSS="${KONTUR_VP8_LOSS:-1}"
BULK="${BULK_MIB:-16}"
OUT="$(mktemp -d)"
trap 'rm -rf "$OUT"' EXIT

# Reuse a fleet provisioned by a prior run (KONTUR_FLEET_JSON), else log the accounts in now.
if [ -n "${KONTUR_FLEET_JSON:-}" ] && [ -s "${KONTUR_FLEET_JSON:-}" ]; then
    echo "Reusing provisioned fleet $KONTUR_FLEET_JSON" >&2
    cp "$KONTUR_FLEET_JSON" "$OUT/fleet.json"
else
    echo "Provisioning the fleet (logging accounts in, discovering spaces)..." >&2
    node worker/fleet.cjs >"$OUT/fleet.json"
fi

echo "Building the carrier test binary (release)..." >&2
BIN=$(cargo test -p mistilteinn-carrier-sfu --test kontur_live --release --no-run --message-format=json 2>/dev/null \
    | node -e 'let d="";process.stdin.on("data",c=>d+=c).on("end",()=>{for(const l of d.split("\n")){if(!l.trim())continue;const m=JSON.parse(l);if(m.target&&m.target.name==="kontur_live"&&m.executable)process.stdout.write(m.executable)}})')
[ -x "$BIN" ] || { echo "could not locate kontur_live test binary" >&2; exit 1; }

# Measure one room; append a TSV row "account<TAB>idx<TAB>up<TAB>down<TAB>rtt<TAB>pass" to $OUT/rows.
run_one() {
    local account="$1" idx="$2" url="$3"
    local log="$OUT/room$idx.log"
    KONTUR_ROOM_URL="$url" KONTUR_MODE="$MODE" KONTUR_VP8_LOSS="$LOSS" BULK_MIB="$BULK" RUST_LOG=warn \
        timeout 150 "$BIN" --ignored --nocapture --exact two_anonymous_endpoints_relay_one_room \
        >"$log" 2>&1 || true
    local up down rtt pass
    up=$(sed -n 's/^bulk up: //p' "$log")
    down=$(sed -n 's/^bulk down: //p' "$log")
    rtt=$(sed -n 's/^tcp round trip: median \(.*\), max \(.*\)/\1 \/ \2/p' "$log")
    grep -q 'test result: ok' "$log" && pass=ok || pass=FAIL
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$account" "$idx" "${up:-—}" "${down:-—}" "${rtt:-—}" "$pass" >>"$OUT/rows"
}

mapfile -t FLEET < <(node -e '
    const f=JSON.parse(require("fs").readFileSync(process.argv[1]));
    f.forEach((r,i)=>process.stdout.write(r.account+"\t"+(i+1)+"\t"+r.url+"\n"));
' "$OUT/fleet.json")
echo "Fleet: ${#FLEET[@]} rooms. Mode=$MODE sched=$SCHED loss=${LOSS}% bulk=${BULK}MiB." >&2

: >"$OUT/rows"
if [ "$SCHED" = concurrent ]; then
    for row in "${FLEET[@]}"; do IFS=$'\t' read -r a i u <<<"$row"; run_one "$a" "$i" "$u" & done
    wait
else
    for row in "${FLEET[@]}"; do IFS=$'\t' read -r a i u <<<"$row"; run_one "$a" "$i" "$u"; done
fi

echo
printf '%-9s %-4s %-13s %-13s %-20s %s\n' ACCOUNT ROOM BULK-UP BULK-DOWN "RTT med/max" ""
sort -n -k2 "$OUT/rows" | while IFS=$'\t' read -r a i up down rtt pass; do
    printf '%-9s %-4s %-13s %-13s %-20s [%s]\n' "$a" "$i" "$up" "$down" "$rtt" "$pass"
done
echo "Done: ${#FLEET[@]} rooms at ${LOSS}% loss, $MODE, $SCHED." >&2

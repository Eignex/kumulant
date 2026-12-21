#!/usr/bin/env bash
# Print a request for inspection. Lab owns placement and repetition.
set -euo pipefail

if (( $# < 4 || $# > 6 )); then
  echo "usage: pair.sh PLATFORM/ARCH CASE_OR_OPERATION BASE_REF CANDIDATE_REF [BASE_MODE [CANDIDATE_MODE]]" >&2
  exit 2
fi
case "$1" in
  linux/x86_64|linux/arm64|mac/x86_64|mac/arm64|windows/x86_64|windows/arm64) ;;
  *) echo "Unsupported platform or architecture: $1" >&2; exit 2 ;;
esac
baseline=${5:-jvm-simd}
candidate=${6:-$baseline}
manifest=bench
for mode in "$baseline" "$candidate"; do
  case "$mode" in
    jvm-scalar|jvm-simd) ;;
    native)
      [[ $1 == linux/x86_64 ]] || { echo "Native requires linux/x86_64" >&2; exit 2; }
      manifest=native-linux-x64 ;;
    *) echo "Unsupported mode: $mode" >&2; exit 2 ;;
  esac
done

jq -n --arg platform "${1%/*}" --arg arch "${1#*/}" --arg workload "${2:?}" \
  --arg a "${3:?}" --arg b "${4:?}" --arg am "$baseline" --arg bm "$candidate" \
  --arg manifest "kumulant-bench/lab/$manifest.json" '{
    name: ("kumulant-ab-" + $platform + "-" + $arch), repository: "Eignex/kumulant",
    repeats: 3, repeatOrder: "pass",
    configs: [{label: "baseline", ref: $a, "param.mode": $am},
              {label: "candidate", ref: $b, "param.mode": $bm}],
    bench: {manifest: $manifest, request: {parameters:
      ({platform: $platform, arch: $arch} +
       (if $workload | contains("+") then {case: $workload} else {operation: $workload} end))
    }}
  }'

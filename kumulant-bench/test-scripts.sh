#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
pair=kumulant-bench/lab/pair.sh

"$pair" linux/arm64 stat+SumStat main feature |
  jq -e '.bench.manifest == "kumulant-bench/lab/bench.json" and
    .bench.request.parameters == {platform:"linux",arch:"arm64",case:"stat+SumStat"} and
    [.configs[].ref] == ["main","feature"] and [.configs[]."param.mode"] == ["jvm-simd","jvm-simd"] and
    .repeats == 3 and .repeatOrder == "pass" and (has("tags") | not)' >/dev/null

for modes in "jvm-scalar native" "native jvm-simd" "native native"; do
  read -r baseline candidate <<<"$modes"
  "$pair" linux/x86_64 bandit main main "$baseline" "$candidate" |
    jq -e --arg a "$baseline" --arg b "$candidate" '
      .bench.manifest == "kumulant-bench/lab/native-linux-x64.json" and
      .bench.request.parameters.operation == "bandit" and
      [.configs[]."param.mode"] == [$a,$b]' >/dev/null
done

if "$pair" mac/arm64 stat main feature native >/dev/null 2>&1; then exit 1; fi
if "$pair" linux/x86_64 stat main feature unknown >/dev/null 2>&1; then exit 1; fi

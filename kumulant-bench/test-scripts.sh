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

if [[ ${1:-} == --native ]]; then
  manifest=kumulant-bench/lab/native-linux-x64.json
  mapfile -t tasks < <(jq -r '.buildTasks[]' "$manifest")
  ./gradlew "${tasks[@]}"
  export LAB_WORKTREE=$PWD
  cli=("$(<kumulant-bench/build/benchmark-java)" -cp "$(jq -r '.classpath[0]' "$manifest")" "$(jq -r .main "$manifest")")
  out=$(mktemp -d "$PWD/kumulant-bench/build/native-smoke.XXXXXX")
  echo '{"parameters":{"mode":"native","case":"stat+SumStat","warmups":"0","samples":"1","target-ms":"20"}}' > "$out/request.json"
  "${cli[@]}" plan "$out/request.json" | jq -e '.cases[0]' > "$out/case.json"
  "${cli[@]}" run "$out/case.json" "$out/run"
  jq -e '.[0].benchmark == "com.eignex.kumulant.bench.UpdateThroughputBenchmark.update" and
    .[0].warmupIterations == 0' "$out/run/report/results.json" >/dev/null
  jq -e '.status == "success" and .metrics[0].name == "median_ns" and
    (.metrics[0].value | isfinite and . > 0)' "$out/run/result.json" >/dev/null
fi

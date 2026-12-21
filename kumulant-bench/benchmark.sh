#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

smoke=false
native=false
scalar=false
mode=performance
output=""
stress=""
while (($#)); do
    case "$1" in
        --output) output=${2:?--output requires a directory}; shift ;;
        --stress-order) stress=${2:?--stress-order requires an order}; shift ;;
        --smoke) smoke=true ;;
        --native) native=true ;;
        --scalar) scalar=true ;;
        --quality|--concurrency|--cases) mode=${1#--} ;;
        --help) echo 'Usage: benchmark.sh [--cases|--quality|--concurrency] [--smoke] [--scalar|--native] [--output DIR] [--stress-order N] [-- JMH/Gradle arguments]'; exit 0 ;;
        --) shift; break ;;
        *) echo "Unknown option: $1. Pass benchmark arguments after --." >&2; exit 2 ;;
    esac
    shift
done
[[ -z $stress || $stress =~ ^[1-9][0-9]*$ && $stress -gt 16 ]] || { echo 'Stress order must exceed 16.' >&2; exit 2; }
[[ $mode == performance || $# == 0 ]] || { echo 'Benchmark arguments require performance mode.' >&2; exit 2; }
if [[ $native == true ]]; then
    [[ $scalar == false && $mode != concurrency && $(uname -s)/$(uname -m) == Linux/x86_64 ]] ||
        { echo 'Native requires Linux x86_64 and uses its default backend.' >&2; exit 2; }
fi

./gradlew --quiet :kumulant-bench:prepareBenchmark >&2
build=$PWD/kumulant-bench/build
IFS= read -r java < "$build/benchmark-java"
args=(--enable-native-access=ALL-UNNAMED -Xms512m -Xmx512m "-Dbench.smoke=$smoke")
[[ $scalar == true || $native == true ]] || args+=(--add-modules=jdk.incubator.vector)
runner=("$java" "${args[@]}" -cp "$build/benchmarks/jvm/jars/kumulant-bench-jvm-jmh-JMH.jar" com.eignex.kumulant.bench.BenchmarkMainKt)
if [[ $mode == cases ]]; then exec "${runner[@]}" --cases; fi

if [[ -z $output ]]; then
    mkdir -p "$build/runs"
    output=$(mktemp -d "$build/runs/run.XXXXXX")
else
    mkdir -p "$output"
    output=$(cd "$output" && pwd)
    shopt -s nullglob dotglob
    entries=("$output"/*)
    (("${#entries[@]}" == 0)) || { echo "Output is not empty: $output" >&2; exit 2; }
fi
echo "Reports: $output"
"${runner[@]}" --quality > "$output/quality.txt" 2>&1
if [[ -n $stress ]]; then "${runner[@]}" --cholesky-stress "$stress" > "$output/stress.txt" 2>&1; fi

if [[ $native == true ]]; then
    parameters=$("${runner[@]}" --parameters)
    stats=${parameters%%$'\n'*}
    policies=${parameters#*$'\n'}
    if [[ $smoke == true ]]; then stats=SumStat; policies=MultiArmed/Thompson; fi
    tasks=(:kumulant-bench:linuxX64Test)
    [[ $mode == quality ]] || tasks+=(:kumulant-bench:linuxX64Benchmark)
    ./gradlew --console=plain "${tasks[@]}" "-Pbench.output=$output/native" "-Pbench.smoke=$smoke" \
        "-Pbench.stats=$stats" "-Pbench.policies=$policies" "$@" 2>&1 | tee "$output/benchmark.txt"
elif [[ $mode == concurrency ]]; then
    "${runner[@]}" --concurrency > "$output/concurrency.txt" 2>&1
elif [[ $mode == performance ]]; then
    "${runner[@]}" "$@" -rf json -rff "$output/results.json" 2>&1 | tee "$output/benchmark.txt"
fi

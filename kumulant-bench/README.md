# Kumulant benchmarks

Run from the repository root. Use `--smoke` to check wiring, `--quality` for numerical checks
and `--concurrency` for concurrent updates and merges.

```bash
kumulant-bench/benchmark.sh --smoke
kumulant-bench/benchmark.sh --cases
```

## Compare two pushed refs

Choose a case from `--cases` or use its prefix before `+` for the whole operation.
[pair.sh](lab/pair.sh) prints a request for [Eignex Lab](https://lab.eignex.com).

```bash
kumulant-bench/lab/pair.sh linux/x86_64 stat+SumStat main my-branch > pair.json
job=$(lab run pair.json | jq -er .id) &&
  lab wait "$job" && lab cases "$job" --paired
```

Append one mode for both refs or one per ref. Choose `jvm-simd` (default), `jvm-scalar`
or `native` (Linux x86_64). Lower `median_ns` is faster. Divide by
`details.operationsPerInvocation` for time per update or bandit round.

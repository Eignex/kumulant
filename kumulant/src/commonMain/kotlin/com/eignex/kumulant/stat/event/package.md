# Package com.eignex.kumulant.stat.event

Stats whose output is discrete-temporal in shape: last-seen timestamps,
level crossings, and run lengths.
They share the streaming-stats discipline but their results carry counts
of state changes and timestamps rather than numeric aggregates.

## Picking an event stat

| Stat | Result | Question |
|------|--------|----------|
| [RunLengthStat] | [RunLengthResult] | What's the current and longest consecutive truthy-run length? |
| [CrossingStat] | [CrossingResult] | How often does the input cross a configured level? |
| [RecencyStat] | [RecencyResult] | How long since the most recent observation? |

## When to reach for what

- **RunLengthStat** for the classic "longest streak" diagnostic. Truthy
  means a nonzero, non-NaN value, so feeding it the output of a
  predicate produces consecutive-match-count metrics. Tracks both the
  current run and the longest observed run.

- **CrossingStat** when the useful signal is "how active is this around
  a threshold"; zero-crossings of a centred series, threshold-touch
  counts on an SLO, transitions through any level. Reports up-crossings
  and down-crossings separately.

- **RecencyStat** for staleness checks and last-error-seen monitors.
  Compose with [com.eignex.kumulant.schema.ops.filter] on the spec side for
  "time since the last matching event" diagnostics. The result reads
  elapsed time at snapshot time, not at update time, so a stale stream
  still reports a growing elapsed time even without new updates.

## Compose patterns

- `Mean.transform(ifThenElse(X gt threshold, 1.0, 0.0)).windowed(window)`
  for windowed fraction-meeting-threshold (SLO compliance).
- `RunLength.filter(predicate)` for "longest consecutive run satisfying
  a predicate".
- `Recency.filter(predicate)` for "time since last matching event".

## Merge

[CrossingStat] adds the crossing counts from each shard. [RecencyStat] takes
the latest observation timestamp. [RunLengthStat] concatenates runs in merge
order, joining the trailing and leading runs across each boundary.

## Concurrency

[CrossingStat] and [RecencyStat] use independent atomic cells in concurrent
modes. [RunLengthStat] serializes updates, merges, and reads under one lock
in every concurrent mode.

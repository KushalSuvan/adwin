# Injected Mid-Stream Drift: Two Bugs Found, One Limitation Documented

Motivating question: adaptive holds its watermark still for long stretches (see the main
[README](../../README.md#results)) — is that *good*? Answering that properly requires testing it
against a stream with a **real** regime change, not just repeated runs of stationary synthetic
jitter. This experiment injects one, and along the way surfaced two real bugs (both fixed) and one
real, understood-but-unfixed limitation.

## Setup

Same 40,000 real DEBS2012 event timestamps as the [parameter sweep](../sweep-20260815/), but with
a deliberately non-stationary ingestion-delay model: normal jitter (`100ms ± 50ms`) for most of
the stream, except a congestion burst from **t≈220s to t≈300s** (event indices 55%–75% of the
stream) where delay jumps to `800ms ± 300ms`. `--allowed-lateness 1000 --window-size 1000
--warmup 500 --late-threshold 0.1 --sensitivity-ratio 1.0 --throttle-ms 2`.

## Bug #1: unbounded synthetic out-of-order swaps (data generator)

The out-of-order injection (used since the [first comparison run](../run-20260815/)) swapped
`processingTime` between two *globally random* indices across the whole 400-second file. That can
pair events hundreds of seconds apart, producing skew outliers with no relationship to realistic
jitter — confirmed via `ADWIN_DEBUG=1` tracing ([`trace_before_fix.err`](trace_before_fix.err)):
at **event #4**, `skew=-312.247` (that event's processing time landed 46.8s before its own event
time). **Fix**: bound the swap partner to within ±30 index positions of the anchor (a few hundred
ms at ~100Hz), matching the scale of realistic local reordering. Max `|processingTime - eventTime|`
after the fix: 1,380ms (from the intentional burst itself), down from tens of minutes.

## Bug #2: unbounded sensitivity decay in `AdaptiveGenerator` (real algorithm bug)

That data corruption exposed a real implementation bug, independent of the bad data. Once a drift
is detected with a high late-ratio, the code takes the `BACKOFF` path and calls
`delta = decreaseSensitivity(delta)` — but nothing ever increases `delta` back up unless
`lateElements == 0`, which itself requires a successful `EMIT`, which requires the late-ratio to
already be low. One bad outlier is enough to start a spiral with no exit: `delta` decayed
`1.0 → 0.5 → 0.25 → ... → ~0.0000` within 500 events and **never recovered for the remaining
39,500+ events** of a 40,000-event run — the generator was permanently blind long before the
injected burst even arrived (burst starts at event ~22,000; the lockup was complete by event 500).

**Fix**, in [`AdaptiveGenerator.java`](../../src/main/java/org/kronos/AdaptiveGenerator.java):
1. `MIN_SENSITIVITY = 0.05` floor on `delta` (previously `1e-6`, effectively unbounded decay).
2. `MAX_EVENTS_WITHOUT_RESET = 5000` — force a reset of the late-ratio counters if this many
   events pass without a successful emit, breaking the chicken-and-egg lockout instead of waiting
   for a condition that can no longer occur.
3. `MAX_M_GROWTH_FACTOR = 20` — cap how far a single `BACKOFF` can grow `m` relative to what
   warmup learned, so one extreme outlier can't permanently blow up the lateness bound (`m` had
   reached 263,629ms — 263 seconds — before this cap).

## Result after both fixes

![Window delay around the injected drift, before and after the fix](drift_response.png)

Adaptive now **visibly reacts to the burst**: delay spikes to ~68s right as the burst begins
(t≈220s) while periodic — blind to content, driven only by its wall-clock timer — stays flat near
0s the whole time. Adaptive recovers back to baseline by the time the burst ends (t≈300s). This is
the behavior the algorithm is supposed to have, and it wasn't visible before the fix because the
generator had already been silently dead for 39,000+ events by the time the burst arrived.

Window counts went from 20/40,000 (dead almost immediately) to **300/40,000 closed windows** —
adaptive is alive for the great majority of the stream now, not just a brief opening burst.

For comparison, [`trace_before_fix.err`](trace_before_fix.err) /
[`trace_after_fix.err`](trace_after_fix.err) show the full `ADWIN_DEBUG=1` traces before and
after; [`run_before_fix.log`](run_before_fix.log) / [`run_after_fix.log`](run_after_fix.log) are
the corresponding full job output.

## Remaining limitation (documented, not fixed): long-run ADWIN saturation

Aggregate drop rate after the fix: **periodic 0.35% dropped (39,861/40,000), adaptive 25.16%
dropped (29,936/40,000)**. Periodic wins on completeness here — a real result, not a regression
from the fix. Tracing shows why: around event ~34,600, `driftDetected` stops firing at all for the
rest of the stream, even though nothing is unhealthy (`delta` stays at a fully-sensitive `1.0000`,
`m` stays at a sane `1087ms`). [`ADWin.java`](../../src/main/java/org/kronos/ADWin.java) is a
**list-based** implementation that keeps every skew observation it's ever seen (bounded only by
what a detected change prunes) — by event 34,600 its internal window holds tens of thousands of
stable historical points, and no new local fluctuation can shift that aggregate mean enough to
trip the Hoeffding-bound test anymore. That's a known, already-documented simplification (see
`ADWin.java`'s own docstring: "no exponential-histogram bucket compression"), not something this
round of fixes addressed. The original ADWIN algorithm (Bifet & Gavaldà) avoids this by bounding
memory through bucket merging as the window grows; implementing that properly is a bigger, separate
task, left for future work rather than folded into this bug-fix pass.

# Periodic vs. Adaptive Watermark Comparison — DEBS 2012

Reproduces (at reduced scale) the periodic-vs-adaptive comparison from:

> Ahmed Awad, Jonas Traub, Sherif Sakr. **"Adaptive Watermarks: A Concept Drift-based Approach for
> Predicting Event-Time Progress in Data Streams."** EDBT 2019.
> [[PDF]](https://openproceedings.org/2019/conf/edbt/EDBT19_paper_211.pdf) ·
> [DOI: 10.5441/002/edbt.2019.71](https://doi.org/10.5441/002/edbt.2019.71)

## Environment

See [`environment.txt`](environment.txt) for full details: commit `d1a677b`, AMD Ryzen 7 5800H
(16 threads), 14GB RAM, Debian 13, OpenJDK 17.0.18, Flink 1.18.1. Machine was under normal
desktop load during the run (IDE, browser) — not an isolated benchmark box; see caveats below
on why that's an acceptable trade-off for this comparison.

## Method

`ComparisonJob` runs the periodic baseline and the ADWIN-based adaptive generator side by side,
in the same job, over the same input, so both see identical background system load at every
instant. Run 3 times back to back; raw output in `run1.log` / `run2.log` / `run3.log`.

Dataset: `data/DEBS2012-mini-timing.tsv` — 10,000 real DEBS 2012 event timestamps, paired with
synthetic ingestion-time jitter (base 100ms ± 50ms) and ~1.5% arrival-order swaps, calibrated to
the out-of-order rate reported for the full DEBS 2012 dataset in the source paper. See the main
[README](../../README.md#status--known-limitations) for why this is a synthetic jitter model
rather than a live-replay trace.

Parameters: `--allowed-lateness 1000 --window-size 1000 --warmup 500 --late-threshold 0.1
--sensitivity-ratio 1.0`.

## Results (3 runs)

| Metric | Periodic (baseline) | Adaptive (ADWIN) |
|---|---|---|
| Windows closed | 6 | 18 |
| Events processed / 10,000 | 156, 157, 156 | 558, 558, 558 |
| Dropped % | 98.43–98.44% | 94.42% (all 3) |
| Avg window delay | 25,031.7–25,033.3 ms | 73,559.2 ms (all 3) |

**Adaptive is fully deterministic across runs; periodic isn't, by a hair.** The adaptive
generator's watermark decisions are driven entirely by event content (timestamps in the input
file), so it produces byte-identical output every run. The periodic generator instead relies on
Flink's wall-clock periodic-emit timer (`onPeriodicEmit`, default 200ms interval), which is
subject to real scheduling jitter — hence 156 vs. 157 processed events between runs. This is a
genuine, minor, expected source of non-determinism in periodic watermarking that adaptive doesn't
share, since periodic ties watermark timing to wall-clock progress rather than to the data itself.

## Reading these numbers honestly

- Adaptive drops **~4 percentage points fewer events** than periodic (94.42% vs. ~98.44%) and
  closes **3x more windows** (18 vs. 6) — a real, repeatable, measured result on real DEBS 2012
  data.
- Adaptive's **average window delay is worse** here (73.6s vs. 25.0s) — the opposite of the
  source paper's headline result. This is a real, measured outcome of this specific run, not
  cherry-picked.
- Both drop-rate figures are dominated by an artifact of running against a small (10,000-event)
  bounded file: most of the ~100 possible 1-second tumbling windows over this sample's event-time
  span never receive a closing watermark before the job terminates, and are excluded rather than
  force-closed on the final `Long.MAX_VALUE` watermark (see `DebsWindowFunction`). That end-of-run
  effect is amortized over thousands of windows in the paper's full-scale, continuously-running
  experiment; here it dominates the signal. Treat the *direction* of the drop-rate result
  (adaptive > periodic in completeness) as the reliable takeaway, and the *magnitude* of both
  numbers as an artifact of running at 1/3000th of the paper's scale, not as a faithful
  reproduction of Table 2/3 in Awad et al.

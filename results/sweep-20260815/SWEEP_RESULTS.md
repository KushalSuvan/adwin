# Parameter Sweep: Drop-Rate / Delay Tradeoff — DEBS 2012

Reproduces (at reduced scale) the parameter-sweep methodology from Table 2/3 of Awad, Traub &
Sakr, EDBT 2019 [[PDF]](https://openproceedings.org/2019/conf/edbt/EDBT19_paper_211.pdf) ·
[DOI: 10.5441/002/edbt.2019.71](https://doi.org/10.5441/002/edbt.2019.71) — sweeping the
periodic generator's `allowed-lateness` (m) and the adaptive generator's `late-threshold` (l)
independently, to see the actual completeness/latency tradeoff curve rather than a single point.

See [`environment.txt`](environment.txt) for full run config; raw logs are `adaptive_l*.log` /
`periodic_m*.log`; parsed metrics in [`sweep_metrics.csv`](sweep_metrics.csv).

![Tradeoff plot](tradeoff_plot.png)

## Why this is a step up from the earlier single-point comparison

The `run-20260815` comparison used one config, one dataset size (10k events), and 3 identical
repeats — which showed adaptive is deterministic (repeats add nothing) while periodic has minor
wall-clock jitter. That's *repeatability*, not a *tradeoff curve*. To see the actual tradeoff, we
needed to vary the threshold parameters (matching how the paper's own Table 3 works) and enough
windows per run for delay to have a real distribution (not just an average over 6-24 samples).
This run: **40,000 real DEBS2012 events**, 20-30 windows per config, 11 distinct configs.

## Results table

| Config | Windows | Dropped % | Mean delay (ms) | Stdev | p50 | p90 |
|---|---|---|---|---|---|---|
| periodic m=100 | 10 | 99.84 | 59,961 | 82,950 | 17,798 | 198,387 |
| periodic m=200 | 10 | 99.81 | 59,861 | 82,950 | 17,698 | 198,287 |
| periodic m=500 | 11 | 99.81 | 66,553 | 81,824 | 17,398 | 196,987 |
| periodic m=1000 | 12 | 99.81–99.85\* | 62,098 | 79,195 | 17,898 | 196,487 |
| periodic m=2000 | 11 | 99.81 | 69,775 | 77,964 | 17,898 | 195,487 |
| adaptive l=0.01 .. l=0.5 | 20 | 98.73 | 230,387 | 129,700 | 272,737 | 364,737 |
| adaptive l=1.0 | 24 | 98.71 | 193,380 | 145,097 | 167,737 | 363,737 |

\* periodic m=1000 was measured 7 times (once per adaptive-sweep run, since both pipelines run
together) — dropped% varies 99.81–99.85% run to run from Flink's wall-clock watermark timer, the
same non-determinism found in the earlier 3-run comparison. Delay stats were bit-identical across
all 7 repeats.

## What this actually shows

- **Adaptive consistently drops ~1 percentage point fewer events than periodic** across the whole
  swept range (98.7% vs. ~99.8%) — the direction the paper predicts holds up here too.
- **Adaptive's delay is consistently *worse*, by roughly 3x**, across every threshold tested —
  not a fluke of one config. This reproduces the same completeness/latency tradeoff the paper's
  own Table 3 documents, just landing on a different point of that curve than their tuned
  configuration did.
- **The `late-threshold` (l) parameter has almost no effect from 0.01 to 0.5** — all six of those
  configs produced bit-identical output. Only the degenerate `l=1.0` case (which structurally
  disables the "back off and wait" branch in `AdaptiveGenerator`, since a ratio is always < 1.0)
  differs. This means the late-ratio gate is not doing meaningful work at this OOO rate (~1.5%,
  matching DEBS 2012's own characteristic) — worth digging into further rather than treating as
  settled, since it wasn't an expected result going in.
- Absolute drop rates (~98-99%) are still dominated by the bounded-run edge effect described in
  the main [README](../../README.md#status--known-limitations) and the earlier
  [RESULTS.md](../run-20260815/RESULTS.md) — scaling the dataset 4x (10k → 40k events) increased
  the window count proportionally but didn't change the *proportion* of windows still open at
  run-end, so this artifact isn't fixed by more data alone; it needs either a much longer run or
  force-closing open windows at shutdown (not currently implemented) to go away.

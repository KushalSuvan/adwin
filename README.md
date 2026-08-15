# Adwin — Adaptive Watermarks for Event-Time Stream Processing

Watermark generation in event-time stream processing decides when a system is willing to say *"no more data older than this timestamp is coming."* Get it wrong and you either wait forever for stragglers, or you silently drop late data. Most engines (Flink included) generate watermarks **periodically**, with a fixed maximum-lateness bound chosen up front — a bound that has no way to react if the stream's arrival characteristics change mid-run.

This project reimplements and evaluates an **adaptive** alternative: treat the drift in a stream's arrival delay as a *concept drift* problem, borrowed straight from streaming machine learning, and use [ADWIN](https://link.springer.com/chapter/10.1007/978-3-540-73173-9_11) (Bifet & Gavaldà, SDM 2007) to decide *when* a new watermark is warranted and *what value* it should take — no fixed period, no a priori tuning.

It follows the design in:

> Ahmed Awad, Jonas Traub, Sherif Sakr. **"Adaptive Watermarks: A Concept Drift-based Approach for Predicting Event-Time Progress in Data Streams."** EDBT 2019. [[PDF]](https://openproceedings.org/2019/conf/edbt/EDBT19_paper_211.pdf) · [DOI: 10.5441/002/edbt.2019.71](https://doi.org/10.5441/002/edbt.2019.71)

> Built during a research-lab internship, as an assignment for **DAS 736 — Streaming Data Systems**. Scope and direction were largely self-driven from the paper — the lab's larger goal for this work wasn't fully specified to me at the time.

---

## Why this is hard

```mermaid
flowchart LR
    subgraph Source["Manufacturing sensor stream (DEBS 2012)"]
        E1["e1 (te=95)"]
        E2["e2 (te=97)"]
        E3["e3 (te=94, late!)"]
    end

    E1 --> W["Windowed Aggregation"]
    E2 --> W
    E3 -.late arrival, after watermark.-> Dropped["❌ dropped"]

    W --> R["Window result"]

    style Dropped fill:#5a1f1f,stroke:#a33,color:#fff
    style W fill:#1f3a5a,stroke:#3a6ea5,color:#fff
```

A watermark is a promise. Too aggressive (tight lateness bound) → low latency, but real data arriving after the promise gets dropped. Too conservative (generous lateness bound) → nothing gets dropped, but every window waits needlessly long to fire. **Periodic generation picks one point on that trade-off and never moves.** The stream doesn't know that.

---

## Two generators, one pipeline

```mermaid
flowchart TB
    FS["FileSource\n(DEBS 2012 sensor events)"] --> Parse["Parse → Event\n(eventTime, processingTime)"]
    Parse --> Throttle["ThrottleMap\n(paced ingestion)"]
    Throttle --> WM{{"Watermark Strategy"}}

    WM -->|baseline| Periodic["PeriodicGenerator\nwatermark = maxSeen − m\nfixed period"]
    WM -->|adaptive| Adaptive["AdaptiveGenerator\nADWIN-gated emission"]

    Periodic --> Win1["Tumbling Event-Time Window"]
    Adaptive --> Win2["Tumbling Event-Time Window"]

    Win1 --> Res1["WindowResult\n(count, delay)"]
    Win2 --> Res2["WindowResult\n(count, delay)"]

    style Periodic fill:#3a3a1f,stroke:#a5943a,color:#fff
    style Adaptive fill:#1f3a2e,stroke:#3aa56e,color:#fff
```

Both generators consume the same event stream side by side (`ComparisonJob`), so their windowed output — count and delay per window — can be measured directly against each other.

---

## Inside the adaptive generator

The core idea: watch the **skew** between when an event was generated (`event time`) and when it arrived (`processing time`). Feed that skew into ADWIN. When ADWIN flags a distributional change (drift), that's the system's cue that the *current* watermark assumption no longer fits the stream — but only act on it if doing so wouldn't let too much of the stream through late.

```mermaid
flowchart TD
    Start(["New event e"]) --> Warmup{"still warming up?"}
    Warmup -->|yes| LearnM["m ← max(m, skew)\nkeep warming up"]
    LearnM --> Start

    Warmup -->|no| Skew["skew = (processingTime − eventTime) / m"]
    Skew --> Drift{"ADWIN: drift\ndetected?"}

    Drift -->|no| Late{"eventTime < watermark?"}
    Late -->|yes| CountLate["lateElements++"]
    Late -->|no| Start
    CountLate --> Start

    Drift -->|yes| Ratio{"lateElements / totalElements\n< late threshold l ?"}
    Ratio -->|yes, safe to emit| Emit["watermark = maxTimestamp − m\nemit(watermark)\nreset counters"]
    Ratio -->|no, too risky| Backoff["grow m, relax sensitivity δ\n(no watermark yet)"]

    Emit --> Start
    Backoff --> Start

    style Drift fill:#3a2e1f,stroke:#a5763a,color:#fff
    style Emit fill:#1f3a2e,stroke:#3aa56e,color:#fff
    style Backoff fill:#3a1f1f,stroke:#a53a3a,color:#fff
```

This is [`Algorithm 1`](https://openproceedings.org/2019/conf/edbt/EDBT19_paper_211.pdf) from the paper, implemented across three classes:

| Class | Role |
|---|---|
| [`ADWin.java`](src/main/java/org/kronos/ADWin.java) | List-based ADWIN drift detector — maintains a window of skew observations, checks every split point against a Hoeffding-bound cut threshold |
| [`AdaptiveGenerator.java`](src/main/java/org/kronos/AdaptiveGenerator.java) | Wires ADWIN into Flink's `WatermarkGenerator` interface: warmup phase, drift-gated + late-ratio-gated emission, sensitivity adjustment |
| [`PeriodicGenerator.java`](src/main/java/org/kronos/PeriodicGenerator.java) | The rigid baseline it's measured against — standard bounded out-of-orderness, fixed period |

---

## Running it

```bash
mvn package -DskipTests

java --add-opens java.base/java.util=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED \
  -cp target/flink-adaptive-1.0-SNAPSHOT.jar org.kronos.ComparisonJob \
  --input data/DEBS2012-mini.txt \
  --allowed-lateness 1000 \
  --window-size 1000 \
  --warmup 500 \
  --late-threshold 0.1 \
  --sensitivity-ratio 1.0
```

Both pipelines run in the same job, printing `PERIODIC-*` and `ADAPTIVE-*` prefixed results so they can be diffed directly.

Input is the [DEBS 2012 Grand Challenge](https://debs.org/grand-challenges/2012/) manufacturing-equipment sensor dataset — tab-separated, ISO-8601 event timestamp in the first column.

---

## Results

Watermarks aren't just a config value — they're a *process*, unfolding differently over the life
of a stream depending on which generator is driving them. Periodic ticks forward in small, steady
steps on a wall-clock timer. Adaptive sits still, then leaps — only moving when ADWIN confirms a
real drift and the late-ratio gate says it's safe to:

<p align="center">
  <img src="docs/img/watermark_progression.gif" alt="Animated comparison of periodic (steady small ticks) vs adaptive (rare, large leaps) watermark progression over event time" width="640">
</p>

That difference in *how* the watermark moves is what drives the tradeoff below — measured across
an 11-config parameter sweep on 40,000 real DEBS 2012 events (full methodology and raw logs in
[`results/sweep-20260815/SWEEP_RESULTS.md`](results/sweep-20260815/SWEEP_RESULTS.md)):

<p align="center">
  <img src="docs/img/tradeoff_dark.png" alt="Scatter plot of dropped percent vs average window delay for periodic and adaptive watermark generators, with error bars" width="640">
</p>

<p align="center">
  <img src="docs/img/window_delay_dark.png" alt="Line chart of mean, median, and p90 window delay for each of 11 swept configurations" width="720">
</p>

Adaptive drops consistently fewer events than periodic across the whole swept range, at the cost
of consistently higher delay — the same completeness/latency tradeoff the source paper's Table 3
describes, just landing on a different point of the curve. One unexpected finding surfaced by the
sweep: the `late-threshold` parameter barely matters between `l=0.01` and `l=0.5` (bit-identical
output across all six) — flagged as an open question in the write-up rather than smoothed over.

A separate 3-run repeatability check ([`results/run-20260815/RESULTS.md`](results/run-20260815/RESULTS.md))
found that **adaptive is fully deterministic run-to-run**, while **periodic has minor jitter** —
because periodic's watermark timing is tied to Flink's wall-clock timer, not the data itself.

Does adaptive actually *react* to real change, or just stay conservatively still? Testing that
properly meant injecting one — a mid-stream congestion burst into an otherwise-stationary stream
([`results/drift-20260815/DRIFT_RESULTS.md`](results/drift-20260815/DRIFT_RESULTS.md)). Along the
way this surfaced and fixed two real bugs (an unbounded synthetic out-of-order swap that produced
unrealistic outliers, and a sensitivity-decay lockout in `AdaptiveGenerator` with no recovery
path), plus documented one real, unfixed limitation (the list-based `ADWin` eventually saturates
on long streams and stops detecting further drift). After both fixes:

<p align="center">
  <img src="results/drift-20260815/drift_response.png" alt="Line chart of window delay over time for periodic and adaptive around an injected congestion burst, showing adaptive spiking in reaction to the burst while periodic stays flat" width="720">
</p>

Adaptive visibly spikes in reaction to the burst (periodic, blind to content, doesn't react at
all) and recovers back to baseline once the burst ends — the mechanism working as intended, once
it wasn't already dead from an earlier bug.

---

## Status & known limitations

This is a lab/coursework reproduction, not a polished benchmark suite — worth being upfront about where it currently falls short of the paper's own results:

- **No live replay.** The paper's numbers come from streaming DEBS 2012 over TCP with the organizers' generator, so arrival delay genuinely drifts over time — that's the actual signal ADWIN is built to catch. Running against a static file means processing-time jitter has to be synthesized rather than observed, which understates how much the adaptive approach can help.
- **Scale.** Experiments here run against a several-thousand-line slice of the dataset, not the full 32M-tuple stream, so end-of-run edge effects (windows still open when the job terminates) weigh much more heavily on the metrics than they would over a long continuous run.
- **Single-node, `parallelism(1)`.** No distributed-state or checkpointing concerns explored yet.

None of that changes the core result that matters for this assignment: the adaptive generator's watermark decisions do respond to the stream's own timing, where the periodic one is blind to it by construction.

---

## Repository layout

```
src/main/java/org/kronos/
├── Event.java                # (eventTime, processingTime) record
├── WindowResult.java          # (windowStart, windowEnd, count, delay)
├── ADWin.java                 # ADWIN concept-drift detector
├── PeriodicGenerator.java     # baseline: fixed-period bounded-out-of-orderness
├── AdaptiveGenerator.java     # ADWIN-gated adaptive watermark generator
├── DebsWindowFunction.java    # tumbling-window aggregation + delay reporting
├── ThrottleMap.java           # paces ingestion to simulate live arrival
├── PeriodicJob.java           # single-pipeline baseline job
└── ComparisonJob.java         # runs periodic + adaptive side by side
```

package org.kronos;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;

/**
 * Adaptive watermark generator implementing Algorithm 1 of
 * Awad, Traub &amp; Sakr, "Adaptive Watermarks: A Concept Drift-based
 * Approach for Predicting Event-Time Progress in Data Streams" (EDBT 2019).
 *
 * Watermarks are emitted from {@link #onEvent} the moment a drift is
 * detected and the late-arrival ratio since the last watermark is still
 * under {@code lateThreshold}; otherwise the skewness estimate {@code m} is
 * grown and the detector's sensitivity is relaxed.
 */
public class AdaptiveGenerator implements WatermarkGenerator<Event> {

    // Floor on the sensitivity multiplier. Without a floor, repeated BACKOFFs drive it toward 0,
    // which pushes ADWIN's detection threshold toward infinity -- once that happens the generator
    // can never detect a drift again (confirmed via ADWIN_DEBUG tracing: delta collapsed to ~0
    // within ~500 events after one outlier skew value and never recovered for the rest of a
    // 40,000-event run). 0.05 keeps detection possible while still letting sensitivity relax.
    private static final double MIN_SENSITIVITY = 0.05;

    // If this many events pass since the last successful emit without one happening, force a
    // reset of the late-ratio counters. Recovery from a bad patch otherwise requires lateElements
    // to hit exactly 0, which itself requires a successful emit -- a chicken-and-egg lockout that
    // let one early outlier permanently starve emission for the rest of a run in testing.
    private static final long MAX_EVENTS_WITHOUT_RESET = 5000;

    // Cap how far a single BACKOFF can grow m relative to what warmup learned, so one extreme
    // outlier (e.g. a bad out-of-order swap pairing far-apart events) can't permanently blow up
    // the watermark lateness bound to an unrealistic value.
    private static final long MAX_M_GROWTH_FACTOR = 20;

    private final long warmupLimit;   // w
    private final double lateThreshold; // l
    private final double sensitivityChangeRatio; // delta_sub_delta

    private final ADWin adWin;

    private long warmupCount = 0;
    private long m = 0;
    private long mCeiling = Long.MAX_VALUE;

    private long lateElements = 0;
    private long totalElements = 0;
    private long eventsSinceReset = 0;

    private double delta = 1.0;
    private long maxTimestamp = Long.MIN_VALUE;
    private long watermark = Long.MIN_VALUE;

    public AdaptiveGenerator(long warmupLimit, double lateThreshold, double sensitivityChangeRatio) {
        this.warmupLimit = warmupLimit;
        this.lateThreshold = lateThreshold;
        this.sensitivityChangeRatio = sensitivityChangeRatio;
        this.adWin = new ADWin(delta);
    }

    private long debugEventCount = 0;
    private static final boolean DEBUG = "1".equals(System.getenv("ADWIN_DEBUG"));

    @Override
    public void onEvent(Event event, long eventTimestamp, WatermarkOutput output) {
        long processingTime = event.processingTime;
        long eventTime = event.eventTime;

        maxTimestamp = Math.max(maxTimestamp, eventTime);

        if (warmupCount < warmupLimit) {
            m = Math.max(m, processingTime - eventTime);
            warmupCount++;
            if (warmupCount == warmupLimit) {
                mCeiling = Math.max(1, m) * MAX_M_GROWTH_FACTOR;
            }
            return;
        }

        totalElements++;
        eventsSinceReset++;
        debugEventCount++;

        double skew = m == 0 ? 0.0 : (double) (processingTime - eventTime) / m;
        boolean driftDetected = adWin.driftDetected(skew, delta);

        if (DEBUG && (debugEventCount % 500 == 0)) {
            System.err.printf("DBG evt=%d eventTime=%d skew=%.3f drift=%b m=%d delta=%.4f lateEl=%d totalEl=%d watermark=%d%n",
                    debugEventCount, eventTime, skew, driftDetected, m, delta, lateElements, totalElements, watermark);
        }

        if (driftDetected) {
            if (DEBUG) {
                System.err.printf("DBG DRIFT evt=%d eventTime=%d skew=%.3f m=%d delta=%.4f lateEl=%d totalEl=%d lateRatio=%.4f%n",
                        debugEventCount, eventTime, skew, m, delta, lateElements, totalElements,
                        totalElements == 0 ? -1 : (double) lateElements / totalElements);
            }

            if (lateElements == 0) {
                delta = increaseSensitivity(delta);
            }

            double lateRatio = (double) lateElements / totalElements;

            if (lateRatio < lateThreshold) {
                watermark = maxTimestamp - m;
                output.emitWatermark(new Watermark(watermark));
                if (DEBUG) {
                    System.err.printf("DBG EMIT evt=%d watermark=%d m=%d%n", debugEventCount, watermark, m);
                }
                lateElements = 0;
                totalElements = 0;
                eventsSinceReset = 0;
            } else {
                m = Math.min(mCeiling, Math.max(m, processingTime - eventTime));
                delta = decreaseSensitivity(delta);
                if (DEBUG) {
                    System.err.printf("DBG BACKOFF evt=%d newM=%d newDelta=%.4f%n", debugEventCount, m, delta);
                }
            }
        } else {
            if (eventTime < watermark) {
                lateElements++;
            }
        }

        // Without this, a late-ratio that never drops below lateThreshold locks the generator
        // out of ever emitting again: recovery normally only happens via a successful emit
        // (which resets the counters), but a successful emit requires the ratio to already be
        // low -- a chicken-and-egg deadlock confirmed via ADWIN_DEBUG tracing (lateRatio pinned
        // at ~0.98 for 35,000+ consecutive events after one bad early outlier). Forcing a
        // periodic reset gives the generator a fresh window to reassess instead of staying
        // permanently poisoned by a patch that's aged out of relevance.
        if (eventsSinceReset >= MAX_EVENTS_WITHOUT_RESET) {
            if (DEBUG) {
                System.err.printf("DBG FORCE-RESET evt=%d lateEl=%d totalEl=%d%n", debugEventCount, lateElements, totalElements);
            }
            lateElements = 0;
            totalElements = 0;
            eventsSinceReset = 0;
        }
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        // Watermarks are emitted eagerly in onEvent when a drift is confirmed;
        // there is no fixed period to re-emit on here.
    }

    private double increaseSensitivity(double delta) {
        return Math.min(1.0, delta * (1.0 + sensitivityChangeRatio));
    }

    private double decreaseSensitivity(double delta) {
        return Math.max(MIN_SENSITIVITY, delta / (1.0 + sensitivityChangeRatio));
    }
}

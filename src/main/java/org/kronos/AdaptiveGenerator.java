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

    private final long warmupLimit;   // w
    private final double lateThreshold; // l
    private final double sensitivityChangeRatio; // delta_sub_delta

    private final ADWin adWin;

    private long warmupCount = 0;
    private long m = 0;

    private long lateElements = 0;
    private long totalElements = 0;

    private double delta = 1.0;
    private long maxTimestamp = Long.MIN_VALUE;
    private long watermark = Long.MIN_VALUE;

    public AdaptiveGenerator(long warmupLimit, double lateThreshold, double sensitivityChangeRatio) {
        this.warmupLimit = warmupLimit;
        this.lateThreshold = lateThreshold;
        this.sensitivityChangeRatio = sensitivityChangeRatio;
        this.adWin = new ADWin(delta);
    }

    @Override
    public void onEvent(Event event, long eventTimestamp, WatermarkOutput output) {
        long processingTime = event.processingTime;
        long eventTime = event.eventTime;

        maxTimestamp = Math.max(maxTimestamp, eventTime);

        if (warmupCount < warmupLimit) {
            m = Math.max(m, processingTime - eventTime);
            warmupCount++;
            return;
        }

        totalElements++;

        double skew = m == 0 ? 0.0 : (double) (processingTime - eventTime) / m;
        boolean driftDetected = adWin.driftDetected(skew, delta);

        if (driftDetected) {
            if (lateElements == 0) {
                delta = increaseSensitivity(delta);
            }

            double lateRatio = (double) lateElements / totalElements;

            if (lateRatio < lateThreshold) {
                watermark = maxTimestamp - m;
                output.emitWatermark(new Watermark(watermark));
                lateElements = 0;
                totalElements = 0;
            } else {
                m = Math.max(m, processingTime - eventTime);
                delta = decreaseSensitivity(delta);
            }
        } else {
            if (eventTime < watermark) {
                lateElements++;
            }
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
        return Math.max(1e-6, delta / (1.0 + sensitivityChangeRatio));
    }
}

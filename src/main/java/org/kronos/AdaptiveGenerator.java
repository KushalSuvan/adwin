package org.kronos;

import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;

public class AdaptiveGenerator 
    implements WatermarkGenerator<Event> {

    private long maxTimestampSeen = Long.MIN_VALUE;

    private long m = 0;
    private long warmupCount = 0;
    private final long warmupLimit;

    private long lateElements = 0;
    private long totalElements = 0;


    private long currentWatermark = Long.MIN_VALUE;

    private final double lateThreshold; // l


    public AdaptiveGenerator(long warmupLimit, double lateThreshold) {
        this.warmupLimit = warmupLimit;
        this.lateThreshold = lateThreshold;
    }


    @Override
    public void onEvent(Event event, long eventTimestamp, WatermarkOutput output) {
        
        long processeingTime = System.currentTimeMillis();
        long eventTime = event.eventTime;

        maxTimestampSeen = Math.max(maxTimestampSeen, eventTime);

        long skew = processeingTime - eventTime;

        // --------------------------
        // WARMUP PHASE
        // --------------------------

        if (warmupCount < warmupLimit) {
            warmupCount++;
            m = Math.max(m, skew);
            return;
        }

        totalElements++;

        // Detect if late
        if (eventTime < currentWatermark) {
            lateElements++;
        }

        boolean driftDetected = driftCondition();

        if (driftDetected) {
            double lateRatio = (double) lateElements / totalElements;

            if (lateRatio < lateThreshold) {

            }
        }
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'onPeriodicEmit'");
    }

    private boolean driftCondition() {
        return totalElements % 500 == 0 && totalElements > 0;
    }
    
}

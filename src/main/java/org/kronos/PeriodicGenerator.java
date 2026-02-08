package org.kronos;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;

public class PeriodicGenerator implements WatermarkGenerator<Event> {
    
    private final long maxOutOfOrderness;
    private long maxTimestampSeen = Long.MIN_VALUE;

    public PeriodicGenerator(long maxOutOfOrderness) {
        this.maxOutOfOrderness = maxOutOfOrderness;
    }

    @Override
    public void onEvent(Event event, long eventTimestamp, WatermarkOutput output) {
        maxTimestampSeen = Math.max(maxTimestampSeen, eventTimestamp);
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        long watermark = maxTimestampSeen - maxOutOfOrderness;
        output.emitWatermark(new Watermark(watermark));
    }
}

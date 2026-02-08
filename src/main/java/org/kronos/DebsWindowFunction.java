package org.kronos;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class DebsWindowFunction
    extends ProcessWindowFunction<Event, WindowResult, Integer, TimeWindow> {

    private long totalCount = 0;

    @Override
    public void process(Integer key, ProcessWindowFunction<Event, WindowResult, Integer, TimeWindow>.Context context,
            Iterable<Event> elements, Collector<WindowResult> out) throws Exception {
        
        long count = 0;
        for (Event e: elements) {
            count++;
            totalCount++;
        }

        long windowStart = context.window().getStart();
        long windowEnd = context.window().getEnd();
        long watermark = context.currentWatermark();

        if (watermark == Long.MAX_VALUE) return;

        long delay = watermark - windowEnd;

        out.collect(new WindowResult(windowStart, windowEnd, count, delay));
        
    }
    
}

package org.kronos;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class SimpleWindowFunction
    extends ProcessWindowFunction<Long, String, Integer, TimeWindow> {

    @Override
    public void process(Integer key, ProcessWindowFunction<Long, String, Integer, TimeWindow>.Context context,
            Iterable<Long> elements, Collector<String> out) throws Exception {
        // TODO Auto-generated method stub
        
        long count = 0;
        for (Long ignored: elements) {
            count++;
        }

        long windowStart = context.window().getStart();
        long windowEnd = context.window().getEnd();
        long watermark = context.currentWatermark();

        long delay = watermark - windowEnd;

        out.collect(
            "Window [" + windowStart + ", " + windowEnd + "] "
            + "Count= " + count
            + " Delay= " + delay
        );
    }
    
}

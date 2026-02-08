package org.kronos;

import org.apache.flink.api.common.functions.MapFunction;

public class ThrottleMap implements MapFunction<Event, Event> {

    long lastEmit = 0;

    @Override
    public Event map(Event event) throws Exception {
        
        long now = System.currentTimeMillis();

        if (lastEmit != 0) {
            long sleep = 10;
            Thread.sleep(sleep);
        }

        lastEmit = now;

        return event;
    }
    
}

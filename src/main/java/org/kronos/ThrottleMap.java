package org.kronos;

import org.apache.flink.api.common.functions.MapFunction;

public class ThrottleMap implements MapFunction<Event, Event> {

    private final long sleepMillis;
    long lastEmit = 0;

    public ThrottleMap() {
        this(10);
    }

    public ThrottleMap(long sleepMillis) {
        this.sleepMillis = sleepMillis;
    }

    @Override
    public Event map(Event event) throws Exception {

        long now = System.currentTimeMillis();

        if (lastEmit != 0 && sleepMillis > 0) {
            Thread.sleep(sleepMillis);
        }

        lastEmit = now;

        return event;
    }

}

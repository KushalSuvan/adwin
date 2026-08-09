package org.kronos;

public class Event {
    public long eventTime;
    public long processingTime;

    public Event(long eventTime) {
        this(eventTime, eventTime);
    }

    public Event(long eventTime, long processingTime) {
        this.eventTime = eventTime;
        this.processingTime = processingTime;
    }
}

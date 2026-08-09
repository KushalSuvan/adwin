package org.kronos;

public class WindowResult {
    
    public long windowStart;
    public long windowEnd;
    public long count;
    public long delay;

    public WindowResult() {}
    
    public WindowResult(long windowStart, long windowEnd, long count, long delay) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.count = count;
        this.delay = delay;
    }

    @Override
    public String toString() {
        return windowStart + "," + windowEnd + "," + count + "," + delay;
    }
}

package org.kronos;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * ADWIN (ADaptive WINdowing) concept-drift detector, per Bifet & Gavaldà
 * "Learning from Time-Changing Data with Adaptive Windowing" (SDM 2007).
 *
 * List-based implementation (no exponential-histogram bucket compression) --
 * adequate for the mini/sample streams this project runs against.
 *
 * Known limitation, confirmed empirically (see results/drift-20260815/DRIFT_RESULTS.md): because
 * this window is never bounded except by what a detected change prunes, on long enough streams it
 * accumulates enough stable history that no new local fluctuation can shift the aggregate mean
 * past the Hoeffding-bound threshold anymore -- drift detection effectively stops. The original
 * algorithm avoids this via bucket merging as the window grows; that's not implemented here.
 */
public class ADWin {

    private final double delta;
    private final Deque<Double> window = new ArrayDeque<>();

    private double total = 0.0;
    private double totalSquares = 0.0;

    public ADWin(double delta) {
        this.delta = delta;
    }

    /**
     * Adds {@code value} to the window, then checks every contiguous split
     * point for a mean shift bounded outside the Hoeffding-derived cut
     * threshold. Returns true (and drops the stale prefix) the first time a
     * split exceeds the bound.
     */
    public boolean driftDetected(double value, double sensitivity) {
        window.addLast(value);
        total += value;
        totalSquares += value * value;

        Double[] values = window.toArray(new Double[0]);
        int n = values.length;

        double prefixSum = 0.0;
        for (int cut = 1; cut < n; cut++) {
            prefixSum += values[cut - 1];

            int n0 = cut;
            int n1 = n - cut;
            double mean0 = prefixSum / n0;
            double mean1 = (total - prefixSum) / n1;

            if (Math.abs(mean0 - mean1) > cutThreshold(n0, n1, n, sensitivity)) {
                dropOldest(cut);
                return true;
            }
        }

        return false;
    }

    private double cutThreshold(int n0, int n1, int n, double sensitivity) {
        double m = 1.0 / (1.0 / n0 + 1.0 / n1);
        double deltaPrime = (delta * sensitivity) / Math.max(1, Math.log(n));
        double variance = variance();

        double epsilon = Math.sqrt((2.0 / m) * variance * Math.log(2.0 / deltaPrime))
                + (2.0 / (3.0 * m)) * Math.log(2.0 / deltaPrime);

        return epsilon;
    }

    private double variance() {
        int n = window.size();
        if (n == 0) return 0.0;
        double mean = total / n;
        return Math.max(0.0, (totalSquares / n) - (mean * mean));
    }

    private void dropOldest(int count) {
        for (int i = 0; i < count; i++) {
            Double removed = window.pollFirst();
            if (removed != null) {
                total -= removed;
                totalSquares -= removed * removed;
            }
        }
    }
}

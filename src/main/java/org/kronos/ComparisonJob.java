package org.kronos;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.TimestampAssignerSupplier;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

/**
 * Runs the periodic (baseline) and adaptive watermark generators side by
 * side over the same input, reproducing the periodic-vs-adaptive comparison
 * from Awad, Traub &amp; Sakr, EDBT 2019 (Table 2 / Table 3), on the DEBS
 * 2012 dataset.
 *
 * Usage: --input &lt;path to DEBS2012 tab-separated file&gt;
 *        [--allowed-lateness 1000] [--window-size 1000]
 *        [--warmup 10000] [--late-threshold 0.1] [--sensitivity-ratio 1.0]
 *        [--throttle-ms 10]
 */
public class ComparisonJob {

    public static void main(String[] args) throws Exception {
        String inputPath = getArg(args, "--input", "/home/kronos/adwin/data/DEBS2012-mini.txt");
        long allowedLateness = Long.parseLong(getArg(args, "--allowed-lateness", "1000"));
        long windowSizeMs = Long.parseLong(getArg(args, "--window-size", "1000"));
        long warmup = Long.parseLong(getArg(args, "--warmup", "10000"));
        double lateThreshold = Double.parseDouble(getArg(args, "--late-threshold", "0.1"));
        double sensitivityRatio = Double.parseDouble(getArg(args, "--sensitivity-ratio", "1.0"));
        long throttleMs = Long.parseLong(getArg(args, "--throttle-ms", "10"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setParallelism(1);

        DataStream<Event> periodicEvents = readEvents(env, inputPath, "debs-2012-periodic", throttleMs);
        DataStream<Event> adaptiveEvents = readEvents(env, inputPath, "debs-2012-adaptive", throttleMs);

        DataStream<WindowResult> periodicResults = periodicEvents
                .assignTimestampsAndWatermarks(watermarkStrategy(() -> new PeriodicGenerator(allowedLateness)))
                .keyBy(e -> 0)
                .window(TumblingEventTimeWindows.of(Time.milliseconds(windowSizeMs)))
                .process(new DebsWindowFunction());

        DataStream<WindowResult> adaptiveResults = adaptiveEvents
                .assignTimestampsAndWatermarks(
                        watermarkStrategy(() -> new AdaptiveGenerator(warmup, lateThreshold, sensitivityRatio)))
                .keyBy(e -> 0)
                .window(TumblingEventTimeWindows.of(Time.milliseconds(windowSizeMs)))
                .process(new DebsWindowFunction());

        periodicEvents.map(e -> 1L).keyBy(x -> 0).sum(0).print("PERIODIC-INPUT");
        periodicResults.map(r -> r.count).keyBy(x -> 0).sum(0).print("PERIODIC-WINDOWED");
        periodicResults.print("PERIODIC-RESULT");

        adaptiveEvents.map(e -> 1L).keyBy(x -> 0).sum(0).print("ADAPTIVE-INPUT");
        adaptiveResults.map(r -> r.count).keyBy(x -> 0).sum(0).print("ADAPTIVE-WINDOWED");
        adaptiveResults.print("ADAPTIVE-RESULT");

        env.execute("Periodic vs Adaptive Watermark Comparison (DEBS 2012)");
    }

    private static DataStream<Event> readEvents(StreamExecutionEnvironment env, String inputPath, String sourceName, long throttleMs) {
        FileSource<String> source = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), new Path(inputPath))
                .build();

        return env.fromSource(source, WatermarkStrategy.noWatermarks(), sourceName)
                .map(line -> {
                    String[] parts = line.split("\\t");
                    long eventTime = Long.parseLong(parts[0]);
                    long processingTime = Long.parseLong(parts[1]);
                    return new Event(eventTime, processingTime);
                })
                .rebalance()
                .map(new ThrottleMap(throttleMs));
    }

    private interface GeneratorSupplier extends java.io.Serializable {
        WatermarkGenerator<Event> get();
    }

    private static WatermarkStrategy<Event> watermarkStrategy(GeneratorSupplier supplier) {
        return new WatermarkStrategy<Event>() {
            @Override
            public WatermarkGenerator<Event> createWatermarkGenerator(WatermarkGeneratorSupplier.Context context) {
                return supplier.get();
            }

            @Override
            public TimestampAssigner<Event> createTimestampAssigner(TimestampAssignerSupplier.Context context) {
                return (event, ts) -> event.eventTime;
            }
        };
    }

    private static String getArg(String[] args, String name, String defaultValue) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(name)) {
                return args[i + 1];
            }
        }
        return defaultValue;
    }
}

package org.kronos;

import java.time.Duration;

import org.apache.flink.api.common.RuntimeExecutionMode;import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.TimestampAssignerSupplier;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;

public class PeriodicJob {

    public static void main(String[] args) throws Exception {
        String inputPath = getArg(args, "--input", "/home/kronos/adwin/data/DEBS2012-mini.txt");
        String strategy = getArg(args, "--strategy", "periodic");

        StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();

        env.setRuntimeMode(RuntimeExecutionMode.STREAMING); // This was important, else Flink was running Batch jobs
        env.setParallelism(1);

        FileSource<String> source =
            FileSource
                .forRecordStreamFormat(
                    new TextLineInputFormat(),
                    new Path(inputPath)
            ).build();

        DataStream<String> lines = 
            env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "DEBS2012"
            );
        
        DataStream<Event> events = 
            lines.map(line -> {
                String[] parts = line.split("\\t");
                String tsString = parts[0];

                long epochMillis = 
                    java.time.OffsetDateTime
                        .parse(tsString)
                        .toInstant()
                        .toEpochMilli();

                return new Event(epochMillis);
            })
            .rebalance()
            .map(new ThrottleMap());

        WatermarkStrategy<Event> wmStrategy =
            new WatermarkStrategy<Event>() {

                @Override
                public WatermarkGenerator<Event> createWatermarkGenerator(WatermarkGeneratorSupplier.Context context) {
                    if (strategy.equals("adaptive")) {
                        return new AdaptiveGenerator(10000, 0.1, 1.0);
                    }
                    return new PeriodicGenerator(1000);
                }

                @Override
                public TimestampAssigner<Event> createTimestampAssigner(TimestampAssignerSupplier.Context context) {
                    return (event, ts) -> event.eventTime;
                }
            };


        DataStream<Event> withWatermarks = events
            .assignTimestampsAndWatermarks(wmStrategy);



        DataStream<WindowResult> windowResults = 
            withWatermarks
                .keyBy(e -> 0)
                .window(TumblingEventTimeWindows.of(Time.seconds(1)))
                .process(new DebsWindowFunction());

        windowResults.print();

        DataStream<Long> totalInput = 
            events
                .map(e -> 1L)
                .keyBy(x -> 0)
                .sum(0);


        DataStream<Long> totalWindowed = 
            windowResults
                .map(r -> r.count)
                .keyBy(x -> 0)
                .sum(0);

        totalInput.print("INPUT");
        totalWindowed.print("WINDOWED");


        env.execute("Periodic Watermark Job");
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
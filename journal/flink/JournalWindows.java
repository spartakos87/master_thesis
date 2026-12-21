package sensor;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.configuration.Configuration;
import org.apache.pulsar.client.api.*;

/**
 * Instrumented counterpart of sensor.SensorMqttPulsarConnector. One Pulsar topic
 * per meter in BOTH layouts. A0 submits this class N times; A1 reads N topics
 * from one job. Each topic has a single ordered writer. Clock markers are sent
 * after the configured wait, including at the end of a finite replay.
 */
public final class JournalWindows {
    static PulsarClient client(String url) throws Exception {
        return PulsarClient.builder().serviceUrl(url).ioThreads(1).listenerThreads(1)
            .statsInterval(0, TimeUnit.SECONDS).build();
    }
    static int device(String line) {
        return Integer.parseInt(line.substring(1, line.indexOf(',')));
    }
    static final class MeterKey implements KeySelector<String, Integer> {
        public Integer getKey(String row) { return device(row); }
    }

    static final class Input extends RichSourceFunction<String> {
        final String url, prefix;
        final int first, count;
        volatile boolean running = true;
        Input(String url, String prefix, int first, int count) {
            this.url = url;
            this.prefix = prefix;
            this.first = first;
            this.count = count;
        }
        public void cancel() { running = false; }

        @Override public void run(SourceContext<String> ctx) throws Exception {
            List<String> topics = new ArrayList<>();
            for (int d = first; d < first + count; d++) topics.add(prefix + "-d" + d);
            long[] frontier = new long[count];
            long low = 0;
            try (PulsarClient pc = client(url);
                 Consumer<byte[]> c = pc.newConsumer().topics(topics)
                     .subscriptionName("window").subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                     .receiverQueueSize(100).subscribe();
                 Producer<byte[]> ready = pc.newProducer().topic(prefix + "-ready").create()) {
                ready.send(Integer.toString(first).getBytes(StandardCharsets.UTF_8));
                while (running) {
                    Message<byte[]> m = c.receive(500, TimeUnit.MILLISECONDS);
                    if (m == null) continue;
                    String line = new String(m.getData(), StandardCharsets.UTF_8);
                    // Compact JSON array [meter,second,power,publish_ms,bridge_ms].
                    String[] a = line.split(",", 4);
                    long t = Long.parseLong(a[1]);
                    int i = device(line) - first;
                    synchronized (ctx.getCheckpointLock()) {
                        if ("null".equals(a[2])) {
                            frontier[i] = Math.max(frontier[i], t);
                            long next = Arrays.stream(frontier).min().getAsLong();
                            if (next > low) {
                                ctx.emitWatermark(new Watermark(next * 1000L - 1));
                                low = next;
                            }
                        } else if (t >= frontier[i]) {
                            ctx.collectWithTimestamp(line, t * 1000L);
                        }
                    }
                    c.acknowledgeAsync(m);
                }
            }
        }
    }

    static final class Window extends ProcessWindowFunction<String, String, Integer, TimeWindow> {
        @Override public void process(Integer key, Context ctx, Iterable<String> samples,
                                      Collector<String> out) {
            out.collect("[" + key + "," + ctx.window().getEnd()/1000L + ",[" +
                String.join(",", samples) + "]," + System.currentTimeMillis() + ",0,0]");
        }
    }
    static final class Output extends RichSinkFunction<String> {
        final String url, topic;
        transient PulsarClient pc;
        transient Producer<byte[]> producer;
        Output(String url, String topic) { this.url = url; this.topic = topic; }
        @Override public void open(Configuration ignored) throws Exception {
            pc = client(url);
            producer = pc.newProducer().topic(topic).enableBatching(false).create();
        }
        @Override public void invoke(String row, Context ignored) throws Exception {
            producer.send(row.getBytes(StandardCharsets.UTF_8));
        }
        @Override public void close() throws Exception {
            if (producer != null) producer.close();
            if (pc != null) pc.close();
        }
    }

    public static void main(String[] args) throws Exception {
        String url = args[0], prefix = args[1];
        int first = Integer.parseInt(args[2]), count = Integer.parseInt(args[3]);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRestartStrategy(RestartStrategies.noRestart());
        env.setParallelism(1);
        env.addSource(new Input(url, prefix, first, count)).name("Pulsar input")
            .keyBy(new MeterKey()).window(TumblingEventTimeWindows.of(Time.minutes(1)))
            .process(new Window()).name("One minute per meter")
            .addSink(new Output(url, prefix + "-out")).name("Pulsar output");
        env.execute("journal-" + prefix.substring(prefix.lastIndexOf('/') + 1) + "-" + first);
    }
}

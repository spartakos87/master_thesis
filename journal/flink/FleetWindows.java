package sensor;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.pulsar.client.api.*;

/** Ordered, finite replay. One Pulsar topic, one ordered producer and one source.
 * Fail on any position gap. Never close a partial window on a timer.
 * A summary (or a full edge window in E3) travels directly to the output topic.
 */
public final class FleetWindows {
    static final ObjectMapper JSON = new ObjectMapper();
    static final int EPOCH = 1767247200;
    static final int SIZE = 600;
    static final class Input extends RichSourceFunction<String> {
        final String url, prefix;
        volatile boolean running = true;
        Input(String url, String prefix) {this.url=url; this.prefix=prefix;}
        public void cancel() {running=false;}
        @Override public void run(SourceContext<String> ctx) throws Exception {
            try (PulsarClient pc = JournalWindows.client(url);
                 Consumer<byte[]> c = pc.newConsumer().topic(prefix+"-in")
                     .subscriptionName("fleet").subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                     .receiverQueueSize(1000).subscribe();
                 Producer<byte[]> ready = pc.newProducer().topic(prefix+"-ready").create()) {
                ready.send(new byte[]{1});
                while(running) {
                    Message<byte[]> m = c.receive(300, TimeUnit.MILLISECONDS);
                    if (m == null) continue;
                    String line = new String(m.getData(), StandardCharsets.UTF_8);
                    synchronized(ctx.getCheckpointLock()) {ctx.collect(line);}
                    c.acknowledgeAsync(m);
                }
            }
        }
    }
    static final class Key implements KeySelector<String,String> {
        public String getKey(String row) throws Exception {return JSON.readTree(row).get("meter").asText();}
    }
    static final class Join extends RichFlatMapFunction<String,String> {
        transient HashMap<String,ObjectNode> open;
        // v2 carries raw, spectral or moment frames. Keep the compact
        // representation until inference. Never synthesize missing samples.
        private void joinFrames(ObjectNode msg,String key,int pos,Collector<String> out) throws Exception {
            int length=msg.path("reporting_s").asInt();
            int formats=(msg.has("p_w")?1:0)+(msg.has("fft")?1:0)+(msg.has("summary")?1:0)+(msg.has("features")?1:0)+(msg.has("packed")?1:0);
            String kind=msg.has("p_w")?"p_w":msg.has("fft")?"fft":msg.has("features")?"features":msg.has("packed")?"packed":"summary";
            JsonNode payload=msg.path(kind);
            int count=payload.isArray()?payload.size():payload.path("n").asInt();
            if(pos<0 || formats!=1 || length<=0 || length>SIZE || SIZE%length!=0 ||
               count!=length || pos%length!=0 || msg.path("dt_s").asInt()!=1 ||
               msg.has("label_peak_w") && (pos+length)%SIZE!=0)
                throw new IllegalArgumentException("Invalid reporting frame");
            ObjectNode acc=open.get(key);
            if(acc==null) {
                if(pos%SIZE!=0) throw new IllegalArgumentException("Missing first frame");
                acc=JSON.createObjectNode();
                for(String f:new String[]{"v","run","meter","t0_s","dt_s"}) acc.set(f,msg.get(f));
                acc.put("count",0);
                acc.putArray("frames");
                open.put(key,acc);
            }
            int have=acc.path("count").asInt();
            if(acc.path("t0_s").asInt()-EPOCH+have!=pos || have+length>SIZE)
                throw new IllegalArgumentException("Gap in frame sequence");
            // Coalesce adjacent raw readings, even for one-second reporting.
            org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode frames=acc.withArray("frames");
            if(kind.equals("p_w") && frames.size()>0 && frames.get(frames.size()-1).has("p_w")) {
                ObjectNode tail=(ObjectNode)frames.get(frames.size()-1);
                for(JsonNode value:payload) tail.withArray("p_w").add(value);
            } else {
                frames.addObject().set(kind,payload);
            }
            acc.put("count",have+length);
            if(have+length==SIZE) {
                open.remove(key);
                acc.set("generated_unix_ms",msg.get("generated_unix_ms"));
                if(msg.has("label_peak_w")) acc.set("label_peak_w",msg.get("label_peak_w"));
                acc.put("grouped_ms",System.currentTimeMillis());
                out.collect(JSON.writeValueAsString(acc));
            }
        }
        @Override public void flatMap(String row, Collector<String> out) throws Exception {
            ObjectNode msg=(ObjectNode)JSON.readTree(row);
            String key=msg.get("meter").asText();
            int pos=msg.get("t0_s").asInt()-EPOCH;
            if(open==null) open=new HashMap<>();
            if(msg.path("v").asInt()==2) {
                joinFrames(msg,key,pos,out);
                return;
            }
            JsonNode values=msg.get("p_w");
            if(pos<0 || !values.isArray() || values.size()==0 || msg.get("dt_s").asInt()!=1)
                throw new IllegalArgumentException("Invalid power packet");
            ObjectNode acc=open.get(key);
            if(acc==null) {
                if(pos%SIZE!=0) throw new IllegalArgumentException("First packet is missing");
                acc=msg;
                open.put(key,acc);
            } else {
                if(acc.get("t0_s").asInt()+acc.get("p_w").size()!=msg.get("t0_s").asInt())
                    throw new IllegalArgumentException("Out-of-order measurement");
                for(JsonNode value:values) acc.withArray("p_w").add(value);
                acc.set("generated_unix_ms",msg.get("generated_unix_ms"));
            }
            int n=acc.get("p_w").size();
            if(n>SIZE) throw new IllegalArgumentException("Packet crossed a window boundary");
            if(n==SIZE) {
                if(msg.has("label_peak_w")) acc.set("label_peak_w",msg.get("label_peak_w"));
                open.remove(key);
                acc.put("grouped_ms",System.currentTimeMillis());
                out.collect(JSON.writeValueAsString(acc));
            }
        }
    }
    public static void main(String[] args) throws Exception {
        String url=args[0], prefix=args[1];
        StreamExecutionEnvironment env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRestartStrategy(RestartStrategies.noRestart());
        env.setParallelism(1);
        env.addSource(new Input(url,prefix)).name("Incoming packets")
           .keyBy(new Key()).flatMap(new Join()).name("Contiguous 600-sample windows")
           .addSink(new JournalWindows.Output(url,prefix+"-out")).name("Forecast input");
        env.execute("fleet-"+prefix.substring(prefix.lastIndexOf('/')+1));
    }
}

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.processor.TimestampExtractor;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class ChargingStreams {
    static final ObjectMapper M = new ObjectMapper();
    static ObjectNode obj(String s) {
        try { return (ObjectNode) M.readTree(s); }
        catch (Exception e) { throw new IllegalArgumentException("bad JSON", e); }
    }
    static String json(JsonNode n) {
        try { return M.writeValueAsString(n); }
        catch (Exception e) { throw new IllegalArgumentException(e); }
    }
    public static class EventTime implements TimestampExtractor {
        public long extract(ConsumerRecord<Object, Object> r, long partitionTime) {
            long t = obj((String) r.value()).path("timestamp_ms").asLong(-1);
            if (t < 0) throw new IllegalArgumentException("missing timestamp_ms");
            return t;
        }
    }
    static String enrich(String event, String metadata) {
        ObjectNode e = obj(event);
        if (metadata != null) e.set("station", obj(metadata));
        return json(e);
    }
    static boolean anomalous(String value) {
        JsonNode e = obj(value);
        if (!"ENERGY_DELIVERED".equals(e.path("event_type").asText())) return false;
        double temp = e.path("temperature").asDouble();
        double soc = e.path("soc_current").asDouble();
        double volts = e.path("voltage").asDouble();
        return temp > 55 || soc < 0 || soc > 100 || volts < 200 || volts > 900;
    }
    static String initial() {
        ObjectNode s = M.createObjectNode();
        s.set("sessions", M.createObjectNode());
        s.put("energy_kwh", 0.0);
        s.put("revenue", 0.0);
        return json(s);
    }
    static String stationUpdate(String key, String value, String previous) {
        ObjectNode s = obj(previous);
        JsonNode e = obj(value);
        ObjectNode sessions = (ObjectNode) s.get("sessions");
        String id = e.path("session_id").asText();
        String type = e.path("event_type").asText();
        if ("SESSION_STARTED".equals(type)) sessions.put(id, true);
        if ("SESSION_ENDED".equals(type)) sessions.remove(id);
        s.put("station_id", key);
        s.put("timestamp_ms", e.path("timestamp_ms").asLong());
        s.put("active_sessions", sessions.size());
        s.put("energy_kwh", s.path("energy_kwh").asDouble() + e.path("energy_delta_kwh").asDouble());
        s.put("revenue", s.path("revenue").asDouble() + e.path("cost_delta").asDouble());
        return json(s);
    }
    static String windowUpdate(String key, String value, String previous) {
        ObjectNode s = obj(previous);
        JsonNode e = obj(value);
        String type = e.path("event_type").asText();
        ObjectNode sessions = (ObjectNode) s.get("sessions");
        if (!"PAYMENT_PROCESSED".equals(type)) sessions.put(e.path("session_id").asText(), true);
        s.put("observed_sessions", sessions.size());
        s.put("energy_kwh", s.path("energy_kwh").asDouble() + e.path("energy_delta_kwh").asDouble());
        s.put("revenue", s.path("revenue").asDouble() + e.path("cost_delta").asDouble());
        return json(s);
    }
    static KeyValue<String, String> windowRecord(Windowed<String> key, String value) {
        ObjectNode s = obj(value);
        s.put("station_id", key.key());
        s.put("window_start_ms", key.window().start());
        s.put("window_end_ms", key.window().end());
        s.remove("sessions");
        return KeyValue.pair(key.key() + "|" + key.window().start(), json(s));
    }
    static Topology topology() {
        StreamsBuilder b = new StreamsBuilder();
        KTable<String, String> stations = b.table("lab4-stations-v1", Consumed.with(Serdes.String(), Serdes.String()));
        KStream<String, String> events = b.stream("lab4-events-v1", Consumed.with(Serdes.String(), Serdes.String()).withTimestampExtractor(new EventTime()));
        KStream<String, String> joined = events.leftJoin(stations, ChargingStreams::enrich);
        joined.to("lab4-audit-v1", Produced.with(Serdes.String(), Serdes.String()));
        joined.filter((k, v) -> anomalous(v)).to("lab4-anomalies-v1", Produced.with(Serdes.String(), Serdes.String()));
        KGroupedStream<String, String> grouped = joined.groupByKey(Grouped.with(Serdes.String(), Serdes.String()));
        grouped.aggregate(ChargingStreams::initial, ChargingStreams::stationUpdate, Materialized.with(Serdes.String(), Serdes.String()))
        .toStream().to("lab4-utilization-v1", Produced.with(Serdes.String(), Serdes.String()));
        grouped.windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(10)))
        .aggregate(ChargingStreams::initial, ChargingStreams::windowUpdate, Materialized.with(Serdes.String(), Serdes.String()))
        .toStream().map(ChargingStreams::windowRecord).to("lab4-windows-v1", Produced.with(Serdes.String(), Serdes.String()));
        return b.build();
    }
    public static void main(String[] args) throws Exception {
        String app = args.length > 0 ? args[0] : "lab4-eos-v1";
        String guarantee = args.length > 1 ? args[1] : "exactly_once_v2";
        if (!guarantee.equals("exactly_once_v2") && !guarantee.equals("at_least_once"))
        throw new IllegalArgumentException("unsupported processing guarantee");
        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, app);
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, guarantee);
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        p.put(StreamsConfig.STATE_DIR_CONFIG, "lab4/state");
        p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        p.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 0);
        p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        p.put("auto.offset.reset", "earliest");
        KafkaStreams streams = new KafkaStreams(topology(), p);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
        new CountDownLatch(1).await();
    }
}
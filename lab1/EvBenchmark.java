import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.management.OperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.serialization.StringSerializer;

public class EvBenchmark {
    private static double metric(KafkaProducer<String, String> p, String group, String name) {
        for (Map.Entry<MetricName, ? extends Metric> e : p.metrics().entrySet()) {
            if (e.getKey().group().equals(group) && e.getKey().name().equals(name)) {
                Object value = e.getValue().metricValue();
                if (value instanceof Number) return ((Number) value).doubleValue();
            }
        }
        return Double.NaN;
    }

    private static double percentile(List<Double> sorted, double q) {
        return sorted.get(Math.max(0, (int) Math.ceil(q * sorted.size()) - 1));
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 7) {
            throw new IllegalArgumentException("file topic batch linger compression keymode rate");
        }
        String file = args[0], topic = args[1], compression = args[4], mode = args[5];
        int batch = Integer.parseInt(args[2]), linger = Integer.parseInt(args[3]);
        double rate = Double.parseDouble(args[6]);
        if (rate <= 0) throw new IllegalArgumentException("rate must be positive");
        List<String> payloads = Files.readAllLines(Path.of(file));
        if (payloads.isEmpty()) throw new IllegalArgumentException("empty dataset");
        ObjectMapper mapper = new ObjectMapper();
        List<String> keys = new ArrayList<>();
        for (String payload : payloads) {
            JsonNode node = mapper.readTree(payload);
            String city = node.path("city").asText(), connector = node.path("connector_type").asText();
            switch (mode) {
                case "device": keys.add(node.path("device_id").asText()); break;
                case "city": keys.add(city); break;
                case "connector": keys.add(connector); break;
                case "hybrid": keys.add(city + "|" + connector); break;
                case "time": keys.add(node.path("timestamp").asText().substring(0, 16)); break;
                default: throw new IllegalArgumentException("unknown key mode: " + mode);
            }
        }
        Properties props = new Properties();
        props.put("bootstrap.servers", "127.0.0.1:9092");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");
        props.put("enable.idempotence", "true");
        props.put("batch.size", Integer.toString(batch));
        props.put("linger.ms", Integer.toString(linger));
        props.put("compression.type", compression);
        props.put("buffer.memory", System.getProperty("ev.buffer", "33554432"));
        props.put("max.in.flight.requests.per.connection", System.getProperty("ev.inflight", "5"));
        if (System.getProperty("ev.partitioner") != null) props.put("partitioner.class", System.getProperty("ev.partitioner"));
        List<Double> latencies = Collections.synchronizedList(new ArrayList<>());
        Map<Integer, AtomicInteger> counts = new ConcurrentHashMap<>();
        AtomicInteger errors = new AtomicInteger();
        OperatingSystemMXBean os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        try (KafkaProducer<String, String> p = new KafkaProducer<>(props)) {
            int partitions = p.partitionsFor(topic).size();
            double bytesBefore = metric(p, "producer-metrics", "outgoing-byte-total");
            long cpuBefore = os.getProcessCpuTime();
            long start = System.nanoTime();
            for (int i = 0; i < payloads.size(); i++) {
                long deadline = start + (long) (i * 1_000_000_000.0 / rate);
                long remaining;
                while ((remaining = deadline - System.nanoTime()) > 0) LockSupport.parkNanos(remaining);
                long sent = System.nanoTime();
                p.send(new ProducerRecord<>(topic, keys.get(i), payloads.get(i)), (metadata, error) -> {
                    if (error != null) {
                        errors.incrementAndGet();
                        System.err.println(error);
                    } else {
                        latencies.add((System.nanoTime() - sent) / 1_000_000.0);
                        counts.computeIfAbsent(metadata.partition(), k -> new AtomicInteger()).incrementAndGet();
                    }
                });
            }
            p.flush();
            long end = System.nanoTime(), cpuAfter = os.getProcessCpuTime();
            double wall = (end - start) / 1_000_000_000.0;
            double bytesAfter = metric(p, "producer-metrics", "outgoing-byte-total");
            double ratio = metric(p, "producer-metrics", "compression-rate-avg");
            Collections.sort(latencies);
            if (errors.get() > 0 || latencies.size() != payloads.size()) throw new IllegalStateException("send failures: " + errors);
            double mean = latencies.stream().mapToDouble(Double::doubleValue).average().orElseThrow();
            StringJoiner distribution = new StringJoiner(";");
            for (int i = 0; i < partitions; i++) distribution.add(i + ":" + counts.getOrDefault(i, new AtomicInteger()).get());
            System.out.printf(Locale.ROOT, "%s,%d,%d,%s,%s,%d,%d,%.4f,%.3f,%.3f,%.3f,%.3f,%.3f,%.6f,%.3f,%.0f,%s%n",
                    topic, batch, linger, compression, mode, partitions, latencies.size(),
                    wall, latencies.size() / wall, mean, percentile(latencies, 0.50),
                    percentile(latencies, 0.95), percentile(latencies, 0.99),
                    ratio, (cpuAfter - cpuBefore) / 1_000_000_000.0, bytesAfter - bytesBefore, distribution);
        }
    }
}

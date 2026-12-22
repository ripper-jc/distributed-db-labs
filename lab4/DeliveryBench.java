import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.*;

/**
 * ЛР4, завдання 7: порівняння семантик доставки at-most-once / at-least-once / exactly-once
 * на однаковому конвеєрі consume -> process -> produce.
 *
 *   topics  <prefix> <partitions>               створити <prefix>-in і <prefix>-out
 *   produce <topic> <n> <rate>                  n подій зарядки (rate=0 — без обмеження)
 *   pipe    <amo|alos|eos> <in> <out> <group> <crashAfter> <idleMs>
 *   verify  <topic> <n> <idleMs>                кількість, дублікати, втрати, e2e-затримка
 *
 * Обробка: розбір JSON події, правило аномалії (як у ChargingStreams), накопичення
 * енергії та виторгу по станції, запис вихідного JSON із seq та src_ts.
 */
public class DeliveryBench {
    static final String BS = "127.0.0.1:9092";

    public static void main(String[] a) throws Exception {
        switch (a[0]) {
            case "topics": topics(a[1], Integer.parseInt(a[2])); break;
            case "produce": produce(a[1], Integer.parseInt(a[2]), Integer.parseInt(a[3])); break;
            case "pipe": pipe(a[1], a[2], a[3], a[4], Integer.parseInt(a[5]), Integer.parseInt(a[6])); break;
            case "verify": verify(a[1], Integer.parseInt(a[2]), Integer.parseInt(a[3])); break;
            default: throw new IllegalArgumentException(a[0]);
        }
    }

    static void topics(String prefix, int parts) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", BS);
        try (Admin admin = Admin.create(p)) {
            admin.createTopics(List.of(new NewTopic(prefix + "-in", parts, (short) 1),
                    new NewTopic(prefix + "-out", parts, (short) 1))).all().get();
        }
    }

    static String event(long seq, long ts) {
        int station = (int) (seq % 300) + 1;
        double power = station % 2 == 1 ? 50.0 : 7.0;
        double delta = power * 5.0 / 3600.0;
        double temp = seq % 997 == 0 ? 65.0 : 30.0;
        return String.format(Locale.ROOT,
                "{\"seq\":%d,\"src_ts\":%d,\"timestamp_ms\":%d,\"station_id\":\"S%03d\",\"session_id\":\"B-S%03d-%d\"," +
                "\"event_type\":\"ENERGY_DELIVERED\",\"power_delivered\":%.1f,\"voltage\":%.1f," +
                "\"temperature\":%.1f,\"soc_current\":%.1f,\"energy_delta_kwh\":%.6f,\"cost_delta\":%.6f}",
                seq, ts, ts, station, station, seq / 3000, power, station % 2 == 1 ? 400.0 : 230.0,
                temp, 20.0 + (seq % 80), delta, delta * 0.4);
    }

    static void produce(String topic, int n, int rate) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", BS);
        p.put("acks", "all");
        p.put("enable.idempotence", "true");
        p.put("linger.ms", "5");
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        long start = System.nanoTime();
        try (KafkaProducer<String, String> pr = new KafkaProducer<>(p)) {
            for (long i = 0; i < n; i++) {
                if (rate > 0) {
                    long due = start + i * 1_000_000_000L / rate;
                    long wait;
                    while ((wait = due - System.nanoTime()) > 0) Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
                }
                pr.send(new ProducerRecord<>(topic, String.format("S%03d", (i % 300) + 1), event(i, System.currentTimeMillis())));
            }
            pr.flush();
        }
        System.out.printf(Locale.ROOT, "{\"produced\":%d,\"seconds\":%.3f}%n", n, (System.nanoTime() - start) / 1e9);
    }

    static double field(String json, String name) {
        int i = json.indexOf("\"" + name + "\":");
        if (i < 0) return 0;
        i += name.length() + 3;
        int j = i;
        while (j < json.length() && "0123456789.-".indexOf(json.charAt(j)) >= 0) j++;
        return Double.parseDouble(json.substring(i, j));
    }

    static void pipe(String mode, String in, String out, String group, int crashAfter, int idleMs) {
        Properties c = new Properties();
        c.put("bootstrap.servers", BS);
        c.put("group.id", group);
        c.put("enable.auto.commit", "false");
        c.put("auto.offset.reset", "earliest");
        c.put("max.poll.records", "500");
        c.put("session.timeout.ms", "6000");     // швидше виявлення «впалого» учасника групи
        c.put("heartbeat.interval.ms", "2000");
        c.put("isolation.level", mode.equals("eos") ? "read_committed" : "read_uncommitted");
        c.put("key.deserializer", StringDeserializer.class.getName());
        c.put("value.deserializer", StringDeserializer.class.getName());
        Properties p = new Properties();
        p.put("bootstrap.servers", BS);
        p.put("linger.ms", "5");
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        switch (mode) {
            case "amo": p.put("acks", "0"); p.put("retries", "0"); p.put("enable.idempotence", "false"); break;
            case "alos": p.put("acks", "all"); p.put("enable.idempotence", "false"); break;
            case "eos": p.put("acks", "all"); p.put("enable.idempotence", "true");
                p.put("transactional.id", "bench-" + group); break;
            default: throw new IllegalArgumentException(mode);
        }
        Map<String, double[]> stations = new HashMap<>();
        long processed = 0, anomalies = 0, first = 0, lastActive = System.currentTimeMillis();
        try (KafkaConsumer<String, String> con = new KafkaConsumer<>(c);
             KafkaProducer<String, String> pr = new KafkaProducer<>(p)) {
            if (mode.equals("eos")) pr.initTransactions();
            con.subscribe(List.of(in));
            while (true) {
                ConsumerRecords<String, String> recs = con.poll(Duration.ofMillis(200));
                if (recs.isEmpty()) {
                    if (processed > 0 && System.currentTimeMillis() - lastActive > idleMs) break;
                    continue;
                }
                if (first == 0) first = System.nanoTime();
                lastActive = System.currentTimeMillis();
                // at-most-once: фіксуємо offset ДО обробки
                if (mode.equals("amo")) con.commitSync();
                if (mode.equals("eos")) pr.beginTransaction();
                for (ConsumerRecord<String, String> r : recs) {
                    String v = r.value();
                    double temp = field(v, "temperature"), soc = field(v, "soc_current"), volts = field(v, "voltage");
                    boolean anomaly = temp > 55 || soc < 0 || soc > 100 || volts < 200 || volts > 900;
                    if (anomaly) anomalies++;
                    double[] s = stations.computeIfAbsent(r.key(), k -> new double[2]);
                    s[0] += field(v, "energy_delta_kwh");
                    s[1] += field(v, "cost_delta");
                    String outV = String.format(Locale.ROOT,
                            "{\"seq\":%d,\"src_ts\":%d,\"station_id\":\"%s\",\"anomaly\":%b,\"energy_kwh\":%.6f,\"revenue\":%.6f}",
                            (long) field(v, "seq"), (long) field(v, "src_ts"), r.key(), anomaly, s[0], s[1]);
                    pr.send(new ProducerRecord<>(out, r.key(), outV));
                    processed++;
                    if (crashAfter > 0 && processed == crashAfter) {
                        System.out.println("{\"crash\":\"halt\",\"mode\":\"" + mode + "\",\"processed\":" + processed + "}");
                        System.out.flush();
                        Runtime.getRuntime().halt(77);   // аварійне завершення без flush/commit
                    }
                }
                if (mode.equals("eos")) {
                    Map<TopicPartition, OffsetAndMetadata> offs = new HashMap<>();
                    for (TopicPartition tp : recs.partitions()) {
                        List<ConsumerRecord<String, String>> l = recs.records(tp);
                        offs.put(tp, new OffsetAndMetadata(l.get(l.size() - 1).offset() + 1));
                    }
                    pr.sendOffsetsToTransaction(offs, con.groupMetadata());
                    pr.commitTransaction();
                } else if (mode.equals("alos")) {
                    pr.flush();          // спочатку дочекатися підтвердження запису
                    con.commitSync();    // потім зафіксувати offset
                }
            }
            pr.flush();
        }
        double sec = first == 0 ? 0 : (System.nanoTime() - first) / 1e9 - idleMs / 1000.0;
        System.out.printf(Locale.ROOT, "{\"mode\":\"%s\",\"processed\":%d,\"anomalies\":%d,\"seconds\":%.3f,\"records_per_s\":%.0f}%n",
                mode, processed, anomalies, sec, sec > 0 ? processed / sec : 0);
    }

    static void verify(String topic, int n, int idleMs) {
        Properties c = new Properties();
        c.put("bootstrap.servers", BS);
        c.put("group.id", "verify-" + UUID.randomUUID());
        c.put("enable.auto.commit", "false");
        c.put("auto.offset.reset", "earliest");
        c.put("isolation.level", "read_committed");
        c.put("key.deserializer", StringDeserializer.class.getName());
        c.put("value.deserializer", StringDeserializer.class.getName());
        Map<Long, Integer> seen = new HashMap<>();
        List<Long> lat = new ArrayList<>();
        long total = 0, last = System.currentTimeMillis();
        try (KafkaConsumer<String, String> con = new KafkaConsumer<>(c)) {
            con.subscribe(List.of(topic));
            long begin = System.currentTimeMillis();
            // до першого запису чекаємо до 30 с, далі — idleMs без нових записів
            while (total == 0 ? System.currentTimeMillis() - begin < 30000 : System.currentTimeMillis() - last < idleMs) {
                ConsumerRecords<String, String> recs = con.poll(Duration.ofMillis(100));
                long now = System.currentTimeMillis();
                for (ConsumerRecord<String, String> r : recs) {
                    long seq = (long) field(r.value(), "seq");
                    seen.merge(seq, 1, Integer::sum);
                    lat.add(now - (long) field(r.value(), "src_ts"));
                    total++;
                    last = now;
                }
            }
        }
        long dup = seen.values().stream().filter(x -> x > 1).mapToLong(x -> x - 1).sum();
        long missing = 0;
        for (long i = 0; i < n; i++) if (!seen.containsKey(i)) missing++;
        Collections.sort(lat);
        long p50 = lat.isEmpty() ? 0 : lat.get(lat.size() / 2);
        long p95 = lat.isEmpty() ? 0 : lat.get((int) Math.ceil(lat.size() * 0.95) - 1);
        long p99 = lat.isEmpty() ? 0 : lat.get((int) Math.ceil(lat.size() * 0.99) - 1);
        System.out.printf(Locale.ROOT,
                "{\"topic\":\"%s\",\"expected\":%d,\"received\":%d,\"unique\":%d,\"duplicates\":%d,\"missing\":%d,\"lat_p50_ms\":%d,\"lat_p95_ms\":%d,\"lat_p99_ms\":%d}%n",
                topic, n, total, seen.size(), dup, missing, p50, p95, p99);
    }
}

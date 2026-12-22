import java.util.Map;
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;

/** Stable per-device mapping for the synthetic EVCHARGE_001..200 identifiers. */
public class EvDevicePartitioner implements Partitioner {
    @Override
    public void configure(Map<String, ?> configs) { }
    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        if (!(key instanceof String) || !((String) key).matches("EVCHARGE_[0-9]{3}")) {
            throw new IllegalArgumentException("Expected EVCHARGE_NNN key");
        }
        int id = Integer.parseInt(((String) key).substring(9));
        if (id < 1 || id > 200) throw new IllegalArgumentException("device id out of range");
        Integer count = cluster.partitionCountForTopic(topic);
        if (count == null || count < 1) throw new IllegalStateException("No partitions");
        return (id - 1) % count;
    }
    @Override
    public void close() { }
}

package io.franzoxide.jvm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/**
 * A source task. Polled records are kept until the host reports them
 * written, to call {@code commitRecord(record, metadata)} on them.
 */
final class SourceTaskAdapter {
    private final SourceTask task;
    private final ClassLoader loader;
    /** Records returned by poll and not yet acknowledged, oldest first. */
    private final ArrayDeque<SourceRecord> inFlight = new ArrayDeque<>();

    SourceTaskAdapter(SourceTask task, ClassLoader loader) {
        this.task = task;
        this.loader = loader;
    }

    /** The committed offsets given at start. */
    static final class Offsets implements OffsetStorageReader {
        private final Map<Map<String, Object>, Map<String, Object>> offsets = new HashMap<>();

        Offsets(List<Map.Entry<Map<String, Object>, Map<String, Object>>> entries) {
            for (Map.Entry<Map<String, Object>, Map<String, Object>> e : entries) {
                offsets.put(e.getKey(), e.getValue());
            }
        }

        @Override
        public <T> Map<String, Object> offset(Map<String, T> partition) {
            try {
                return offsets.get(Data.normalize(partition));
            } catch (Exception e) {
                throw new org.apache.kafka.connect.errors.ConnectException("invalid source partition " + partition, e);
            }
        }

        @Override
        public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
            Map<Map<String, T>, Map<String, Object>> out = new HashMap<>();
            for (Map<String, T> p : partitions) {
                out.put(p, offset(p));
            }
            return out;
        }
    }

    JsonNode call(String op, JsonNode req) throws Exception {
        switch (op) {
            case "source.start": {
                Map<String, String> config = Data.stringMap(req.get("config"));
                List<Map.Entry<Map<String, Object>, Map<String, Object>>> entries = new java.util.ArrayList<>();
                for (JsonNode o : req.path("offsets")) {
                    Map<String, Object> partition = Data.sourceMap(o.get("partition"));
                    if (partition != null) {
                        entries.add(Map.entry(partition, Data.sourceMap(o.get("offset"))));
                    }
                }
                Offsets reader = new Offsets(entries);
                SourceTaskContext context = new SourceTaskContext() {
                    @Override
                    public Map<String, String> configs() {
                        return config;
                    }

                    @Override
                    public OffsetStorageReader offsetStorageReader() {
                        return reader;
                    }
                };
                Bridge.withLoader(loader, () -> {
                    task.initialize(context);
                    task.start(config);
                    return null;
                });
                return Bridge.NODES.nullNode();
            }
            case "source.poll": {
                List<SourceRecord> records = Bridge.withLoader(loader, task::poll);
                ArrayNode out = Bridge.array();
                if (records != null) {
                    for (SourceRecord r : records) {
                        out.add(json(r));
                        synchronized (inFlight) {
                            inFlight.add(r);
                        }
                    }
                }
                return out;
            }
            case "source.commit": {
                commitRecords(req.path("metadata"));
                Bridge.withLoader(loader, () -> {
                    task.commit();
                    return null;
                });
                return Bridge.NODES.nullNode();
            }
            case "source.stop":
                Bridge.withLoader(loader, () -> {
                    task.stop();
                    return null;
                });
                return Bridge.NODES.nullNode();
            default:
                throw new IllegalArgumentException("unknown source task operation " + op);
        }
    }

    /**
     * Pairs the written records' metadata with the records in flight, in
     * order. Records skipped on the way (dropped by transforms) get
     * {@code commitRecord(record, null)}, as the worker does; a metadata whose
     * topic matches no record in flight (renamed by a transform) goes to the
     * oldest one.
     */
    private void commitRecords(JsonNode metadata) throws Exception {
        for (JsonNode m : metadata) {
            String topic = m.get("topic").asText();
            SourceRecord match = null;
            synchronized (inFlight) {
                boolean present = false;
                for (Iterator<SourceRecord> it = inFlight.iterator(); it.hasNext(); ) {
                    if (topic.equals(it.next().topic())) {
                        present = true;
                        break;
                    }
                }
                while (!inFlight.isEmpty() && match == null) {
                    SourceRecord r = inFlight.poll();
                    if (!present || topic.equals(r.topic())) {
                        match = r;
                    } else {
                        commitRecord(r, null);
                    }
                }
            }
            if (match == null) {
                return;
            }
            JsonNode ts = m.get("timestamp");
            RecordMetadata rm = new RecordMetadata(new TopicPartition(topic, m.get("partition").asInt()),
                    m.get("offset").asLong(), 0, ts == null || ts.isNull() ? -1L : ts.asLong(), -1, -1);
            commitRecord(match, rm);
        }
    }

    private void commitRecord(SourceRecord record, RecordMetadata metadata) throws Exception {
        Bridge.withLoader(loader, () -> {
            task.commitRecord(record, metadata);
            return null;
        });
    }

    private static ObjectNode json(SourceRecord r) throws Exception {
        ObjectNode o = Bridge.NODES.objectNode();
        o.set("sourcePartition", Data.sourceJson(r.sourcePartition()));
        o.set("sourceOffset", Data.sourceJson(r.sourceOffset()));
        o.put("topic", r.topic());
        if (r.kafkaPartition() != null) {
            o.put("partition", r.kafkaPartition());
        }
        o.set("key", Data.fromConnect(r.topic(), r.keySchema(), r.key()));
        o.set("value", Data.fromConnect(r.topic(), r.valueSchema(), r.value()));
        if (r.timestamp() != null) {
            o.put("timestamp", r.timestamp());
        }
        o.set("headers", Data.headersJson(r.topic(), r.headers()));
        return o;
    }
}

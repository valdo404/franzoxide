package io.franzoxide.jvm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.apache.kafka.connect.sink.SinkTaskContext;

/**
 * A sink task. What the task asks through its context (offsets, pause,
 * resume, commit, timeout) is collected and returned to the host with the
 * answer of each call.
 */
final class SinkTaskAdapter {
    private final SinkTask task;
    private final ClassLoader loader;
    private final Context context = new Context();

    SinkTaskAdapter(SinkTask task, ClassLoader loader) {
        this.task = task;
        this.loader = loader;
    }

    private static final class Context implements SinkTaskContext {
        Map<String, String> configs = Map.of();
        final Set<TopicPartition> assignment = new LinkedHashSet<>();
        final Map<TopicPartition, Long> seek = new LinkedHashMap<>();
        final Set<TopicPartition> paused = new LinkedHashSet<>();
        final List<TopicPartition> pause = new ArrayList<>();
        final List<TopicPartition> resume = new ArrayList<>();
        boolean requestCommit;
        Long timeout;

        @Override
        public Map<String, String> configs() {
            return configs;
        }

        @Override
        public synchronized void offset(Map<TopicPartition, Long> offsets) {
            seek.putAll(offsets);
        }

        @Override
        public synchronized void offset(TopicPartition tp, long offset) {
            seek.put(tp, offset);
        }

        @Override
        public synchronized void timeout(long timeoutMs) {
            timeout = timeoutMs;
        }

        @Override
        public synchronized Set<TopicPartition> assignment() {
            return new LinkedHashSet<>(assignment);
        }

        @Override
        public synchronized void pause(TopicPartition... partitions) {
            for (TopicPartition tp : partitions) {
                pause.add(tp);
                paused.add(tp);
            }
        }

        @Override
        public synchronized void resume(TopicPartition... partitions) {
            for (TopicPartition tp : partitions) {
                resume.add(tp);
                paused.remove(tp);
            }
        }

        @Override
        public synchronized void requestCommit() {
            requestCommit = true;
        }
    }

    /** The actions requested since the last call. */
    ObjectNode takeActions() {
        ObjectNode a = Bridge.NODES.objectNode();
        synchronized (context) {
            if (!context.seek.isEmpty()) {
                ArrayNode seek = a.putArray("seek");
                context.seek.forEach((tp, offset) ->
                        seek.addObject().put("topic", tp.topic()).put("partition", tp.partition()).put("offset", offset));
                context.seek.clear();
            }
            if (!context.pause.isEmpty()) {
                a.set("pause", Data.partitionsJson(context.pause));
                context.pause.clear();
            }
            if (!context.resume.isEmpty()) {
                a.set("resume", Data.partitionsJson(context.resume));
                context.resume.clear();
            }
            if (context.requestCommit) {
                a.put("requestCommit", true);
                context.requestCommit = false;
            }
            if (context.timeout != null) {
                a.put("timeoutMs", context.timeout);
                context.timeout = null;
            }
        }
        return a;
    }

    JsonNode call(String op, JsonNode req) throws Exception {
        switch (op) {
            case "sink.start": {
                Map<String, String> config = Data.stringMap(req.get("config"));
                context.configs = config;
                Bridge.withLoader(loader, () -> {
                    task.initialize(context);
                    task.start(config);
                    return null;
                });
                break;
            }
            case "sink.open": {
                List<TopicPartition> partitions = Data.partitions(req.get("partitions"));
                synchronized (context) {
                    context.assignment.addAll(partitions);
                }
                Bridge.withLoader(loader, () -> {
                    task.open(partitions);
                    return null;
                });
                break;
            }
            case "sink.close": {
                List<TopicPartition> partitions = Data.partitions(req.get("partitions"));
                Bridge.withLoader(loader, () -> {
                    task.close(partitions);
                    return null;
                });
                synchronized (context) {
                    partitions.forEach(context.assignment::remove);
                }
                break;
            }
            case "sink.put": {
                Collection<SinkRecord> records = records(req.get("records"));
                Bridge.withLoader(loader, () -> {
                    task.put(records);
                    return null;
                });
                break;
            }
            case "sink.preCommit": {
                Map<TopicPartition, OffsetAndMetadata> current = new HashMap<>();
                for (JsonNode o : req.get("offsets")) {
                    current.put(new TopicPartition(o.get("topic").asText(), o.get("partition").asInt()),
                            new OffsetAndMetadata(o.get("offset").asLong()));
                }
                Map<TopicPartition, OffsetAndMetadata> committable =
                        Bridge.withLoader(loader, () -> task.preCommit(current));
                ArrayNode out = Bridge.array();
                if (committable != null) {
                    committable.forEach((tp, om) -> out.addObject()
                            .put("topic", tp.topic()).put("partition", tp.partition()).put("offset", om.offset()));
                }
                return out;
            }
            case "sink.stop":
                Bridge.withLoader(loader, () -> {
                    task.stop();
                    return null;
                });
                break;
            default:
                throw new IllegalArgumentException("unknown sink task operation " + op);
        }
        return Bridge.NODES.nullNode();
    }

    private static List<SinkRecord> records(JsonNode array) throws Exception {
        List<SinkRecord> out = new ArrayList<>(array.size());
        for (JsonNode r : array) {
            String topic = r.get("topic").asText();
            SchemaAndValue key = Data.toConnect(topic, r.get("key"));
            SchemaAndValue value = Data.toConnect(topic, r.get("value"));
            JsonNode ts = r.get("timestamp");
            out.add(new SinkRecord(topic, r.get("partition").asInt(), key.schema(), key.value(),
                    value.schema(), value.value(), r.get("offset").asLong(),
                    ts == null || ts.isNull() ? null : ts.asLong(),
                    timestampType(r.path("timestampType").asText()),
                    Data.headers(topic, r.get("headers"))));
        }
        return out;
    }

    private static TimestampType timestampType(String name) {
        switch (name) {
            case "CreateTime":
                return TimestampType.CREATE_TIME;
            case "LogAppendTime":
                return TimestampType.LOG_APPEND_TIME;
            default:
                return TimestampType.NO_TIMESTAMP_TYPE;
        }
    }
}

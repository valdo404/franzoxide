package io.franzoxide.jvm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.header.Headers;
import org.apache.kafka.connect.json.JsonConverter;

/**
 * Connect data crosses JNI as JSON: keys, values and headers in the envelope
 * of the {@code JsonConverter} ({@code {"schema": ..., "payload": ...}}),
 * which the Rust converter reads and writes too; source partitions and
 * offsets as plain JSON, read like the worker reads them back from the
 * offsets topic (integers as {@code Long}).
 */
final class Data {
    private static final JsonConverter ENVELOPE = converter(true);
    private static final JsonConverter PLAIN = converter(false);

    private Data() {}

    private static JsonConverter converter(boolean schemas) {
        JsonConverter c = new JsonConverter();
        Map<String, Object> config = new HashMap<>();
        config.put("schemas.enable", Boolean.toString(schemas));
        config.put("converter.type", "value");
        c.configure(config);
        return c;
    }

    static List<String> strings(JsonNode array) {
        List<String> out = new ArrayList<>();
        if (array != null) {
            array.forEach(n -> out.add(n.asText()));
        }
        return out;
    }

    static Map<String, String> stringMap(JsonNode object) {
        Map<String, String> out = new LinkedHashMap<>();
        if (object != null) {
            object.fields().forEachRemaining(e -> out.put(e.getKey(), e.getValue().isNull() ? null : e.getValue().asText()));
        }
        return out;
    }

    static ObjectNode stringMapJson(Map<String, String> map) {
        ObjectNode o = Bridge.NODES.objectNode();
        map.forEach(o::put);
        return o;
    }

    static SchemaAndValue toConnect(String topic, JsonNode envelope) throws Exception {
        if (envelope == null || envelope.isNull()) {
            return SchemaAndValue.NULL;
        }
        return ENVELOPE.toConnectData(topic, Bridge.MAPPER.writeValueAsBytes(envelope));
    }

    static JsonNode fromConnect(String topic, Schema schema, Object value) throws Exception {
        byte[] bytes = ENVELOPE.fromConnectData(topic, schema, value);
        return bytes == null ? Bridge.NODES.nullNode() : Bridge.MAPPER.readTree(bytes);
    }

    /** A source partition or offset sent by the host. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> sourceMap(JsonNode json) throws Exception {
        if (json == null || json.isNull()) {
            return null;
        }
        Object value = PLAIN.toConnectData("", Bridge.MAPPER.writeValueAsBytes(json)).value();
        return (Map<String, Object>) value;
    }

    /** A source partition or offset of a connector, as plain JSON. */
    static JsonNode sourceJson(Map<String, ?> map) throws Exception {
        if (map == null) {
            return Bridge.NODES.nullNode();
        }
        byte[] bytes = PLAIN.fromConnectData("", null, map);
        return Bridge.MAPPER.readTree(new String(bytes, StandardCharsets.UTF_8));
    }

    /** A partition map as the host stored it: integers become {@code Long}. */
    static Map<String, Object> normalize(Map<String, ?> map) throws Exception {
        return map == null ? null : sourceMap(sourceJson(map));
    }

    static List<TopicPartition> partitions(JsonNode array) {
        List<TopicPartition> out = new ArrayList<>();
        if (array != null) {
            array.forEach(n -> out.add(new TopicPartition(n.get("topic").asText(), n.get("partition").asInt())));
        }
        return out;
    }

    static ArrayNode partitionsJson(Collection<TopicPartition> partitions) {
        ArrayNode out = Bridge.array();
        for (TopicPartition tp : partitions) {
            out.addObject().put("topic", tp.topic()).put("partition", tp.partition());
        }
        return out;
    }

    static Headers headers(String topic, JsonNode array) throws Exception {
        ConnectHeaders headers = new ConnectHeaders();
        if (array != null) {
            for (JsonNode h : array) {
                SchemaAndValue v = toConnect(topic, h.get("value"));
                headers.add(h.get("key").asText(), v);
            }
        }
        return headers;
    }

    static ArrayNode headersJson(String topic, Headers headers) throws Exception {
        ArrayNode out = Bridge.array();
        if (headers != null) {
            Iterator<Header> it = headers.iterator();
            while (it.hasNext()) {
                Header h = it.next();
                ObjectNode o = out.addObject();
                o.put("key", h.key());
                o.set("value", fromConnect(topic, h.schema(), h.value()));
            }
        }
        return out;
    }
}

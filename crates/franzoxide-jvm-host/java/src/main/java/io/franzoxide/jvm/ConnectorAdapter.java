package io.franzoxide.jvm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.connector.Connector;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.sink.SinkConnectorContext;
import org.apache.kafka.connect.source.SourceConnectorContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/** A connector instance and its context. */
final class ConnectorAdapter {
    private final long handle;
    private final Connector connector;
    private final ClassLoader loader;

    ConnectorAdapter(long handle, Connector connector, ClassLoader loader) {
        this.handle = handle;
        this.connector = connector;
        this.loader = loader;
    }

    /** Both sink and source connector contexts; offsets are not readable by connectors. */
    private final class Context implements SinkConnectorContext, SourceConnectorContext {
        @Override
        public void requestTaskReconfiguration() {
            try {
                Bridge.requestReconfiguration(handle);
            } catch (UnsatisfiedLinkError e) {
                System.err.println("franzoxide-jvm: task reconfiguration requested outside the host");
            }
        }

        @Override
        public void raiseError(Exception e) {
            System.err.println("franzoxide-jvm: connector " + connector.getClass().getName()
                    + " raised an error: " + e);
        }

        @Override
        public OffsetStorageReader offsetStorageReader() {
            return new SourceTaskAdapter.Offsets(List.of());
        }
    }

    JsonNode call(String op, JsonNode req) throws Exception {
        switch (op) {
            case "connector.start": {
                Map<String, String> config = Data.stringMap(req.get("config"));
                ConnectorContext context = new Context();
                Bridge.withLoader(loader, () -> {
                    connector.initialize(context);
                    connector.start(config);
                    return null;
                });
                return Bridge.NODES.nullNode();
            }
            case "connector.taskConfigs": {
                int max = req.get("maxTasks").asInt(1);
                List<Map<String, String>> configs = Bridge.withLoader(loader, () -> connector.taskConfigs(max));
                ArrayNode out = Bridge.array();
                for (Map<String, String> c : configs) {
                    out.add(Data.stringMapJson(c));
                }
                return out;
            }
            case "connector.stop":
                Bridge.withLoader(loader, () -> {
                    connector.stop();
                    return null;
                });
                return Bridge.NODES.nullNode();
            default:
                throw new IllegalArgumentException("unknown connector operation " + op);
        }
    }
}

package io.franzoxide.jvm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.connect.connector.Connector;
import org.apache.kafka.connect.errors.RetriableException;

/**
 * The single entry point of the Rust host: {@link #call} takes an operation,
 * the handle of a connector or task and a JSON request, and answers
 * {@code {"ok": result}} or {@code {"error": {...}}}. It never throws.
 *
 * <p>Each call runs with the thread context class loader set to the plugin's
 * loader, as the Kafka Connect worker does.
 */
public final class Bridge {
    static final ObjectMapper MAPPER = new ObjectMapper();
    static final JsonNodeFactory NODES = JsonNodeFactory.instance;

    private static final AtomicLong NEXT_HANDLE = new AtomicLong(1);
    private static final Map<Long, Object> HANDLES = new ConcurrentHashMap<>();
    private static volatile Plugins plugins;

    private Bridge() {}

    /** Implemented by the Rust host: {@code ConnectorContext.requestTaskReconfiguration()}. */
    static native void requestReconfiguration(long handle);

    public static String call(String op, long handle, String request) {
        ObjectNode response = NODES.objectNode();
        try {
            JsonNode req = request == null || request.isEmpty()
                    ? NODES.objectNode()
                    : MAPPER.readTree(request);
            Object target = handle == 0 ? null : HANDLES.get(handle);
            if (handle != 0 && target == null) {
                throw new IllegalStateException("unknown handle " + handle);
            }
            response.set("ok", dispatch(op, handle, target, req, response));
        } catch (Throwable t) {
            response.removeAll();
            response.set("error", describe(t));
        }
        try {
            return MAPPER.writeValueAsString(response);
        } catch (Throwable t) {
            return "{\"error\":{\"class\":\"" + t.getClass().getName()
                    + "\",\"message\":\"cannot serialize the response\"}}";
        }
    }

    private static JsonNode dispatch(String op, long handle, Object target, JsonNode req, ObjectNode response)
            throws Exception {
        switch (op) {
            case "init":
                plugins = new Plugins(Data.strings(req.get("pluginPath")));
                return plugins.descriptors();
            case "release":
                Object removed = HANDLES.remove(handle);
                if (removed instanceof AutoCloseable c) {
                    c.close();
                }
                return NODES.nullNode();
            case "connector.new": {
                Plugins.Loaded<Connector> loaded = plugins().newConnector(req.get("class").asText());
                long h = NEXT_HANDLE.getAndIncrement();
                HANDLES.put(h, new ConnectorAdapter(h, loaded.instance, loaded.loader));
                return NODES.numberNode(h);
            }
            case "task.new": {
                Plugins.Loaded<org.apache.kafka.connect.connector.Task> loaded =
                        plugins().newTask(req.get("connectorClass").asText());
                long h = NEXT_HANDLE.getAndIncrement();
                Object adapter = loaded.instance instanceof org.apache.kafka.connect.sink.SinkTask s
                        ? new SinkTaskAdapter(s, loaded.loader)
                        : new SourceTaskAdapter((org.apache.kafka.connect.source.SourceTask) loaded.instance,
                                loaded.loader);
                HANDLES.put(h, adapter);
                return NODES.numberNode(h);
            }
            default:
                break;
        }
        if (target instanceof ConnectorAdapter c) {
            return c.call(op, req);
        }
        if (target instanceof SinkTaskAdapter s) {
            JsonNode result = s.call(op, req);
            ObjectNode actions = s.takeActions();
            if (actions.size() > 0) {
                response.set("actions", actions);
            }
            return result;
        }
        if (target instanceof SourceTaskAdapter s) {
            return s.call(op, req);
        }
        throw new IllegalArgumentException("unknown operation " + op);
    }

    private static Plugins plugins() {
        Plugins p = plugins;
        if (p == null) {
            throw new IllegalStateException("the bridge is not initialized");
        }
        return p;
    }

    /** A call into connector code. */
    interface Body<T> {
        T run() throws Exception;
    }

    /** Runs {@code body} with the thread context class loader set to {@code loader}. */
    static <T> T withLoader(ClassLoader loader, Body<T> body) throws Exception {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(loader);
        try {
            return body.run();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    static ObjectNode describe(Throwable t) {
        ObjectNode e = NODES.objectNode();
        e.put("class", t.getClass().getName());
        StringBuilder message = new StringBuilder(String.valueOf(t.getMessage()));
        ArrayList<Throwable> seen = new ArrayList<>();
        for (Throwable c = t.getCause(); c != null && !seen.contains(c); c = c.getCause()) {
            seen.add(c);
            message.append(": ").append(c.getClass().getSimpleName()).append(": ").append(c.getMessage());
        }
        e.put("message", message.toString());
        StringWriter stack = new StringWriter();
        t.printStackTrace(new PrintWriter(stack));
        e.put("stack", stack.toString());
        // As the worker does: only the exception thrown counts, not its causes.
        e.put("retriable", t instanceof RetriableException);
        return e;
    }

    static ArrayNode array() {
        return NODES.arrayNode();
    }
}

package io.franzoxide.jvm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Stream;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.connector.Connector;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;
import org.apache.kafka.connect.source.SourceConnector;

/**
 * The connectors found in {@code plugin.path}, as the Kafka Connect worker
 * finds them: each directory or jar at the top of a {@code plugin.path} entry
 * is a plugin with its own class loader; connectors are found through their
 * {@code ServiceLoader} manifests and by scanning the jars' classes.
 */
final class Plugins {
    /** A new connector or task, with the loader of its plugin. */
    static final class Loaded<T> {
        final T instance;
        final ClassLoader loader;

        Loaded(T instance, ClassLoader loader) {
            this.instance = instance;
            this.loader = loader;
        }
    }

    private final Map<String, Class<? extends Connector>> connectors = new LinkedHashMap<>();
    private final Map<String, String> locations = new LinkedHashMap<>();

    Plugins(List<String> pluginPath) throws IOException {
        for (String entry : pluginPath) {
            Path root = Paths.get(entry.trim());
            if (!Files.exists(root)) {
                System.err.println("franzoxide-jvm: plugin.path entry " + root + " does not exist");
                continue;
            }
            if (isJar(root)) {
                load(root, List.of(root));
                continue;
            }
            List<Path> children;
            try (Stream<Path> s = Files.list(root)) {
                children = s.sorted().toList();
            }
            for (Path child : children) {
                if (isJar(child)) {
                    load(child, List.of(child));
                } else if (Files.isDirectory(child)) {
                    List<Path> jars;
                    try (Stream<Path> s = Files.walk(child)) {
                        jars = s.filter(Plugins::isJar).sorted().toList();
                    }
                    if (!jars.isEmpty()) {
                        load(child, jars);
                    }
                }
            }
        }
    }

    private static boolean isJar(Path p) {
        String name = p.getFileName().toString();
        return Files.isRegularFile(p) && (name.endsWith(".jar") || name.endsWith(".zip"));
    }

    private void load(Path location, List<Path> jars) throws IOException {
        URL[] urls = new URL[jars.size()];
        for (int i = 0; i < urls.length; i++) {
            urls[i] = jars.get(i).toUri().toURL();
        }
        PluginClassLoader loader = new PluginClassLoader(location.toString(), urls, Plugins.class.getClassLoader());
        List<Class<? extends Connector>> found = new ArrayList<>();
        // Services declared by the plugin (KIP-898 manifests).
        try {
            for (ServiceLoader.Provider<Connector> provider : ServiceLoader.load(Connector.class, loader)
                    .stream().toList()) {
                if (provider.type().getClassLoader() == loader) {
                    found.add(provider.type());
                }
            }
        } catch (Throwable t) {
            System.err.println("franzoxide-jvm: cannot read the connector services of " + location + ": " + t);
        }
        // Classes of the jars, for plugins without manifests.
        for (Path jar : jars) {
            try (JarFile file = new JarFile(jar.toFile())) {
                Enumeration<JarEntry> entries = file.entries();
                while (entries.hasMoreElements()) {
                    String name = entries.nextElement().getName();
                    if (!name.endsWith(".class") || name.contains("$") || name.endsWith("module-info.class")) {
                        continue;
                    }
                    String className = name.substring(0, name.length() - 6).replace('/', '.');
                    try {
                        Class<?> c = Class.forName(className, false, loader);
                        if (Connector.class.isAssignableFrom(c) && isConcrete(c) && c.getClassLoader() == loader) {
                            found.add(c.asSubclass(Connector.class));
                        }
                    } catch (Throwable ignored) {
                        // Classes with missing optional dependencies.
                    }
                }
            }
        }
        for (Class<? extends Connector> c : found) {
            if (connectors.putIfAbsent(c.getName(), c) == null) {
                locations.put(c.getName(), location.toString());
            }
        }
    }

    private static boolean isConcrete(Class<?> c) {
        if (c.isInterface() || Modifier.isAbstract(c.getModifiers()) || !Modifier.isPublic(c.getModifiers())) {
            return false;
        }
        try {
            return Modifier.isPublic(c.getConstructor().getModifiers());
        } catch (NoSuchMethodException e) {
            return false;
        }
    }

    private Class<? extends Connector> connectorClass(String name) {
        Class<? extends Connector> c = connectors.get(name);
        if (c == null) {
            throw new IllegalArgumentException("no connector class " + name + " in plugin.path");
        }
        return c;
    }

    Loaded<Connector> newConnector(String name) throws Exception {
        Class<? extends Connector> c = connectorClass(name);
        ClassLoader loader = c.getClassLoader();
        Connector connector = Bridge.withLoader(loader, () -> c.getDeclaredConstructor().newInstance());
        return new Loaded<>(connector, loader);
    }

    Loaded<Task> newTask(String connectorClass) throws Exception {
        Loaded<Connector> connector = newConnector(connectorClass);
        Task task = Bridge.withLoader(connector.loader, () -> {
            Class<? extends Task> taskClass = connector.instance.taskClass();
            return taskClass.getDeclaredConstructor().newInstance();
        });
        return new Loaded<>(task, connector.loader);
    }

    /** The descriptors of the connectors, for the Rust host. */
    ArrayNode descriptors() {
        ArrayNode out = Bridge.array();
        for (Map.Entry<String, Class<? extends Connector>> e : connectors.entrySet()) {
            Class<? extends Connector> c = e.getValue();
            ObjectNode d = Bridge.NODES.objectNode();
            d.put("class", c.getName());
            d.put("type", SinkConnector.class.isAssignableFrom(c) ? "sink"
                    : SourceConnector.class.isAssignableFrom(c) ? "source" : "unknown");
            d.put("location", locations.get(c.getName()));
            String version = "undefined";
            ArrayNode keys = Bridge.array();
            try {
                Connector instance = Bridge.withLoader(c.getClassLoader(),
                        () -> c.getDeclaredConstructor().newInstance());
                version = Bridge.withLoader(c.getClassLoader(), instance::version);
                ConfigDef def = Bridge.withLoader(c.getClassLoader(), instance::config);
                if (def != null) {
                    for (ConfigDef.ConfigKey k : def.configKeys().values()) {
                        keys.add(configKey(k));
                    }
                }
            } catch (Throwable t) {
                System.err.println("franzoxide-jvm: cannot describe " + c.getName() + ": " + t);
            }
            d.put("version", version == null ? "undefined" : version);
            d.set("configKeys", keys);
            if (!d.get("type").asText().equals("unknown")) {
                out.add(d);
            }
        }
        return out;
    }

    private static JsonNode configKey(ConfigDef.ConfigKey k) {
        ObjectNode o = Bridge.NODES.objectNode();
        o.put("name", k.name);
        o.put("type", k.type.name());
        boolean required = k.defaultValue == ConfigDef.NO_DEFAULT_VALUE;
        if (required || k.defaultValue == null) {
            o.putNull("default");
        } else if (k.defaultValue instanceof Password) {
            o.put("default", "[hidden]");
        } else {
            o.put("default", ConfigDef.convertToString(k.defaultValue, k.type));
        }
        o.put("required", required);
        o.put("importance", k.importance == null ? "MEDIUM" : k.importance.name());
        o.put("documentation", k.documentation == null ? "" : k.documentation);
        o.put("group", k.group == null ? "" : k.group);
        o.put("orderInGroup", k.orderInGroup);
        o.put("width", k.width == null ? "NONE" : k.width.name());
        o.put("displayName", k.displayName == null ? k.name : k.displayName);
        ArrayNode dependents = o.putArray("dependents");
        if (k.dependents != null) {
            k.dependents.forEach(dependents::add);
        }
        return o;
    }
}

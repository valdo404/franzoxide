package io.franzoxide.jvm;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Child first class loader of one plugin, like the worker's
 * {@code PluginClassLoader}: the plugin's own classes win, except for the
 * Java platform, the Kafka Connect API and clients, and the logging API,
 * which come from the host so that connectors and the host share them.
 */
final class PluginClassLoader extends URLClassLoader {
    /** Loaded by the host (the Connect API is shared); the rest is isolated. */
    private static final Pattern SHARED = Pattern.compile(
            "^(?:java|javax|jdk|sun|com\\.sun|org\\.w3c|org\\.xml|org\\.ietf|org\\.omg)\\..*"
                    + "|^org\\.slf4j\\..*|^org\\.apache\\.log4j\\..*"
                    + "|^org\\.apache\\.kafka\\.(?!connect\\.(?:file|mirror|transforms|converters|json)\\.).*");

    static {
        ClassLoader.registerAsParallelCapable();
    }

    private final String location;

    PluginClassLoader(String location, URL[] urls, ClassLoader parent) {
        super(urls, parent);
        this.location = location;
    }

    static boolean shared(String name) {
        return SHARED.matcher(name).matches();
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (shared(name)) {
            return super.loadClass(name, resolve);
        }
        synchronized (getClassLoadingLock(name)) {
            Class<?> c = findLoadedClass(name);
            if (c == null) {
                try {
                    c = findClass(name);
                } catch (ClassNotFoundException e) {
                    c = getParent().loadClass(name);
                }
            }
            if (resolve) {
                resolveClass(c);
            }
            return c;
        }
    }

    @Override
    public URL getResource(String name) {
        if (shared(name.replace('/', '.'))) {
            return super.getResource(name);
        }
        URL url = findResource(name);
        return url != null ? url : getParent().getResource(name);
    }

    @Override
    public Enumeration<URL> getResources(String name) throws IOException {
        List<URL> urls = new ArrayList<>(Collections.list(findResources(name)));
        urls.addAll(Collections.list(getParent().getResources(name)));
        return Collections.enumeration(urls);
    }

    @Override
    public String toString() {
        return "PluginClassLoader{" + location + "}";
    }
}

#!/bin/sh
# Runs a command trusting an optional extra CA (BuildKit secret `ca`), for
# builds behind a TLS intercepting proxy:
#   docker build --secret id=ca,src=/path/to/ca.crt ...
# Java builds also get the proxy of HTTPS_PROXY as system properties.
set -e
if [ -s /run/secrets/ca ]; then
    export CARGO_HTTP_CAINFO=/run/secrets/ca SSL_CERT_FILE=/run/secrets/ca
    if [ -d /etc/apt/apt.conf.d ]; then
        echo "Acquire::https::CAInfo \"/run/secrets/ca\";" > /etc/apt/apt.conf.d/99ca
    fi
    sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources 2>/dev/null || true
    if command -v keytool >/dev/null 2>&1 && [ -n "$JAVA_HOME" ]; then
        cp "$JAVA_HOME/lib/security/cacerts" /tmp/cacerts
        # keytool reads one certificate per file: split the bundle.
        mkdir -p /tmp/ca
        awk '/BEGIN CERTIFICATE/{n++} n{print > ("/tmp/ca/" n ".pem")}' /run/secrets/ca
        for pem in /tmp/ca/*.pem; do
            keytool -importcert -noprompt -keystore /tmp/cacerts -storepass changeit \
                -alias "build-ca-$(basename "$pem" .pem)" -file "$pem" >/dev/null 2>&1 || true
        done
        JAVA_TOOL_OPTIONS="$JAVA_TOOL_OPTIONS -Djavax.net.ssl.trustStore=/tmp/cacerts"
    fi
fi
proxy="${HTTPS_PROXY:-$https_proxy}"
if [ -n "$proxy" ] && command -v java >/dev/null 2>&1; then
    hostport="${proxy#*://}"
    hostport="${hostport##*@}"
    hostport="${hostport%%/*}"
    JAVA_TOOL_OPTIONS="$JAVA_TOOL_OPTIONS -Dhttps.proxyHost=${hostport%:*} -Dhttps.proxyPort=${hostport##*:} -Dhttp.proxyHost=${hostport%:*} -Dhttp.proxyPort=${hostport##*:}"
fi
[ -n "$JAVA_TOOL_OPTIONS" ] && export JAVA_TOOL_OPTIONS
exec "$@"

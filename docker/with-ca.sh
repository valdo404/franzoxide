#!/bin/sh
# Runs a command trusting an optional extra CA (BuildKit secret `ca`), for
# builds behind a TLS intercepting proxy:
#   docker build --secret id=ca,src=/path/to/ca.crt ...
set -e
if [ -s /run/secrets/ca ]; then
    export CARGO_HTTP_CAINFO=/run/secrets/ca SSL_CERT_FILE=/run/secrets/ca
    echo "Acquire::https::CAInfo \"/run/secrets/ca\";" > /etc/apt/apt.conf.d/99ca
    sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources 2>/dev/null || true
fi
exec "$@"

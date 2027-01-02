#!/bin/sh
set -eu
umask 077
out=tls/bridge-local

fail() {
    echo "$out: $*" >&2
    exit 1
}

validate() {
    dir=$1
    for name in bridge api; do
        for file in "$name-ca.crt" "$name.crt" "$name.key"; do
            [ -s "$dir/$file" ] || fail "missing or empty $file"
        done
        cert=$(openssl x509 -in "$dir/$name.crt" -pubkey -noout) || fail "invalid $name.crt"
        key=$(openssl pkey -in "$dir/$name.key" -passin pass: -pubout) || fail "invalid $name.key"
        [ "$key" = "$cert" ] || fail "$name.key does not match $name.crt"
    done
    for host in bridge localhost; do
        openssl verify -purpose sslserver -verify_hostname "$host" -CAfile "$dir/bridge-ca.crt" "$dir/bridge.crt" >/dev/null || fail "invalid server certificate for $host"
    done
    openssl verify -purpose sslserver -verify_ip 127.0.0.1 -CAfile "$dir/bridge-ca.crt" "$dir/bridge.crt" >/dev/null || fail 'invalid server certificate for 127.0.0.1'
    openssl verify -purpose sslclient -CAfile "$dir/api-ca.crt" "$dir/api.crt" >/dev/null || fail 'invalid API client certificate'
    if openssl verify -purpose sslclient -CAfile "$dir/bridge-ca.crt" "$dir/api.crt" >/dev/null 2>&1; then
        fail 'server and client require independent CAs'
    fi
}

if [ -e "$out" ] || [ -L "$out" ]; then
    validate "$out"
    exit 0
fi
mkdir -p tls
work=$(mktemp -d tls/.bridge-local.XXXXXX)
trap 'rm -rf "$work"' EXIT
mkdir "$work/ready"
(
    cd "$work"
    for name in bridge api; do
        openssl req -new -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650 \
            -subj "/CN=Local $name CA" -addext 'basicConstraints=critical,CA:TRUE' \
            -addext 'keyUsage=critical,keyCertSign,cRLSign' -keyout ca.key -out "ready/$name-ca.crt"
        openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=$name" \
            -keyout "ready/$name.key" -out leaf.csr
        {
            echo 'basicConstraints=critical,CA:FALSE'
            echo 'keyUsage=critical,digitalSignature'
            if [ "$name" = bridge ]; then
                echo 'extendedKeyUsage=serverAuth'
                echo 'subjectAltName=DNS:bridge,DNS:localhost,IP:127.0.0.1'
            else
                echo 'extendedKeyUsage=clientAuth'
            fi
        } >leaf.ext
        openssl x509 -req -in leaf.csr -days 825 -CA "ready/$name-ca.crt" -CAkey ca.key \
            -set_serial "0x$(openssl rand -hex 16)" -extfile leaf.ext -out "ready/$name.crt"
        rm ca.key
    done
)
validate "$work/ready"
mv -Tn "$work/ready" "$out"
if [ -d "$work/ready" ]; then validate "$out"; fi

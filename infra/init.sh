#!/bin/sh
set -eu
umask 077
sh services/bridge/init-tls.sh
# Не исполняем .env как shell-код и не меняем уже выданные пароли.
tmp=$(mktemp .env.XXXXXX)
trap 'rm -f "$tmp" "$tmp.ready"' EXIT
if [ -f .env ]; then
    cp .env "$tmp"
    while IFS='=' read -r key value; do
        case "$key" in ''|'#'*) continue ;; esac
        if ! grep -q "^${key}=" .env; then
            printf '\n%s=%s\n' "$key" "$value" >> "$tmp"
        fi
    done < .env.example
else
    cp .env.example "$tmp"
fi
while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in
        *_PASSWORD=|*_SECRET=|*_SECRET_KEY=|*_SECRET_ACCESS_KEY=|*_CONTROL_TOKEN=)
            secret=$(openssl rand -hex 24)
            line=$line$secret ;;
    esac
    printf '%s\n' "$line"
done < "$tmp" > "$tmp.ready"
mv "$tmp.ready" .env

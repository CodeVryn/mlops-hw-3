#!/bin/sh
set -eu
umask 077
if [ ! -e .env ]; then
    tmp=$(mktemp .env.XXXXXXXX)
    trap 'unlink "$tmp"' EXIT
    for name in POSTGRES_PASSWORD DOMAIN_SECRET TOKEN_ALICE TOKEN_ANTON TOKEN_BORIS TOKEN_OLGA; do
        value=$(openssl rand -hex 24)
        printf '%s=%s\n' "$name" "$value"
    done > "$tmp"
    ln "$tmp" .env
fi

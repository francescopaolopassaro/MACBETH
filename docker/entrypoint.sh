#!/bin/sh
# Entry point of the MACBETH server images. MACBETH_KIND says which server the image holds: net or rust.
#
# Accounts, secrets and tenant state are kept in a Redis. Unless an external one is given (ConnectionStrings__redis on
# .NET, MACBETH_REDIS on Rust: host:port[,password=...]), a Redis of the container's own starts first, listening on
# loopback only, with its data under /data/redis. MACBETH_EMBEDDED_REDIS=false turns it off.
set -u
umask 077
DATA=/data
redis_pid=""

fail() {
    echo "macbeth: $*" >&2
    exit 1
}

# A random value of 24 characters, made once and kept in the data volume.
kept() {
    if [ ! -s "$DATA/$1" ]; then
        head -c 18 /dev/urandom | base64 | tr '+/' 'xz' > "$DATA/$1" || fail "cannot write $DATA/$1"
        echo "macbeth: $2 (kept in $DATA/$1): $(cat "$DATA/$1")"
    fi
}

embedded=${MACBETH_EMBEDDED_REDIS:-true}
if [ "$MACBETH_KIND" = net ]; then external=${ConnectionStrings__redis:-}; else external=${MACBETH_REDIS:-}; fi
if [ -n "$external" ]; then embedded=false; fi
for argument in "$@"; do
    case "$argument" in --secrets-redis | --secrets-postgres-file | --setup-file) embedded=false external="" ;; esac
done

# `--setup` is the interactive wizard: run it as it is.
for argument in "$@"; do
    if [ "$argument" = --setup ]; then
        if [ "$MACBETH_KIND" = net ]; then exec dotnet /app/Macbeth.Server.dll "$@"; fi
        exec macbeth-server --data "$DATA/macbeth" "$@"
    fi
done

database=""
if [ "$embedded" = true ]; then
    mkdir -p "$DATA/redis" || fail "cannot write in $DATA"
    redis-server --bind 127.0.0.1 --port 6379 --protected-mode yes --dir "$DATA/redis" --appendonly yes --loglevel warning &
    redis_pid=$!
    tries=0
    until redis-cli -h 127.0.0.1 -p 6379 ping 2>/dev/null | grep -q PONG; do
        tries=$((tries + 1))
        if [ "$tries" -ge 300 ] || ! kill -0 "$redis_pid" 2>/dev/null; then fail "the Redis of the container did not start"; fi
        sleep 0.1
    done

    database=127.0.0.1:6379
else
    database=$external
fi

# The first start chooses that Redis as the database, as `--setup` would.
if [ -n "$database" ] && [ ! -e "$DATA/macbeth.setup.json" ]; then
    if [ "$MACBETH_KIND" = net ]; then
        printf '3\n%s\n' "$database" | dotnet /app/Macbeth.Server.dll --setup || fail "setup failed"
    else
        printf '3\n%s\n' "$database" | macbeth-server --data "$DATA/macbeth" --setup || fail "setup failed"
    fi
fi

# "admin"/"admin" is accepted only from inside the container: a new administrator starts with a password of its own.
if [ -z "${MACBETH_ADMIN_PASSWORD:-}" ]; then
    kept initial-admin-password "first password of the user 'admin', to be changed at the first login"
    MACBETH_ADMIN_PASSWORD=$(cat "$DATA/initial-admin-password")
    export MACBETH_ADMIN_PASSWORD
fi

if [ "$MACBETH_KIND" = net ]; then
    dotnet /app/Macbeth.Server.dll "$@" &
else
    if [ -z "${MACBETH_TOKEN:-}" ]; then
        kept line-token "token of the line protocol"
        MACBETH_TOKEN=$(cat "$DATA/line-token")
        export MACBETH_TOKEN
    fi
    # Arguments of `docker run` come first: the server takes the first of a repeated option.
    macbeth-server "$@" --data "$DATA/macbeth" --bind 0.0.0.0 --http-port 8080 &
fi
server_pid=$!

stopping=""
trap 'stopping=1; kill -TERM "$server_pid" 2>/dev/null' TERM INT
status=0
wait "$server_pid" || status=$?
while kill -0 "$server_pid" 2>/dev/null; do
    status=0
    wait "$server_pid" || status=$?
done
if [ -n "$redis_pid" ]; then
    redis-cli -h 127.0.0.1 -p 6379 shutdown >/dev/null 2>&1 || true
    wait "$redis_pid" 2>/dev/null || true
fi
# Ending on the signal it was sent is a clean stop (128 + TERM).
if [ -n "$stopping" ] && [ "$status" -eq 143 ]; then status=0; fi
exit "$status"

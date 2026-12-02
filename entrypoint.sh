#!/bin/sh
set -e

mkdir -p /run/nginx /app/data

# Start Java backend in background
java -cp "out:lib/*" Main &
JAVA_PID=$!

# Start Nginx in foreground
nginx -g "daemon off;" &
NGINX_PID=$!

# Forward signals and wait for clean shutdown (so Java can checkpoint/close SQLite)
SHUTTING_DOWN=0
shutdown() {
    SHUTTING_DOWN=1
    kill -TERM "$NGINX_PID" "$JAVA_PID" 2>/dev/null || true
}
trap shutdown INT TERM

while kill -0 "$JAVA_PID" 2>/dev/null && kill -0 "$NGINX_PID" 2>/dev/null; do
    sleep 1 &
    wait $! 2>/dev/null || true
    if [ "$SHUTTING_DOWN" -eq 1 ]; then
        break
    fi
done

if [ "$SHUTTING_DOWN" -eq 1 ]; then
    wait "$JAVA_PID" 2>/dev/null || true
    wait "$NGINX_PID" 2>/dev/null || true
    exit 0
fi

kill -TERM "$JAVA_PID" "$NGINX_PID" 2>/dev/null || true
wait "$JAVA_PID" 2>/dev/null || true
wait "$NGINX_PID" 2>/dev/null || true
exit 1

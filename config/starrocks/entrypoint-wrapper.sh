#!/bin/bash
set -e

# --- Apply custom configs before starting StarRocks ---
# Our configs are mounted at /etc/starrocks/config/ (read-only staging).
# Copy them over the image defaults so StarRocks reads our jvm_heap_size,
# mem_limit, and other tuning. The image's entrypoint may append additional
# settings (e.g. priority_networks) after the copy.
STAGED_FE="/etc/starrocks/config/fe.local.conf"
STAGED_BE="/etc/starrocks/config/be.local.conf"
if [ -f "$STAGED_FE" ]; then
    cp "$STAGED_FE" /data/deploy/starrocks/fe/conf/fe.conf
fi
if [ -f "$STAGED_BE" ]; then
    cp "$STAGED_BE" /data/deploy/starrocks/be/conf/be.conf
fi

# --- Auth precondition guard ---
# When auth is on, refuse to start without a root password. Without this
# guard, `docker compose up` (bypassing `sdp db start`'s env injection)
# would let StarRocks come up with no password set even though
# STARROCKS_AUTH_ENABLED=true — silently weakening auth.
if [ "${STARROCKS_AUTH_ENABLED:-}" = "true" ] && [ -z "${STARROCKS_ROOT_PASSWORD:-}" ]; then
    echo "[ERROR] STARROCKS_AUTH_ENABLED=true but STARROCKS_ROOT_PASSWORD is empty. Start StarRocks via 'sdp db start' (which prompts for the admin password) or 'sdp db recover-password'." >&2
    exit 1
fi

# --- Fresh install detection ---
# On fresh installs with auth, the allin1 director tries to register BE
# using MYSQL_PWD. But FE has no password yet, so connecting WITH a password
# fails ("Password error"). Unset MYSQL_PWD so the director connects
# passwordlessly. Our entrypoint sets the root password after BE registers.
# On restarts, FE metadata exists and MYSQL_PWD must stay set.
if [ -n "$STARROCKS_ROOT_PASSWORD" ] && [ -z "$(ls -A /data/deploy/starrocks/fe/meta 2>/dev/null)" ]; then
    unset MYSQL_PWD
fi

# --- Start StarRocks (original entrypoint) in background ---
# The allin1-ubuntu image default: ENTRYPOINT [tini --] CMD [./entrypoint.sh]
# Since we override entrypoint, docker-compose sets init: true for tini.
/data/deploy/entrypoint.sh &
SR_PID=$!

cleanup() {
    echo "[sdp] Shutting down StarRocks..."
    kill -TERM "$SR_PID" 2>/dev/null
    wait "$SR_PID" 2>/dev/null
}
trap cleanup TERM INT

# Helper: run mysql command, trying passwordless first then with password.
# Auth state persists across restarts, so both must be attempted.
sr_mysql() {
    mysql -h 127.0.0.1 -P 9030 -u root --skip-password "$@" 2>/dev/null \
        || mysql -h 127.0.0.1 -P 9030 -u root -p"${STARROCKS_ROOT_PASSWORD}" "$@" 2>/dev/null
}

# --- Wait for StarRocks FE to be ready ---
echo "[sdp] Waiting for StarRocks FE to be ready..."
MAX_RETRIES=60
RETRY_INTERVAL=5
for i in $(seq 1 $MAX_RETRIES); do
    if sr_mysql -e "SELECT 1" >/dev/null 2>&1; then
        echo "[sdp] StarRocks FE is ready"
        break
    fi
    if ! kill -0 "$SR_PID" 2>/dev/null; then
        echo "[sdp] ERROR: StarRocks process exited unexpectedly"
        exit 1
    fi
    if [ "$i" -eq "$MAX_RETRIES" ]; then
        echo "[sdp] ERROR: StarRocks FE failed to start within $((MAX_RETRIES * RETRY_INTERVAL))s"
        exit 1
    fi
    sleep $RETRY_INTERVAL
done

# --- Wait for StarRocks BE to register ---
echo "[sdp] Waiting for Backend to register..."
for i in $(seq 1 $MAX_RETRIES); do
    if sr_mysql -e "SHOW BACKENDS\G" 2>/dev/null | grep -q "Alive: true"; then
        echo "[sdp] Backend is registered and alive"
        break
    fi
    if ! kill -0 "$SR_PID" 2>/dev/null; then
        echo "[sdp] ERROR: StarRocks process exited unexpectedly"
        exit 1
    fi
    if [ "$i" -eq "$MAX_RETRIES" ]; then
        echo "[sdp] ERROR: StarRocks BE failed to register within $((MAX_RETRIES * RETRY_INTERVAL))s"
        exit 1
    fi
    sleep $RETRY_INTERVAL
done

# Escape a value for a single-quoted SQL string literal: backslash first, then the quote.
sql_escape() {
    local s=${1//\\/\\\\}
    printf '%s' "${s//\'/\'\'}"
}

# --- Set root password if provided ---
if [ -n "$STARROCKS_ROOT_PASSWORD" ]; then
    ESCAPED_PW=$(sql_escape "$STARROCKS_ROOT_PASSWORD")

    if mysql -h 127.0.0.1 -P 9030 -u root --skip-password -e "SELECT 1" >/dev/null 2>&1; then
        # Passwordless access works — fresh install or password not yet set
        echo "[sdp] Setting root password..."
        mysql -h 127.0.0.1 -P 9030 -u root --skip-password -e \
            "ALTER USER root IDENTIFIED BY '${ESCAPED_PW}'" 2>/dev/null
        echo "[sdp] Root password set"
    fi
    # The fresh-install branch above unset MYSQL_PWD; the client reads the password from it again here, never from its command line.
    export MYSQL_PWD="$STARROCKS_ROOT_PASSWORD"
    MYSQL_AUTH=(-u root)
else
    MYSQL_AUTH=(-u root --skip-password)
fi

# --- Create/sync read-only user from .ro_credentials ---
# Username comes from $STARROCKS_RO_USER (mirrored from yaml via .env).
# Password comes from .ro_credentials, which holds only the password.
# RO user is optional under auth — when STARROCKS_RO_USER is empty, no RO
# user was configured at setup time, so skip silently. When it IS set, the
# password file MUST be present — otherwise that's setup/state drift and
# we refuse so the failure is visible at `db start` time rather than
# letting the healthcheck pass with broken auth. Sync SQL failure is
# also fatal (was warn-and-continue before).
RO_CREDS_FILE="/data/starrocks/.ro_credentials"
if [ -n "${STARROCKS_RO_USER:-}" ]; then
    if [ ! -f "$RO_CREDS_FILE" ]; then
        echo "[ERROR] STARROCKS_RO_USER='${STARROCKS_RO_USER}' but no password found at $RO_CREDS_FILE. Re-run 'sdp db setup --add starrocks' or 'sdp db recover-password' to regenerate." >&2
        exit 1
    fi
    RO_USER=$(sql_escape "$STARROCKS_RO_USER")
    RO_PASS=$(sql_escape "$(cat "$RO_CREDS_FILE")")

    echo "[sdp] Syncing read-only user: $STARROCKS_RO_USER"
    if ! mysql -h 127.0.0.1 -P 9030 "${MYSQL_AUTH[@]}" -e "
        CREATE USER IF NOT EXISTS '${RO_USER}' IDENTIFIED BY '${RO_PASS}';
        ALTER USER '${RO_USER}' IDENTIFIED BY '${RO_PASS}';
        CREATE ROLE IF NOT EXISTS 'sdp_readonly';
        GRANT SELECT ON ALL TABLES IN ALL DATABASES TO ROLE 'sdp_readonly';
        GRANT 'sdp_readonly' TO '${RO_USER}';
        SET DEFAULT ROLE 'sdp_readonly' TO '${RO_USER}';
    "; then
        echo "[ERROR] Failed to sync read-only user '${STARROCKS_RO_USER}'. Check 'sdp db status' and StarRocks logs." >&2
        exit 1
    fi
    echo "[sdp] Read-only user synced: $STARROCKS_RO_USER"
fi

echo "[sdp] Auth setup complete"

# --- Wait for StarRocks process ---
wait "$SR_PID"

#!/bin/sh
set -eu

# When started as root (default on Railway, including when a Persistent Volume
# is mounted as root:root at /data), ensure SQLite data directories and DB files
# are owned by the non-root `monitor` user without touching system directories,
# then drop privileges cleanly via setpriv with HOME=/home/monitor.
if [ "$(id -u)" -eq 0 ]; then
    MON_UID="$(id -u monitor)"
    MON_GID="$(id -g monitor)"

    mkdir -p /data /app
    chown "${MON_UID}:${MON_GID}" /data /app 2>/dev/null || true
    chown "${MON_UID}:${MON_GID}" /data/*.db /data/*.db-wal /data/*.db-shm 2>/dev/null || true

    case "${DATABASE_URL:-}" in
        sqlite:*)
            raw_path="${DATABASE_URL#sqlite://}"
            if [ "$raw_path" = "$DATABASE_URL" ]; then
                raw_path="${DATABASE_URL#sqlite:}"
            fi
            raw_path="${raw_path#file:}"
            clean_path="${raw_path%%\?*}"
            if [ -n "$clean_path" ] && [ "$clean_path" != ":memory:" ]; then
                db_dir="$(dirname "$clean_path")"
                case "$db_dir" in
                    ""|"."|"/"|"/tmp"|"/var"|"/var/lib"|"/etc"|"/usr"|"/root"|"/bin"|"/sbin"|"/lib")
                        # Never chown system directories; only ensure target DB files if present
                        ;;
                    *)
                        mkdir -p "$db_dir" 2>/dev/null || true
                        chown "${MON_UID}:${MON_GID}" "$db_dir" 2>/dev/null || true
                        ;;
                esac
                for f in "$clean_path" "${clean_path}-wal" "${clean_path}-shm"; do
                    if [ -e "$f" ]; then
                        chown "${MON_UID}:${MON_GID}" "$f" 2>/dev/null || true
                    fi
                done
            fi
            ;;
    esac

    export HOME=/home/monitor
    export USER=monitor
    exec setpriv --reuid="${MON_UID}" --regid="${MON_GID}" --clear-groups -- /usr/local/bin/bsc-token-monitor "$@"
fi

exec /usr/local/bin/bsc-token-monitor "$@"

#!/bin/sh
set -eu

# When started as root (default on Railway, including when a Persistent Volume
# is mounted as root:root at /data), ensure SQLite data directories are owned
# by the non-root `monitor` user, then drop privileges cleanly via setpriv.
if [ "$(id -u)" -eq 0 ]; then
    MON_UID="$(id -u monitor)"
    MON_GID="$(id -g monitor)"

    mkdir -p /data /app
    chown -R "${MON_UID}:${MON_GID}" /data /app 2>/dev/null || true

    case "${DATABASE_URL:-}" in
        sqlite:*)
            raw_path="${DATABASE_URL#sqlite://}"
            if [ "$raw_path" = "$DATABASE_URL" ]; then
                raw_path="${DATABASE_URL#sqlite:}"
            fi
            clean_path="${raw_path%%\?*}"
            if [ -n "$clean_path" ] && [ "$clean_path" != ":memory:" ]; then
                db_dir="$(dirname "$clean_path")"
                if [ -n "$db_dir" ] && [ "$db_dir" != "." ] && [ "$db_dir" != "/" ]; then
                    mkdir -p "$db_dir" 2>/dev/null || true
                    chown -R "${MON_UID}:${MON_GID}" "$db_dir" 2>/dev/null || true
                fi
            fi
            ;;
    esac

    exec setpriv --reuid="${MON_UID}" --regid="${MON_GID}" --clear-groups -- /usr/local/bin/bsc-token-monitor "$@"
fi

exec /usr/local/bin/bsc-token-monitor "$@"

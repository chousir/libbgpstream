#!/bin/sh
# Bind-mount permission fix (task 2).
#
# When a host folder is bind-mounted (`docker run -v /host/dir:/data`), the
# container process must be able to write to it. The host dir is owned by some
# host uid/gid that need not exist in the image, so a fixed-uid container user
# often gets EACCES.
#
# This entrypoint, when started as root, creates the data dir, chowns it to a
# configurable PUID:PGID (default 1000:1000 -- typically the host user), then
# drops privileges to that uid via gosu and execs the real command. Set
# PUID/PGID to the host owner (`-e PUID=$(id -u) -e PGID=$(id -g)`) so files land
# owned by you on the host.
#
# If the container is already started non-root (e.g. `docker run --user 1000`),
# we skip the chown and just exec.
set -e

DATA_DIR="${BMP_OUTPUT_DIR:-/data}"
PUID="${PUID:-1000}"
PGID="${PGID:-1000}"

if [ "$(id -u)" = "0" ]; then
  mkdir -p "$DATA_DIR"
  if ! chown -R "$PUID:$PGID" "$DATA_DIR" 2>/dev/null; then
    echo "entrypoint: warning: could not chown $DATA_DIR to $PUID:$PGID" >&2
  fi
  exec gosu "$PUID:$PGID" "$@"
fi

# already non-root
mkdir -p "$DATA_DIR" 2>/dev/null || true
exec "$@"

#!/bin/sh
# On first start, clone the primary. -R writes standby.signal and primary_conninfo.
# The arguments are the same server command line that the primary uses.
set -e
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  pg_basebackup -h primary -U postgres -D "$PGDATA" -R -X stream -c fast
  chmod 0700 "$PGDATA"
fi
exec "$@"

#!/bin/sh
# Allow the replica to stream WAL from the primary (local lab only).
echo "host replication all all trust" >> "$PGDATA/pg_hba.conf"

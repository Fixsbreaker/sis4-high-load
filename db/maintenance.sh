#!/bin/sh
# The same full VACUUM on one big table (s1) and on its 16 partitions (s2). It runs inside
# the primary container. DISABLE_PAGE_SKIPPING reads every page, so both runs do the same
# work whatever the visibility map says. Three runs each.
q() { psql -U postgres -v ON_ERROR_STOP=1 -At "$@"; }
timed() { # database, table
  printf '\\timing on\nVACUUM (DISABLE_PAGE_SKIPPING, PARALLEL 0) %s;\n' "$2" | q -d "$1" | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p'
}
for run in 1 2 3; do
  echo "run $run: s1 whole votes table      $(timed polls_s1 votes) ms"
  echo "run $run: s2 all 16 partitions      $(timed polls_s2 votes) ms"
  echo "run $run: s2 one partition (p00)    $(timed polls_s2 votes_p00) ms"
done
for db in polls_s0 polls_s1 polls_s2; do
  echo "--- sizes $db"
  q -d "$db" -F ' | ' <<'SQL'
SELECT t, pg_size_pretty(sum(pg_relation_size(r))), 'indexes ' || pg_size_pretty(sum(pg_indexes_size(r))),
       'largest single index ' || pg_size_pretty(max((SELECT max(pg_relation_size(indexrelid)) FROM pg_index WHERE indrelid = r)))
FROM (SELECT CASE WHEN relname LIKE 'votes%' THEN 'votes' ELSE relname END AS t, oid AS r
      FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind = 'r') x
GROUP BY t ORDER BY t;
SQL
done

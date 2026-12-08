#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
sql() { bash scripts/sql.sh "$@"; }
scalar() { sql --output-format TSV --execute "$1"; }

table=lakehouse.silver.evolution_demo
sql --execute "
    DROP TABLE IF EXISTS $table;
    CREATE TABLE $table WITH (format = 'PARQUET', format_version = 2) AS
    SELECT orderkey, linenumber, net_amount
    FROM lakehouse.silver.shipping_lines ORDER BY orderkey, linenumber LIMIT 3;
"

snapshot=$(scalar "SELECT snapshot_id FROM lakehouse.silver.\"evolution_demo\$snapshots\"")
sql --execute "
    ALTER TABLE $table ADD COLUMN source_note VARCHAR;
    ALTER TABLE $table RENAME COLUMN source_note TO audit_note;
    SELECT orderkey, linenumber, audit_note FROM $table ORDER BY orderkey, linenumber;
"
[[ $(scalar "SELECT count(*) FROM $table WHERE audit_note IS NULL") == "3" ]]

read -r orderkey linenumber <<< "$(scalar "
    SELECT orderkey, linenumber FROM $table ORDER BY orderkey, linenumber LIMIT 1
")"
sql --execute "
    DELETE FROM $table WHERE orderkey = $orderkey AND linenumber = $linenumber;
"
[[ $(scalar "SELECT count(*) FROM $table") == "2" ]]
sql --execute "
    SELECT count(*) AS rows_now FROM $table;
    SELECT count(*) AS rows_in_snapshot FROM $table FOR VERSION AS OF $snapshot;
    ALTER TABLE $table EXECUTE rollback_to_snapshot($snapshot);
    SELECT count(*) AS rows_after_rollback FROM $table;
"
[[ $(scalar "SELECT count(*) FROM $table") == "3" ]]
printf 'Снапшот %s восстановлен. В таблице снова 3 строки.\n' "$snapshot"

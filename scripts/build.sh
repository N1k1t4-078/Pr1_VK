#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

active_nodes=0
node_query="SELECT count(*) FROM system.runtime.nodes WHERE state = 'active'"
for attempt in {1..20}; do
    if active_nodes=$(bash scripts/sql.sh --output-format TSV --execute "$node_query" 2>/dev/null) &&
        [[ $active_nodes =~ ^[1-9][0-9]*$ ]]; then
        break
    fi
    sleep 2
done
if ! [[ $active_nodes =~ ^[1-9][0-9]*$ ]]; then
    printf 'Trino не зарегистрировал ни одного активного узла.\n' >&2
    exit 1
fi

for spec in bronze:ZSTD bronze_gzip:GZIP; do
    schema=${spec%:*}
    codec=${spec#*:}
    printf '\nBronze: %s (%s)\n' "$schema" "$codec"
    {
        printf 'CREATE SCHEMA IF NOT EXISTS lakehouse.%s;\n' "$schema"
        printf "SET SESSION lakehouse.compression_codec = '%s';\n" "$codec"
        sed "s/__BRONZE__/$schema/g" sql/01_bronze.sql
    } | bash scripts/sql.sh --file /dev/stdin
done

printf '\nSilver и Gold\n'
{
    printf "SET SESSION lakehouse.compression_codec = 'ZSTD';\n"
    printf 'CREATE SCHEMA IF NOT EXISTS lakehouse.silver;\n'
    printf 'CREATE SCHEMA IF NOT EXISTS lakehouse.gold;\n'
    printf "CREATE TABLE IF NOT EXISTS lakehouse.silver.shipping_lines WITH (format = 'PARQUET') AS\n"
    sed 's/__BRONZE__/bronze/g' sql/02_shipping_lines.sql
    printf "CREATE TABLE IF NOT EXISTS lakehouse.gold.shipping_priority WITH (format = 'PARQUET') AS\n"
    sed 's/__LINES__/lakehouse.silver.shipping_lines/g' sql/03_q3.sql
} | bash scripts/sql.sh --file /dev/stdin

bash scripts/sql.sh --file /dev/stdin < sql/04_verify.sql

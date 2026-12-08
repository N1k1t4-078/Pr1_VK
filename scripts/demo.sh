#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
history=account_history

pg() {
    docker compose exec -T postgres psql -X -U app -d operations -v ON_ERROR_STOP=1 -qAt -c "$1"
}

query() {
    docker compose exec -T worker python /app/query.py "$@"
}

await_count() {
    local condition=$1 expected=$2 result
    for attempt in {1..45}; do
        if result=$(query --tsv "SELECT count(*) FROM $history WHERE $condition" 2>/dev/null) &&
            [[ $result == "$expected" ]]; then
            return
        fi
        sleep 2
    done
    printf 'Тайм-аут ожидания: %s (ожидалось %s строк, получено %s)\n' \
        "$condition" "$expected" "${result:-нет результата}" >&2
    docker compose logs --tail=15 worker connect storage >&2
    printf 'Последний запрос:\n' >&2
    query --tsv "SELECT count(*) FROM $history WHERE $condition" >&2 || true
    return 1
}

await_count "account_id = 1 AND operation = 'r'" 1
printf 'Начальный снимок: счёт 1 присутствует (op=r).\n'

account_id=$(pg "
    INSERT INTO public.accounts (owner_name, city, status)
    VALUES ('Иван Соколов', 'Казань', 'active')
    RETURNING account_id;
")
printf 'Создан счёт %s.\n' "$account_id"

pg "UPDATE public.accounts SET owner_name = 'Мария Волкова', city = 'Пермь' WHERE account_id = $account_id;"
pg "UPDATE public.accounts SET status = 'blocked' WHERE account_id = $account_id;"
pg "DELETE FROM public.accounts WHERE account_id = $account_id;"
await_count "account_id = $account_id AND operation = 'd'" 1
operations=$(query --tsv "SELECT string_agg(operation, ',' ORDER BY kafka_offset)
                         FROM $history WHERE account_id = $account_id")
[[ $operations == "c,u,u,d" ]] || {
    printf 'Неожиданная последовательность CDC: %s\n' "$operations" >&2
    exit 1
}

printf '\nВерсии по Kafka offset:\n'
query "
    SELECT account_id, owner_name, city, status, operation,
           valid_from, valid_to, is_current, is_deleted
    FROM $history
    WHERE account_id = $account_id
    ORDER BY kafka_offset
"

as_of_sql="
    WITH versions AS (
        SELECT * FROM $history WHERE account_id = $account_id
    ),
    moments (step, label, instant) AS (
        SELECT 1, 'При создании', valid_from FROM versions WHERE operation = 'c'
        UNION ALL
        SELECT 2, 'После смены владельца', min(valid_from) FROM versions WHERE operation = 'u'
        UNION ALL
        SELECT 3, 'После блокировки', max(valid_from) FROM versions WHERE operation = 'u'
        UNION ALL
        SELECT 4, 'В момент удаления', valid_from FROM versions WHERE operation = 'd'
    )
    SELECT m.label, m.instant, v.owner_name, v.status
    FROM moments m
    LEFT JOIN versions v ON v.valid_from <= m.instant
        AND (v.valid_to IS NULL OR m.instant < v.valid_to)
        AND NOT v.is_deleted
    ORDER BY m.step
"

printf '\nВладелец и статус на контрольные моменты:\n'
query "$as_of_sql"

result=$(query --tsv "$as_of_sql" | cut -f 1,3,4)
expected=$(printf 'При создании\tИван Соколов\tactive\nПосле смены владельца\tМария Волкова\tactive\nПосле блокировки\tМария Волкова\tblocked\nВ момент удаления\t\t')
if [[ $result != "$expected" ]]; then
    printf '\nПроверка истории завершилась ошибкой.\n%s\n' "$result" >&2
    exit 1
fi

printf '\nПроверка истории пройдена.\n'

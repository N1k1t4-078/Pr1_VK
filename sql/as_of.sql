-- Подставьте идентификатор счёта и нужный момент в UTC.
SELECT account_id, owner_name, city, status
FROM account_history
WHERE account_id = 2
  AND valid_from <= TIMESTAMPTZ '2026-03-01 00:00:00+00'
  AND (valid_to IS NULL OR TIMESTAMPTZ '2026-03-01 00:00:00+00' < valid_to)
  AND NOT is_deleted;

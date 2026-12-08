# Практическая работа №1. Lakehouse TPC-H

**Вариант 1 · Q3 «Shipping Priority» · масштаб `sf1`**

Витрина показывает десять заказов с наибольшей выручкой по сегменту `BUILDING`. Заказ должен быть оформлен до 15 марта 1995 года, а позиция — отгружена после этой даты.

[Отчёт с результатами](отчет.md) · [Материалы задания](https://drive.google.com/drive/folders/18BELacRX90U7Z4fxeCJqI2Achj_sr8P1)

## Запуск

Нужны Docker с Compose v2 и Bash. Первая сборка загружает образы и пакеты Python. Масштаб `sf1` даёт около 6 млн строк в `lineitem`, что позволяет сравнить кодеки в локальном стеке.

```bash
docker compose up -d --wait
docker compose build tools
docker compose run --rm --no-deps tools bootstrap
bash scripts/build.sh
```

`bootstrap` создаёт S3-бакет и регистрирует склад `tpch` в Lakekeeper. `build.sh` строит две копии Bronze, затем Silver и Gold. Скрипт сверяет десять строк Gold с прямым запросом Q3 к `tpch.sf1`.

## Проверки

```bash
docker compose run --rm --no-deps tools inventory
docker compose run --rm --no-deps tools benchmark
docker compose run --rm --no-deps tools inspect-bronze
bash scripts/snapshots.sh
```

- `inventory` выводит число строк и размер файлов Iceberg в байтах.
- `benchmark` выполняет один и тот же Q3 поверх Bronze с GZIP и ZSTD. После прогрева он измеряет три запроса на каждый кодек.
- `inspect-bronze` открывает Iceberg через PyIceberg и выполняет SQL в DuckDB без обращения к Trino.
- `snapshots.sh` проверяет эволюцию схемы, чтение прошлого снимка и откат на отдельной таблице Silver.

Команда выводит витрину с сортировкой по выручке.

```bash
bash scripts/sql.sh --execute "
  SELECT orderkey, revenue, orderdate, shippriority
  FROM lakehouse.gold.shipping_priority
  ORDER BY revenue DESC, orderkey
"
```

`docker compose down` останавливает сервисы. Метаданные каталога и файлы таблиц остаются в именованных томах.

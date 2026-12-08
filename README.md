# Практическая работа №2. История справочника счетов

**Вариант 1 · CDC → SCD Type 2 → Lakehouse**

Стенд захватывает изменения владельца, города и статуса счёта в PostgreSQL. История хранится в Apache Iceberg и доступна для SQL-запросов на дату.

[Отчёт](отчет.md) · [Схема PNG](architecture.png) · [Исходник для draw.io](architecture.drawio) · [Условие задания](https://github.com/m1705161/p2)

## Запуск

Нужны Docker с Compose v2, Bash и доступ к Docker Hub, Maven Central и PyPI для первой сборки.

```bash
docker compose up -d --build
docker compose ps
bash scripts/demo.sh
```

Сценарий проверяет начальный снимок, создаёт счёт, меняет владельца и город, блокирует и удаляет счёт. Затем он выводит все версии и сверяет ответы на четыре контрольных момента. При повторном запуске сценарий использует новый идентификатор счёта.

## Запросы к истории

Команда выводит все версии с их интервалами действия.

```bash
docker compose exec -T worker python /app/query.py \
  "SELECT account_id, owner_name, city, status, valid_from, valid_to, operation FROM account_history ORDER BY account_id, kafka_offset"
```

Для запроса на конкретную дату подставьте идентификатор и момент времени в [sql/as_of.sql](sql/as_of.sql), затем передайте файл на вход:

```bash
docker compose exec -T worker python /app/query.py < sql/as_of.sql
```

`docker compose down` останавливает стенд. Именованные тома сохраняют PostgreSQL, Kafka, каталог и файлы Iceberg. Все сервисы доступны внутри сети Compose.

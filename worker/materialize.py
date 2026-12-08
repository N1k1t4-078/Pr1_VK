"""Materialize Debezium account events into a single Iceberg SCD Type 2 table."""

import json
import os
import time
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

import pyarrow as pa
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from pyarrow import fs
from pyiceberg.catalog import load_catalog

BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC = "operations.public.accounts"
CONSUMER_GROUP = os.environ.get("CONSUMER_GROUP", "account-scd2")
TABLE = "history.account_history"
BUCKET = "warehouse"
CATALOG_URI = "sqlite:////var/lib/iceberg/catalog.db"
S3_ENDPOINT = "http://storage:8333"
S3_ACCESS_KEY = "warehouse-demo"
S3_SECRET_KEY = "warehouse-demo-secret"

TIMESTAMP = pa.timestamp("us", tz="UTC")
SCHEMA = pa.schema([
    pa.field("account_id", pa.int64(), nullable=False),
    pa.field("owner_name", pa.string(), nullable=False),
    pa.field("city", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("valid_from", TIMESTAMP, nullable=False),
    pa.field("valid_to", TIMESTAMP),
    pa.field("is_current", pa.bool_(), nullable=False),
    pa.field("is_deleted", pa.bool_(), nullable=False),
    pa.field("operation", pa.string(), nullable=False),
    pa.field("source_time", TIMESTAMP, nullable=False),
    pa.field("event_id", pa.string(), nullable=False),
    pa.field("kafka_offset", pa.int64(), nullable=False),
])
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def wait_for(description, action):
    for attempt in range(1, 46):
        try:
            return action()
        except Exception as error:
            if attempt == 45:
                raise
            if attempt == 1 or attempt % 10 == 0:
                print(f"{description}: waiting ({error})")
            time.sleep(2)


def open_table():
    storage = fs.S3FileSystem(
        access_key=S3_ACCESS_KEY,
        secret_key=S3_SECRET_KEY,
        endpoint_override=S3_ENDPOINT,
        region="us-east-1",
        allow_bucket_creation=True,
    )
    if storage.get_file_info(BUCKET).type == fs.FileType.NotFound:
        storage.create_dir(BUCKET)

    catalog = lakehouse_catalog()
    catalog.create_namespace_if_not_exists("history")
    return catalog.create_table_if_not_exists(TABLE, schema=SCHEMA)


def lakehouse_catalog():
    return load_catalog(
        "lakehouse",
        type="sql",
        uri=CATALOG_URI,
        warehouse=f"s3://{BUCKET}/",
        **{
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": S3_ACCESS_KEY,
            "s3.secret-access-key": S3_SECRET_KEY,
            "s3.region": "us-east-1",
            "s3.force-virtual-addressing": "false",
        },
    )


def configure_connector():
    with open("/app/connector.json", encoding="utf-8") as file:
        config = json.load(file)
    client = build_opener(ProxyHandler({}))
    url = "http://connect:8083/connectors/accounts-cdc/config"
    try:
        with client.open(url, timeout=5) as response:
            existing = json.load(response)
    except HTTPError as error:
        if error.code != 404:
            raise
        existing = {}

    if any(existing.get(key) != value for key, value in config.items()):
        request = Request(
            url,
            data=json.dumps(config).encode("utf-8"),
            method="PUT",
            headers={"Content-Type": "application/json"},
        )
        with client.open(request, timeout=10) as response:
            response.read()


def check_topic():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    topic = admin.list_topics(TOPIC, timeout=5).topics[TOPIC]
    if topic.error:
        raise RuntimeError(topic.error)
    if len(topic.partitions) != 1:
        raise ValueError(f"{TOPIC} must have exactly one partition")


def source_time(payload):
    source = payload["source"]
    if source.get("ts_us"):
        return EPOCH + timedelta(microseconds=source["ts_us"])
    return EPOCH + timedelta(milliseconds=source["ts_ms"] or payload["ts_ms"])


def apply_batch(table, messages):
    table.refresh()
    rows = table.scan().to_arrow().to_pylist()
    applied = {row["event_id"] for row in rows}
    current = {row["account_id"]: row for row in rows if row["is_current"]}
    added = 0

    for message in messages:
        if message.error():
            raise RuntimeError(message.error())
        if message.value() is None:  # Kafka tombstone following the Debezium delete.
            continue

        event = json.loads(message.value())
        operation = event["op"]
        if operation not in {"r", "c", "u", "d"}:
            raise ValueError(f"Unsupported CDC operation {operation!r}")

        account_id = json.loads(message.key())["account_id"]
        old = current.get(account_id)
        if operation == "r":
            event_id = f"snapshot:{account_id}"
        else:
            transaction = event["transaction"]
            event_id = f'{transaction["id"]}:{transaction["total_order"]}:{event["source"]["lsn"]}'

        if event_id in applied:
            continue
        if operation == "d" and old is None:
            raise ValueError(f"Missing history for deleted account {account_id}")

        timestamp = source_time(event)
        valid_from = max(timestamp, old["valid_from"]) if old else timestamp
        if old:
            old["valid_to"] = valid_from
            old["is_current"] = False

        fields = old if operation == "d" else event["after"]
        version = {
            "account_id": account_id,
            "owner_name": fields["owner_name"],
            "city": fields["city"],
            "status": fields["status"],
            "valid_from": valid_from,
            "valid_to": None,
            "is_current": True,
            "is_deleted": operation == "d",
            "operation": operation,
            "source_time": timestamp,
            "event_id": event_id,
            "kafka_offset": message.offset(),
        }
        rows.append(version)
        current[account_id] = version
        applied.add(event_id)
        added += 1

    if added:
        # A single Iceberg commit publishes the old and new intervals together.
        table.overwrite(pa.Table.from_pylist(rows, schema=SCHEMA))

    last_offset = messages[-1].offset()
    print(f"CDC records={len(messages)}, new versions={added}, last offset={last_offset}")
    return last_offset + 1


def main():
    table = wait_for("Iceberg and S3", open_table)
    wait_for("Debezium Connect", configure_connector)
    wait_for("CDC topic", check_topic)
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "max.poll.interval.ms": 300_000,
    })
    consumer.subscribe([TOPIC])
    print(f"Reading {TOPIC} with group {CONSUMER_GROUP}")

    try:
        while True:
            messages = consumer.consume(num_messages=100, timeout=2.0)
            if messages:
                offset = apply_batch(table, messages)
                committed = consumer.commit(
                    offsets=[TopicPartition(TOPIC, 0, offset)],
                    asynchronous=False,
                )
                if committed[0].error:
                    raise RuntimeError(committed[0].error)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()

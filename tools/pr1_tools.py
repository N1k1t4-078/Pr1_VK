"""Bootstrap the catalog and collect reproducible checks for the Q3 pipeline."""

import argparse
import json
from pathlib import Path
from statistics import median
import time
from urllib.request import ProxyHandler, Request, build_opener

import duckdb
from pyarrow import fs
from pyiceberg.catalog import load_catalog
from pyiceberg.io.pyarrow import PyArrowFileIO

CATALOG = "http://lakekeeper:8181"
TRINO = "http://trino:8080"
S3_ENDPOINT = "http://storage:8333"
BUCKET = "warehouse"
WAREHOUSE = "tpch"
REGION = "us-east-1"
ACCESS_KEY = "lakehouse-demo"
SECRET_KEY = "lakehouse-demo-secret"
PROJECT_ID = "00000000-0000-0000-0000-000000000000"
HTTP = build_opener(ProxyHandler({}))


def request_json(url, *, data=None, headers=None):
    request = Request(url, data=data, headers=headers or {})
    with HTTP.open(request, timeout=60) as response:
        payload = response.read()
        return json.loads(payload) if payload else None


def catalog_post(path, value):
    return request_json(
        f"{CATALOG}/management/v1/{path}",
        data=json.dumps(value).encode(),
        headers={"Content-Type": "application/json"},
    )


def bootstrap():
    s3 = fs.S3FileSystem(
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        region=REGION,
        endpoint_override=S3_ENDPOINT,
        allow_bucket_creation=True,
    )
    for attempt in range(45):
        try:
            if s3.get_file_info(BUCKET).type == fs.FileType.NotFound:
                s3.create_dir(BUCKET)
            break
        except OSError:
            if attempt == 44:
                raise
            time.sleep(2)

    server = request_json(f"{CATALOG}/management/v1/info")
    if not server["bootstrapped"]:
        catalog_post("bootstrap", {"accept-terms-of-use": True})

    warehouses = request_json(f"{CATALOG}/management/v1/warehouse?project-id={PROJECT_ID}")
    if not any(w["name"] == WAREHOUSE for w in warehouses["warehouses"]):
        catalog_post("warehouse", {
            "warehouse-name": WAREHOUSE,
            "project-id": PROJECT_ID,
            "storage-profile": {
                "type": "s3",
                "bucket": BUCKET,
                "key-prefix": "tpch",
                "endpoint": S3_ENDPOINT,
                "region": REGION,
                "path-style-access": True,
                "flavor": "s3-compat",
                "sts-enabled": False,
            },
            "storage-credential": {
                "type": "s3",
                "credential-type": "access-key",
                "access-key-id": ACCESS_KEY,
                "secret-access-key": SECRET_KEY,
            },
        })

    request_json(f"{CATALOG}/catalog/v1/config?warehouse={WAREHOUSE}")
    print(f"Lakekeeper warehouse {WAREHOUSE} is ready")


def trino_query(statement):
    headers = {
        "X-Trino-User": "student",
        "X-Trino-Source": "pr1-checks",
        "Content-Type": "text/plain; charset=utf-8",
    }
    page = request_json(f"{TRINO}/v1/statement", data=statement.encode(), headers=headers)
    rows = []
    while True:
        if page.get("error"):
            raise RuntimeError(page["error"]["message"])
        rows.extend(page.get("data", []))
        if not page.get("nextUri"):
            return rows, page["stats"]
        page = request_json(page["nextUri"], headers=headers)


def file_size(table):
    schema, name = table.split(".")
    return f'SELECT coalesce(sum(file_size_in_bytes), 0) FROM lakehouse.{schema}."{name}$files" WHERE content = 0'


def inventory():
    tables = [
        f"{schema}.{name}"
        for schema in ("bronze", "bronze_gzip")
        for name in ("customer", "orders", "lineitem")
    ]
    tables += ["silver.shipping_lines", "gold.shipping_priority"]
    print("table\trows\tbytes")
    for table in tables:
        rows, _ = trino_query(
            f"SELECT (SELECT count(*) FROM lakehouse.{table}), ({file_size(table)})"
        )
        print(f"{table}\t{rows[0][0]}\t{rows[0][1]}")


def benchmark():
    codecs = [("GZIP", "bronze_gzip"), ("ZSTD", "bronze")]
    lines = Path("/sql/02_shipping_lines.sql").read_text().strip().removesuffix(";")
    q3 = Path("/sql/03_q3.sql").read_text().strip().removesuffix(";").replace("__LINES__", "shipping_lines")
    queries = {}
    results = {}
    times = {codec: [] for codec, _ in codecs}

    for codec, schema in codecs:
        queries[codec] = f"WITH shipping_lines AS ({lines.replace('__BRONZE__', schema)})\n{q3}"
        results[codec], _ = trino_query(queries[codec])

    if results["GZIP"] != results["ZSTD"] or len(results["GZIP"]) != 10:
        raise RuntimeError("Bronze codecs returned different Q3 results")

    print("codec\trun\telapsed_ms\tphysical_input_bytes", flush=True)
    for run in range(1, 4):
        order = codecs if run % 2 else list(reversed(codecs))
        for codec, _ in order:
            rows, stats = trino_query(queries[codec])
            if rows != results[codec]:
                raise RuntimeError(f"Unexpected result for {codec}, run {run}")
            duration = stats["elapsedTimeMillis"]
            times[codec].append(duration)
            print(f"{codec}\t{run}\t{duration}\t{stats['physicalInputBytes']}", flush=True)

    print("codec\tmedian_ms\tbronze_bytes", flush=True)
    for codec, schema in codecs:
        total = 0
        for name in ("customer", "orders", "lineitem"):
            rows, _ = trino_query(file_size(f"{schema}.{name}"))
            total += rows[0][0]
        print(f"{codec}\t{median(times[codec])}\t{total}", flush=True)


def inspect_bronze():
    storage_properties = {
        "s3.endpoint": S3_ENDPOINT,
        "s3.access-key-id": ACCESS_KEY,
        "s3.secret-access-key": SECRET_KEY,
        "s3.region": REGION,
        "s3.force-virtual-addressing": "false",
    }
    catalog = load_catalog(
        "lakekeeper",
        type="rest",
        uri=f"{CATALOG}/catalog",
        warehouse=WAREHOUSE,
        **{"header.X-Iceberg-Access-Delegation": ""},
    )
    table = catalog.load_table("bronze.customer")
    # Read with the same local S3 credentials as Trino.
    table.io = PyArrowFileIO(storage_properties)
    data = table.scan(selected_fields=("mktsegment",)).to_arrow()
    with duckdb.connect() as database:
        database.register("bronze_customer", data)
        print(f"Iceberg snapshot: {table.current_snapshot().snapshot_id}")
        database.sql(
            "SELECT mktsegment, count(*) AS customers "
            "FROM bronze_customer GROUP BY mktsegment ORDER BY mktsegment"
        ).show()


if __name__ == "__main__":
    commands = {
        "bootstrap": bootstrap,
        "inventory": inventory,
        "benchmark": benchmark,
        "inspect-bronze": inspect_bronze,
    }
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=commands)
    args = parser.parse_args()
    commands[args.command]()

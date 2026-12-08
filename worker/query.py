"""Run DuckDB SQL over the current Iceberg snapshot without loading it into a database."""

import argparse
import csv
import sys

import duckdb

from materialize import TABLE, lakehouse_catalog


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tsv", action="store_true", help="print tab-separated rows")
    parser.add_argument("sql", nargs="?", help="SQL query (default: read from stdin)")
    args = parser.parse_args()
    sql = args.sql if args.sql is not None else sys.stdin.read()

    snapshot = lakehouse_catalog().load_table(TABLE).scan().to_arrow()
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        connection.register("account_history", snapshot)
        result = connection.sql(sql)
        if args.tsv:
            csv.writer(sys.stdout, delimiter="\t", lineterminator="\n").writerows(result.fetchall())
        else:
            result.show(max_rows=50, max_width=170)


if __name__ == "__main__":
    main()

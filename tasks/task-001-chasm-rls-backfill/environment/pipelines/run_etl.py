#!/usr/bin/env python3
"""Nightly loader. Appends the batch as it arrives."""

from __future__ import annotations

import argparse

import duckdb


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="/app/warehouse.duckdb")
    parser.add_argument("--input", default="/app/raw_events/incremental_batch.parquet")
    args = parser.parse_args()
    connection = duckdb.connect(args.db)
    connection.execute("CREATE OR REPLACE TEMP TABLE batch AS SELECT * FROM read_parquet(?)", [args.input])
    connection.execute(
        """
        INSERT INTO "Fact_Orders"
          ("order_id","customer_id","product_id","rep_id","order_date","revenue","quantity")
        SELECT "order_id","customer_id","product_id","rep_id","order_date","revenue","quantity"
        FROM batch WHERE "record_type" = 'order'
        """
    )
    connection.execute(
        """
        INSERT INTO "Fact_Shipments"
          ("shipment_id","order_id","customer_id","product_id","ship_date","shipping_cost")
        SELECT "shipment_id","order_id","customer_id","product_id","ship_date","shipping_cost"
        FROM batch WHERE "record_type" = 'shipment'
        """
    )
    base = connection.execute('SELECT COALESCE(MAX("product_sk"), 0) FROM "Dim_Product"').fetchone()[0]
    connection.execute(
        f"""
        INSERT INTO "Dim_Product"
          ("product_sk","product_id","product_name","tier","unit_price","effective_from","effective_to")
        SELECT {int(base)} + ROW_NUMBER() OVER (ORDER BY "product_id", "effective_from"),
               "product_id", "product_name", "tier", "unit_price", "effective_from", NULL
        FROM batch WHERE "record_type" = 'product_update'
        """
    )
    connection.close()


if __name__ == "__main__":
    main()

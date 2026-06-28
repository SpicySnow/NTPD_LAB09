import csv

from spark_utils import REPORTS_DIR, create_spark_session, raw_csv_path, write_json


ORDER_ITEMS_FILE = "olist_order_items_dataset.csv"


def parse_order_item(line):
    row = next(csv.reader([line]))
    return {
        "order_id": row[0],
        "order_item_id": int(row[1]),
        "product_id": row[2],
        "seller_id": row[3],
        "shipping_limit_date": row[4],
        "price": float(row[5]),
        "freight_value": float(row[6]),
    }


def main():
    spark = create_spark_session("LAB09OlistRDD")
    spark.sparkContext.setLogLevel("ERROR")
    sc = spark.sparkContext

    try:
        path = raw_csv_path(ORDER_ITEMS_FILE)
        lines = sc.textFile(str(path))
        header = lines.first()
        rows = lines.filter(lambda line: line != header).map(parse_order_item)

        expensive_items = rows.filter(lambda row: row["price"] >= 500.0)
        seller_totals = (
            rows.map(lambda row: (row["seller_id"], row["price"] + row["freight_value"]))
            .reduceByKey(lambda left, right: left + right)
        )
        top_sellers = seller_totals.takeOrdered(5, key=lambda item: -item[1])

        row_count = rows.count()
        unique_orders = rows.map(lambda row: row["order_id"]).distinct().count()
        total_products_value = rows.map(lambda row: row["price"]).sum()
        total_freight_value = rows.map(lambda row: row["freight_value"]).sum()

        summary = {
            "source_file": ORDER_ITEMS_FILE,
            "rows": int(row_count),
            "unique_orders": int(unique_orders),
            "expensive_items_price_ge_500": int(expensive_items.count()),
            "total_products_value": round(float(total_products_value), 2),
            "total_freight_value": round(float(total_freight_value), 2),
            "top_sellers_by_value": [
                {"seller_id": seller_id, "value": round(float(value), 2)}
                for seller_id, value in top_sellers
            ],
        }

        write_json(REPORTS_DIR / "rdd_summary.json", summary)

        print("=== Podsumowanie RDD ===")
        print(summary)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

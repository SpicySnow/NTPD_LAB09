from pyspark.sql import functions as F

from spark_utils import (
    PROCESSED_DATA_DIR,
    REPORTS_DIR,
    collect_rows,
    create_spark_session,
    read_csv,
    write_json,
)


def build_sales_dataframe(spark):
    orders = read_csv(spark, "olist_orders_dataset.csv")
    items = read_csv(spark, "olist_order_items_dataset.csv")
    payments = read_csv(spark, "olist_order_payments_dataset.csv")
    customers = read_csv(spark, "olist_customers_dataset.csv")
    products = read_csv(spark, "olist_products_dataset.csv")
    sellers = read_csv(spark, "olist_sellers_dataset.csv")
    translations = read_csv(spark, "product_category_name_translation.csv")

    payments_by_order = payments.groupBy("order_id").agg(
        F.round(F.sum("payment_value"), 2).alias("payment_value"),
        F.max("payment_installments").alias("max_installments"),
        F.count("*").alias("payment_parts"),
    )

    products_with_names = products.join(
        translations,
        on="product_category_name",
        how="left",
    )

    sales = (
        orders.join(items, on="order_id", how="inner")
        .join(payments_by_order, on="order_id", how="left")
        .join(customers, on="customer_id", how="left")
        .join(products_with_names, on="product_id", how="left")
        .join(sellers, on="seller_id", how="left")
        .select(
            "order_id",
            "order_item_id",
            "order_status",
            "order_purchase_timestamp",
            "order_delivered_customer_date",
            "customer_state",
            "seller_state",
            F.coalesce(
                F.col("product_category_name_english"),
                F.col("product_category_name"),
            ).alias("category"),
            "price",
            "freight_value",
            "payment_value",
            "max_installments",
            "payment_parts",
        )
        .withColumn(
            "order_month",
            F.date_format(F.to_timestamp("order_purchase_timestamp"), "yyyy-MM"),
        )
        .withColumn(
            "delivery_days",
            F.datediff(
                F.to_timestamp("order_delivered_customer_date"),
                F.to_timestamp("order_purchase_timestamp"),
            ),
        )
        .withColumn("item_total", F.round(F.col("price") + F.col("freight_value"), 2))
    )

    return sales


def summarize_sales(sales):
    delivered_sales = sales.filter(
        (F.col("order_status") == "delivered")
        & F.col("category").isNotNull()
        & F.col("price").isNotNull()
    )

    category_state_summary = (
        delivered_sales.groupBy("category", "customer_state")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.count("*").alias("items"),
            F.round(F.sum("price"), 2).alias("products_value"),
            F.round(F.sum("freight_value"), 2).alias("freight_value"),
            F.round(F.sum("item_total"), 2).alias("total_value"),
            F.round(F.avg("delivery_days"), 2).alias("avg_delivery_days"),
        )
        .orderBy(F.desc("total_value"))
    )

    monthly_summary = (
        delivered_sales.groupBy("order_month")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.count("*").alias("items"),
            F.round(F.sum("item_total"), 2).alias("total_value"),
        )
        .orderBy("order_month")
    )

    return delivered_sales, category_state_summary, monthly_summary


def save_outputs(category_state_summary, monthly_summary):
    category_path = PROCESSED_DATA_DIR / "sales_by_category_state_parquet"
    monthly_path = PROCESSED_DATA_DIR / "monthly_sales_parquet"

    category_state_summary.write.mode("overwrite").parquet(str(category_path))
    monthly_summary.write.mode("overwrite").parquet(str(monthly_path))

    return {
        "category_state_parquet": str(category_path.relative_to(PROCESSED_DATA_DIR.parent.parent)),
        "monthly_sales_parquet": str(monthly_path.relative_to(PROCESSED_DATA_DIR.parent.parent)),
    }


def main():
    spark = create_spark_session("LAB09OlistDataFrame")
    spark.sparkContext.setLogLevel("ERROR")

    try:
        sales = build_sales_dataframe(spark)

        print("=== Podglad danych po joinach ===")
        sales.select(
            "order_id",
            "customer_state",
            "seller_state",
            "category",
            "price",
            "freight_value",
            "item_total",
        ).show(10, truncate=False)

        print("=== Schemat DataFrame ===")
        sales.printSchema()

        delivered_sales, category_state_summary, monthly_summary = summarize_sales(sales)

        print("=== Najwieksza sprzedaz wedlug kategorii i stanu klienta ===")
        category_state_summary.show(10, truncate=False)

        print("=== Sprzedaz miesieczna ===")
        monthly_summary.show(10, truncate=False)

        output_paths = save_outputs(category_state_summary, monthly_summary)

        summary = {
            "source": "Kaggle Olist Brazilian E-Commerce",
            "all_sales_rows": int(sales.count()),
            "delivered_sales_rows": int(delivered_sales.count()),
            "category_state_groups": int(category_state_summary.count()),
            "monthly_groups": int(monthly_summary.count()),
            "top_category_state_rows": collect_rows(category_state_summary, 5),
            "top_monthly_rows": collect_rows(monthly_summary, 5),
            "outputs": output_paths,
        }
        write_json(REPORTS_DIR / "dataframe_summary.json", summary)

        print("=== Podsumowanie zapisane w reports/dataframe_summary.json ===")
        print(summary)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

from pyspark import pipelines as dp
from pyspark.sql.functions import floor, datediff, current_date, col, concat_ws, when, coalesce, current_timestamp, sum

current_catalog = spark.conf.get("pipeline.catalog", "vstone_dev")

@dp.table(
    name="dim_payment_methods",
    comment="This table contains the payment methods with their full name, optimized for analysis.",
    table_properties={
        "layer": "gold",
        "pii": "false"
    }
)
def create_dim_payment_methods():
    df_users = dp.read(f"{current_catalog}.silver.payment_methods")
    return df_users.select(
        "payment_method_id",
        "method_name",
        "payment_category",
        current_timestamp().alias("_processed_at")
    )

@dp.table(
    name="dim_users",
    comment="This table contains the users with their age, standardized for Gold layer analysis.",
    table_properties={
        "layer": "gold",
        "pii": "false"
    }
)
def create_dim_users():
    df_users = dp.read(f"{current_catalog}.silver.users")
    return df_users.select(
        "user_id",
        "gender",
        "birthdate",
        "registered_at",
        floor(datediff(current_date(), col("birthdate")) / 365.25).alias("age"),
        current_timestamp().alias("_processed_at")
    )

@dp.table(
    name="dim_stores",
    comment="This table contains the stores with their full address, optimized for geographic analysis.",
    table_properties={
        "layer": "gold",
        "project": "g_coffee"
    }
)
def create_dim_stores():
    df_stores = dp.read(f"{current_catalog}.silver.stores")
    return df_stores.select(
        "store_id",
        "store_name",
        "city",
        "state",
        "latitude",
        "longitude",
        concat_ws(", ", col("street"), col("city"), col("state"), col("postal_code")).alias("full_address"),
        current_timestamp().alias("_processed_at")
    )


@dp.table(
    name="dim_menu",
    comment="Dimension table for all coffee and food products, including seasonality classification.",
    table_properties={
        "layer": "gold",
        "project": "g_coffee"
    }
)
def create_dim_menu():
    df_menu = dp.read(f"{current_catalog}.silver.menu_items")
    return df_menu.select(
        "item_id",
        "item_name",
        "price",
        "item_category",
        "is_seasonal",
        when(col("is_seasonal") == True, "Seasonal Item")
            .otherwise("Regular Item")
            .alias("seasonal_type"),
        current_timestamp().alias("_processed_at")
    )

@dp.table(
    name="dim_vouchers",
    comment="Dimension table for all vouchers, including real-time validity and status flags.",
    table_properties={
        "layer": "gold",
        "project": "g_coffee"
    }
)
def create_dim_vouchers():
    df_vouchers = dp.read(f"{current_catalog}.silver.vouchers")
    is_valid_expr = (current_date() >= col("valid_from")) & (current_date() <= col("valid_to"))
    return df_vouchers.select(
        "voucher_id",
        "voucher_code",
        "discount_type",
        "discount_value",
        "valid_from",
        "valid_to",
        when(is_valid_expr, True).otherwise(False).alias("is_voucher_valid"),
        when(is_valid_expr, "Active").otherwise("Expired").alias("voucher_status"),
        current_timestamp().alias("_processed_at")
    )

@dp.table(
    name="fact_item_sales",
    comment="The central fact table containing granular sales data, pro-rated discounts, and net revenue.",
    table_properties={
        "layer": "gold",
        "project": "g_coffee"
    }
)
def create_fact_item_sales():
    df_transaction_items = dp.read(f"{current_catalog}.silver.transaction_items")
    df_transactions = dp.read(f"{current_catalog}.silver.transactions")
    return (
        df_transaction_items.alias("items")
        .join(
            df_transactions.alias("stores"),
            on="transaction_id",
            how="left"
        )
        .groupBy(
            col("items.transaction_id"),
            col("items.item_id"),
            col("stores.store_id"),
            col("stores.user_id"),
            col("items.unit_price"),
            col("items.created_at")
        )
        .agg(
            sum(col("items.quantity")).alias("quantity"),
            sum(col("items.subtotal")).alias("subtotal")
        )
        .select(
            col("items.transaction_id"),
            col("items.item_id"),
            col("stores.store_id"),
            col("stores.user_id"),
            col("quantity"),
            col("items.unit_price"),
            col("subtotal"),
            col("items.created_at").alias("sale_timestamp"),
            current_timestamp().alias("_processed_at")
        )
    )

@dp.table(
    name="fact_store_sales",
    comment="The central fact table containing granular sales data, pro-rated discounts, and net revenue.",
    table_properties={
        "layer": "gold",
        "project": "g_coffee"
    }
)
def create_fact_store_sales():
    df_transactions = dp.read(f"{current_catalog}.silver.transactions")
    return (
        df_transactions
        .select(
            col("transaction_id"),
            col("store_id"),
            col("payment_method_id"),
            col("voucher_id"),
            col("user_id"),
            col("original_amount"),
            col("discount_applied"),
            col("final_amount"),
            col("created_at").alias("sale_timestamp"),
            current_timestamp().alias("_processed_at")
        )
    )
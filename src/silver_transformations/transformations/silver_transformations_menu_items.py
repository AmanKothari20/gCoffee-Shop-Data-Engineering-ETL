from pyspark import pipelines as dp
from pyspark.sql.functions import col, trim, lower, when, current_timestamp
from pyspark.sql.types import IntegerType, DecimalType, BooleanType

# This file defines a sample transformation.
# Edit the sample below or add new transformations
# using "+ Add" in the file browser.
current_catalog = spark.conf.get("pipeline.catalog", "vstone_dev")

@dp.view
def menu_items_schema_prepared():
    df = dp.read(f"{current_catalog}.bronze.menu_items")
    return df.select(
        col("item_id").cast(IntegerType()),
        col("price").cast(DecimalType(10,2)),
        trim(col("item_name")).alias("item_name"),
        trim(col("category")).alias("item_category"),
        when(trim(lower(col("is_seasonal"))) == "true", True)
            .otherwise(False)
            .cast(BooleanType())
            .alias("is_seasonal"),
        current_timestamp().alias("_transformed_at")
    )

@dp.table(
    name="menu_items",
    comment="clean, deduplicated menu items for G-Cofee shop",
    schema="""
        item_id INT COMMENT 'Unique identifier for the coffee or food item',
        item_name STRING COMMENT 'The public-facing name of the product',
        price DECIMAL(10,2) COMMENT 'Retail price in USD',
        item_category STRING COMMENT 'Product group (e.g., Beverage, Bakery)',
        is_seasonal BOOLEAN COMMENT 'True if the item is only available for a limited time',
        _transformed_at TIMESTAMP COMMENT 'The time this record was processed into Silver'
    """
)
@dp.expect_or_drop("valid_id", "item_id IS NOT NULL")
@dp.expect_or_drop("valid_price", "price > 0")
def create_silver_menu_items():
    return dp.read("menu_items_schema_prepared")

@dp.table(
    name="menu_items_quarantine",
    comment="Records from menu_items that failed quality checks."
)
def create_menu_items_quarantine():
    return (
        dp.read("menu_items_schema_prepared")
        .filter("item_id IS NULL OR price <= 0")
    )
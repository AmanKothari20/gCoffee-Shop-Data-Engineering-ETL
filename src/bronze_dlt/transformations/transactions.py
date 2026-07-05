from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp

# This file defines a sample transformation.
# Edit the sample below or add new transformations
# using "+ Add" in the file browser.
current_catalog = spark.conf.get("pipeline.catalog", "vstone_dev")

@dp.table(name="transactions")
def transactions():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .load(f"/Volumes/{current_catalog}/default/gcoffeedata/datasets/geraldooizx/g-coffee-shop-transaction-202307-to-202506/versions/1/transactions")
            .select(
                "*",
                current_timestamp().alias("_ingested_at")
            )
            )
    
@dp.table(name="transaction_items")
def transaction_items():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .load(f"/Volumes/{current_catalog}/default/gcoffeedata/datasets/geraldooizx/g-coffee-shop-transaction-202307-to-202506/versions/1/transaction_items")
            .select(
                "*",
                current_timestamp().alias("_ingested_at")
            )
            )
    
@dp.table(name="users")
def users():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .load(f"/Volumes/{current_catalog}/default/gcoffeedata/datasets/geraldooizx/g-coffee-shop-transaction-202307-to-202506/versions/1/users")
            .select(
                "*",
                current_timestamp().alias("_ingested_at")
            )
            )

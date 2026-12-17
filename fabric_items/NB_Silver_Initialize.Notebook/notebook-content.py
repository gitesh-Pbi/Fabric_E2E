# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ce752a49-c297-4d3b-bdf4-d65baa3e8c07",
# META       "default_lakehouse_name": "LH_Bright",
# META       "default_lakehouse_workspace_id": "a6f42b8b-f548-4650-a135-f0169105c6bf",
# META       "known_lakehouses": [
# META         {
# META           "id": "ce752a49-c297-4d3b-bdf4-d65baa3e8c07"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# ============================================================
# NB_Silver_Initialize
# Initialize Silver layer
# ============================================================

from pyspark.sql import functions as F

# 1. Create Silver schema
spark.sql("""
CREATE SCHEMA IF NOT EXISTS silver
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# 2. Create entity configuration table
spark.sql("""
CREATE TABLE IF NOT EXISTS silver.entity_config
(
    source_schema STRING,
    source_table STRING,
    target_schema STRING,
    target_table STRING,
    load_type STRING,
    capture_instance STRING,
    execution_stage INT,
    is_active BOOLEAN
)
USING DELTA
""")

# 3. Create Silver processing control table
spark.sql("""
CREATE TABLE IF NOT EXISTS silver.processing_control
(
    source_schema STRING,
    source_table STRING,
    target_table STRING,
    last_processed_batch_id STRING,
    processing_status STRING,
    last_successful_run TIMESTAMP,
    updated_at TIMESTAMP
)
USING DELTA
""")




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# 4. Define entities
entities = [
    ("dbo", "customer", "silver", "customer", "CDC", "dbo_customer", 1, True),
    ("dbo", "product", "silver", "product", "CDC", "dbo_product", 1, True),
    ("dbo", "sales_rep", "silver", "sales_rep", "CDC", "dbo_sales_rep", 1, True),
    ("dbo", "region", "silver", "region", "FULL", None, 1, True),
    ("dbo", "exchange_rate", "silver", "exchange_rate", "FULL", None, 1, True),
    ("dbo", "sales_order", "silver", "sales_order", "CDC", "dbo_sales_order", 2, True),
    ("dbo", "sales_order_line", "silver", "sales_order_line", "CDC", "dbo_sales_order_line", 3, True)
]

columns = [
    "source_schema",
    "source_table",
    "target_schema",
    "target_table",
    "load_type",
    "capture_instance",
    "execution_stage",
    "is_active"
]

entity_df = spark.createDataFrame(entities, columns)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 5. Initialize configuration idempotently
from delta.tables import DeltaTable

target = DeltaTable.forName(spark, "silver.entity_config")

(
    target.alias("t")
    .merge(
        entity_df.alias("s"),
        "t.source_schema = s.source_schema AND "
        "t.source_table = s.source_table"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print("Silver initialization completed.")

display(
    spark.table("silver.entity_config")
    .orderBy("execution_stage", "source_table")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# Inspect complete Bronze schema
# ============================================================

bronze_tables = [
    # Snapshot tables
    "customer_snapshot",
    "product_snapshot",
    "sales_rep_snapshot",
    "sales_order_snapshot",
    "sales_order_line_snapshot",
    "region_snapshot",
    "exchange_rate_snapshot",

    # CDC tables
    "customer_cdc",
    "product_cdc",
    "sales_rep_cdc",
    "sales_order_cdc",
    "sales_order_line_cdc",

    # Bronze control and audit tables
    "ingestion_metadata",
    "cdc_checkpoint",
    "cdc_batch_log",
    "initial_load_control"
]

for table_name in bronze_tables:

    full_table_name = f"bronze.{table_name}"

    print("\n" + "=" * 80)
    print(f"TABLE: {full_table_name}")
    print("=" * 80)

    if spark.catalog.tableExists(full_table_name):
        df = spark.table(full_table_name)

        print("SCHEMA:")
        df.printSchema()

        print(f"ROW COUNT: {df.count()}")

    else:
        print("TABLE NOT FOUND")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

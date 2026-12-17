# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "24296cd9-9543-4db9-9c69-75283b77d793",
# META       "default_lakehouse_name": "LH_Brighline",
# META       "default_lakehouse_workspace_id": "72ee0360-8ca0-40a7-b349-902638ca9da8",
# META       "known_lakehouses": [
# META         {
# META           "id": "24296cd9-9543-4db9-9c69-75283b77d793"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************


# primary_key = "order_line_id"
# target_table="silver.sales_order" 
source_table = "stage.sales_order"

load_flag = spark.sql(f"""
    SELECT load_flag
    FROM control.load_control
    WHERE source_table="sales_order"
 """).first()["load_flag"]

load_flag
# normalized_flag = (load_flag or "").strip().upper()
# target_exists = spark.catalog.tableExists(target_table)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


target_table = "brightline.LH_Brighline.silver.sales_order"
quarantine_table = "brightline.LH_Brighline.silver.sales_order_quarantine"
primary_key = "order_id"

normalized_flag = (load_flag or "").strip().upper()
target_exists = spark.catalog.tableExists(target_table)

if normalized_flag in ("INITIAL", "BACKFILL"):
    source_table = "brightline.LH_Brighline.stage.sales_order"

    if normalized_flag == "INITIAL" and target_exists:
        raise ValueError(
            f"{target_table} already exists. "
            "CREATE cannot overwrite an existing Silver table."
        )

    if normalized_flag == "BACKFILL" and not target_exists:
        raise ValueError(
            f"{target_table} does not exist. "
            "BACKFILL requires an existing Silver table."
        )

    # Ensure quarantine table exists with exact source column types
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {quarantine_table}
        USING DELTA
        AS
        SELECT
            order_id,
            order_number,
            customer_id,
            sales_rep_id,
            order_date,
            ship_date,
            status,
            currency_code,
            created_at,
            modified_at,
            CAST(NULL AS STRING) AS quarantine_reason,
            CAST(NULL AS TIMESTAMP) AS quarantined_at
        FROM {source_table} 
--What it does: Bootstraps an empty Delta table matching the source schema; Catalyst prunes the physical scan (0 rows read).
-- 2. Why it is suboptimal: Still incurs driver/catalog query-planning overhead on every run and ignores future source schema drift.
--Scan Pruning means Spark's Catalyst Optimizer recognizes the condition can never be true and completely skips reading the underlying Parquet/Delta files—cutting the data scan down to zero bytes
WHERE 1 = 0
--    Better alternative: Use DeltaTable.createIfNotExists(spark) in PySpark or explicit DDL gated by spark.catalog.tableExists().
    """)

    # Quarantine invalid records
    spark.sql(f"""
        INSERT INTO {quarantine_table}
        SELECT
            order_id,
            order_number,
            customer_id,
            sales_rep_id,
            order_date,
            ship_date,
            status,
            currency_code,
            created_at,
            modified_at,
            CASE
                WHEN {primary_key} IS NULL THEN 'Null Primary Key'
                WHEN customer_id IS NULL THEN 'Missing Foreign Key'
                ELSE 'Missing Required Fields'
            END AS quarantine_reason,
            current_timestamp() AS quarantined_at
        FROM {source_table}
        WHERE {primary_key} IS NULL
           OR customer_id IS NULL
           OR order_number IS NULL
           OR order_date IS NULL
           OR status IS NULL
           OR currency_code IS NULL
           OR created_at IS NULL
           OR modified_at IS NULL
    """)

    # Deduplicate valid records (latest modified_at per order_id)
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW clean_sales_order_batch AS
        WITH deduplicate AS (
            SELECT
                order_id,
                order_number,
                customer_id,
                sales_rep_id,
                order_date,
                ship_date,
                status,
                currency_code,
                created_at,
                modified_at,
                ROW_NUMBER() OVER (
                    PARTITION BY {primary_key}
                    ORDER BY modified_at DESC
                ) AS rn
            FROM {source_table}
            WHERE {primary_key} IS NOT NULL
              AND customer_id IS NOT NULL
              AND order_number IS NOT NULL
              AND order_date IS NOT NULL
              AND status IS NOT NULL
              AND currency_code IS NOT NULL
              AND created_at IS NOT NULL
              AND modified_at IS NOT NULL
        )
        SELECT
            order_id,
            order_number,
            customer_id,
            sales_rep_id,
            order_date,
            ship_date,
            status,
            currency_code,
            created_at,
            modified_at
        FROM deduplicate
        WHERE rn = 1
    """)

    if normalized_flag == "INITIAL":
        spark.sql(f"""
            CREATE TABLE {target_table}
            USING DELTA
            AS
            SELECT
                order_id,
                order_number,
                customer_id,
                sales_rep_id,
                order_date,
                ship_date,
                status,
                currency_code,
                created_at,
                modified_at
            FROM clean_sales_order_batch
        """)

        print("Initial load completed successfully.")

    elif normalized_flag == "BACKFILL":
        spark.sql(f"""
            MERGE INTO {target_table} AS target
            USING clean_sales_order_batch AS source
            ON target.{primary_key} = source.{primary_key}
            WHEN NOT MATCHED THEN
                INSERT (
                    order_id,
                    order_number,
                    customer_id,
                    sales_rep_id,
                    order_date,
                    ship_date,
                    status,
                    currency_code,
                    created_at,
                    modified_at
                )
                VALUES (
                    source.order_id,
                    source.order_number,
                    source.customer_id,
                    source.sales_rep_id,
                    source.order_date,
                    source.ship_date,
                    source.status,
                    source.currency_code,
                    source.created_at,
                    source.modified_at
                )
        """)

        print("Backfill completed successfully.")

elif normalized_flag == "CDC":

    source_table = "brightline.LH_Brighline.stage.sales_order_CDC"
    target_table = "brightline.LH_Brighline.silver.sales_order"
    quarantine_table = "brightline.LH_Brighline.silver.sales_order_quarantine"

    if not target_exists:
        raise ValueError(
            f"{target_table} does not exist. "
            "CDC requires an existing Silver table."
        )

    # Ensure quarantine table exists with exact source column types
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {quarantine_table}
        USING DELTA
        AS
        SELECT
            order_id,
            order_number,
            customer_id,
            sales_rep_id,
            order_date,
            ship_date,
            status,
            currency_code,
            created_at,
            modified_at,
            CAST(NULL AS STRING) AS quarantine_reason,
            CAST(NULL AS TIMESTAMP) AS quarantined_at
        FROM {source_table}
        WHERE 1 = 0
    """)

    # Validate CDC metadata
    validation = spark.sql(f"""
        SELECT
            COUNT_IF(`__$operation` IS NULL) AS null_operations,
            COUNT_IF(`__$operation` NOT IN (1, 2, 3, 4)) AS invalid_operations
        FROM {source_table}
    """).first()

    if validation["null_operations"] > 0:
        raise ValueError("CDC Stage contains NULL operation values.")

    if validation["invalid_operations"] > 0:
        raise ValueError("CDC Stage contains invalid CDC operation values.")

    # Quarantine bad CDC records
    spark.sql(f"""
        INSERT INTO {quarantine_table}
        SELECT
            order_id,
            order_number,
            customer_id,
            sales_rep_id,
            order_date,
            ship_date,
            status,
            currency_code,
            created_at,
            modified_at,
            CASE
                WHEN {primary_key} IS NULL THEN 'Null Primary Key'
                WHEN `__$operation` IN (2, 4)
                     AND customer_id IS NULL THEN 'Missing Foreign Key'
                ELSE 'Missing Required Fields'
            END AS quarantine_reason,
            current_timestamp() AS quarantined_at
        FROM {source_table}
        WHERE `__$operation` IN (1, 2, 4)
          AND (
                {primary_key} IS NULL
                OR (
                    `__$operation` IN (2, 4)
                    AND (
                        customer_id IS NULL
                        OR order_number IS NULL
                        OR order_date IS NULL
                        OR status IS NULL
                        OR currency_code IS NULL
                        OR created_at IS NULL
                        OR modified_at IS NULL
                    )
                )
          )
    """)

    # Deduplicate valid CDC records (latest LSN + seqval per order_id)
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW latest_sales_order_cdc AS
        WITH ranked_events AS (
            SELECT
                order_id,
                order_number,
                customer_id,
                sales_rep_id,
                order_date,
                ship_date,
                status,
                currency_code,
                created_at,
                modified_at,
                `__$operation` AS operation,
                ROW_NUMBER() OVER (
                    PARTITION BY {primary_key}
                    ORDER BY
                        `__$start_lsn` DESC,
                        `__$seqval` DESC,
                        CASE WHEN `__$operation` = 1 THEN 1 ELSE 0 END DESC
                ) AS rn
            FROM {source_table}
            WHERE `__$operation` IN (1, 2, 4)
              AND {primary_key} IS NOT NULL
              AND (
                    `__$operation` = 1
                    OR (
                        customer_id IS NOT NULL
                        AND order_number IS NOT NULL
                        AND order_date IS NOT NULL
                        AND status IS NOT NULL
                        AND currency_code IS NOT NULL
                        AND created_at IS NOT NULL
                        AND modified_at IS NOT NULL
                    )
              )
        )
        SELECT
            order_id,
            order_number,
            customer_id,
            sales_rep_id,
            order_date,
            ship_date,
            status,
            currency_code,
            created_at,
            modified_at,
            operation
        FROM ranked_events
        WHERE rn = 1
    """)

    # Apply CDC upserts and deletes to Silver
    spark.sql(f"""
        MERGE INTO {target_table} AS target
        USING latest_sales_order_cdc AS source
        ON target.{primary_key} = source.{primary_key}

        WHEN MATCHED AND source.operation = 1 THEN
            DELETE

        WHEN MATCHED AND source.operation IN (2, 4) THEN
            UPDATE SET
                target.order_number = source.order_number,
                target.customer_id = source.customer_id,
                target.sales_rep_id = source.sales_rep_id,
                target.order_date = source.order_date,
                target.ship_date = source.ship_date,
                target.status = source.status,
                target.currency_code = source.currency_code,
                target.created_at = source.created_at,
                target.modified_at = source.modified_at

        WHEN NOT MATCHED AND source.operation IN (2, 4) THEN
            INSERT (
                order_id,
                order_number,
                customer_id,
                sales_rep_id,
                order_date,
                ship_date,
                status,
                currency_code,
                created_at,
                modified_at
            )
            VALUES (
                source.order_id,
                source.order_number,
                source.customer_id,
                source.sales_rep_id,
                source.order_date,
                source.ship_date,
                source.status,
                source.currency_code,
                source.created_at,
                source.modified_at
            )
    """)

    print("CDC merge completed successfully.")

else:
    raise ValueError(f"Invalid load_flag parameter: {load_flag}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# spark.sql("REFRESH SCHEMA stage")  # or restart the Spark session if unsupported
spark.sql("SHOW TABLES IN stage").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

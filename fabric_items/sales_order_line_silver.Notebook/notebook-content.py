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
# target_table="silver.sales_order_line" 
source_table = "stage.sales_order_line"

load_flag = spark.sql(f"""
    SELECT load_flag
    FROM control.load_control
    WHERE source_table="sales_order_line"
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

target_table = "silver.sales_order_line"
quarantine_table = "silver.sales_order_line_quarantine"
primary_key = "order_line_id"

normalized_flag = (load_flag or "").strip().upper()
target_exists = spark.catalog.tableExists(target_table)

if normalized_flag in ("INITIAL", "BACKFILL"):
    source_table = "stage.sales_order_line"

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
            order_line_id,
            order_id,
            line_number,
            product_id,
            quantity,
            unit_price,
            discount_pct,
            modified_at,
            CAST(NULL AS STRING) AS quarantine_reason,
            CAST(NULL AS TIMESTAMP) AS quarantined_at
        FROM {source_table}
        WHERE 1 = 0
    """)

    # Quarantine invalid records (allows negative quantity for returns; rejects 0 or NULL)
    spark.sql(f"""
        INSERT INTO {quarantine_table}
        SELECT
            order_line_id,
            order_id,
            line_number,
            product_id,
            quantity,
            unit_price,
            discount_pct,
            modified_at,
            CASE
                WHEN {primary_key} IS NULL THEN 'Null Primary Key'
                WHEN order_id IS NULL OR product_id IS NULL THEN 'Missing Foreign Key'
                WHEN quantity IS NULL OR quantity = 0 OR unit_price IS NULL OR unit_price < 0 THEN 'Invalid Quantity or Price'
            END AS quarantine_reason,
            current_timestamp() AS quarantined_at
        FROM {source_table}
        WHERE {primary_key} IS NULL
           OR order_id IS NULL
           OR product_id IS NULL
           OR quantity IS NULL
           OR quantity = 0
           OR unit_price IS NULL
           OR unit_price < 0
    """)

    # Deduplicate valid records (latest modified_at per order_line_id)
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW clean_sales_order_line_batch AS
        WITH deduplicate AS (
            SELECT
                order_line_id,
                order_id,
                line_number,
                product_id,
                quantity,
                unit_price,
                discount_pct,
                modified_at,
                ROW_NUMBER() OVER (
                    PARTITION BY {primary_key}
                    ORDER BY modified_at DESC
                ) AS rn
            FROM {source_table}
            WHERE {primary_key} IS NOT NULL
              AND order_id IS NOT NULL
              AND product_id IS NOT NULL
              AND quantity IS NOT NULL
              AND quantity <> 0
              AND unit_price IS NOT NULL
              AND unit_price >= 0
        )
        SELECT
            order_line_id,
            order_id,
            line_number,
            product_id,
            quantity,
            unit_price,
            discount_pct,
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
                order_line_id,
                order_id,
                line_number,
                product_id,
                quantity,
                unit_price,
                discount_pct,
                modified_at
            FROM clean_sales_order_line_batch
        """)
        print("Initial load completed successfully.")

    elif normalized_flag == "BACKFILL":
        spark.sql(f"""
            MERGE INTO {target_table} AS target
            USING clean_sales_order_line_batch AS source
            ON target.{primary_key} = source.{primary_key}
            WHEN NOT MATCHED THEN
                INSERT (
                    order_line_id,
                    order_id,
                    line_number,
                    product_id,
                    quantity,
                    unit_price,
                    discount_pct,
                    modified_at
                )
                VALUES (
                    source.order_line_id,
                    source.order_id,
                    source.line_number,
                    source.product_id,
                    source.quantity,
                    source.unit_price,
                    source.discount_pct,
                    source.modified_at
                )
        """)
        print("Backfill completed successfully.")

elif normalized_flag == "CDC":
    source_table = "brightline.LH_Brighline.stage.sales_order_line_CDC"
    target_table = "brightline.LH_Brighline.silver.sales_order_line"
    quarantine_table = "brightline.LH_Brighline.silver.sales_order_line_quarantine"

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
            order_line_id,
            order_id,
            line_number,
            product_id,
            quantity,
            unit_price,
            discount_pct,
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
            order_line_id,
            order_id,
            line_number,
            product_id,
            quantity,
            unit_price,
            discount_pct,
            modified_at,
            CASE
                WHEN {primary_key} IS NULL THEN 'Null Primary Key'
                WHEN `__$operation` IN (2, 4) AND (order_id IS NULL OR product_id IS NULL) THEN 'Missing Foreign Key'
                WHEN `__$operation` IN (2, 4) AND (quantity IS NULL OR quantity = 0 OR unit_price IS NULL OR unit_price < 0) THEN 'Invalid Quantity or Price'
            END AS quarantine_reason,
            current_timestamp() AS quarantined_at
        FROM {source_table}
        WHERE `__$operation` IN (1, 2, 4)
          AND (
              {primary_key} IS NULL
              OR (
                  `__$operation` IN (2, 4)
                  AND (
                      order_id IS NULL
                      OR product_id IS NULL
                      OR quantity IS NULL
                      OR quantity = 0
                      OR unit_price IS NULL
                      OR unit_price < 0
                  )
              )
          )
    """)

    # Deduplicate valid CDC records (latest LSN + seqval per order_line_id)
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW latest_sales_order_line_cdc AS
        WITH ranked_events AS (
            SELECT
                order_line_id,
                order_id,
                line_number,
                product_id,
                quantity,
                unit_price,
                discount_pct,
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
                      order_id IS NOT NULL
                      AND product_id IS NOT NULL
                      AND quantity IS NOT NULL
                      AND quantity <> 0
                      AND unit_price IS NOT NULL
                      AND unit_price >= 0
                  )
              )
        )
        SELECT
            order_line_id,
            order_id,
            line_number,
            product_id,
            quantity,
            unit_price,
            discount_pct,
            modified_at,
            operation
        FROM ranked_events
        WHERE rn = 1
    """)

    # Apply CDC upserts and deletes to Silver
    spark.sql(f"""
        MERGE INTO {target_table} AS target
        USING latest_sales_order_line_cdc AS source
        ON target.{primary_key} = source.{primary_key}

        WHEN MATCHED AND source.operation = 1 THEN
            DELETE

        WHEN MATCHED AND source.operation IN (2, 4) THEN
            UPDATE SET
                target.order_id = source.order_id,
                target.line_number = source.line_number,
                target.product_id = source.product_id,
                target.quantity = source.quantity,
                target.unit_price = source.unit_price,
                target.discount_pct = source.discount_pct,
                target.modified_at = source.modified_at

        WHEN NOT MATCHED AND source.operation IN (2, 4) THEN
            INSERT (
                order_line_id,
                order_id,
                line_number,
                product_id,
                quantity,
                unit_price,
                discount_pct,
                modified_at
            )
            VALUES (
                source.order_line_id,
                source.order_id,
                source.line_number,
                source.product_id,
                source.quantity,
                source.unit_price,
                source.discount_pct,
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

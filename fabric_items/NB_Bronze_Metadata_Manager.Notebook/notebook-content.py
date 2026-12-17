# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ce752a49-c297-4d3b-bdf4-d65baa3e8c07",
# META       "default_lakehouse_name": "LH_BrightLine",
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

pOperation = "FAILURE"
pSourceSchema = "dbo"
pSourceTable = "customer"
pCaptureInstance = "dbo_customer"
pBoundaryLSN = ""
pErrorMessage = "Test failure handling"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS bronze.cdc_checkpoint
(
    source_schema STRING,
    source_table STRING,
    capture_instance STRING,
    snapshot_boundary_lsn STRING,
    last_processed_lsn STRING,
    checkpoint_status STRING,
    created_at TIMESTAMP,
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


from datetime import datetime, timezone
from delta.tables import DeltaTable
from pyspark.sql import functions as F


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# 2. IMPORTS
# ============================================================

from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F


# ============================================================
# 3. ENSURE CDC CHECKPOINT TABLE EXISTS
# ============================================================

spark.sql("""
CREATE TABLE IF NOT EXISTS bronze.cdc_checkpoint
(
    source_schema STRING,
    source_table STRING,
    capture_instance STRING,
    snapshot_boundary_lsn STRING,
    last_processed_lsn STRING,
    checkpoint_status STRING,
    created_at TIMESTAMP,
    updated_at TIMESTAMP
)
USING DELTA
""")


# ============================================================
# 4. METADATA MANAGEMENT FUNCTION
# ============================================================

def update_metadata(
    operation,
    source_schema,
    source_table,
    capture_instance=None,
    boundary_lsn=None,
    error_message=None
):

    # --------------------------------------------------------
    # 4.1 Input validation
    # --------------------------------------------------------

    if not source_schema or not source_table:
        raise ValueError(
            "Source schema and table are required"
        )

    valid_operations = {
        "START",
        "SUCCESS",
        "FAILURE"
    }

    if operation not in valid_operations:
        raise ValueError(
            f"Unsupported operation: {operation}"
        )

    # --------------------------------------------------------
    # 4.2 Load metadata table
    # --------------------------------------------------------

    metadata = DeltaTable.forName(
        spark,
        "bronze.ingestion_metadata"
    )

    condition = (
        (F.col("source_schema") == source_schema) &
        (F.col("source_table") == source_table)
    )

    # Confirm exactly one metadata record exists

    matches = (
        metadata.toDF()
        .filter(condition)
        .count()
    )

    if matches != 1:
        raise ValueError(
            f"Expected one metadata record for "
            f"{source_schema}.{source_table}; "
            f"found {matches}"
        )

    now = datetime.now(timezone.utc)

    # --------------------------------------------------------
    # 4.3 START operation
    # --------------------------------------------------------

    if operation == "START":

        # Do not restart a successfully completed table

        current_status = (
            metadata.toDF()
            .filter(condition)
            .select("load_status")
            .first()["load_status"]
        )

        if current_status == "SUCCEEDED":
            raise ValueError(
                f"{source_schema}.{source_table} "
                "is already SUCCEEDED"
            )

        metadata.update(
            condition,
            {
                "load_status": F.lit("IN_PROGRESS"),
                "error_message": F.lit(None).cast("string")
            }
        )

    # --------------------------------------------------------
    # 4.4 SUCCESS operation
    # --------------------------------------------------------

    elif operation == "SUCCESS":

        # Persist CDC checkpoint for CDC-enabled tables.
        # Never overwrite an existing checkpoint during retry.

        if capture_instance:

            if not boundary_lsn:
                raise ValueError(
                    "CDC boundary LSN is required"
                )

            checkpoint_table = DeltaTable.forName(
                spark,
                "bronze.cdc_checkpoint"
            )

            checkpoint_condition = (
                (F.col("source_schema") == source_schema) &
                (F.col("source_table") == source_table) &
                (F.col("capture_instance") == capture_instance)
            )

            existing_checkpoint = (
                checkpoint_table.toDF()
                .filter(checkpoint_condition)
                .count()
            )

            if existing_checkpoint == 0:

                checkpoint_source = spark.createDataFrame(
                    [(
                        source_schema,
                        source_table,
                        capture_instance,
                        boundary_lsn,
                        boundary_lsn,
                        "INITIAL_LOAD_COMPLETED",
                        now,
                        now
                    )],
                    """
                    source_schema STRING,
                    source_table STRING,
                    capture_instance STRING,
                    snapshot_boundary_lsn STRING,
                    last_processed_lsn STRING,
                    checkpoint_status STRING,
                    created_at TIMESTAMP,
                    updated_at TIMESTAMP
                    """
                )

                checkpoint_table.alias("target").merge(
                    checkpoint_source.alias("source"),
                    """
                    target.source_schema = source.source_schema
                    AND target.source_table = source.source_table
                    AND target.capture_instance = source.capture_instance
                    """
                ).whenNotMatchedInsertAll().execute()

            elif existing_checkpoint != 1:
                raise ValueError(
                    f"Expected one CDC checkpoint for "
                    f"{source_schema}.{source_table}; "
                    f"found {existing_checkpoint}"
                )

        # Mark metadata successful only after checkpoint handling

        metadata.update(
            condition,
            {
                "load_status": F.lit("SUCCEEDED"),
                "last_successful_load_at": F.current_timestamp(),
                "error_message": F.lit(None).cast("string")
            }
        )

    # --------------------------------------------------------
    # 4.5 FAILURE operation
    # --------------------------------------------------------

    elif operation == "FAILURE":

        metadata.update(
            condition,
            {
                "load_status": F.lit("FAILED"),
                "error_message": F.lit(
                    error_message or "Unspecified pipeline failure"
                )
            }
        )

    # --------------------------------------------------------
    # 4.6 Completion message
    # --------------------------------------------------------

    print(
        f"{operation} completed for "
        f"{source_schema}.{source_table}"
    )


# ============================================================
# 5. EXECUTE METADATA OPERATION
# ============================================================

update_metadata(
    operation=pOperation,
    source_schema=pSourceSchema,
    source_table=pSourceTable,
    capture_instance=pCaptureInstance,
    boundary_lsn=pBoundaryLSN,
    error_message=pErrorMessage
)


# ============================================================
# 6. DISPLAY UPDATED METADATA
# ============================================================

display(
    spark.sql("""
        SELECT
            source_schema,
            source_table,
            capture_instance,
            load_status,
            last_successful_load_at,
            error_message
        FROM bronze.ingestion_metadata
        WHERE source_table = 'customer'
    """)
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

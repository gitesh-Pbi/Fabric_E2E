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

# MARKDOWN ********************


# PARAMETERS CELL ********************

pOperation = "START"
pSourceSchema = "dbo"
pSourceTable = "product"
pCaptureInstance = "dbo_product"
pBatchId = "TEST_PRODUCT_001"
pFromLSN = "AAAAMQAAOdAAAw=="
pToLSN = "AAAAMQAAOdAAAw=="
pRowsRead = 0
pErrorMessage = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 2. IMPORTS
# ============================================================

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
# 4. COMMON FUNCTION AND INPUT VALIDATION
# ============================================================

from datetime import datetime, timezone
import base64

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)


def update_metadata(
    operation,
    source_schema,
    source_table,
    capture_instance=None,
    batch_id=None,
    from_lsn=None,
    to_lsn=None,
    rows_read=0,
    error_message=None
):

    # --------------------------------------------------------
    # 4.1 Input validation
    # --------------------------------------------------------

    valid_operations = {
        "START",
        "SUCCESS",
        "FAILURE",
        "NO_CHANGES"
    }

    if operation not in valid_operations:
        raise ValueError(f"Unsupported operation: {operation}")

    if not source_schema or not source_table:
        raise ValueError("Source schema and table are required")

    if not capture_instance or not batch_id:
        raise ValueError("Capture instance and batch ID are required")

    if operation in {"START", "SUCCESS"}:
        if not from_lsn or not to_lsn:
            raise ValueError("from_lsn and to_lsn are required")

    if operation == "SUCCESS":
        if rows_read is None or rows_read < 0:
            raise ValueError("Invalid rows_read")

    if operation == "NO_CHANGES" and rows_read != 0:
        raise ValueError("NO_CHANGES operation requires rows_read = 0")

    now = datetime.now(timezone.utc)

    # --------------------------------------------------------
    # 4.2 Explicit schema for batch log records
    # --------------------------------------------------------

    batch_schema = StructType([
        StructField("batch_id", StringType(), False),
        StructField("pipeline_name", StringType(), True),
        StructField("source_schema", StringType(), False),
        StructField("source_table", StringType(), False),
        StructField("capture_instance", StringType(), False),
        StructField("from_lsn", StringType(), True),
        StructField("to_lsn", StringType(), True),
        StructField("extracted_row_count", LongType(), False),
        StructField("batch_status", StringType(), False),
        StructField("started_at", TimestampType(), True),
        StructField("completed_at", TimestampType(), True),
        StructField("error_message", StringType(), True)
    ])

    # --------------------------------------------------------
    # 4.3 Common function to append a batch record
    # --------------------------------------------------------

    def append_batch_record(batch_record):

        batch_df = spark.createDataFrame(
            batch_record,
            schema=batch_schema
        )

        batch_df.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable("bronze.cdc_batch_log")

    # --------------------------------------------------------
    # 4.4 Load control tables
    # --------------------------------------------------------

    checkpoint = DeltaTable.forName(
        spark, "bronze.cdc_checkpoint"
    )

    batch_log = DeltaTable.forName(
        spark, "bronze.cdc_batch_log"
    )

    checkpoint_condition = (
        (F.col("source_schema") == source_schema) &
        (F.col("source_table") == source_table) &
        (F.col("capture_instance") == capture_instance)
    )

    batch_condition = (
        (F.col("batch_id") == batch_id) &
        (F.col("source_schema") == source_schema) &
        (F.col("source_table") == source_table) &
        (F.col("capture_instance") == capture_instance)
    )

    # --------------------------------------------------------
    # 4.5 Validate checkpoint
    # --------------------------------------------------------

    checkpoint_rows = (
        checkpoint.toDF()
        .filter(checkpoint_condition)
        .select(
            "snapshot_boundary_lsn",
            "last_processed_lsn"
        )
        .collect()
    )

    if len(checkpoint_rows) != 1:
        raise ValueError(
            f"Expected exactly one checkpoint for "
            f"{source_schema}.{source_table}; "
            f"found {len(checkpoint_rows)}"
        )

    current_checkpoint = checkpoint_rows[0]

    # ========================================================
    # 5. START OPERATION
    # ========================================================

    if operation == "START":

        # Check whether this batch ID already exists
        existing_batch_count = (
            batch_log.toDF()
            .filter(batch_condition)
            .count()
        )

        if existing_batch_count > 0:
            raise ValueError(
                f"Batch ID {batch_id} already exists "
                f"for {source_schema}.{source_table}"
            )

        # Validate that checkpoint has not changed
        if current_checkpoint["last_processed_lsn"] != from_lsn:
            raise ValueError(
                "Checkpoint mismatch. The stored "
                "last_processed_lsn does not match from_lsn."
            )

        # Compare decoded binary LSN values
        from_lsn_binary = base64.b64decode(
            from_lsn, validate=True
        )

        to_lsn_binary = base64.b64decode(
            to_lsn, validate=True
        )

        if to_lsn_binary < from_lsn_binary:
            raise ValueError(
                "to_lsn cannot be earlier than from_lsn."
            )

        # Create RUNNING batch record
        batch_record = [(
            batch_id,
            "PL_Bronze_Load_CDC",
            source_schema,
            source_table,
            capture_instance,
            from_lsn,
            to_lsn,
            0,
            "RUNNING",
            now,
            None,
            None
        )]

        append_batch_record(batch_record)

        print(
            f"START completed: batch {batch_id} "
            f"created for {source_schema}.{source_table}"
        )

        return

    # ========================================================
    # 6. SUCCESS OPERATION
    # ========================================================

    if operation == "SUCCESS":

        # ----------------------------------------------------
        # 6.1 Validate the batch record
        # ----------------------------------------------------

        running_batches = (
            batch_log.toDF()
            .filter(batch_condition)
            .filter(F.col("batch_status") == "RUNNING")
            .collect()
        )

        if len(running_batches) != 1:
            raise ValueError(
                f"Expected exactly one RUNNING batch "
                f"for {batch_id}; found {len(running_batches)}"
            )

        current_batch = running_batches[0]

        if (
            current_batch["from_lsn"] != from_lsn or
            current_batch["to_lsn"] != to_lsn
        ):
            raise ValueError(
                "Batch LSN range does not match SUCCESS parameters"
            )

        # ----------------------------------------------------
        # 6.2 Validate checkpoint has not changed
        # ----------------------------------------------------

        if current_checkpoint["last_processed_lsn"] != from_lsn:
            raise ValueError(
                "Checkpoint mismatch. Cannot advance checkpoint."
            )

        # ----------------------------------------------------
        # 6.3 Validate records written to Bronze
        # ----------------------------------------------------

        target_table = f"bronze.{source_table}_cdc"

        bronze_batch_count = (
            spark.table(target_table)
            .filter(F.col("batch_id") == batch_id)
            .count()
        )

        if bronze_batch_count != rows_read:
            raise ValueError(
                f"Bronze validation failed. "
                f"Copy activity read {rows_read} rows, "
                f"but {bronze_batch_count} rows were found "
                f"for batch {batch_id}."
            )

        # ----------------------------------------------------
        # 6.4 Mark batch as SUCCEEDED
        # ----------------------------------------------------

        batch_log.update(
            condition=(
                batch_condition &
                (F.col("batch_status") == "RUNNING")
            ),
            set={
                "extracted_row_count": F.lit(bronze_batch_count),
                "batch_status": F.lit("SUCCEEDED"),
                "completed_at": F.lit(now),
                "error_message": F.lit(None).cast("string")
            }
        )

        # ----------------------------------------------------
        # 6.5 Advance CDC checkpoint
        # ----------------------------------------------------

        checkpoint.update(
            condition=(
                checkpoint_condition &
                (F.col("last_processed_lsn") == from_lsn)
            ),
            set={
                "last_processed_lsn": F.lit(to_lsn),
                "checkpoint_status": F.lit("ACTIVE"),
                "updated_at": F.lit(now)
            }
        )

        # Verify checkpoint advancement
        updated_checkpoint = (
            checkpoint.toDF()
            .filter(checkpoint_condition)
            .select("last_processed_lsn")
            .collect()
        )

        if (
            len(updated_checkpoint) != 1 or
            updated_checkpoint[0]["last_processed_lsn"] != to_lsn
        ):
            raise ValueError(
                "Batch marked successful, but checkpoint advancement "
                "could not be verified."
            )

        print(
            f"SUCCESS completed: batch {batch_id}; "
            f"{bronze_batch_count} Bronze records validated; "
            f"checkpoint advanced."
        )

        return

    # ========================================================
    # 7. FAILURE OPERATION
    # ========================================================

    if operation == "FAILURE":

        # Find the RUNNING batch
        running_batches = (
            batch_log.toDF()
            .filter(batch_condition)
            .filter(F.col("batch_status") == "RUNNING")
            .count()
        )

        if running_batches != 1:
            raise ValueError(
                f"Expected exactly one RUNNING batch "
                f"for {batch_id}; found {running_batches}"
            )

        # Mark batch as FAILED
        batch_log.update(
            condition=(
                batch_condition &
                (F.col("batch_status") == "RUNNING")
            ),
            set={
                "batch_status": F.lit("FAILED"),
                "completed_at": F.lit(now),
                "error_message": F.lit(
                    error_message or "CDC batch failed"
                )
            }
        )

        print(
            f"FAILURE recorded for batch {batch_id}. "
            f"CDC checkpoint remains unchanged."
        )

        return

    # ========================================================
    # 8. NO_CHANGES OPERATION
    # ========================================================

    if operation == "NO_CHANGES":

        # Prevent duplicate batch IDs
        existing_batch_count = (
            batch_log.toDF()
            .filter(batch_condition)
            .count()
        )

        if existing_batch_count > 0:
            raise ValueError(
                f"Batch ID {batch_id} already exists "
                f"for {source_schema}.{source_table}"
            )

        # Confirm checkpoint exists
        current_lsn = current_checkpoint["last_processed_lsn"]

        if not current_lsn:
            raise ValueError(
                "Current CDC checkpoint is missing"
            )

        # Record NO_CHANGES batch
        batch_record = [(
            batch_id,
            "PL_Bronze_Load_CDC",
            source_schema,
            source_table,
            capture_instance,
            current_lsn,
            current_lsn,
            0,
            "NO_CHANGES",
            now,
            now,
            None
        )]

        append_batch_record(batch_record)

        print(
            f"NO_CHANGES recorded for "
            f"{source_schema}.{source_table}. "
            f"Checkpoint remains at {current_lsn}."
        )

        return


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ============================================================
# 11. EXECUTE METADATA OPERATION
# ============================================================

update_metadata(
    operation=pOperation,
    source_schema=pSourceSchema,
    source_table=pSourceTable,
    capture_instance=pCaptureInstance,
    batch_id=pBatchId,
    from_lsn=pFromLSN,
    to_lsn=pToLSN,
    rows_read=pRowsRead,
    error_message=pErrorMessage
)

print(
    f"CDC metadata operation completed: "
    f"{pOperation} | "
    f"{pSourceSchema}.{pSourceTable} | "
    f"Batch: {pBatchId}"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

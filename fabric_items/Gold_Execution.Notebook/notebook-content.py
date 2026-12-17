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
# META     },
# META     "warehouse": {
# META       "default_warehouse": "f9e0d418-dcab-90c2-4f48-9c01c093a9a4",
# META       "known_warehouses": [
# META         {
# META           "id": "f9e0d418-dcab-90c2-4f48-9c01c093a9a4",
# META           "type": "Datawarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
import pyodbc
import struct
from datetime import datetime, timezone

# ============================================================
# 1. CONFIGURATION
# ============================================================

warehouse_server = "<YOUR_WAREHOUSE_SQL_ENDPOINT>"
warehouse_database = "<YOUR_WAREHOUSE_NAME>"

control_table = "control.copy_control"

# Stored procedure naming convention:
# dbo.sp_gold_region
# dbo.sp_gold_sales_rep
# dbo.sp_gold_customer
# dbo.sp_gold_product
# dbo.sp_gold_exchange_rate


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************




# ============================================================
# 2. READ ACTIVE TABLE CONFIGURATIONS
# ============================================================

control_df = spark.sql(f"""
    SELECT
        source_schema,
        source_table,
        destination_schema,
        destination_table
    FROM {control_table}
    WHERE is_active = TRUE
      AND destination_schema = 'stage'
""")

table_records = control_df.collect()

if not table_records:
    raise ValueError("No active Gold processing records found.")

print(f"Total tables to process: {len(table_records)}")


# ============================================================
# 3. GET WAREHOUSE ACCESS TOKEN
# ============================================================

token = notebookutils.credentials.getToken(
    "https://database.windows.net/"
)

token_bytes = token.encode("utf-16-le")

token_struct = struct.pack(
    f"<I{len(token_bytes)}s",
    len(token_bytes),
    token_bytes
)

connection_string = (
    "DRIVER={ODBC Driver 18 for SQL Server};"
    f"SERVER={warehouse_server};"
    f"DATABASE={warehouse_database};"
    "Encrypt=yes;"
    "TrustServerCertificate=no;"
    "Connection Timeout=30;"
)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ============================================================
# 4. PROCESS EACH TABLE
# ============================================================

results = []

for record in table_records:

    source_table = record["source_table"]
    destination_table = record["destination_table"]
    destination_schema = record["destination_schema"]

    procedure_name = f"sp_gold_{destination_table}"

    print(f"Processing: {destination_schema}.{destination_table}")
    print(f"Executing: dbo.{procedure_name}")

    try:

        # Connect to Fabric Warehouse
        connection = pyodbc.connect(
            connection_string,
            attrs_before={1256: token_struct}
        )

        cursor = connection.cursor()

        # Execute stored procedure
        cursor.execute(f"EXEC dbo.[{procedure_name}]")

        # Consume any returned result sets
        while cursor.nextset():
            pass

        connection.commit()

        cursor.close()
        connection.close()

        status = "SUCCESS"
        error_message = None

        print(f"Successfully processed {destination_table}")

    except Exception as e:

        status = "FAILED"
        error_message = str(e)

        print(f"Failed: {destination_table}")
        print(error_message)

    results.append({
        "source_table": source_table,
        "destination_table": destination_table,
        "procedure_name": procedure_name,
        "status": status,
        "error_message": error_message
    })


# ============================================================
# 5. UPDATE GOLD EXECUTION STATUS
# ============================================================

for result in results:

    source_table = result["source_table"]
    status = result["status"]
    error_message = result["error_message"]

    safe_source_table = source_table.replace("'", "''")

    if error_message is None:
        error_sql = "NULL"
    else:
        safe_error = error_message.replace("'", "''")
        error_sql = f"'{safe_error}'"

    spark.sql(f"""
        UPDATE {control_table}
        SET
            gold_status = '{status}',
            gold_last_updated = CURRENT_TIMESTAMP(),
            gold_error = {error_sql}
        WHERE source_table = '{safe_source_table}'
    """)


# ============================================================
# 6. EXECUTION SUMMARY
# ============================================================

success_count = sum(
    1 for r in results if r["status"] == "SUCCESS"
)

failed_count = sum(
    1 for r in results if r["status"] == "FAILED"
)

print("-----------------------------------")
print("GOLD PROCESSING SUMMARY")
print("-----------------------------------")
print(f"Total tables : {len(results)}")
print(f"Successful   : {success_count}")
print(f"Failed       : {failed_count}")
print("-----------------------------------")

if failed_count > 0:
    print("Some Gold stored procedures failed. Check gold_error.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

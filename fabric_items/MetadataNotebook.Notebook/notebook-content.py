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

# PARAMETERS CELL ********************

InitialVsCDC = "INITIAL"  # Default value; pipeline overrides it
PrevLSNProcessed = "asdsafsdfsdaf"
Table="sales_order"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(PrevLSNProcessed)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

load_type = (InitialVsCDC or "").strip().upper()

if PrevLSNProcessed is None or str(PrevLSNProcessed).strip() == "":
    raise ValueError("PrevLSNProcessed cannot be empty.")

if load_type == "INITIAL":
    spark.sql(f"""
        UPDATE control.load_control
        SET
            initial_load_done = TRUE,
            updated_at = current_timestamp(),
            last_lsn = '{PrevLSNProcessed}',
            load_flag="INITIAL"
        WHERE source_table = '{Table}'
    """)
    print("Initial load flag and LSN updated successfully.")

elif load_type == "CDC":
    spark.sql(f"""
        UPDATE control.load_control
        SET
            updated_at = current_timestamp(),
            last_lsn = '{PrevLSNProcessed}',
            load_flag="CDC"
        WHERE source_table = '{Table}'
    """)
    print("CDC load detected. Initial load done remains unchanged, load_flag CDC")

else:
    raise ValueError(f"Invalid InitialVsCDC parameter: {InitialVsCDC}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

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

# MAGIC %%sql
# MAGIC -- TRUNCATE TABLE silver.sales_order_line;
# MAGIC CREATE SCHEMA IF NOT EXISTS silver;
# MAGIC 
# MAGIC CREATE SCHEMA IF NOT EXISTS stage;
# MAGIC 
# MAGIC CREATE SCHEMA IF NOT EXISTS control;
# MAGIC 


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC 
# MAGIC CREATE TABLE if not exists control.load_control (
# MAGIC     source_table STRING,
# MAGIC     initial_load_done BOOLEAN,
# MAGIC     last_lsn STRING,
# MAGIC     updated_at TIMESTAMP
# MAGIC );
# MAGIC 
# MAGIC ALTER TABLE control.load_control
# MAGIC ADD COLUMNS (load_flag STRING);
# MAGIC 
# MAGIC -- UPDATE control.load_control set initial_load_done=true , load_flag="CDC"
# MAGIC --  where source_table="sales_order_line"
# MAGIC 
# MAGIC -- select * from control.load_control
# MAGIC -- select * from control.load_control

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT * from control.load_control

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC INSERT INTO control.load_control
# MAGIC -- VALUES ('sales_order', false, NULL, current_timestamp());
# MAGIC VALUES ('sales_order', false, NULL, current_timestamp(),"Initial");

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- update control.load_control set initial_load=true, last_lsn=null
# MAGIC select * from control.load_control
# MAGIC -- delete from control.load_control where source_table="sales_order"

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- SHOW TBLPROPERTIES control.load_control;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -- %%sql
# ALTER TABLE control.load_control SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

-- %%sql
--     ALTER TABLE control.load_control
--     RENAME COLUMN initial_load TO initial_load_done


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC CREATE TABLE IF NOT EXISTS control.copy_control
# MAGIC (
# MAGIC     load_status string,
# MAGIC     last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
# MAGIC )
# MAGIC USING DELTA;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC -- CREATE SCHEMA IF NOT EXISTS control;
# MAGIC 
# MAGIC CREATE TABLE IF NOT EXISTS control.copytable
# MAGIC (
# MAGIC     source_schema       STRING,
# MAGIC     source_table        STRING,
# MAGIC     destination_schema  STRING,
# MAGIC     destination_table   STRING,
# MAGIC     load_status         STRING,
# MAGIC     last_updated        TIMESTAMP,
# MAGIC     is_active           boolean
# MAGIC )
# MAGIC USING DELTA;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC INSERT INTO control.copytable
# MAGIC (
# MAGIC     source_schema,
# MAGIC     source_table,
# MAGIC     destination_schema,
# MAGIC     destination_table
# MAGIC )
# MAGIC VALUES
# MAGIC     ('dbo', 'region',        'stage', 'region'),
# MAGIC     ('dbo', 'sales_rep',     'stage', 'sales_rep'),
# MAGIC     ('dbo', 'customer',      'stage', 'customer'),
# MAGIC     ('dbo', 'product',       'stage', 'product'),
# MAGIC     ('dbo', 'exchange_rate', 'stage', 'exchange_rate');

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC select * from control.copytable

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC DESCRIBE DETAIL control.copy_control;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

INSERT INTO control.copy_control
-- VALUES ('not done', false, NULL, current_timestamp());
VALUES ('sales_order_line', false, NULL, current_timestamp());

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC ALTER TABLE control.copy_control
# MAGIC ADD COLUMNS (
# MAGIC     gold_status STRING,
# MAGIC     gold_last_updated TIMESTAMP,
# MAGIC     gold_error STRING
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

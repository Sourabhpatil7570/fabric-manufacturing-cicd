# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "8e902169-945c-4f31-aa3e-a46bffd8448a",
# META       "default_lakehouse_name": "LH_Audit",
# META       "default_lakehouse_workspace_id": "a4a0f667-3ff9-4370-b1ba-1feed68cf035",
# META       "known_lakehouses": [
# META         {
# META           "id": "8e902169-945c-4f31-aa3e-a46bffd8448a"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC %%sql
# MAGIC -- 1) Control table: one row per source table
# MAGIC CREATE TABLE IF NOT EXISTS etl_control (
# MAGIC     table_id          INT,
# MAGIC     source_schema     STRING,
# MAGIC     source_table      STRING,
# MAGIC     key_columns       STRING,      -- for MERGE/upsert into silver
# MAGIC     watermark_column  STRING,
# MAGIC     last_watermark    TIMESTAMP,
# MAGIC     load_type         STRING,      -- Full / Incremental
# MAGIC     target_table      STRING,      -- table name in the target lakehouse
# MAGIC     load_order        INT,         -- dimensions first, facts later
# MAGIC     is_active         BOOLEAN,
# MAGIC     last_run_status   STRING,
# MAGIC     last_run_time     TIMESTAMP,
# MAGIC     last_row_count    INT
# MAGIC ) USING DELTA;
# MAGIC 
# MAGIC truncate table etl_control;
# MAGIC 
# MAGIC INSERT INTO etl_control VALUES
# MAGIC (1, 'mfg', 'Plant',             'PlantID',           'ModifiedDate', TIMESTAMP'1900-01-01 00:00:00', 'Full',        'bronze_plant',              10, true, NULL, NULL, NULL),
# MAGIC (2, 'mfg', 'Product',           'ProductID',         'ModifiedDate', TIMESTAMP'1900-01-01 00:00:00', 'Full',        'bronze_product',            10, true, NULL, NULL, NULL),
# MAGIC (3, 'mfg', 'Machine',           'MachineID',         'ModifiedDate', TIMESTAMP'1900-01-01 00:00:00', 'Incremental', 'bronze_machine',            20, true, NULL, NULL, NULL),
# MAGIC (4, 'mfg', 'ProductionOrder',   'ProductionOrderID', 'ModifiedDate', TIMESTAMP'1900-01-01 00:00:00', 'Incremental', 'bronze_production_order',   30, true, NULL, NULL, NULL),
# MAGIC (5, 'mfg', 'QualityInspection', 'InspectionID',      'ModifiedDate', TIMESTAMP'1900-01-01 00:00:00', 'Incremental', 'bronze_quality_inspection', 40, true, NULL, NULL, NULL),
# MAGIC (6, 'mfg', 'MachineDowntime',   'DowntimeID',        'ModifiedDate', TIMESTAMP'1900-01-01 00:00:00', 'Incremental', 'bronze_machine_downtime',   40, true, NULL, NULL, NULL);

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- 2) Run log: one row per table per pipeline run
# MAGIC CREATE TABLE IF NOT EXISTS etl_run_log (
# MAGIC     pipeline_run_id  STRING,
# MAGIC     table_id         INT,
# MAGIC     source_table     STRING,
# MAGIC     old_watermark    TIMESTAMP,
# MAGIC     new_watermark    TIMESTAMP,
# MAGIC     rows_copied      INT,
# MAGIC     status           STRING,       -- Succeeded / Failed
# MAGIC     error_message    STRING,
# MAGIC     logged_at        TIMESTAMP
# MAGIC ) USING DELTA;
# MAGIC 
# MAGIC 
# MAGIC %%sql
# MAGIC SELECT * FROM etl_control ORDER BY load_order, table_id;

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

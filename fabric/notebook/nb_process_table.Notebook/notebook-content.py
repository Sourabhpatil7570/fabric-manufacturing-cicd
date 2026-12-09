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
# META         },
# META         {
# META           "id": "67e02737-177d-4955-89d0-1d8ac2bfb0a0"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
# META     }
# META   }
# META }

# CELL ********************

#this is testing of CICD only.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time
_start_time = time.time()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

table_id = 1
source_table = "Plant"
target_table = "bronze_plant"
key_columns = "PlantID"
load_type = "Full"
old_watermark = "1900-01-01 00:00:00.000"
new_watermark = "2026-12-01 00:00:00.000"
landing_path = "Files/landing/Plant"
rows_copied = 0
pipeline_run_id = "manual"
status = "Succeeded"
error_message = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F

rows_copied = int(rows_copied)

# --- Absolute OneLake paths: no table names, no default lakehouse needed ---
bronze_base = notebookutils.lakehouse.get("LH_Bronze").properties["abfsPath"]
audit_base  = notebookutils.lakehouse.get("LH_Audit").properties["abfsPath"]

landing_full = f"{bronze_base}/{landing_path}"
target_path  = f"{bronze_base}/Tables/dbo/{target_table}"
control_path = f"{audit_base}/Tables/dbo/etl_control"
runlog_path  = f"{audit_base}/Tables/dbo/etl_run_log"

# --- 1) Load landed data into bronze ---
if status == "Succeeded" and rows_copied > 0:
    df = (spark.read.parquet(landing_full)
            .withColumn("_load_ts", F.current_timestamp())
            .withColumn("_pipeline_run_id", F.lit(pipeline_run_id)))

    if load_type == "Full" or not DeltaTable.isDeltaTable(spark, target_path):
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path)
    else:
        keys = [k.strip() for k in key_columns.split(",")]
        cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        (DeltaTable.forPath(spark, target_path).alias("t")
            .merge(df.alias("s"), cond)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())

# --- 2) Update etl_control ---
control = DeltaTable.forPath(spark, control_path)
if status == "Succeeded":
    control.update(
        condition = F.col("table_id") == int(table_id),
        set = {
            "last_watermark":  F.to_timestamp(F.lit(new_watermark)),
            "last_run_status": F.lit("Succeeded"),
            "last_run_time":   F.current_timestamp(),
            "last_row_count":  F.lit(rows_copied),
        })
else:
    control.update(
        condition = F.col("table_id") == int(table_id),
        set = {
            "last_run_status": F.lit("Failed"),
            "last_run_time":   F.current_timestamp(),
        })

# --- 3) Write audit log ---
log_df = (spark.createDataFrame(
            [(pipeline_run_id, int(table_id), source_table, old_watermark, new_watermark,
              rows_copied, status, (error_message or "")[:4000])],
            "pipeline_run_id string, table_id int, source_table string, old_watermark string, "
            "new_watermark string, rows_copied int, status string, error_message string")
          .withColumn("old_watermark", F.to_timestamp("old_watermark"))
          .withColumn("new_watermark", F.to_timestamp("new_watermark"))
          .withColumn("logged_at", F.current_timestamp()))

log_df.write.format("delta").mode("append").save(runlog_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

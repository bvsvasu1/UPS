# Databricks notebook source
# MAGIC %md
# MAGIC | Version | Date | UPS Id | Employee Name | Description |
# MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
# MAGIC | PS-0.1 | 2023-oct-17 | cw000001745 | Nikhil Dhand | Initial version for premium storage |
# MAGIC | TCS UC V0.1 | /dbfs removed | 

# COMMAND ----------

# MAGIC %md ###START

# COMMAND ----------

# splus_interface_landing_historical = spark.conf.get("mypipeline.splus_interface_landing_historical")
# splus_dlt_errorFiles_initial = spark.conf.get("mypipeline.splus_dlt_errorFiles_initial")

splus_interface_landing_incremental = spark.conf.get("mypipeline.splus_interface_landing_incremental")
splus_dlt_errorFiles_incremental = spark.conf.get("mypipeline.splus_dlt_errorFiles_incremental")
splus_bronze_tables = spark.conf.get("mypipeline.splus_bronze_tables")
splus_dlt_metadata = spark.conf.get("mypipeline.splus_dlt_metadata")

# COMMAND ----------

import dlt
import json
from pyspark.sql.functions import col, expr, input_file_name, to_date, to_utc_timestamp

def dlt_cdc(source="SPLUS",tblName=None, 
            primaryKeys=None, zOrderKeys=None, orderByColumn=None,
            partition_cols=None, striim_folder_name = None,
            prod_schema = None,target_schema = None,
            prod_cast_list=None,striim_cast_list=None,
            striim_schema=None):

    datapath = f"{splus_interface_landing_incremental}/{striim_folder_name}"

    @dlt.view(name=f"landing_{tblName}")
    def incremental_bronze():
        df = (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format","parquet")
        .option("badRecordsPath", f"{splus_dlt_errorFiles_incremental}/{striim_folder_name}")
        .schema(striim_schema)
        .option("ignoreDeletes", "true")
        .load(datapath)
        .selectExpr(striim_cast_list)
         )
        return df


    dlt.create_target_table(name = f"{source}_{tblName}",
      comment = "Creates a table to apply changes on from source as a merge",
      table_properties={"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
                        "pipelines.autoOptimize.managed":'true','pipelines.autoOptimize.zOrderCols': ','.join(zOrderKeys),
                        "pipelines.reset.allowed":"true"
                        ,"pipelines.delta.enableChangeDataFeed":"true"
                       },
      partition_cols=partition_cols,
      path=f"{splus_bronze_tables}/{source}_{tblName}",
      schema= target_schema
      )


    dlt.apply_changes(
      target = f"{source}_{tblName}",
      source = f"landing_{tblName}",
      keys = primaryKeys,
      sequence_by = orderByColumn,
      ignore_null_updates = False,
      apply_as_deletes = None,
      column_list = None,
      except_column_list = None
   )
    


# COMMAND ----------

table_list = [
    'NJ_ENTERPRISE_INVENTORY_LINE_REFERENCE_FIELD'
    ,'NJ_ENTERPRISE_ORDERS'
    ,'NJ_ENTERPRISE_CONTACT'
    ,'NJ_ENTERPRISE_INVENTORY_LINE'
    ,'NJ_ENTERPRISE_INVENTORY_LINE_DETAIL'
    ,'NJ_ENTERPRISE_INVENTORY_LINE_DISPOSITION'
    ,'NJ_ENTERPRISE_INVENTORY_ORDER'
    ,'NJ_ENTERPRISE_INVENTORY_ORDER_STATUS_HISTORY'
    ,'NJ_ENTERPRISE_LOCATION_CODE_TYPE'
    ,'NJ_ENTERPRISE_ORDER_STATE'
    ,'NJ_ENTERPRISE_ORDER_TYPE'
    ,'SPLDAT_SPL_REQUEST_LINES_EXT'
]

table_details = json.loads(open(f'{splus_dlt_metadata}', 'r').read()) # TCS UC V0.1
for tblName in table_details.keys():
    
    primaryKeys = table_details[tblName]['primary_key'].split(',')
    zOrderKeys = primaryKeys
    orderByColumn = table_details[tblName]['order_by_column']
    partition_cols = table_details[tblName]['partition_cols'].split(',') if table_details[tblName]['partition_cols'] else None
    striim_folder_name = table_details[tblName].get('striim_folder_name', None)
    prod_schema = table_details[tblName]['prod_schema']
    target_schema = table_details[tblName]['target_schema']
    prod_cast_list = table_details[tblName]['prod_cast_list'].split('|')
    striim_cast_list = table_details[tblName]['striim_cast_list'].split('|')
    striim_schema = table_details[tblName]['striim_schema']

    if tblName.upper() in table_list:
            dlt_cdc(tblName=tblName, 
                    primaryKeys=primaryKeys, 
                    orderByColumn=orderByColumn,
                    zOrderKeys = primaryKeys,
                    partition_cols=partition_cols,
                    striim_folder_name = striim_folder_name, 
                    prod_schema = prod_schema,
                    target_schema = target_schema,
                    prod_cast_list=prod_cast_list,
                    striim_cast_list=striim_cast_list,
                    striim_schema=striim_schema)


# COMMAND ----------

# MAGIC %md ###END
# Databricks notebook source
# MAGIC %md
# MAGIC <b>Author </b>&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;: CW000003530 Sanjiv Pardeshi </br>
# MAGIC <b>Description</b>  : this notebook is to create delta live jobs.</br>
# MAGIC <b>Version</b> : 0.1

# COMMAND ----------

# MAGIC %md ###START

# COMMAND ----------

spark.conf.set("spark.databricks.delta.properties.defaults.enableChangeDataFeed","true")

# COMMAND ----------

import dlt
import json
from pyspark.sql.functions import col, expr, input_file_name, to_date, to_utc_timestamp

def dlt_cdc(source="SFTAPAC2",tblName=None, 
            primaryKeys=None, zOrderKeys=None, orderByColumn=None,
            partition_cols=None, striim_folder_name = None,
            prod_schema = None,target_schema = None,
            prod_cast_list=None,striim_cast_list=None,
            striim_schema=None):

    datapath = f"/mnt/premium_storage/sc360/primary/sasc360int/inbound/softeon-sftapac2-ods/{tblName}"
    
    @dlt.view(name=f"landing_{tblName}")
#     @dlt.expect_or_drop("valid_primary_key", ' and '.join(f"{key} IS NOT NULL" for key in primaryKeys)) #adding a dq check for testing
    def incremental_bronze():
        df = (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format","parquet")
        .option("badRecordsPath", "/mnt/premium_storage/sc360/primary/sasc360/sc360/softeon_sftapac2/badRecords")
        .schema(prod_schema)
        .option("ignoreDeletes", "true")
        .load(datapath)
        .selectExpr(prod_cast_list)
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
      path=f"/mnt/premium_storage/sc360/primary/sasc360/sc360/softeon_sftapac2/{source}_{tblName}",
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
    'CARRIER',
    'CARR_DELIVERY',
    'COMPANY',
    'ADDRESS',
    'SKU_PROFILE',
    'WHSE_BLDG',
    'COMPANY_BLDG_MAP',
    'ORDER_SUB_TYPE_INFO',
    'ORDER_HEADER',
    'PCN_SRLNO_DTL',
    'PCN_ORDER_MAP',
    'EDI_RECEIPT_DTL',
    'TRUCK_ORDER_GROUP_MAP',
    'ORDER_STATUS_HISTORY',
    'LOCATION_INFO',  
    'SPN_HDR',    
    'ORDER_GROUP_HDR',
    'LOC_PAL',    
    'PCN_HDR',    
    'PCN_DTL',    
    'PALLET_HOLD_DTL',
    'SKU_GROUP_INV',    
    'PO_HEADER', 
    'BATCH_PICKING_LOG',
    'ORDER_DETAIL',
    'SKU_GROUPS',
    'RCV_HDR',
    'RCV_DTL'
]

table_details = json.loads(open('/dbfs/mnt/premium_storage/sc360/primary/sasc360/metadata/dlt/softeon_sftapac2/dlt_control_sftapac2_v4.json', 'r').read())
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
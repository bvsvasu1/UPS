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

softeon_apac2_interface_data_path = spark.conf.get("mypipeline.softeon_apac2_interface_data_path")
softeon_apac2_dlt_errorFiles_incremental = spark.conf.get("mypipeline.softeon_apac2_dlt_errorFiles_incremental")
softeon_apac2_target_bronze_tables = spark.conf.get("mypipeline.softeon_apac2_target_bronze_tables")
softeon_apac2_dlt_metadata = spark.conf.get("mypipeline.softeon_apac2_dlt_metadata")
softeon_apac2_interface_landing_historical = spark.conf.get("mypipeline.softeon_apac2_interface_landing_historical")
softeon_apac2_dlt_errorFiles_initial = spark.conf.get("mypipeline.softeon_apac2_dlt_errorFiles_initial")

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

    #datapath = f"/mnt/sail/interface/inbound/softeon-swaroski-ods/{tblName}"
    
    datapath = f"{softeon_apac2_interface_data_path}/{striim_folder_name}"
    
    @dlt.view(name=f"landing_{tblName}")
    def incremental_bronze():
        df = (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format","parquet")
        #.option("badRecordsPath", "/mnt/sail/bronze/sc360/softeon_swaroski/badRecords")
        .option("badRecordsPath", f"{softeon_apac2_dlt_errorFiles_incremental}/badRecords")
        .schema(striim_schema)
        .option("ignoreDeletes", "true")
        .load(datapath)
        .selectExpr(striim_cast_list)
         )
#         hwm=spark.sql(f'select max(dml_date) from {source}_{tblName}')
        return df

    @dlt.table(
                comment = "Creates a table to append on from source as a merge"
                , name= f"{source}_{tblName}"
                , table_properties={"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
                                "pipelines.autoOptimize.managed":'true','pipelines.autoOptimize.zOrderCols': ','.join(zOrderKeys),
                                "pipelines.reset.allowed":"true"
                                ,"pipelines.delta.enableChangeDataFeed":"true"
                               }
            #    , path=f"/mnt/sail/bronze/sc360/softeon_swaroski/{source}_{tblName}"
                  , path=f"{softeon_apac2_target_bronze_tables}/{source}_{tblName}"
                , schema= target_schema
              )
    def append_data():
        return dlt.read_stream(f"landing_{tblName}")
#        .selectExpr(prod_cast_list)



# COMMAND ----------

table_list = [
    'PALLET_XFER_LOG'
]

table_details = json.loads(open(f'{softeon_apac2_dlt_metadata}', 'r').read())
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
# Databricks notebook source
# MAGIC
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0 Offboarding sofdeletion

# COMMAND ----------

# DBTITLE 1,import
import logging
import json
from pytz import timezone
import pytz
from datetime import datetime,timedelta
from pyspark.sql.functions import *
time_zone = 'UTC'

# COMMAND ----------

def _get_logger(Timezone,level=logging.INFO):
    logging.Formatter.converter = lambda *args: datetime.now(tz=timezone(Timezone)).timetuple()
    logging.basicConfig(format='%(asctime)s -%(funcName)s() - %(levelname)s:  %(message)s', level=level)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger('azure.core.pipeline.policies.http_logging_policy').setLevel(logging.WARNING)
    return logging

# COMMAND ----------

dbutils.widgets.text("log_debug_mode", "","")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
  logger = _get_logger(time_zone,logging.DEBUG)
else:
  logger = _get_logger(time_zone,logging.INFO)

# COMMAND ----------

# DBTITLE 1,parameters
"""
Global Parameters
"""
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("table_name", "","")
dbutils.widgets.get("table_name")
table_name = getArgument("table_name").strip()
logger.debug("table_name: " + table_name)

dbutils.widgets.text("gold_schema", "","")
dbutils.widgets.get("gold_schema")
gold_schema = getArgument("gold_schema").strip()
logger.debug("gold_schema: " + gold_schema)

dbutils.widgets.text("silver_schema", "","")
dbutils.widgets.get("silver_schema")
silver_schema = getArgument("silver_schema").strip()
logger.debug("silver_schema: " + silver_schema)

dbutils.widgets.text("schema_name", "","")
dbutils.widgets.get("schema_name")
schema_name = getArgument("schema_name").strip()
logger.debug("schema_name: " + schema_name)

dbutils.widgets.text("purge_interval", "","")
dbutils.widgets.get("purge_interval")
purge_interval = getArgument("purge_interval").strip()
logger.debug("purge_interval: " + purge_interval)

dbutils.widgets.text("v_job_id", "","")
dbutils.widgets.get("v_job_id")
v_job_id = getArgument("v_job_id").strip()
logger.debug("v_job_id: " + v_job_id)

dbutils.widgets.text("v_run_id", "","")
dbutils.widgets.get("v_run_id")
v_run_id = getArgument("v_run_id").strip()
logger.debug("v_run_id: " + v_run_id)

dbutils.widgets.text("offboarded_csv_volume_path", "","")
dbutils.widgets.get("offboarded_csv_volume_path")
offboarded_csv_volume_path = getArgument("offboarded_csv_volume_path").strip()
logger.debug("offboarded_csv_volume_path: " + offboarded_csv_volume_path)

dbutils.widgets.text("offboarding_query_json_volume_path", "","")
dbutils.widgets.get("offboarding_query_json_volume_path")
offboarding_query_json_volume_path = getArgument("offboarding_query_json_volume_path").strip()
logger.debug("offboarding_query_json_volume_path: " + offboarding_query_json_volume_path)


# COMMAND ----------

def purge(target_table,ACCOUNTID,purge_interval):
    purge_query='''delete from {target_table} where 
    is_deleted=1 and {ACCOUNTID} is null and DP_SERVICELINE_KEY is null and SourceSystemKey in {source_system_key} and
    dl_update_timestamp  <  (current_timestamp() - interval {purge_interval} days)'''.format(ACCOUNTID=ACCOUNTID,target_table=target_table,source_system_key=source_system_key,purge_interval=purge_interval)
    spark.sql(purge_query)

# COMMAND ----------

# DBTITLE 1,main function
def offboarding():
    logger.info('Main function is running')

    ############################ notebook Variable #################################################
    schema = schema_name
    table = table_name
    target_table = f'{gold_schema}.{table}'
    pid=f'{v_job_id}|{v_run_id}'

    ############################ column parameters #################################################
    if table.upper() == 'DIGITAL_SUMMARY_ORDERS':
        CLIENTSDUK = 'ACCOUNT_NUMBER'
        ACCOUNTID = 'ACCOUNTID'
    elif table.upper() == 'DIGITAL_SUMMARY_TRANSPORT_DETAILS':
        CLIENTSDUK = 'CLIENT_SDUK'
        ACCOUNTID = 'ACCOUNT_ID'
    else:
        CLIENTSDUK = 'CLIENT_SDUK'
        ACCOUNTID = 'ACCOUNTID'   

    ############################ Offboarding query #################################################
    fact_df=spark.read.csv(offboarded_csv_volume_path,header=True)
    fact_df.createOrReplaceTempView("fact_order_view")
    fact_order_cte="fact_order_view"  

    data=open(offboarding_query_json_volume_path)
    json_query=json.load(data)
    data.close()
    offboarding_query=json_query["offboarding_query"].format(schema=schema,gold_schema=gold_schema,silver_schema=silver_schema,source_system_key=source_system_key,table_name=table,ACCOUNTID=ACCOUNTID,CLIENTSDUK=CLIENTSDUK,fact_order_cte=fact_order_cte)
    logger.info('Offboarding Query is {offboarding_query}'.format(offboarding_query=offboarding_query))

    Cust_offboarding_df=spark.sql(offboarding_query)
    Cust_offboarding_df.createOrReplaceTempView("Cust_offboarding")

    logger.info('Counting records... ')
    cnt=Cust_offboarding_df.count()
    logger.info('Count is {cnt}'.format(cnt=cnt))

    logger.info('Offboarded Accounts info')
    Cust_offboarding_df.drop("ID").distinct().display()
    
    ############################ Merge statement #################################################
    check=Cust_offboarding_df.first()
    if(check is not None):
        merge_query=json_query["merge_query"].format(schema=schema,gold_schema=gold_schema,silver_schema=silver_schema,source_system_key=source_system_key,table_name=table,CLIENTSDUK=CLIENTSDUK,ACCOUNTID=ACCOUNTID,pid=pid)
        logger.info('soft-deleting the offboarded accounts...')
        logger.info('Merge Query is {merge_query}'.format(merge_query=merge_query))
        spark.sql(merge_query) 
        logger.info(f'Merging to delta table finished: {target_table}')
    purge(target_table,ACCOUNTID,purge_interval) 


# COMMAND ----------

offboarding()
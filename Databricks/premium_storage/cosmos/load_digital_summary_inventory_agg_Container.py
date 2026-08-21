# Databricks notebook source
"""
Author           : Prashant Gupta
Description      : this notebook is to load digital_summary_inventory_aggregated cosmos container.
Healthcare Migration Team : c1.1 - Parameterized the query using source system key
c2.0 : offboarding softdeletion
"""

# COMMAND ----------

# DBTITLE 1,Importing python libraries
import datetime
from pyspark.sql.types import StringType, ArrayType, StructType, StructField, DecimalType
from pyspark.sql.functions import col, from_json

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common udfs
# MAGIC %run "../includes/common_udfs"

# COMMAND ----------

# DBTITLE 1,Cosmos connection
cosmosContainerName = "digital_summary_inventory_aggregated"

cfg = {
  "spark.cosmos.accountEndpoint" : cosmosEndpoint,
  "spark.cosmos.accountKey" : cosmosMasterKey,
  "spark.cosmos.database" : cosmosDatabaseName,
  "spark.cosmos.container" : cosmosContainerName,
}


# COMMAND ----------

st_dt =datetime.now(tz=timezone(time_zone))
start_time = st_dt.strftime("%Y-%m-%d %H:%M:%S")

# COMMAND ----------

# DBTITLE 1,Setting debug mode
dbutils.widgets.text("log_debug_mode", "","")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
  logger = _get_logger(time_zone,logging.DEBUG)  
else:
  logger = _get_logger(time_zone,logging.INFO)
  

# COMMAND ----------

# DBTITLE 1,HWM PARAMETERS
"""
Global Parameters
"""

dbutils.widgets.text("cosmos_summary_inventory_agg_override_hwm", "","")
dbutils.widgets.get("cosmos_summary_inventory_agg_override_hwm")
override_hwm = getArgument("cosmos_summary_inventory_agg_override_hwm").strip()
logger.debug("cosmos_summary_inventory_agg_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

#c1.1
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

# COMMAND ----------

def get_delta_query(hwm):
  logger.debug("hwm: " + str(hwm))
  query ="""
        create or replace temp view delta_fetch_tv 
        as
          select distinct AccountId from {digital_summary_inventory} where dl_update_timestamp>='{hwm}'
        """.format(**source_tables,hwm=hwm)
  logger.debug("query : " + query)
  return(query)

# COMMAND ----------

def get_pre_cosmos_query(hwm,source_system_key):
  logger.debug("hwm: " + str(hwm))
  query ="""

with cte as (
SELECT 
md5(concat(nvl(i.AccountId,''),nvl(i.DP_SERVICELINE_KEY,''),nvl(i.FacilityId,''),'inventory')) as id
,'inventory' type
,i.AccountId
,i.DP_SERVICELINE_KEY
,i.FacilityId warehouseId
,CASE
      WHEN i.SourceSystemName LIKE '%SOFTEON%' THEN wse.BUILDING_CODE
      ELSE wse.WAREHOUSE_CODE
    END wse_warehouseCode
,wse.WAREHOUSE_TIME_ZONE warehouseTimeZone
,wse.ADDRESS_LINE_1 addressLine1
,wse.ADDRESS_LINE_2 addressLine2
,wse.city city
,wse.PROVINCE stateProvince
,wse.POSTAL_CODE postalCode
,wse.country country
,count(case when i.is_deleted = 0 then i.LPNNumber end) lpnOnHandCount   --c2.0
,min(i.is_deleted) as is_deleted  -- c2.0
from {digital_summary_inventory} i
join delta_fetch_tv d
on i.AccountId = d.AccountId
 left join {dim_warehouse} wse
    on i.FacilityId =wse.GLD_WAREHOUSE_MAPPED_KEY and i.SourceSystemKey = wse.SOURCE_SYSTEM_KEY
    where i.SourceSystemKey in {source_system_key} 
and i.FacilityId is not null
group by
'inventory'
,i.AccountId
,i.DP_SERVICELINE_KEY
,i.FacilityId
,CASE
      WHEN i.SourceSystemName LIKE '%SOFTEON%' THEN wse.BUILDING_CODE
      ELSE wse.WAREHOUSE_CODE
    END 
,wse.WAREHOUSE_TIME_ZONE
,wse.ADDRESS_LINE_1
,wse.ADDRESS_LINE_2
,wse.city
,wse.PROVINCE
,wse.POSTAL_CODE
,wse.country
)

SELECT id
,type
,AccountId
,DP_SERVICELINE_KEY
,warehouseId
,wse_warehouseCode
,warehouseTimeZone
,addressLine1
,addressLine2
,city
,stateProvince
,postalCode
,country
,lpnOnHandCount
,is_deleted
,case when is_deleted = 1 then 60 else -1 END AS ttl   -- c2.0
FROM CTE
qualify row_number() over(partition by id order by is_deleted asc) = 1  -- c2.0

        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key=source_system_key)
  logger.debug("query : " + query)
  return(query)

# COMMAND ----------

# DBTITLE 1,MAIN
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema='sc360_cosmos_ps'
    table_name = 'cosmos_digital_summary_inventory_agg'
    target_table = f'{schema}.{table_name}'
    source=cosmos_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'cosmos_summary_inventory_agg' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################

                
    try:
                
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        if override_hwm == '' and overall_override_hwm == '':
            logger.info('getting hwm from sql server')
            hwm = get_hwm(source,table_name)
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################
        

        logger.info('Getting source query')
        spark.sql(get_delta_query(hwm))
        logger.info("get_delta_query finished")
        
        logger.info('Reading source data...')
        
        src_query =get_pre_cosmos_query(hwm,source_system_key)
        logger.debug('cosmos_query : ' + src_query)
    
        src_df = spark.sql(src_query)
        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
        
        logger.info("Counting delta records...")
        cnt=src_df.count()
        logger.info('count is {cnt}'.format(cnt=cnt))
                

        ############################ Cosmos Write #####################################################
        logger.info('Writing to Cosmos: {container_name}'.format(container_name=cosmosContainerName))
        src_df.write.format("cosmos.oltp").options(**cfg).mode("APPEND").save()
        audit_result['numTargetRowsInserted'] = cnt
        logger.info(f'Write Finished')
        ##################################################################################################
                

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)

        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')

    except Exception as e:
        ## Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)

# COMMAND ----------

main()
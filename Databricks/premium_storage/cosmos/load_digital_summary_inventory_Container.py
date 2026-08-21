# Databricks notebook source
"""
Author           : Prashant Gupta
Description      : this notebook is to load digital_summary_inventory cosmos container.

Vinoth : version 1.1 -- Cosmos RU restriction logic
Mahipal : version 1.2 -- Splus Change log sprint 54 to sprint 57
Nilesh  : c1.0 --Sprint-73 itemDescription in Uppercase
Kandregula Sagar : c1.1 --Sprint-82 CL-38306 Added new column QC_HOLD_QTY
Healthcare Migration Team : c1.2 - Parameterized the query using source system key
Kiran : T0.1 - Timezone Changes
Shweta Suman : PS1.2 --Adding ttl logic - Shweta Suman - CW000005747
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

# DBTITLE 1,Setting debug mode
dbutils.widgets.text("log_debug_mode", "","")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
  logger = _get_logger(time_zone,logging.DEBUG)  
else:
  logger = _get_logger(time_zone,logging.INFO)
  

# COMMAND ----------

# DBTITLE 1,Cosmos connection
cosmosContainerName = "digital_summary_inventory"

controlCosmosDatabaseName = "SAIL"
controlCosmosContainerName = "throughput_control_container" 

cfg = {
  "spark.cosmos.accountEndpoint" : cosmosEndpoint,
  "spark.cosmos.accountKey" : cosmosMasterKey,
  "spark.cosmos.database" : cosmosDatabaseName,
  "spark.cosmos.container" : cosmosContainerName,
  "spark.cosmos.write.strategy": "ItemOverwrite",
  "spark.cosmos.write.bulk.enabled": "true",
#   "spark.cosmos.throughputControl.enabled": "true",
#   "spark.cosmos.throughputControl.name": "inventory_throughput_control",
#   "spark.cosmos.throughputControl.targetThroughputThreshold": "0.9",
#   "spark.cosmos.throughputControl.globalControl.database": controlCosmosDatabaseName,
#   "spark.cosmos.throughputControl.globalControl.container": controlCosmosContainerName
}


# COMMAND ----------

st_dt =datetime.now(tz=timezone(time_zone))
start_time = st_dt.strftime("%Y-%m-%d %H:%M:%S")

# COMMAND ----------

# DBTITLE 1,HWM
"""
Global Parameters
"""

dbutils.widgets.text("cosmos_summary_inventory_override_hwm", "","")
dbutils.widgets.get("cosmos_summary_inventory_override_hwm")
override_hwm = getArgument("cosmos_summary_inventory_override_hwm").strip()
logger.debug("cosmos_summary_inventory_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

#c1.2
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

# COMMAND ----------

def get_pre_cosmos_query(hwm,source_system_key):
  logger.debug("hwm: " + str(hwm))
  query ="""
select i.hash_key id
,i.SourceSystemKey                                
,i.SourceSystemName                               
,i.AccountId                                      
,i.FacilityId                                     
,i.itemNumber                                     
,UPPER(i.itemDescription) itemDescription --c1.0                              
,i.hazardClass                                    
,i.itemDimensions_length                          
,i.itemDimensions_width                           
,i.itemDimensions_height                          
,i.itemDimensions_unitOfMeasurement_code          
,i.itemWeight_weight                              
,i.itemWeight_unitOfMeasurement_Code              
,i.warehouseCode                                  
,i.availableQuantity                              
,i.nonAvailableQuantity                           
,i.DP_SERVICELINE_KEY                             
,i.DP_ORGENTITY_KEY                               
,i.InvRef1                                        
,i.InvRef2                                        
,i.InvRef3                                        
,i.InvRef4                                        
,i.InvRef5                                        
,i.LPNNumber                                      
,i.HazmatClass                                    
,i.StrategicGoodsFlag                             
,i.UNNumber                                       
,i.Designator                                     
,i.VendorSerialNumber                             
,i.VendorLotNumber                                
,i.BatchStatus                                    
,date_format(i.ExpirationDate, 'yyyy-MM-dd HH:mm:ss.SSS') as ExpirationDate                                 
,i.Account_number                                 
,i.BatchHoldReason                                
,i.HoldDescription                                
,i.is_deleted
,case when i.is_deleted = 1 then 86400 else -1 end as ttl
,i.CLIENT_SDUK as Business_Unit --change log 58 : version 1.2
,i.Intransit_Quantity -- version 1.2
,i.Category -- version 1.2
,i.QC_HOLD_QTY --c1.1
,CASE
      WHEN i.SourceSystemName LIKE '%SOFTEON%' THEN wse.BUILDING_CODE
      ELSE wse.WAREHOUSE_CODE
    END wse_warehouseCode
,wse.WAREHOUSE_TIME_ZONE wse_warehouseTimeZone
,wse.ADDRESS_LINE_1 wse_addressLine1
,wse.ADDRESS_LINE_2 wse_addressLine2
,wse.CITY wse_city
,wse.PROVINCE wse_stateProvince
,wse.POSTAL_CODE wse_postalCode
,wse.COUNTRY wse_country
,date_format(i.UTC_ExpirationDate, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ExpirationDate -- T0.1
,i.TZ_OFFSET_ExpirationDate -- T0.1
from {digital_summary_inventory} i
 left join {dim_warehouse} wse
    on i.FacilityId =wse.GLD_WAREHOUSE_MAPPED_KEY and i.SourceSystemKey = wse.SOURCE_SYSTEM_KEY
WHERE i.dl_update_timestamp >= '{hwm}'  and i.SourceSystemKey in {source_system_key}  -- c1.2
        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key=source_system_key)
  logger.debug("query : " + query)
  return(query)

# COMMAND ----------

# DBTITLE 1,MAIN
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema = cosmos_source
    table_name = 'cosmos_digital_summary_inventory'
    target_table = f'{schema}.{table_name}'
    source=schema
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'cosmos_summary_inventory' ####Notebook name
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
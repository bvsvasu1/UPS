# Databricks notebook source
# MAGIC %md
# MAGIC """
# MAGIC Author           : Aswajith
# MAGIC Description      : this notebook is to load fact_shipment_document_details cosmos container.
# MAGIC """
# MAGIC </br>T0.1 Parameterizing source system key - Ruby
# MAGIC </br>T0.2 Timezone Changes - Kiran

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common funtions 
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
#Cosmos connection
cosmosContainerName = "fact_shipment_document_details"
cfg = {
  "spark.cosmos.accountEndpoint" : cosmosEndpoint,
  "spark.cosmos.accountKey" : cosmosMasterKey,
  "spark.cosmos.database" : cosmosDatabaseName,
  "spark.cosmos.container" : cosmosContainerName
}

# COMMAND ----------

# DBTITLE 1,Parameters
"""
Global Parameters
"""
dbutils.widgets.text("cosmos_summary_shipment_document_override_hwm", "","")
dbutils.widgets.get("cosmos_summary_shipment_document_override_hwm")
override_hwm = getArgument("cosmos_summary_shipment_document_override_hwm").strip()
logger.debug("cosmos_summary_shipment_document_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

#T0.1 start 
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("hwm_reference_cosmos", "","")
dbutils.widgets.get("hwm_reference_cosmos")
hwm_reference_cosmos = getArgument("hwm_reference_cosmos").strip()
logger.debug("hwm_reference_cosmos: " + hwm_reference_cosmos)
#T0.1 end


# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,source_system_key,part_key=None):
    logger.debug("hwm: " + str(hwm))
    query =("""
    SELECT 
               md5(concat(nvl(O.SOURCE_SYSTEM_KEY,''),nvl(O.DOCUMENT_DETAILS_SDUK,''))) as id,
               O.DOCUMENT_NAME AS FileName,
               O.DISPLAY_TYPE AS DisplayType,
               date_format(O.CREATION_DATE , 'yyyy-MM-dd HH:mm:ss.SSS') as CreationDate,
               O.LOAD_ID AS LoadID,
               O.DOCUMENT_TYPE AS DocType,
               O.DOCUMENT_COMMENTS AS Comments,
               O.UPS_ORDER_NUMBER AS ShipmentID,
               O.DOCUMENT_ID AS DocID,
               O.DOCUMENT_UNIQUE_NAME AS UniqueFileName,
               O.SOURCE_SYSTEM_KEY AS SourceSystem,
               date_format(O.UTC_CREATION_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_CreationDate, --T0.2
               O.TZ_OFFSET_CREATION_DATE AS TZ_OFFSET_CreationDate --T0.2
               FROM {fact_shipment_document_details} O
               where (O.DISPLAY_TYPE = 'BOL' OR O.DISPLAY_TYPE = 'Bill of Lading / Packing Slip' OR O.DISPLAY_TYPE = 'POD' OR O.DISPLAY_TYPE = 'Packing Slip' OR O.DISPLAY_TYPE = 'Delivery Receipt') 
               and O.dl_update_timestamp >= '{hwm}' and O.SOURCE_SYSTEM_KEY in {source_system_key} """
   .format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key,part_key=part_key))
    logger.info("query : " + query)
    return (query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=f'{hwm_reference_cosmos}'
    table_name = 'load_fact_shipment_document_details'
    target_table = f'{schema}.{table_name}'
    source=schema
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_shipment_document_details' ####Notebook name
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
        source_query = get_query(hwm,days_back,source_system_key)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        
        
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
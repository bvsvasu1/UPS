# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1 Sanjiv Pardeshi CW000003530
# MAGIC <br>

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

# DBTITLE 1,Importing softeon common variables
# %run "../../includes/common_variables"

# COMMAND ----------

#%run "../../includes/common_variables_dom"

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

# DBTITLE 1,Parameters
"""
Global Parameters
"""

# dbutils.widgets.text("silver_fact_shipment_reporting_override_hwm", "","")
# dbutils.widgets.get("silver_fact_shipment_reporting_override_hwm")
# override_hwm = getArgument("silver_fact_shipment_reporting_override_hwm").strip()
# logger.debug("silver_fact_shipment_reporting_override_hwm: " + override_hwm)

dbutils.widgets.text("hwm_reference", "","")
dbutils.widgets.get("hwm_reference")
hwm_reference = getArgument("hwm_reference").strip()
logger.debug("hwm_reference: " + hwm_reference)

dbutils.widgets.text("target_folder", "","")
dbutils.widgets.get("target_folder")
target_folder = getArgument("target_folder").strip()
logger.debug("target_folder: " + target_folder)

dbutils.widgets.text("overall_override_hwm", "1900-01-01 00:00:00")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

# dbutils.widgets.text("overall_override_hwm", "","")
# dbutils.widgets.get("overall_override_hwm")
# overall_override_hwm = getArgument("overall_override_hwm").strip()
# logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("source_system_key_list", "","")
dbutils.widgets.get("source_system_key_list")
source_system_key_list = getArgument("source_system_key_list").strip()
logger.debug("source_system_key_list: " + source_system_key_list)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key_list):
    logger.debug("hwm: " + str(hwm))
    query =("""
         select
  SOURCE_SYSTEM_KEY,
  SHIPMENT_NUMBER,
  UPS_ORDER_NUMBER,
  SHIPMENT_SEQUENCE_NUMBER,
  TRACKING_NUMBER,
  CARRIER_CODE,
  LEVEL_OF_SERVICE_CODE,
  SHIPMENT_CREATION_DATE,
  UTC_SHIPMENT_CREATION_DATE,
  LOFST_SHIPMENT_CREATION_DATE,
  SHIPMENT_CREATION_DATE_KEY,
  SHIPMENT_CREATION_TIME_KEY,
  SHIPMENT_LENGTH,
  SHIPMENT_WIDTH,
  SHIPMENT_HEIGHT,
  SHIPMENT_WEIGHT,
  SHIPMENT_QUANTITY,
  SHIPMENT_SDUK,
  NVL(ORDER_SDUK, '') as ORDER_SDUK,
  dl_insert_timestamp as ETL_INSERT_DATE,
  dl_update_timestamp as ETL_UPDATE_DATE,
  cast(0 as decimal(18, 0)) as ETL_BATCH_NUMBER,
  LOAD_ID,
  CARRIER_TYPE,
  cast(NULL as timestamp) as DML_DATE,
  cast(NULL as int) as DML_DATE_KEY,
  cast(NULL as decimal(22, 4)) as CUBAGE,
  TemperatureRange_Min,
  TemperatureRange_Max,
  TemperatureRange_UOM,
  TemperatureRange_Code,
  Actual_Weight_UOM,
  Dimension_UOM,
  SHIPMENT_DESCRIPTION,
  LOAD_AREA,
  UOM,
  cast(NULL as string) as INSTRUCTION_CODE1,
  cast(NULL as string) as INSTRUCTION_CODE2,
  cast(NULL as string) as INSTRUCTION_CODE3,
  cast(NULL as string) as INSTRUCTION_CODE4,
  cast(NULL as string) as INSTRUCTION_CODE5,
  cast(NULL as string) as INSTRUCTION_CODE6,
  cast(NULL as string) as INSTRUCTION_CODE7,
  cast(NULL as string) as INSTRUCTION_CODE8,
  ITEM_SCAN_CODE,
  CLIENT_SDUK,
  UTC_SHIPMENT_CREATION_MONTH_PART_KEY,
  is_deleted
FROM
  sc360_uat.sc360_silver_ps.FACT_SHIPMENT
          WHERE SOURCE_SYSTEM_KEY in {source_system_key_list}  and dl_update_timestamp > '{hwm}' 
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key_list=source_system_key_list))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_shipment'
    target_table = f'{schema}.{table_name}'
    source=f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_shipment_reporting' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        # ############################ GET HWM #########################################################
        # logger.info('getting hwm')
        # if override_hwm == '' and overall_override_hwm == '':
        #     logger.info('getting hwm from sql server')
        #     hwm = get_hwm(source,table_name)
        # else:
        #     logger.info('getting override hwm')
        #     if override_hwm == '':
        #         hwm = overall_override_hwm
        #     else:
        #         hwm = override_hwm
        # logger.info('hwm: {hwm}'.format(hwm=hwm))
        # ##################################################################################################
        hwm = overall_override_hwm
        
        
        ############################ GET source partitions ###############################################
        part_key = ''
        ##################################################################################################
        

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key_list)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)

        
        # logger.debug("Adding audit columns")
        # src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Generating paruet extract : {table_name}')
        src_df.write.mode("overwrite").parquet(f'abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver/{target_folder}/{table_name}')

        logger.info(f'Generating paruet extract finished: {table_name}')
        ##################################################################################################
                

        # ## Setting HWM
        # logger.info('setting hwm')
        # res=set_hwm(source,table_name,start_time,pid)
        # logger.info(res)
       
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
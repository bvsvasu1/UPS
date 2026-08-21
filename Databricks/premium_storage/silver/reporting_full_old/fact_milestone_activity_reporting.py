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

# dbutils.widgets.text("silver_fact_milestone_activity_reporting_override_hwm", "","")
# dbutils.widgets.get("silver_fact_milestone_activity_reporting_override_hwm")
# override_hwm = getArgument("silver_fact_milestone_activity_reporting_override_hwm").strip()
# logger.debug("silver_fact_milestone_activity_reporting_override_hwm: " + override_hwm)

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

df=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_CUSTOMER")
df.createOrReplaceTempView("dim_customer_vw")

# COMMAND ----------

df1=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_WAREHOUSE")
df1.createOrReplaceTempView("dim_warehouse_vw")

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key_list):
    logger.debug("hwm: " + str(hwm))
    query =("""
             select
  MA.SOURCE_SYSTEM_KEY as SOURCE_SYSTEM_KEY,
  --cast(-1 as decimal(18, 0)) as CLIENT_KEY,
  cast(nvl(dc.customerkey,-1)as decimal(18, 0)) as CLIENT_KEY,
  --cast(-1 as decimal(18, 0)) as WAREHOUSE_KEY,
  cast(nvl(dw.WAREHOUSE_KEY,-1)as decimal(18, 0)) as WAREHOUSE_KEY,
  UPS_ORDER_NUMBER,
  LOAD_ID,
  TRACKING_NUMBER,
  ACTIVITY_CODE,
  ACTIVITY_DESCRIPTION,
  ACTIVITY_DATE,
  cast(NULL as timestamp) as UTC_ACTIVITY_DATE,
  cast(NULL as timestamp) as LOFST_ACTIVITY_DATE,
  cast(NULL as int) as ACTIVITY_DATE_KEY,
  cast(NULL as int) as ACTIVITY_TIME_KEY,
  ACTIVITY_COMPLETION_FLAG,
  PLANNED_MILESTONE_DATE,
  UTC_PLANNED_MILESTONE_DATE,
  PLANNED_MILESTONE_DATE_KEY,
  PLANNED_MILESTONE_TIME_KEY,
  cast(NULL as timestamp) as MILESTONE_DATE,
  cast(NULL as timestamp) as UTC_MILESTONE_DATE,
  cast(NULL as timestamp) as LOFST_MILESTONE_DATE,
  cast(NULL as int) as MILESTONE_DATE_KEY,
  cast(NULL as int) as MILESTONE_TIME_KEY,
  MILESTONE_COMPLETION_FLAG,
  CLIENT_SDUK,
  SHIPMENT_SDUK,
  LOAD_TRACK_SDUK,
  dw.WAREHOUSE_SDUK as WAREHOUSE_SDUK,
  dl_insert_timestamp as ETL_INSERT_DATE,
  dl_update_timestamp as ETL_UPDATE_DATE,
  cast(0 as decimal(18, 0)) as ETL_BATCH_NUMBER,
  UPS_WMS_ORDER_NUMBER,
  cast(NULL as string) as CLIENT_ASN,
  SEGMENT_ID,
  ACTIVITY_NOTES,
  VENDOR_NAME,
  PROOF_OF_DELIVERY_NAME,
  cast(NULL as timestamp) as DML_DATE,
  cast(NULL as int) as DML_DATE_KEY,
  CARRIER_TYPE,
  FTZ_STATUS,
  TIME_ZONE,
  ACTIVITY_STATUS,
  LOGI_NEXT_FLAG,
  cast(NULL as int) as UPS_WMS_SOURCE_SYSTEM_KEY,
  PROOF_OF_DELIVERY_LOCATION,
  PROOF_OF_DELIVERY_DATE_TIME,
  cast(NULL as string) as LATITUDE,
  cast(NULL as string) as LONGITUDE,
  cast(NULL as string) as ITEM_SCAN_CODE,
  GLD_ACTIVITY_ID,
  ACTIVITYSCANLATITUDE,
  dc.CUSTOMER_ACCOUNT_SDUK as CUSTOMER_ACCOUNT_SDUK,
  ACTIVITYSCANLONGITUDE,
  DESTINATION_LOCATION_SDUK,
  ITEM_SDUK,
  SCH_PICKUP_DTM,
  ACT_PICKUP_DTM,
  ORIGIN_LOCATION_SDUK,
  DEPARTURE_STATUS,
  SCH_DROPOFF_DTM,
  ACT_DROPOFF_DTM,
  RANK,
  ARRIVAL_STATUS,
  VENDOR_SERVICE_NM,
  SERVICE_SDUK,
  PICKUP_TIMEZONE_NM,
  DROPOFF_TIMEZONE_NM,
  PICKUP_LOCATION_ID,
  DROPOFF_LOCATION_ID,
  PICKUP_LOCATION_NM,
  DROPOFF_LOCATION_NM,
  VENDOR_TYPE_CD,
  PICKUP_STREET,
  PICKUP_SUITE,
  is_deleted,
  PICKUP_CITY,
  DOM_ORDER_NUMBER,
  PICKUP_PROVINCE,
  PICKUP_POSTAL,
  PICKUP_COUNTRY,
  DROPOFF_STREET,
  DROPOFF_SUITE,
  DROPOFF_CITY,
  DROPOFF_PROVINCE,
  DROPOFF_POSTAL,
  DROPOFF_COUNTRY,
  VENDOR_CD,
  VENDOR_REFERENCE,
  GLD_MILESTONE_ID
FROM
  sc360_uat.sc360_silver_ps.FACT_MILESTONE_ACTIVITY MA
  left join dim_customer_vw dc ON MA.CLIENT_SDUK = dc.CUSTOMER_ACCOUNT_SDUK AND MA.SOURCE_SYSTEM_KEY = dc.SOURCE_SYSTEM_KEY
  left join dim_warehouse_vw dw ON MA.WAREHOUSE_SDUK = dw.WAREHOUSE_SDUK	AND MA.source_system_key = dw.SOURCE_SYSTEM_KEY
   WHERE MA.SOURCE_SYSTEM_KEY in {source_system_key_list} and MA.dl_update_timestamp > '{hwm}'
          qualify row_number() over (partition by LOAD_TRACK_SDUK order by UPS_ORDER_NUMBER) = 1

   
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key_list=source_system_key_list))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_milestone_activity'
    target_table = f'{schema}.{table_name}'
    source=f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_milestone_activity_reporting' ####Notebook name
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
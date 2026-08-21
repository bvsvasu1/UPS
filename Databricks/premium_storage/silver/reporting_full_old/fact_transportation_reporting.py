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

# dbutils.widgets.text("silver_fact_transportation_reporting_override_hwm", "","")
# dbutils.widgets.get("silver_fact_transportation_reporting_override_hwm")
# override_hwm = getArgument("silver_fact_transportation_reporting_override_hwm").strip()
# logger.debug("silver_fact_transportation_reporting_override_hwm: " + override_hwm)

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

# %python
# df2=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/gld_to_adls_parquet/dim_service")
# df2.createOrReplaceTempView("dim_service_vw")

# COMMAND ----------

# %python
# df3=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_GEO_LOCATION")
# df3.createOrReplaceTempView("dim_geo_location_vw")

# COMMAND ----------

df4=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_CARRIER_LOS")
df4.createOrReplaceTempView("dim_carrier_los_vw")

# COMMAND ----------

# %python
# df5=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/gld_to_adls_parquet/dim_carrier_los")
# df5.createOrReplaceTempView("dim_carrier_los_vw")

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key_list):
    logger.debug("hwm: " + str(hwm))
    query =("""
         select
  FT.SOURCE_SYSTEM_KEY SOURCE_SYSTEM_KEY,
  --cast(-1 as decimal(18, 0)) as CLIENT_KEY,
  cast(nvl(dc.customerkey,-1)as decimal(18, 0)) as CLIENT_KEY,
  --cast(-1 as decimal(18, 0)) as WAREHOUSE_KEY,
  cast(nvl(dw.WAREHOUSE_KEY,-1)as decimal(18, 0)) as WAREHOUSE_KEY,
  cast(-1 as decimal(18, 0)) as SERVICE_KEY,
  -- cast(nvl(i.SERVICE_KEY,-1)as decimal(18, 0)) as SERVICE_KEY,
  cast(-1 as decimal(18, 0)) as ORIGIN_LOCATION_KEY,
  -- cast(nvl(GEO_LOCATION_KEY,-1)as decimal(18, 0)) as ORIGIN_LOCATION_KEY,
  cast(-1 as decimal(18, 0)) as DESTINATION_LOCATION_KEY,
  -- cast(nvl(GEO_LOCATION_KEY,-1)as decimal(18, 0)) as DESTINATION_LOCATION_KEY,
  --cast(-1 as decimal(18, 0)) as PICKUP_CARRIER_LOS_KEY,
  cast(nvl(dclp.CARRIER_LOS_KEY,-1)as decimal(18, 0)) as PICKUP_CARRIER_LOS_KEY,
  --cast(-1 as decimal(18, 0)) as DROPOFF_CARRIER_LOS_KEY,
  cast(nvl(dcld.CARRIER_LOS_KEY,-1)as decimal(18, 0)) as DROPOFF_CARRIER_LOS_KEY,
  UPS_ORDER_NUMBER,
  SOURCE_ORDER_TYPE,
  SOURCE_ORDER_SUB_TYPE,
  ORIGIN_COMPANY,
  DESTINATION_COMPANY,
  ORIGIN_TIME_ZONE,
  DESTINATION_TIME_ZONE,
  SOURCE_ORDER_STATE,
  SOURCE_ORDER_STATUS,
  ORDER_CANCELLED_FLAG,
  ORDER_REC_CREATED_DATE,
  UTC_ORDER_REC_CREATED_DATE,
  LOFST_REC_CREATED_DATE,
  ORDER_PLACED_DATE,
  UTC_ORDER_PLACED_DATE,
  LOFST_ORDER_PLACED_DATE,
  ORDER_CANCELLED_DATE,
  UTC_ORDER_CANCELLED_DATE,
  LOFST_ORDER_CANCELLED_DATE,
  ORDER_SHIPPED_DATE,
  UTC_ORDER_SHIPPED_DATE,
  LOFST_ORDER_SHIPPED_DATE,
  SCHEDULED_SHIPMENT_DATE,
  UTC_SCHEDULED_SHIPMENT_DATE,
  LOFST_SCHEDULED_SHIPMENT_DATE,
  ACTUAL_SHIPMENT_DATE,
  UTC_ACTUAL_SHIPMENT_DATE,
  LOFST_ACTUAL_SHIPMENT_DATE,
  SCHEDULED_DELIVERY_DATE,
  UTC_SCHEDULED_DELIVERY_DATE,
  LOFST_SCHEDULED_DELIVERY_DATE,
  ACTUAL_DELIVERY_DATE,
  UTC_ACTUAL_DELIVERY_DATE,
  LOFST_ACTUAL_DELIVERY_DATE,
  cast(ORDER_REC_CREATED_DATE_KEY as int) as ORDER_REC_CREATED_DATE_KEY,
  ORDER_REC_CREATED_TIME_KEY,
  cast(ORDER_PLACED_DATE_KEY as int) as ORDER_PLACED_DATE_KEY,
  ORDER_PLACED_TIME_KEY,
  cast(ORDER_CANCELLED_DATE_KEY as int) as ORDER_CANCELLED_DATE_KEY,
  ORDER_CANCELLED_TIME_KEY,
  cast(NULL as int) as ORDER_SHIPPED_DATE_KEY,
  cast(NULL as int) as ORDER_SHIPPED_TIME_KEY,
  cast(SCHEDULED_SHIPMENT_DATE_KEY as int) as SCHEDULED_SHIPMENT_DATE_KEY,
  SCHEDULED_SHIPMENT_TIME_KEY,
  cast(ACTUAL_SHIPMENT_DATE_KEY as int) as ACTUAL_SHIPMENT_DATE_KEY,
  ACTUAL_SHIPMENT_TIME_KEY,
  cast(NULL as int) as SCHEDULED_DELIVERY_DATE_KEY,
  cast(NULL as int) as SCHEDULED_DELIVERY_TIME_KEY,
  cast(NULL as int) as ACTUAL_DELIVERY_DATE_KEY,
  cast(NULL as int) as ACTUAL_DELIVERY_TIME_KEY,
  ORDER_COUNT,
  TRANSPORTATION_SDUK,
  CLIENT_SDUK,
  FT.WAREHOUSE_SDUK as WAREHOUSE_SDUK,
  SERVICE_SDUK,
  ORIGIN_LOCATION_SDUK,
  DESTINATION_LOCATION_SDUK,
  PICKUP_CARRIER_LOS_SDUK,
  DROPOFF_CARRIER_LOS_SDUK,
  dl_insert_timestamp as ETL_INSERT_DATE,
  dl_update_timestamp as ETL_UPDATE_DATE,
  cast(0 as decimal(18, 0)) as ETL_BATCH_NUMBER,
  UPS_WMS_ORDER_NUMBER,
  cast(UPS_WMS_SOURCE_SYSTEM_KEY as int) as UPS_WMS_SOURCE_SYSTEM_KEY,
  ORIGINAL_SCHEDULED_DELIVERY_DATE,
  UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE,
  LOFST_ORIGINAL_SCHEDULED_DELIVERY_DATE,
  cast(NULL as int) as ORIGINAL_SCHEDULED_DELIVERY_DATE_KEY,
  cast(NULL as int) as ORIGINAL_SCHEDULED_DELIVERY_TIME_KEY,
  LOAD_ID,
  LOAD_EARLIEST_PICKUP_DATE,
  LOAD_LATEST_PICKUP_DATE,
  LOAD_EARLIEST_DELIVERY_DATE,
  LOAD_LATEST_DELIVERY_DATE,
  LOAD_CREATION_DATE,
  LOAD_UPDATE_DATE,
  TRANSPORT_MILESTONE_1,
  TRANSPORT_MILESTONEDATE_1,
  UTC_TRANSPORT_MILESTONEDATE_1,
  LOFST_TRANSPORT_MILESTONEDATE_1,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_1_DATE_KEY,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_1_TIME_KEY,
  TRANSPORT_MILESTONE_2,
  TRANSPORT_MILESTONEDATE_2,
  UTC_TRANSPORT_MILESTONEDATE_2,
  LOFST_TRANSPORT_MILESTONEDATE_2,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_2_DATE_KEY,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_2_TIME_KEY,
  TRANSPORT_MILESTONE_3,
  TRANSPORT_MILESTONEDATE_3,
  UTC_TRANSPORT_MILESTONEDATE_3,
  LOFST_TRANSPORT_MILESTONEDATE_3,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_3_DATE_KEY,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_3_TIME_KEY,
  cast(NULL as string) as TRANSPORT_MILESTONE_4,
  cast(NULL as timestamp) as TRANSPORT_MILESTONEDATE_4,
  cast(NULL as timestamp) as UTC_TRANSPORT_MILESTONEDATE_4,
  cast(NULL as timestamp) as LOFST_TRANSPORT_MILESTONEDATE_4,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_4_DATE_KEY,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_4_TIME_KEY,
  cast(NULL as string) as TRANSPORT_MILESTONE_5,
  cast(NULL as timestamp) as TRANSPORT_MILESTONEDATE_5,
  cast(NULL as timestamp) as UTC_TRANSPORT_MILESTONEDATE_5,
  cast(NULL as timestamp) as LOFST_TRANSPORT_MILESTONEDATE_5,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_5_DATE_KEY,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_5_TIME_KEY,
  cast(NULL as string) as TRANSPORT_MILESTONE_6,
  cast(NULL as timestamp) as TRANSPORT_MILESTONEDATE_6,
  cast(NULL as timestamp) as UTC_TRANSPORT_MILESTONEDATE_6,
  cast(NULL as timestamp) as LOFST_TRANSPORT_MILESTONEDATE_6,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_6_DATE_KEY,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_6_TIME_KEY,
  FT.CARRIER_CODE as CARRIER_CODE,
  FT.LEVEL_OF_SERVICE_CODE as LEVEL_OF_SERVICE_CODE,
  TRANS_ONLY_FLAG,
  WMS_PO_NUMBER,
  CARRIER_MODE,
  SHIPMENT_NOTES,
  COMMENTS,
  GFF_SHIPMENT_NUMBER,
  GFF_SHIPMENT_INSTANCE_NUMBER,
  PROOF_OF_DELIVERY_NAME,
  SCOPE,
  SECTOR,
  DIRECTION,
  EQUIPMENT_TYPE,
  AUTHORIZER_NAME,
  DELIVERY_INSTRUCTIONS,
  DESTINATION_CONTACT,
  SHIPMENT_ORDER_NUMBER,
  COLD_CHAIN_INDICATOR,
  is_deleted,
  UTC_ORDER_PLACED_MONTH_PART_KEY,
  PROOF_DELIVERY_DEPT,
  POD_DETAILS
FROM
  sc360_uat.sc360_silver_ps.FACT_TRANSPORTATION FT
  left join dim_customer_vw dc ON FT.CLIENT_SDUK = dc.CUSTOMER_ACCOUNT_SDUK	AND FT.source_system_key = dc.SOURCE_SYSTEM_KEY
  left join dim_warehouse_vw dw ON FT.WAREHOUSE_SDUK = dw.WAREHOUSE_SDUK	AND FT.source_system_key = dc.SOURCE_SYSTEM_KEY
  left join dim_carrier_los_vw dclp ON FT.PICKUP_CARRIER_LOS_SDUK = dclp.carrier_los_sduk AND FT.source_system_key = dclp.SOURCE_SYSTEM_KEY
  left join dim_carrier_los_vw dcld ON FT.DROPOFF_CARRIER_LOS_SDUK = dcld.carrier_los_sduk AND FT.source_system_key = dcld.SOURCE_SYSTEM_KEY
  -- left join dim_service_vw ds ON FT.SERVICE_SDUK = ds.SERVICE_SDUK AND FT.source_system_key = ds.SOURCE_SYSTEM_KEY      
  -- left join dim_geo_location_vw dgo ON FT.origin_location_sduk = dgo.GEO_LOCATION_SDUK	AND FT.source_system_key = dgo.SOURCE_SYSTEM_KEY
  -- left join dim_geo_location_vw dgd ON FT.destination_location_SDUK = dgd.GEO_LOCATION_SDUK AND FT.source_system_key = dgd.SOURCE_SYSTEM_KEY
      WHERE FT.SOURCE_SYSTEM_KEY in {source_system_key_list}  and FT.dl_update_timestamp > '{hwm}' 
      qualify row_number() over (partition by TRANSPORTATION_SDUK order by UPS_ORDER_NUMBER) = 1


        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key_list=source_system_key_list))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_transportation'
    target_table = f'{schema}.{table_name}'
    source=f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_transportation_reporting' ####Notebook name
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
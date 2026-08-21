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

# dbutils.widgets.text("silver_fact_order_reporting_override_hwm", "","")
# dbutils.widgets.get("silver_fact_order_reporting_override_hwm")
# override_hwm = getArgument("silver_fact_order_reporting_override_hwm").strip()
# logger.debug("silver_fact_order_reporting_override_hwm: " + override_hwm)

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

df1=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_CARRIER_LOS")
df1.createOrReplaceTempView("dim_carrier_los_vw")

# COMMAND ----------

# %python
# df2=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_GEO_LOCATION")
# df2.createOrReplaceTempView("dim_geo_location_vw")

# COMMAND ----------

# %python
# df3=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/gld_to_adls_parquet/dim_geo_location")
# df3.createOrReplaceTempView("dim_geo_location_vw")

# COMMAND ----------

# %python
# df=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/gld_to_adls_parquet/dim_service")
# df.createOrReplaceTempView("dim_service_vw")

# COMMAND ----------

df4=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/gld_to_adls_parquet/DIM_WAREHOUSE")
df4.createOrReplaceTempView("dim_warehouse_vw")

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key_list):
    logger.debug("hwm: " + str(hwm))
    query =("""
           select
  FO.SOURCE_SYSTEM_KEY as SOURCE_SYSTEM_KEY,
  --cast(-1 as decimal(18, 0)) as CLIENT_KEY,
  cast(nvl(dc.customerkey,-1)as decimal(18, 0)) as CLIENT_KEY,
  --cast(-1 as decimal(18, 0)) as WAREHOUSE_KEY,
  cast(nvl(dw.WAREHOUSE_KEY,-1)as decimal(18, 0)) as WAREHOUSE_KEY,
  --cast(-1 as decimal(18, 0)) as CARRIER_LOS_KEY,
  cast(nvl(dcl.CARRIER_LOS_KEY,-1)as decimal(18, 0)) as CARRIER_LOS_KEY,
  cast(-1 as decimal(18, 0)) as SERVICE_KEY,
  -- cast(nvl(i.SERVICE_KEY,-1)as decimal(18, 0)) as SERVICE_KEY, 
  cast(-1 as decimal(18, 0)) as ORIGIN_LOCATION_KEY,
  -- cast(nvl(GEO_LOCATION_KEY,-1)as decimal(18, 0)) as ORIGIN_LOCATION_KEY,
  cast(-1 as decimal(18, 0)) as DESTINATION_LOCATION_KEY,
  -- cast(nvl(GEO_LOCATION_KEY,-1)as decimal(18, 0)) as DESTINATION_LOCATION_KEY,
  UPS_ORDER_NUMBER,
  CUSTOMER_ORDER_NUMBER,
  REFERENCE_ORDER_NUMBER,
  CUSTOMER_PO_NUMBER,
  DC_FSL_FLAG,
  SOURCE_ORDER_TYPE,
  SOURCE_ORDER_SUB_TYPE,
  ORIGIN_TIME_ZONE,
  DESTINATION_TIME_ZONE,
  SOURCE_ORDER_STATUS,
  SOURCE_ORDER_SUB_STATUS,
  ORDER_CANCELLED_FLAG,
  ORDER_PLACED_DATE,
  UTC_ORDER_PLACED_DATE,
  LOFST_ORDER_PLACED_DATE,
  ORDER_SHIPPED_DATE,
  UTC_ORDER_SHIPPED_DATE,
  LOFST_ORDER_SHIPPED_DATE,
  ORDER_CANCELLED_DATE,
  UTC_ORDER_CANCELLED_DATE,
  LOFST_ORDER_CANCELLED_DATE,
  cast(ORDER_PLACED_DATE_KEY as int) as ORDER_PLACED_DATE_KEY,
  ORDER_PLACED_TIME_KEY,
  cast(ORDER_SHIPPED_DATE_KEY as int) as ORDER_SHIPPED_DATE_KEY,
  cast(ORDER_SHIPPED_TIME_KEY as int) as ORDER_SHIPPED_TIME_KEY,
  cast(ORDER_CANCELLED_DATE_KEY as int) as ORDER_CANCELLED_DATE_KEY,
  ORDER_CANCELLED_TIME_KEY,
  HAZMAT_ORDER_COUNT,
  SCRAP_ORDER_COUNT,
  MEDICAL_ORDER_COUNT,
  STO_ORDER_COUNT,
  ORDER_COUNT,
  ORDER_SDUK,
  CLIENT_SDUK,
  FO.WAREHOUSE_SDUK as WAREHOUSE_SDUK,
  FO.CARRIER_LOS_SDUK,
  FO.SERVICE_SDUK,
  FO.ORIGIN_LOCATION_SDUK,
  FO.DESTINATION_LOCATION_SDUK,
  dl_insert_timestamp as ETL_INSERT_DATE,
  dl_update_timestamp as ETL_UPDATE_DATE,
  cast(0 as decimal(18, 0)) as ETL_BATCH_NUMBER,
  ORDER_REC_CREATED_DATE,
  UTC_REC_CREATED_DATE,
  LOFST_REC_CREATED_DATE,
  cast(SHIPMENT_COUNT as int) as SHIPMENT_COUNT,
  ORDER_LATEST_ACTIVITY_DATE,
  UTC_ORDER_LATEST_ACTIVITY_DATE,
  LOFST_ORDER_LATEST_ACTIVITY_DATE,
  cast(NULL as int) as ORDER_LATEST_ACTIVITY_DATE_KEY,
  cast(NULL as int) as ORDER_LATEST_ACTIVITY_TIME_KEY,
  TRANSACTION_TYPE_ID,
  cast(NULL as string) as CANCELLED_BY,
  IS_MANAGED,
  IS_INBOUND,
  IS_INTERNATIONAL,
  UPS_PO_Number,
  IS_ASN,
  cast(DONOT_SHIP_BEFORE_DATE as timestamp) as DONOT_SHIP_BEFORE_DATE,
  cast(NULL as int) as DONOT_SHIP_BEFORE_DATE_KEY,
  DONOT_SHIP_AFTER_DATE,
  cast(NULL as int) as DONOT_SHIP_AFTER_DATE_KEY,
  cast(NULL as timestamp) as RECEIVED_DATE,
  cast(NULL as timestamp) as UTC_RECEIVED_DATE,
  cast(NULL as timestamp) as UTC_DONOT_SHIP_BEFORE_DATE,
  cast(NULL as timestamp) as UTC_DONOT_SHIP_AFTER_DATE,
  cast(NULL as timestamp) as LOFST_DONOT_SHIP_AFTER_DATE,
  cast(NULL as timestamp) as LOFST_DONOT_SHIP_BEFORE_DATE,
  FREIGHT_CARRIER_CODE,
  WAYBILL_AIRBILL_NUM,
  cast(NULL as timestamp) as DML_DATE,
  cast(NULL as int) as DML_DATE_KEY,
  IS_FTZ,
  SHIPMENT_ORDER_NUMBER,
  UPS_PREMIER_CATEGORY,
  ROW_NUM,
  ORDER_COMPLETION_TIME,
  FO.SOURCE_SYSTEM_NAME,
  MODIFY_TSTAMP,
  UTC_DML_DATE,
  UTC_MODIFY_TSTAMP,
  ITEM_SDUK,
  TIME_ZONE,
  FO.CUSTOMER_ACCOUNT_SDUK,
  local_ID,
  local_SOURCE_SYSTEM_KEY,
  local_SERVICE_NAME,
  local_CARRIERNAME,
  local_SERVICELEVELNAME,
  OrderStatusName,
  RANK,
  onboarded_customer_flag,
  is_deleted,
  DOM_ORDER_NUMBER,
  ORD_DATE,
  BILL_TO,
  BILL_TO_NAME,
  ENTRY_DATE,
  DROP_DATE,
  START_SHIP_DATE,
  EST_SHIP_DATE,
  TRUCK_ROUTE_NO,
  TRUCK_STOP_NO,
  END_SHIP_DATE,
  SUGG_LOCATION,
  SUGG_DESCRIPTION,
  BULD_COD_DESCRIPTION,
  BOFLAG,
  HDR_HOLD_FLAG,
  HOLD_REASON_CODE,
  NO_OF_LINE_ITEMS,
  ORIGINAL_ORDER_NO,
  FULL_ORDER_NO,
  TOTAL_UNITS,
  DELIVERY_END_DATE,
  BO_CODE,
  ORDER_ACK_DATE,
  ALLOCATION_PER,
  ORIG_CARR_DELV_TYPE,
  SIGN_REQ,
  BACK_ORDER_FLAG_DATE,
  HOLD_ORDER_FLAG_DATE,
  SHIP_TO,
  BOFLAG_REASON_CODE,
  BOFLAG_REASON_DESCRIPTION,
  HOLD_REASON_DESCRIPTION,
  TRANSACTIONTYPEID,
  cust_customer_account_sduk,
  cust_CUSTOMER_ACCOUNT_NAME
FROM
  sc360_uat.sc360_silver_ps.FACT_ORDER FO
  left join dim_customer_vw dc ON FO.CLIENT_SDUK = dc.CUSTOMER_ACCOUNT_SDUK AND FO.source_system_key = dc.SOURCE_SYSTEM_KEY
  left join dim_carrier_los_vw dcl ON FO.carrier_los_sduk = dcl.carrier_los_sduk AND FO.source_system_key = dcl.SOURCE_SYSTEM_KEY
  left join dim_warehouse_vw dw ON FO.warehouse_sduk = dw.warehouse_sduk AND FO.source_system_key = dw.SOURCE_SYSTEM_KEY
  -- left join dim_service_vw ds on FO.SERVICE_SDUK = ds.SERVICE_SDUK and FO.SOURCE_SYSTEM_KEY=ds.SOURCE_SYSTEM_KEY
  -- left join dim_geo_location_vw dgo ON FO.origin_location_sduk = dgo.GEO_LOCATION_SDUK AND FO.source_system_key = dgo.SOURCE_SYSTEM_KEY
  -- left join dim_geo_location_vw dgd ON FO.destination_location_SDUK = dgd.GEO_LOCATION_SDUK AND FO.source_system_key = dgd.SOURCE_SYSTEM_KEY
    WHERE FO.SOURCE_SYSTEM_KEY in {source_system_key_list}  and FO.dl_update_timestamp > '{hwm}' 
    qualify row_number() over (partition by order_sduk order by UPS_ORDER_NUMBER) = 1
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key_list=source_system_key_list))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_order'
    target_table = f'{schema}.{table_name}'
    source=f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_order_reporting' ####Notebook name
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
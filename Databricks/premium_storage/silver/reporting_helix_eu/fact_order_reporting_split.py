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

# dbutils.widgets.text("silver_fact_order_override_hwm", "","")
# dbutils.widgets.get("silver_fact_order_override_hwm")
# override_hwm = getArgument("silver_fact_order_override_hwm").strip()
# logger.debug("silver_fact_order_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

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
  cast(-1 as decimal(18, 0)) as CLIENT_KEY,
  cast(-1 as decimal(18, 0)) as WAREHOUSE_KEY,
  cast(-1 as decimal(18, 0)) as CARRIER_LOS_KEY,
  cast(-1 as decimal(18, 0)) as SERVICE_KEY,
  cast(-1 as decimal(18, 0)) as ORIGIN_LOCATION_KEY,
  cast(-1 as decimal(18, 0)) as DESTINATION_LOCATION_KEY,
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
  --concat(ORDER_PLACED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_PLACED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_PLACED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_PLACED_DATE, --T0.1
  cast(null as string) as LOFST_ORDER_PLACED_DATE,
  ORDER_SHIPPED_DATE,
  UTC_ORDER_SHIPPED_DATE,
  concat(ORDER_SHIPPED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_SHIPPED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_SHIPPED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_SHIPPED_DATE,  --T1.0
  ORDER_CANCELLED_DATE,
  UTC_ORDER_CANCELLED_DATE,
  --concat(ORDER_CANCELLED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_CANCELLED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_CANCELLED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_CANCELLED_DATE,  --T1.0
  cast(null as string)  as LOFST_ORDER_CANCELLED_DATE,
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
  WAREHOUSE_SDUK,
  CARRIER_LOS_SDUK,
  SERVICE_SDUK,
  ORIGIN_LOCATION_SDUK,
  DESTINATION_LOCATION_SDUK,
  dl_insert_timestamp as ETL_INSERT_DATE,
  dl_update_timestamp as ETL_UPDATE_DATE,
  cast(0 as decimal(18, 0)) as ETL_BATCH_NUMBER,
  ORDER_REC_CREATED_DATE,
  UTC_REC_CREATED_DATE,
  LOFST_REC_CREATED_DATE,
  cast(SHIPMENT_COUNT as int) as SHIPMENT_COUNT,
  ORDER_LATEST_ACTIVITY_DATE,
  UTC_ORDER_LATEST_ACTIVITY_DATE,
  --concat(ORDER_LATEST_ACTIVITY_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_LATEST_ACTIVITY_DATE,   --T1.0
  cast(null as string)  as LOFST_ORDER_LATEST_ACTIVITY_DATE,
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
  SOURCE_SYSTEM_NAME,
  MODIFY_TSTAMP,
  UTC_DML_DATE,
  UTC_MODIFY_TSTAMP,
  ITEM_SDUK,
  TIME_ZONE,
  CUSTOMER_ACCOUNT_SDUK,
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
  left(HOLD_REASON_DESCRIPTION,20) as HOLD_REASON_DESCRIPTION,
  TRANSACTIONTYPEID,
  cust_customer_account_sduk,
  cust_CUSTOMER_ACCOUNT_NAME
FROM
  sc360_silver.FACT_ORDER
          WHERE SOURCE_SYSTEM_KEY in (1027)  and dl_update_timestamp > '2024-04-19T15:07:38'
          and month(ORDER_PLACED_DATE) in (4)
  
  --union 


/*
  select
  SOURCE_SYSTEM_KEY,
  cast(-1 as decimal(18, 0)) as CLIENT_KEY,
  cast(-1 as decimal(18, 0)) as WAREHOUSE_KEY,
  cast(-1 as decimal(18, 0)) as CARRIER_LOS_KEY,
  cast(-1 as decimal(18, 0)) as SERVICE_KEY,
  cast(-1 as decimal(18, 0)) as ORIGIN_LOCATION_KEY,
  cast(-1 as decimal(18, 0)) as DESTINATION_LOCATION_KEY,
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
  concat(ORDER_PLACED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_PLACED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_PLACED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_PLACED_DATE, --T0.1
  ORDER_SHIPPED_DATE,
  UTC_ORDER_SHIPPED_DATE,
  concat(ORDER_SHIPPED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_SHIPPED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_SHIPPED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_SHIPPED_DATE,  --T1.0
  ORDER_CANCELLED_DATE,
  UTC_ORDER_CANCELLED_DATE,
  concat(ORDER_CANCELLED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_CANCELLED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_CANCELLED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_CANCELLED_DATE,  --T1.0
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
  WAREHOUSE_SDUK,
  CARRIER_LOS_SDUK,
  SERVICE_SDUK,
  ORIGIN_LOCATION_SDUK,
  DESTINATION_LOCATION_SDUK,
  dl_insert_timestamp as ETL_INSERT_DATE,
  dl_update_timestamp as ETL_UPDATE_DATE,
  cast(0 as decimal(18, 0)) as ETL_BATCH_NUMBER,
  ORDER_REC_CREATED_DATE,
  UTC_REC_CREATED_DATE,
  LOFST_REC_CREATED_DATE,
  cast(SHIPMENT_COUNT as int) as SHIPMENT_COUNT,
  ORDER_LATEST_ACTIVITY_DATE,
  UTC_ORDER_LATEST_ACTIVITY_DATE,
  concat(ORDER_LATEST_ACTIVITY_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_LATEST_ACTIVITY_DATE,   --T1.0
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
  SOURCE_SYSTEM_NAME,
  MODIFY_TSTAMP,
  UTC_DML_DATE,
  UTC_MODIFY_TSTAMP,
  ITEM_SDUK,
  TIME_ZONE,
  CUSTOMER_ACCOUNT_SDUK,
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
  sc360_silver_ps.FACT_ORDER
          WHERE SOURCE_SYSTEM_KEY in (1030)  and dl_update_timestamp > '2024-04-19T15:07:38'
          and month(ORDER_PLACED_DATE) is null

          */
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
    source='reporting_extract'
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
        
        
        # ############################ SCD1 Preparation ####################################################
        # ## SCD1 dl_hash
        # logger.debug("Generating hash")
        # columns = src_df.schema.fieldNames()
        # logger.debug("columns: {columns}".format(columns=columns))
        # hash_exclude_col = []
        # logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        # hash_col = subtract_list(columns,hash_exclude_col)
        # logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

        # logger.debug("Adding hash")
        # src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        
        # ## SCD1 primary keys
        # primary_keys = ['SOURCE_SYSTEM_KEY','CUSTOMER_ACCOUNT_SDUK']
        # logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        # ## Partition information
        # source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1027 and '
        # partition_keys_value_string = ''
        # partition_keys_value_string = source_system_key_part + partition_keys_value_string
        # logger.info(f'partition_key_string: {partition_keys_value_string}')
        # ##################################################################################################

        
        # logger.debug("Adding audit columns")
        # src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Generating paruet extract : {table_name}')
        src_df.write.mode("overwrite").parquet(f'abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver/{table_name}')

        logger.info(f'Generating paruet extract finished: {table_name}')
        ##################################################################################################
                

        # ## Setting HWM
        # logger.info('setting hwm')
        # res=set_hwm(source,table_name,start_time,pid)
        # logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        
        #optimize
       # optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1027')
        #optimize_silver(source_system_key='1027',schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)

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

# COMMAND ----------

df = spark.read.parquet(f'abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver/fact_order')
df.count()

# COMMAND ----------

# %python
# from pyspark.sql.functions import col, length, max
# # df = spark.sql("select * from sc360_silver.fact_order")
# df = spark.read.parquet(f'abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver/fact_order')

# COMMAND ----------


# #df = spark.sql("select * from sc360_silver.dim_customer where SOURCE_SYSTEM_KEY = 1030")
# df=df.select([max(length(col(name))).alias(name) for name in df.schema.names])
# df.display()


# COMMAND ----------

# df.createOrReplaceTempView("finalview")

# COMMAND ----------

# %sql select distinct LOFST_ORDER_CANCELLED_DATE from finalview --where len(LOFST_ORDER_CANCELLED_DATE) = 30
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

# dbutils.widgets.text("silver_fact_transportation_override_hwm", "","")
# dbutils.widgets.get("silver_fact_transportation_override_hwm")
# override_hwm = getArgument("silver_fact_transportation_override_hwm").strip()
# logger.debug("silver_fact_transportation_override_hwm: " + override_hwm)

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
  cast(-1 as decimal(18, 0)) as SERVICE_KEY,
  cast(-1 as decimal(18, 0)) as ORIGIN_LOCATION_KEY,
  cast(-1 as decimal(18, 0)) as DESTINATION_LOCATION_KEY,
  cast(-1 as decimal(18, 0)) as PICKUP_CARRIER_LOS_KEY,
  cast(-1 as decimal(18, 0)) as DROPOFF_CARRIER_LOS_KEY,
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
  concat(ORDER_REC_CREATED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_REC_CREATED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_REC_CREATED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_REC_CREATED_DATE,     --T0.1
  ORDER_PLACED_DATE,
  UTC_ORDER_PLACED_DATE,
  concat(ORDER_PLACED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_PLACED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_PLACED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_PLACED_DATE,     --T0.1
  ORDER_CANCELLED_DATE,
  UTC_ORDER_CANCELLED_DATE,
  concat(ORDER_CANCELLED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_CANCELLED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_CANCELLED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_CANCELLED_DATE,
  ORDER_SHIPPED_DATE,
  UTC_ORDER_SHIPPED_DATE,
  concat(ORDER_SHIPPED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_SHIPPED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_SHIPPED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_SHIPPED_DATE,      --T0.1
  SCHEDULED_SHIPMENT_DATE,
  UTC_SCHEDULED_SHIPMENT_DATE,
  concat(SCHEDULED_SHIPMENT_DATE, ' ',nvl(concat(case when TZ_OFFSET_SCHEDULED_SHIPMENT_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_SCHEDULED_SHIPMENT_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_SCHEDULED_SHIPMENT_DATE,     --T0.1
  ACTUAL_SHIPMENT_DATE,
  UTC_ACTUAL_SHIPMENT_DATE,
  concat(ACTUAL_SHIPMENT_DATE, ' ',nvl(concat(case when TZ_OFFSET_ACTUAL_SHIPMENT_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ACTUAL_SHIPMENT_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ACTUAL_SHIPMENT_DATE,     --T0.1
  SCHEDULED_DELIVERY_DATE,
  UTC_SCHEDULED_DELIVERY_DATE,
  concat(SCHEDULED_DELIVERY_DATE, ' ',nvl(concat(case when TZ_OFFSET_SCHEDULED_DELIVERY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_SCHEDULED_DELIVERY_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_SCHEDULED_DELIVERY_DATE,     --T0.1
  ACTUAL_DELIVERY_DATE,
  UTC_ACTUAL_DELIVERY_DATE,
  concat(ACTUAL_DELIVERY_DATE, ' ',nvl(concat(case when TZ_OFFSET_ACTUAL_DELIVERY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ACTUAL_DELIVERY_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ACTUAL_DELIVERY_DATE,     --T0.1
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
  WAREHOUSE_SDUK,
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
  concat(ORIGINAL_SCHEDULED_DELIVERY_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE)*3600 as timestamp),12,5)),'+00:00')) as 
  LOFST_ORIGINAL_SCHEDULED_DELIVERY_DATE,    --T0.1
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
  concat(TRANSPORT_MILESTONE_1, ' ',nvl(concat(case when TZ_OFFSET_TRANSPORT_MILESTONEDATE_1 < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_TRANSPORT_MILESTONEDATE_1)*3600 as timestamp),12,5)),'+00:00')) as
  LOFST_TRANSPORT_MILESTONEDATE_1,  --T0.1
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_1_DATE_KEY,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_1_TIME_KEY,
  TRANSPORT_MILESTONE_2,
  TRANSPORT_MILESTONEDATE_2,
  UTC_TRANSPORT_MILESTONEDATE_2,
  concat(TRANSPORT_MILESTONE_2, ' ',nvl(concat(case when TZ_OFFSET_TRANSPORT_MILESTONEDATE_2 < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_TRANSPORT_MILESTONEDATE_2)*3600 as timestamp),12,5)),'+00:00')) as
  LOFST_TRANSPORT_MILESTONEDATE_2,    --T0.1
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_2_DATE_KEY,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_2_TIME_KEY,
  TRANSPORT_MILESTONE_3,
  TRANSPORT_MILESTONEDATE_3,
  UTC_TRANSPORT_MILESTONEDATE_3,
  concat(TRANSPORT_MILESTONE_3, ' ',nvl(concat(case when TZ_OFFSET_TRANSPORT_MILESTONEDATE_3 < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_TRANSPORT_MILESTONEDATE_3)*3600 as timestamp),12,5)),'+00:00')) as
  LOFST_TRANSPORT_MILESTONEDATE_3,  --T0.1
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
  CARRIER_CODE,
  LEVEL_OF_SERVICE_CODE,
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
  POD_DETAILS,
  UTC_LOAD_LATEST_DELIVERY_DATE, -- T0.1
  UTC_LOAD_EARLIEST_DELIVERY_DATE,
  concat(LOAD_EARLIEST_DELIVERY_DATE, ' ',nvl(concat(case when TZ_OFFSET_LOAD_EARLIEST_DELIVERY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_LOAD_EARLIEST_DELIVERY_DATE)*3600 as timestamp),12,5)),'+00:00')) as
  LOFST_LOAD_EARLIEST_DELIVERY_DATE,  -- T0.1
  UTC_LOAD_EARLIEST_PICKUP_DATE,
  concat(LOAD_EARLIEST_PICKUP_DATE, ' ',nvl(concat(case when TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE)*3600 as timestamp),12,5)),'+00:00')) as
  LOFST_LOAD_EARLIEST_PICKUP_DATE,  -- T0.1
 -- UTC_LOAD_LATEST_DELIVERY_DATE,
  concat(LOAD_LATEST_DELIVERY_DATE, ' ',nvl(concat(case when TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE
 < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE)*3600 as timestamp),12,5)),'+00:00')) as
 LOFST_LOAD_LATEST_DELIVERY_DATE   -- T0.1
 
FROM
  sc360_silver.FACT_TRANSPORTATION
         WHERE SOURCE_SYSTEM_KEY in {source_system_key_list}  and dl_update_timestamp > '{hwm}'  
  union 
  select
  SOURCE_SYSTEM_KEY,
  cast(-1 as decimal(18, 0)) as CLIENT_KEY,
  cast(-1 as decimal(18, 0)) as WAREHOUSE_KEY,
  cast(-1 as decimal(18, 0)) as SERVICE_KEY,
  cast(-1 as decimal(18, 0)) as ORIGIN_LOCATION_KEY,
  cast(-1 as decimal(18, 0)) as DESTINATION_LOCATION_KEY,
  cast(-1 as decimal(18, 0)) as PICKUP_CARRIER_LOS_KEY,
  cast(-1 as decimal(18, 0)) as DROPOFF_CARRIER_LOS_KEY,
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
  concat(ORDER_REC_CREATED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_REC_CREATED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_REC_CREATED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_REC_CREATED_DATE,     --T0.1
  ORDER_PLACED_DATE,
  UTC_ORDER_PLACED_DATE,
  concat(ORDER_PLACED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_PLACED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_PLACED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_PLACED_DATE,     --T0.1
  ORDER_CANCELLED_DATE,
  UTC_ORDER_CANCELLED_DATE,
  concat(ORDER_CANCELLED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_CANCELLED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_CANCELLED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_CANCELLED_DATE,
  ORDER_SHIPPED_DATE,
  UTC_ORDER_SHIPPED_DATE,
  concat(ORDER_SHIPPED_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORDER_SHIPPED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORDER_SHIPPED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ORDER_SHIPPED_DATE,      --T0.1
  SCHEDULED_SHIPMENT_DATE,
  UTC_SCHEDULED_SHIPMENT_DATE,
  concat(SCHEDULED_SHIPMENT_DATE, ' ',nvl(concat(case when TZ_OFFSET_SCHEDULED_SHIPMENT_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_SCHEDULED_SHIPMENT_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_SCHEDULED_SHIPMENT_DATE,     --T0.1
  ACTUAL_SHIPMENT_DATE,
  UTC_ACTUAL_SHIPMENT_DATE,
  concat(ACTUAL_SHIPMENT_DATE, ' ',nvl(concat(case when TZ_OFFSET_ACTUAL_SHIPMENT_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ACTUAL_SHIPMENT_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ACTUAL_SHIPMENT_DATE,     --T0.1
  SCHEDULED_DELIVERY_DATE,
  UTC_SCHEDULED_DELIVERY_DATE,
  concat(SCHEDULED_DELIVERY_DATE, ' ',nvl(concat(case when TZ_OFFSET_SCHEDULED_DELIVERY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_SCHEDULED_DELIVERY_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_SCHEDULED_DELIVERY_DATE,     --T0.1
  ACTUAL_DELIVERY_DATE,
  UTC_ACTUAL_DELIVERY_DATE,
  concat(ACTUAL_DELIVERY_DATE, ' ',nvl(concat(case when TZ_OFFSET_ACTUAL_DELIVERY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ACTUAL_DELIVERY_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_ACTUAL_DELIVERY_DATE,     --T0.1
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
  WAREHOUSE_SDUK,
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
  concat(ORIGINAL_SCHEDULED_DELIVERY_DATE, ' ',nvl(concat(case when TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE)*3600 as timestamp),12,5)),'+00:00')) as 
  LOFST_ORIGINAL_SCHEDULED_DELIVERY_DATE,    --T0.1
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
  concat(TRANSPORT_MILESTONE_1, ' ',nvl(concat(case when TZ_OFFSET_TRANSPORT_MILESTONEDATE_1 < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_TRANSPORT_MILESTONEDATE_1)*3600 as timestamp),12,5)),'+00:00')) as
  LOFST_TRANSPORT_MILESTONEDATE_1,  --T0.1
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_1_DATE_KEY,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_1_TIME_KEY,
  TRANSPORT_MILESTONE_2,
  TRANSPORT_MILESTONEDATE_2,
  UTC_TRANSPORT_MILESTONEDATE_2,
  concat(TRANSPORT_MILESTONE_2, ' ',nvl(concat(case when TZ_OFFSET_TRANSPORT_MILESTONEDATE_2 < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_TRANSPORT_MILESTONEDATE_2)*3600 as timestamp),12,5)),'+00:00')) as
  LOFST_TRANSPORT_MILESTONEDATE_2,    --T0.1
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_2_DATE_KEY,
  cast(NULL as int) as TRANSPORT_MILESTONEDATE_2_TIME_KEY,
  TRANSPORT_MILESTONE_3,
  TRANSPORT_MILESTONEDATE_3,
  UTC_TRANSPORT_MILESTONEDATE_3,
  concat(TRANSPORT_MILESTONE_3, ' ',nvl(concat(case when TZ_OFFSET_TRANSPORT_MILESTONEDATE_3 < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_TRANSPORT_MILESTONEDATE_3)*3600 as timestamp),12,5)),'+00:00')) as
  LOFST_TRANSPORT_MILESTONEDATE_3,  --T0.1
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
  CARRIER_CODE,
  LEVEL_OF_SERVICE_CODE,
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
  POD_DETAILS,
  UTC_LOAD_LATEST_DELIVERY_DATE, -- T0.1
  UTC_LOAD_EARLIEST_DELIVERY_DATE,
  concat(LOAD_EARLIEST_DELIVERY_DATE, ' ',nvl(concat(case when TZ_OFFSET_LOAD_EARLIEST_DELIVERY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_LOAD_EARLIEST_DELIVERY_DATE)*3600 as timestamp),12,5)),'+00:00')) as
  LOFST_LOAD_EARLIEST_DELIVERY_DATE,  -- T0.1
  UTC_LOAD_EARLIEST_PICKUP_DATE,
  concat(LOAD_EARLIEST_PICKUP_DATE, ' ',nvl(concat(case when TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE)*3600 as timestamp),12,5)),'+00:00')) as
  LOFST_LOAD_EARLIEST_PICKUP_DATE,  -- T0.1
 -- UTC_LOAD_LATEST_DELIVERY_DATE,
  concat(LOAD_LATEST_DELIVERY_DATE, ' ',nvl(concat(case when TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE
 < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE)*3600 as timestamp),12,5)),'+00:00')) as
 LOFST_LOAD_LATEST_DELIVERY_DATE   -- T0.1
 
FROM
  sc360_uat.sc360_silver_ps.FACT_TRANSPORTATION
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
    table_name = 'fact_transportation'
    target_table = f'{schema}.{table_name}'
    source='reporting_extract'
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
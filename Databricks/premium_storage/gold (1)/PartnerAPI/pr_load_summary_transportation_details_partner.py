# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC T0.1  Initial Version - Arnab

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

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

dbutils.widgets.text("summary_transport_details_override_hwm", "","")
dbutils.widgets.get("summary_transport_details_override_hwm")
override_hwm = getArgument("summary_transport_details_override_hwm").strip()
logger.debug("summary_transport_details_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("hwm_reference", "","")
dbutils.widgets.get("hwm_reference")
hwm_reference = getArgument("hwm_reference").strip()
logger.debug("hwm_reference: " + hwm_reference)

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 

    CREATE OR REPLACE TEMP VIEW delta AS
        WITH UpsDelta AS (
          SELECT ups_order_number AS ups_order_number  
                ,source_system_key AS source_system_key
            FROM {fact_transport_details} FT
          WHERE dl_update_timestamp>='{hwm}'
            AND source_system_key = 1011

          UNION
          
           SELECT UPSOrderNumber AS ups_order_number 
                 ,SourceSystemKey AS source_system_key 
            FROM {digital_summary_transportation_references}
			WHERE dl_update_timestamp >= '{hwm}' 
              AND ReferenceLevel = 'shipitem_reference'
              AND SourceSystemKey = 1011
        )
        ,PartnerDelta as (
                SELECT CAST(C.partnerId AS INT) AS source_system_key
                    ,C.shipmentNumber AS ups_order_Number
                    ,'PartnerData' as DataType
                FROM sc360_uat.bronze_partner.partner_orders C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND CAST(C.partnerId AS INT) in {source_system_key}

                UNION

                SELECT CAST(C.partnerId AS INT) AS source_system_key
                      ,C.shipmentNumber as ups_order_Number
                      ,'PartnerData' as DataType
                  FROM sc360_uat.bronze_partner.partner_orders C
                INNER JOIN sc360_uat.sc360_silver.fact_transportation FTTR on (
                              CASE 
                                WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
                                  THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, CAST(C.partnerId AS INT))
                                ELSE FTTR.SOURCE_SYSTEM_KEY
                                END IN (CAST(C.partnerId AS INT),1009,1000)
                              AND CASE 
                                WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
                                  THEN FTTR.UPS_WMS_ORDER_NUMBER
                                ELSE FTTR.UPS_ORDER_NUMBER
                                END = C.shipmentNumber
                              )
                INNER JOIN UpsDelta ud on FTTR.SOURCE_SYSTEM_KEY = ud.SOURCE_SYSTEM_KEY AND FTTR.UPS_ORDER_NUMBER = ud.UPS_ORDER_NUMBER
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND CAST(C.partnerId AS INT) in {source_system_key}
        )
        SELECT  source_system_key
               ,ups_order_Number
          FROM  PartnerDelta 
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    select '1011' as SourceSystemKey
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
   with digital_summary_transport_details_stg as (
                SELECT
                  FO.shipmentNumber AS UPSORDERNUMBER,
                  CAST(FO.partnerId AS INT) AS SOURCE_SYSTEM_KEY,
                  a.ACCOUNT_ID AS Account_ID,
                  a.serviceline_key AS DP_SERVICELINE_KEY,
                  NULL AS DP_ORGENTITY_KEY, -- DP_ORGENTITY_KEY from dim_customer. No entry for partners in dim_customer
                  ITEM_DESCRIPTION as ITEM_DESCRIPTION,
                  ACTUAL_QTY,
                  ACTUAL_UOM,
                  ACTUAL_WGT,
                  REPLACE(ITEM_DIMENSION, 'x', '*') AS ITEM_DIMENSION,
                  TemperatureRange_Min as TempRangeMin,
                  TemperatureRange_Max as TempRangeMax,
                  TemperatureRange_UOM as TempRangeUOM,
                  TemperatureRange_Code as TempRangeCode,
                  Planned_Weight_UOM as PlannedWeightUOM,
                  Actual_Weight_UOM as ActualWeightUOM,
                  Dimension_UOM as DimensionUOM
                FROM
                  {fact_transport_details} FT
                  INNER JOIN sc360_uat.sc360_silver.fact_transportation FTTR ON FTTR.SOURCE_SYSTEM_KEY = FT.SOURCE_SYSTEM_KEY and FTTR.UPS_ORDER_NUMBER = FT.UPS_ORDER_NUMBER
                  INNER JOIN sc360_uat.bronze_partner.partner_orders FO ON CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  
                                                                      THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,CAST(FO.partnerId AS INT))  
                                                                      ELSE FTTR.SOURCE_SYSTEM_KEY END IN (CAST(FO.partnerId AS INT),1009,1000)
                         AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  
                                  THEN FTTR.UPS_WMS_ORDER_NUMBER 
                                  ELSE FTTR.UPS_ORDER_NUMBER END = FO.shipmentNumber                   
                  INNER JOIN delta FTV on FTV.UPS_ORDER_NUMBER = FO.shipmentNumber
                  INNER JOIN sc360_uat.sc360_metadata.account_system_serviceline a ON UPPER(a.ACCOUNT_NUMBER)=UPPER(FO.customerAccountNumber)
                WHERE FT.SOURCE_SYSTEM_KEY  = 1011
                GROUP BY
                  ITEM_DESCRIPTION,
                  ACTUAL_QTY,
                  ACTUAL_UOM,
                  ACTUAL_WGT,
                  ITEM_DIMENSION,
                  FO.shipmentNumber,
                  a.ACCOUNT_ID,
                  a.serviceline_key,
                  NULL, --DP_ORGENTITY_KEY from dim_customer. No entry for partners in dim_customer
                  CAST(FO.partnerId AS INT),
                  TemperatureRange_Min,
                  TemperatureRange_Max,
                  TemperatureRange_UOM,
                  TemperatureRange_Code,
                  Planned_Weight_UOM,
                  Actual_Weight_UOM,
                  Dimension_UOM
),
    shipitem_references AS (
          SELECT UPSOrderNumber
                  ,SourceSystemKey
                  ,array_sort(collect_set(named_struct('referenceType', nvl(TR.ReferenceType, ''), 'referenceValue', nvl(TR.ReferenceValue, '')))) AS shipitem_reference  
          FROM {digital_summary_transportation_references} TR
          WHERE ReferenceLevel = 'shipitem_reference' and TR.is_deleted = 0 and TR.SourceSystemKey = 1011
          GROUP BY UPSOrderNumber
                  ,SourceSystemKey
)  
SELECT 
md5(concat_ws(',',td.UPSORDERNUMBER,td.SOURCE_SYSTEM_KEY,td.Account_ID,td.DP_SERVICELINE_KEY,td.DP_ORGENTITY_KEY,td.ITEM_DESCRIPTION,td.ACTUAL_QTY,td.ACTUAL_UOM,td.ACTUAL_WGT,td.ITEM_DIMENSION,td.TempRangeMin,td.TempRangeMin,td.TempRangeUOM,td.TempRangeCode,td.PlannedWeightUOM,td.ActualWeightUOM,td.DimensionUOM)) AS id,
td.UPSORDERNUMBER AS UpsOrderNumber,
td.SOURCE_SYSTEM_KEY AS SourceSystemKey,
Account_ID,
DP_SERVICELINE_KEY,
DP_ORGENTITY_KEY,
ITEM_DESCRIPTION,
ACTUAL_QTY,
ACTUAL_UOM,
ACTUAL_WGT,
ITEM_DIMENSION,
TempRangeMin,
TempRangeMax,
TempRangeUOM,
TempRangeCode,
PlannedWeightUOM,
ActualWeightUOM,
DimensionUOM,
sr.shipitem_reference as transportation_referenceType,
0 as is_deleted
from digital_summary_transport_details_stg td
left outer join shipitem_references sr
on td.UPSORDERNUMBER = sr.UPSOrderNumber and td.SOURCE_SYSTEM_KEY = sr.SourceSystemKey 
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema='sc360_uat.sc360_gold_partner'
    table_name = 'digital_summary_transport_details'
    target_table = f'{schema}.{table_name}'
    source = f'{hwm_reference}'
    ################################################################################################

    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_transportation_details_partner' ####Notebook name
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
        
        ############################ Get Delta ###################################################
        delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################

        ############################ GET source partitions ###############################################
        # if hwm!='1900-01-01 00:00:00':
        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
        #         return
        #     unique_partitions = partition_key_string(part_df,'["SourceSystemKey"]')
        #     part_key = ''
        # else:
        #     unique_partitions=''
        #     part_key = ''
        # logger.info(f'part_key: {part_key}')
        ##################################################################################################

        part_key = ''

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)

        ########################### SCD1 Preparation ####################################################
        # SCD1 dl_hash
        logger.debug("Generating hash")
        columns = src_df.schema.fieldNames()
        logger.debug("columns: {columns}".format(columns=columns))
        hash_exclude_col = []
        logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        hash_col = subtract_list(columns,hash_exclude_col)
        logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

        logger.debug("Adding hash")
        src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        
        # SCD1 primary keys
        primary_keys = ['id']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        # Partition information
        partition_keys_value_string = ''
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())   

        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################


        # Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,'00')
        logger.info(res)
       
        ## Audit success
        purge_clause = f"sourcesystemkey in {source_system_key} and DateTimeReceived < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)
        audit_result['status'] = 'success'         
                      
        logger.info('Process finished successfully.')

        #optimize
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")

    except Exception as e:
        ##Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)

        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)

# COMMAND ----------

main()
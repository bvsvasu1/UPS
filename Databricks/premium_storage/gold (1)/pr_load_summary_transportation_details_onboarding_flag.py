# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Aswajith
# MAGIC <br>T0.2 Restricting SPLUS data - Ruby
# MAGIC <br> C1.2 Added New HWM logic changes
# MAGIC <br> C1.3 Added client_sduk column

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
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

##hwm changes added c1.2 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c1.2 --end

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
    
    CREATE OR replace TEMP VIEW delta AS
          select ups_order_number from {fact_order} where dl_update_timestamp>='{hwm}' 
          AND onboarded_customer_flag = 1 

           union 
          
          select ups_order_number as ups_order_number  from {fact_transport_details} FT
          where dl_update_timestamp>='{hwm}'
          
          union
          
           SELECT UPSOrderNumber FROM {digital_summary_transportation_references}
			WHERE dl_update_timestamp >= '{hwm}' and ReferenceLevel = 'shipitem_reference'
            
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
    create or replace temp view digital_summary_transport_details_stg1 as
 with digital_summary_transport_details_stg as (
                SELECT
                  FO.UPS_ORDER_NUMBER as UPSORDERNUMBER,
                  FO.SOURCE_SYSTEM_KEY as SOURCE_SYSTEM_KEY,
                  FO.cust_GLD_ACCOUNT_MAPPED_KEY as Account_ID,
                  FO.cust_DP_SERVICELINE_KEY as DP_SERVICELINE_KEY,
                  FO.cust_DP_ORGENTITY_KEY as DP_ORGENTITY_KEY,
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
                  Dimension_UOM as DimensionUOM,
                  FO.client_sduk   --c1.3

                FROM
                  {fact_transport_details} FT
                  INNER JOIN {fact_order} FO ON FO.UPS_ORDER_NUMBER = FT.UPS_ORDER_NUMBER
                  AND FO.SOURCE_SYSTEM_KEY = FT.SOURCE_SYSTEM_KEY
                  INNER JOIN delta FTV on (FO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER)
            --       INNER JOIN sc360_silver.dim_customer CL ON (
            --         FO.CLIENT_KEY = CL.CUSTOMERKEY
            --         AND FO.SOURCE_SYSTEM_KEY = CL.SOURCE_SYSTEM_KEY
                where FT.SOURCE_SYSTEM_KEY  in {source_system_key} --T0.2
                GROUP BY
                  ITEM_DESCRIPTION,
                  ACTUAL_QTY,
                  ACTUAL_UOM,
                  ACTUAL_WGT,
                  ITEM_DIMENSION,
                  FO.UPS_ORDER_NUMBER,
                  FO.cust_GLD_ACCOUNT_MAPPED_KEY,
                  FO.cust_DP_SERVICELINE_KEY,
                  FO.cust_DP_ORGENTITY_KEY,
                  FO.SOURCE_SYSTEM_KEY,
                  TemperatureRange_Min,
                  TemperatureRange_Max,
                  TemperatureRange_UOM,
                  TemperatureRange_Code,
                  Planned_Weight_UOM,
                  Actual_Weight_UOM,
                  Dimension_UOM,
                  FO.client_sduk   --c1.3
),
    shipitem_references AS (
          SELECT UPSOrderNumber
                  ,SourceSystemKey
                  ,array_sort(collect_set(named_struct('referenceType', nvl(TR.ReferenceType, ''), 'referenceValue', nvl(TR.ReferenceValue, '')))) AS shipitem_reference  --C1.0
          FROM {digital_summary_transportation_references} TR
          WHERE ReferenceLevel = 'shipitem_reference' and TR.is_deleted = 0 and TR.SourceSystemKey in {source_system_key} --T0.2
          GROUP BY UPSOrderNumber
                  ,SourceSystemKey
)  
  select 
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
client_sduk,   --c1.3
sr.shipitem_reference as transportation_referenceType,
0 as is_deleted
from digital_summary_transport_details_stg td
left outer join shipitem_references sr
on td.UPSORDERNUMBER = sr.UPSOrderNumber and td.SOURCE_SYSTEM_KEY = sr.SourceSystemKey 
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,soft_delete_query
def soft_delete_query():
  query="""
     with temp as 
     (
     select distinct upsordernumber from digital_summary_transport_details_stg1
     )
     update  {digital_summary_transport_details} t
     set
      t.is_deleted = 1, t.dl_update_timestamp = current_timestamp , t.dl_hash='NULL'
     where
     exists ( select  1  from temp TV where  t.upsordernumber = TV.upsordernumber
            )
      """.format(**source_tables)
  logger.debug("query :"+query)
  return (query)


# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'digital_summary_transport_details'
    target_table = f'{schema}.{table_name}'
    source = f'{hwm_reference}' #t0.2
    ################################################################################################

    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    #logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_transportation_details' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
      
    try:
                
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        ##hwm changes added c1.2  -- start
        new_silver_hwm = get_silver_highwatermark(v_job_name,v_task_name,source_system_key)
        if override_hwm == '' and overall_override_hwm == '':
            existing_gold_hwm = get_hwm(source,table_name)
            if(not new_silver_hwm):
                logger.info('getting hwm from delta control table')
                hwm = existing_gold_hwm
            elif(existing_gold_hwm < new_silver_hwm):
                logger.info('getting hwm from delta control table')
                hwm = existing_gold_hwm
            else:
                logger.info('getting new hwm from tbl_highwatermark_control table')
                hwm = new_silver_hwm
        ##hwm changes added c1.2  -- end
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################
        
        ############################ Get Delta ###################################################
        #spark.sql(get_delta_silver(hwm,days_back))   #v1.2
        delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################

        ############################ GET source partitions ###############################################
        if hwm!='1900-01-01 00:00:00':
            part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
            part_df.cache()
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return
            unique_partitions = partition_key_string(part_df,'["SourceSystemKey"]')
            #unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
            #part_key = unique_month_partitions.replace('t.','')
            part_key = ''
        else:
            unique_partitions=''
            #part_key ="SourceSystemKey = '1011' and "
            part_key = ''
        logger.info(f'part_key: {part_key}')
        ##################################################################################################

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        # logger.info('source data count... ' + str(src_df.count()))


        src_df = spark.sql("select * from digital_summary_transport_details_stg1")

        ############################ SCD1 Preparation ####################################################
        ## SCD1 dl_hash
        logger.debug("Generating hash")
        columns = src_df.schema.fieldNames()
        logger.debug("columns: {columns}".format(columns=columns))
        hash_exclude_col = []
        logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        hash_col = subtract_list(columns,hash_exclude_col)
        logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

        logger.debug("Adding hash")
        src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        
        ## SCD1 primary keys
        primary_keys = ['id']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        partition_keys_value_string = unique_partitions
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, '00',datetime.now(),datetime.now())
                
        spark.sql(soft_delete_query())
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################


        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,'00')
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
        #purge_clause = f"ActivityDate < current_date-({days_back}+10)"
        #audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)  
                      
        logger.info('Process finished successfully.')

        #optimize
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")

        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added updating is_processed flag c1.2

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
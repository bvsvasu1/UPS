# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Aswajith
# MAGIC <br>version c10.0 :CR_1026 MGATE Dechra changes for Transportation only customer with MGATE Multileg loads for Cross border shipping service in Europe.
# MAGIC <br> T0.2 : restricting splus data - Ruby
# MAGIC <br> C0.3 : added Coyote Changes - Mani
# MAGIC <br> version CH1.1: Filtering condition for Multi-Leg Shipments for Dechra from MGATE using mapping table map_multileg_customer
# MAGIC <br> T0.3 : Softeon EU shipment consolidation
# MAGIC <br> C0.4 : New hwm logic changes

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

dbutils.widgets.text("summary_transport_references_override_hwm", "","")
dbutils.widgets.get("summary_transport_references_override_hwm")
override_hwm = getArgument("summary_transport_references_override_hwm").strip()
logger.debug("summary_transport_references_override_hwm: " + override_hwm)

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

##hwm changes added c0.4 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c0.4 --end

# COMMAND ----------

# DBTITLE 1,For Check load
def get_check_load_query(hwm):
  logger.debug("hwm: " + str(hwm))
  query ="""
       select ups_order_number  from {fact_transportation_references}   
       where dl_update_timestamp>'{hwm}'
        """.format(**source_tables,hwm=hwm)
  logger.debug("query : " + query)
  return(query)

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
    create or replace temp view delta_fetch_tv 
        as
         select ups_order_number from {fact_order}  
         where dl_update_timestamp>='{hwm}' 
         AND onboarded_customer_flag = 1  
        union 
            select case when NVL(FTTR.TRANS_ONLY_FLAG,'NULL') = 'NON_TRANS' and UPS_WMS_ORDER_NUMBER is not null 
                         then  UPS_WMS_ORDER_NUMBER
                         else UPS_ORDER_NUMBER 
                 end as ups_order_number 
          from {fact_transportation} FTTR
          where  dl_update_timestamp>='{hwm}'
        union
         select UPS_ORDER_NUMBER from {fact_transportation_references} TREF  
         where dl_update_timestamp>='{hwm}'
            
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
            select distinct source_system_key as SourceSystemKey from {fact_transportation}  --Added as part of C0.3
        where Source_System_key in {source_system_key} --Added as part of C0.3
    
    -- select '1011' as SourceSystemKey --commented as part of C0.3
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key=source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""

With final as (SELECT distinct
  md5(concat_ws(',',TREF.UPS_ORDER_NUMBER,TREF.SOURCE_SYSTEM_KEY,concat(FO.source_system_key,'||',FO.order_sduk),concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK),concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK))) AS id,
  TREF.UPS_ORDER_NUMBER As UPSOrderNumber,
  TREF.SOURCE_SYSTEM_KEY As SourceSystemKey,
  TREF.SHIPUNIT_ID As LOAD_ID,
  TREF.LOAD_ID As ShipUnitId,
  TREF.REFERENCE_TYPE As ReferenceType,
  TREF.REFERENCE_VALUE As ReferenceValue,
  TREF.REFERENCE_LEVEL As ReferenceLevel,
  concat(FO.source_system_key,'||',FO.order_sduk) as ORDER_SDUK,
  concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK) as REFERENCE_SDUK, 
  concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK,
  0 is_deleted
 FROM {fact_order}  FO  

  INNER JOIN delta_fetch_tv FTV on (FO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER)
  JOIN {fact_transportation} FTTR  ON       
         (CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FO.SOURCE_SYSTEM_KEY)  ELSE FTTR.SOURCE_SYSTEM_KEY END = FO.SOURCE_SYSTEM_KEY  --10/25/2021     
      AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = FO.UPS_ORDER_NUMBER)   --10/25/2021
  JOIN {fact_transportation_references} TREF ON FTTR.UPS_ORDER_NUMBER = TREF.UPS_ORDER_NUMBER AND FTTR.SOURCE_SYSTEM_KEY = TREF.SOURCE_SYSTEM_KEY --10/25/2021 
WHERE FTTR.SOURCE_SYSTEM_KEY <> 1011   ---CR_1026 Dechra Changes
and FO.onboarded_customer_flag=1  --Added as part of C0.3
            ------------------------------------------------START CR_1026 Dechra Changes---------------------------------------------------- 
UNION
  
  SELECT distinct
    md5(concat_ws(',',TREF.UPS_ORDER_NUMBER,TREF.SOURCE_SYSTEM_KEY,concat(FO.source_system_key,'||',FO.order_sduk),concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK),concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK))) AS id,
  TREF.UPS_ORDER_NUMBER As UPSOrderNumber,
  TREF.SOURCE_SYSTEM_KEY As SourceSystemKey,
  TREF.SHIPUNIT_ID As LOAD_ID,
  TREF.LOAD_ID As ShipUnitId,
  TREF.REFERENCE_TYPE As ReferenceType,
  TREF.REFERENCE_VALUE As ReferenceValue,
  TREF.REFERENCE_LEVEL As ReferenceLevel,
  concat(FO.source_system_key,'||',FO.order_sduk) as ORDER_SDUK,
  concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK) as REFERENCE_SDUK, 
  concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK,
  0 is_deleted
 FROM {fact_order}  FO  
  INNER JOIN delta_fetch_tv FTV on (FO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER)
  JOIN {fact_transportation} FTTR  ON       
         (CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FO.SOURCE_SYSTEM_KEY)  ELSE FTTR.SOURCE_SYSTEM_KEY END = FO.SOURCE_SYSTEM_KEY  --10/25/2021     
      AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = FO.UPS_ORDER_NUMBER)   --10/25/2021
  JOIN {fact_transportation_references} TREF ON FTTR.UPS_ORDER_NUMBER = TREF.UPS_ORDER_NUMBER AND FTTR.SOURCE_SYSTEM_KEY = TREF.SOURCE_SYSTEM_KEY --10/25/2021
  AND TREF.LOAD_ID = FTTR.LOAD_ID
  LEFT JOIN {map_multileg_customer} MLC                                                                         --version CH1.1
             ON TREF.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND TREF.CLIENT_SDUK = MLC.CustomerAccountNumber           --version CH1.1
  WHERE FTTR.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg is NULL --version CH1.1

UNION
  
SELECT distinct
    md5(concat_ws(',',TREF.UPS_ORDER_NUMBER,TREF.SOURCE_SYSTEM_KEY,concat(FO.source_system_key,'||',FO.order_sduk),concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK),concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK))) AS id,
  TREF.UPS_ORDER_NUMBER As UPSOrderNumber,
  TREF.SOURCE_SYSTEM_KEY As SourceSystemKey,
  TREF.SHIPUNIT_ID As LOAD_ID,
  TREF.LOAD_ID As ShipUnitId,
  TREF.REFERENCE_TYPE As ReferenceType,
  TREF.REFERENCE_VALUE As ReferenceValue,
  TREF.REFERENCE_LEVEL As ReferenceLevel,
  concat(FO.source_system_key,'||',FO.order_sduk) as ORDER_SDUK,
  concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK) as REFERENCE_SDUK, 
  concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK,
  0 is_deleted
 FROM {fact_order}  FO  
  INNER JOIN delta_fetch_tv FTV on (FO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER)
  JOIN {fact_transportation} FTTR  ON       
         (CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FO.SOURCE_SYSTEM_KEY)  ELSE FTTR.SOURCE_SYSTEM_KEY END = FO.SOURCE_SYSTEM_KEY  --10/25/2021     
      AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = FO.UPS_ORDER_NUMBER)   --10/25/2021
  JOIN {fact_transportation_references} TREF ON FTTR.UPS_ORDER_NUMBER = TREF.UPS_ORDER_NUMBER AND FTTR.SOURCE_SYSTEM_KEY = TREF.SOURCE_SYSTEM_KEY --10/25/2021
  AND TREF.LOAD_ID = FTTR.LOAD_ID
  LEFT JOIN {map_multileg_customer} MLC                                                                         --version CH1.1
             ON TREF.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND TREF.CLIENT_SDUK = MLC.CustomerAccountNumber           --version CH1.1
  WHERE FTTR.SOURCE_SYSTEM_KEY = 1011 
  AND MLC.is_Multileg = 'Y' AND TREF.ATTRIBUTE4 IS NOT NULL AND TREF.UPS_ORDER_NUMBER = TREF.ATTRIBUTE4 --version CH1.1

UNION
  
SELECT distinct
    md5(concat_ws(',',TREF.UPS_ORDER_NUMBER,TREF.SOURCE_SYSTEM_KEY,concat(FO.source_system_key,'||',FO.order_sduk),concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK),concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK))) AS id,
  TREF.UPS_ORDER_NUMBER As UPSOrderNumber,
  TREF.SOURCE_SYSTEM_KEY As SourceSystemKey,
  TREF.SHIPUNIT_ID As LOAD_ID,
  TREF.LOAD_ID As ShipUnitId,
  TREF.REFERENCE_TYPE As ReferenceType,
  TREF.REFERENCE_VALUE As ReferenceValue,
  TREF.REFERENCE_LEVEL As ReferenceLevel,
  concat(FO.source_system_key,'||',FO.order_sduk) as ORDER_SDUK,
  concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK) as REFERENCE_SDUK, 
  concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK,
  0 is_deleted
 FROM {fact_order}  FO  
  INNER JOIN delta_fetch_tv FTV on (FO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER)
  JOIN {fact_transportation} FTTR  ON       
         (CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FO.SOURCE_SYSTEM_KEY)  ELSE FTTR.SOURCE_SYSTEM_KEY END = FO.SOURCE_SYSTEM_KEY  --10/25/2021     
      AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = FO.UPS_ORDER_NUMBER)   --10/25/2021
  JOIN {fact_transportation_references} TREF ON FTTR.UPS_ORDER_NUMBER = TREF.UPS_ORDER_NUMBER AND FTTR.SOURCE_SYSTEM_KEY = TREF.SOURCE_SYSTEM_KEY --10/25/2021
  AND TREF.LOAD_ID = FTTR.LOAD_ID
  LEFT JOIN {map_multileg_customer} MLC                                                                         --version CH1.1
             ON TREF.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND TREF.CLIENT_SDUK = MLC.CustomerAccountNumber           --version CH1.1
  WHERE FTTR.SOURCE_SYSTEM_KEY = 1011 
  AND MLC.is_Multileg = 'Y' AND TREF.ATTRIBUTE4 IS NULL --version CH1.1
            ------------------------------------------------END CR_1026 Dechra Changes----------------------------------------------------
--T0.3 Start
UNION

  SELECT distinct
    md5(concat_ws(',',TREF.UPS_ORDER_NUMBER,TREF.SOURCE_SYSTEM_KEY,concat(FO.source_system_key,'||',FO.order_sduk),concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK),concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK))) AS id,
  TREF.UPS_ORDER_NUMBER As UPSOrderNumber,
  TREF.SOURCE_SYSTEM_KEY As SourceSystemKey,
  TREF.SHIPUNIT_ID As LOAD_ID,
  TREF.LOAD_ID As ShipUnitId,
  TREF.REFERENCE_TYPE As ReferenceType,
  TREF.REFERENCE_VALUE As ReferenceValue,
  TREF.REFERENCE_LEVEL As ReferenceLevel,
  concat(FO.source_system_key,'||',FO.order_sduk) as ORDER_SDUK,
  concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK) as REFERENCE_SDUK, 
  concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK,
  0 is_deleted
 FROM {fact_order}  FO  
INNER JOIN delta_fetch_tv FTV on (FO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER)
JOIN {fact_transportation} FTTR  ON       
--         (CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  
--        THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FO.SOURCE_SYSTEM_KEY)  ELSE FTTR.SOURCE_SYSTEM_KEY END = FO.SOURCE_SYSTEM_KEY
--      AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY' and upper(Fttr.CNSLDTD_SHIPMENT_FLAG) = 'TRUE'
      (FTTR.SOURCE_SYSTEM_KEY = 1011  
      AND upper(FTTR.CNSLDTD_SHIPMENT_FLAG) = 'TRUE'
			AND FO.SOURCE_SYSTEM_KEY = 1016 
      AND length(FO.PICKUP_NO) > 1 
      AND FTTR.UPS_WMS_ORDER_NUMBER = FO.PICKUP_NO)  --10/25/2021
  JOIN {fact_transportation_references} TREF ON FTTR.UPS_ORDER_NUMBER = TREF.UPS_ORDER_NUMBER AND FTTR.SOURCE_SYSTEM_KEY = TREF.SOURCE_SYSTEM_KEY --10/25/2021
  AND TREF.LOAD_ID = FTTR.LOAD_ID
            ) 
--T0.3 End                       
Select * from final where SourceSystemKey in {source_system_key} --T0.2
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    #schema = 'sc360_gold_test'
    table_name = 'digital_summary_transportation_references'
    target_table = f'{schema}.{table_name}'
    source = f'{hwm_reference}'
    ################################################################################################

    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    #logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_transportation_references' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################

    try:
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        ##hwm changes added c0.4  -- start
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
        ##hwm changes added c0.4  -- end
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################
        
        ##############################Delta##############################################################
        delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################

        ##################################################################################################
        check_load = spark.sql(get_check_load_query(hwm)).count()
        ##################################################################################################
        if check_load>0:
            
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
            primary_keys = ['SourceSystemKey','UPSOrderNumber','ORDER_SDUK','REFERENCE_SDUK','TRANSPORTATION_SDUK']
            logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                    
            ## Partition information
            partition_keys_value_string = unique_partitions
            logger.info(f'partition_key_string: {partition_keys_value_string}')
            ##################################################################################################

            logger.debug("Adding audit columns")
            src_df = add_audit_columns(src_df, '00',datetime.now(),datetime.now())

            ############################ SCD1 processing #####################################################
            logger.info(f'Merging to delta table : {target_table}')

            mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
            logger.info(f'Merging to delta table finished: {target_table}')
            ##################################################################################################
        else:
            logger.info('Nothing to process')       

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,'00')
        logger.info(res)
        
        ## Audit success
        audit_result['status'] = 'success'
        # purge_clause = f"ActivityDate < current_date-({days_back}+10)"
        # audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)  
                        
        logger.info('Process finished successfully.')  
        #optimize
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")
        
        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added updating is_processed flag c0.4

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
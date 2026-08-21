# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b></br>
# MAGIC v0.1  Healthcare Migiration Team </br>

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "/svs-main/ups-scs-sail/Databricks/sc360_uc/includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "/svs-main/ups-scs-sail/Databricks/sc360_uc/includes/common_udfs"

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

dbutils.widgets.text("summary_ctp_override_hwm", "","")
dbutils.widgets.get("summary_ctp_override_hwm")
override_hwm = getArgument("summary_ctp_override_hwm").strip()
logger.debug("summary_ctp_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)


dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("hwm_reference", "","")
dbutils.widgets.get("hwm_reference")
hwm_reference = getArgument("hwm_reference").strip()
logger.debug("hwm_reference: " + hwm_reference)

##hwm changes added C5.0 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added C5.0 --end

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
	select 
 		distinct md5(concat_ws(',', FO.SOURCE_SYSTEM_KEY, FO.UPS_ORDER_NUMBER, FO.CLIENT_SDUK, 
   									parcels.UPSORDERNUMBER)) AS id
 		,fo.SOURCE_SYSTEM_KEY as SourceSystemKey
        ,fo.UPS_ORDER_NUMBER as UPSOrderNumber
        ,fo.CLIENT_SDUK
        ,fo.IS_INBOUND
        ,parcels.UPSORDERNUMBER as TRACKING_NUMBER
        ,Max(parcels.milestoneStatus) as TRACKING_NUMBER_milestone
        ,Max(ttm.TransactionTypeId) as TransactionTypeId
        ,Max(ttm.TransactionTypeName) as TransactionTypeName
        ,CASE WHEN Max(fo.is_deleted) = 1 or Max(fs.is_deleted) = 1 or Max(parcels.is_deleted) = 1 THEN 1 
        	ELSE 0 END as is_deleted
        ,Max(act.dl_update_timestamp) as MaxActivityDate
    from {fact_order} fo
    join {fact_shipment} fs
        on fs.UPS_ORDER_NUMBER = fo.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
    join {digital_summary_orders} parcels
        on parcels.UPSORDERNUMBER = fs.TRACKING_NUMBER and parcels.SOURCESYSTEMKEY = 1024
    left join {digital_summary_milestone_activity} act
        on act.sourcesystemkey = 1024 and act.upsorderNumber = parcels.UPSORDERNUMBER
		    and act.AccountId = parcels.AccountId and act.is_deleted = 0
    LEFT JOIN {map_transactiontype_milestone} TTM 
        ON fo.IS_INBOUND = TTM.IS_INBOUND 
            AND fo.IS_INTERNATIONAL = TTM.IS_INTERNATIONAL 
            AND fo.IS_MANAGED = TTM.IS_MANAGED
            AND (CASE WHEN fo.SOURCE_SYSTEM_KEY in (1000, 1020)
                        THEN TTM.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY 
                        ELSE TTM.SOURCE_SYSTEM_KEY is null END)
            AND TTM.is_semi_orchestrated = 1
    where fo.IS_MANAGED != 1
        and fo.is_deleted = 0 and fs.is_deleted = 0 and parcels.is_deleted = 0
        and fo.onboarded_customer_flag = 1
        and fo.SOURCE_SYSTEM_KEY in {source_system_key}
        and fo.source_system_key not in (1011, 1022, 1024)
        and parcels.DateTimeReceived > date(fo.ORDER_PLACED_DATE) - 7
        and substr(parcels.UPSORDERNUMBER, 3, 6) = parcels.Account_number
        and (fo.dl_update_timestamp >= '{hwm}' or fs.dl_update_timestamp >= '{hwm}' or parcels.dl_update_timestamp >= '{hwm}')
    group by fo.UPS_ORDER_NUMBER, fo.CLIENT_SDUK, fo.SOURCE_SYSTEM_KEY, fo.IS_INBOUND, parcels.UPSORDERNUMBER

    UNION
    select 
 		distinct md5(concat_ws(',', FO.SOURCE_SYSTEM_KEY, FO.UPS_ORDER_NUMBER, parcels.UPSORDERNUMBER)) AS id
 		,fo.SOURCE_SYSTEM_KEY as SourceSystemKey
        ,fo.UPS_ORDER_NUMBER as UPSOrderNumber
        ,null as CLIENT_SDUK
        ,fo.IS_INBOUND
        ,parcels.UPSORDERNUMBER as TRACKING_NUMBER
        ,Max(parcels.milestoneStatus) as TRACKING_NUMBER_milestone
        ,Max(ttm.TransactionTypeId) as TransactionTypeId
        ,Max(ttm.TransactionTypeName) as TransactionTypeName
        ,CASE WHEN Max(fo.is_deleted) = 1 or Max(fs.is_deleted) = 1 or Max(parcels.is_deleted) = 1 THEN 1 
        	ELSE 0 END as is_deleted
        ,Max(act.dl_update_timestamp) as MaxActivityDate
    from {fact_order_ps} fo
    join {fact_shipment_ps} fs
        on fs.UPS_ORDER_NUMBER = fo.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
    join {digital_summary_orders} parcels
        on parcels.UPSORDERNUMBER = fs.TRACKING_NUMBER and parcels.SOURCESYSTEMKEY = 1024
    left join {digital_summary_milestone_activity} act
        on act.sourcesystemkey = 1024 and act.upsorderNumber = parcels.UPSORDERNUMBER
		    and act.AccountId = parcels.AccountId and act.is_deleted = 0
    LEFT JOIN {map_transactiontype_milestone} TTM 
        ON fo.IS_INBOUND = TTM.IS_INBOUND 
            AND fo.IS_INTERNATIONAL=TTM.IS_INTERNATIONAL 
            AND fo.IS_MANAGED=TTM.IS_MANAGED
            AND (CASE WHEN fo.SOURCE_SYSTEM_KEY in (1002) 
                        THEN TTM.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY 
                        ELSE TTM.SOURCE_SYSTEM_KEY is null END)
            AND TTM.is_semi_orchestrated = 1
    where fo.is_deleted = 0 and fs.is_deleted = 0 and parcels.is_deleted = 0
        and fo.onboarded_customer_flag = 1
        and fo.SOURCE_SYSTEM_KEY in {source_system_key}
        and fo.SOURCE_SYSTEM_KEY = 1002
        and fo.source_system_key not in (1011, 1022, 1024)
        and parcels.DateTimeReceived > date(fo.ORDER_PLACED_DATE) - 7
        and substr(parcels.UPSORDERNUMBER, 3, 6) = parcels.Account_number
        and (fo.dl_update_timestamp >= '{hwm}' or fs.dl_update_timestamp >= '{hwm}' or parcels.dl_update_timestamp >= '{hwm}')
    group by fo.UPS_ORDER_NUMBER, fo.SOURCE_SYSTEM_KEY, fo.IS_INBOUND, parcels.UPSORDERNUMBER
        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'digital_summary_smallpack_orch'
    target_table = f'{schema}.{table_name}'
    source = f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_ctp' ####Notebook name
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
            existing_gold_hwm = get_hwm(source,table_name)
            hwm = existing_gold_hwm
        ##hwm changes added c5.0  -- end 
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
        
        logger.info(f'Reading source data...')
        src_df = spark.sql(source_query)
     
        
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
        partition_keys_value_string = ('t.SourceSystemKey in {source_system_key} and ').format(source_system_key=source_system_key)
        logger.info(f'partition_key_string: {partition_keys_value_string}') #v9.0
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
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        ## Audit success
        #purge_clause = f"sourcesystemkey in {source_system_key} and DateTimeReceived < current_date-({days_back}+10)" 
        #audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)
        #audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')

        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added updating is_processed flag c5.0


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
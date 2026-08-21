# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>         :</br>
# MAGIC <b>Author </b>          :CW000003356@ups.com - Manikanta vema</br>
# MAGIC <b> version 1.0   </b>  :This notebook is to load FACT_CYCLE_COUNT_SCHEDULED.</br>

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

# DBTITLE 1,Importing softeon common variables
# MAGIC %run "../../includes/common_variables_softeon"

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

dbutils.widgets.text("silver_fact_cycle_count_scheduled_override_hwm", "","")
dbutils.widgets.get("silver_fact_cycle_count_scheduled_override_hwm")
override_hwm = getArgument("silver_fact_cycle_count_scheduled_override_hwm").strip()
logger.debug("silver_fact_cycle_count_scheduled_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)



# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
SELECT
	 1032 SOURCE_SYSTEM_KEY
	,cast(cg.SCHEDULE_NO as string)SCHEDULE_NO
	,cg.SEQ_NO
	,cast(cg.SCHEDULE_TYPE as string)SCHEDULE_TYPE
	,cast(cg.COMPANY_NO as string)COMPANY_NO
	,cast(cg.SKU as string)SKU
	,cast(cg.LOC_SKU_FLAG as string)LOC_SKU_FLAG
	,cast(cg.AISLE as string)AISLE
	,cast(cg.ROW_ID as string)ROW_ID
	,cast(cg.TIER as string)TIER
	,cast(cg.PALLET_ID as string)PALLET_ID
	,cast(cg.LOT_NO1 as string)LOT_NO1
	,cast(cg.RECOUNT_FLAG as string)RECOUNT_FLAG
	,cast(cg.STATUS_CD as string)STATUS_CD
	,cg.GROUP_ID
	,cg.CURR_PRIORITY
	,cast(cg.SOURCE_EVENT_ID as string)SOURCE_EVENT_ID
	,cast(cg.CCNT_USER_GRP as string)CCNT_USER_GRP
	,cg.CCNT_USER_GRP_ACCESS_LVL
	,cast(cg.EMER_REASON_CD_TYPE as string)EMER_REASON_CD_TYPE
	,cast(cg.EMER_REASON_CD as string)EMER_REASON_CD
	,CAST(cs.CLOSED_BY as string)CLOSED_BY
	--,CAST(cs.CLOSED_TSTAMP as TIMESTAMP) CLOSED_DATE
     ,CAST(substr(cs.CLOSED_TSTAMP from 1 for 23) as timestamp) as CLOSED_DATE

	--,from_utc_timestamp(cs.CLOSED_TSTAMP ,'+00:00')UTC_CLOSED_DATE
      ,CAST(cs.CLOSED_TSTAMP AS TIMESTAMP) AS UTC_CLOSED_DATE

    
	--,CAST(cs.CLOSED_TSTAMP as TIMESTAMP) LOFST_CLOSED_DATE
    ,CAST(cs.CLOSED_TSTAMP AS TIMESTAMP) AS LOFST_CLOSED_DATE

	,cast(cg.CREATE_USER as string) CREATE_USER
	--,CAST(cg.CREATE_TSTAMP as TIMESTAMP) CREATE_DATE
    ,CAST(substr(cg.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATE_DATE

	--,from_utc_timestamp(cg.CREATE_TSTAMP ,'+00:00') UTC_CREATE_DATE
    ,CAST(cg.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATE_DATE

	--,CAST(cg.CREATE_TSTAMP as TIMESTAMP) LOFST_CREATE_DATE
    ,CAST(cg.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATE_DATE


	--SDUK
	,cast(concat(cg.WHSE_ID ,'||',cg.BLDG_ID)as string ) WAREHOUSE_SDUK -- TO BE USED TO MAP WAREHOUSE_KEY
,CAST(cg.COMPANY_NO as string) CLIENT_SDUK
,CAST(concat(cg.COMPANY_NO,'||',cg.SKU) as string) ITEM_SDUK -- TO BE USED TO MAP ITEM_KEY
	,CAST(concat(cg.WHSE_ID,cg.BLDG_ID,cg.SCHEDULE_NO,cg.SEQ_NO) as string)CYCLE_COUNT_SCHEDULED_SDUK

	,cg.dl_update_timestamp
    ,nvl(greatest(cg.is_deleted,cs.is_deleted),0) as is_deleted

from {SFTAPAC2_CCNT_GEN} cg 
	left outer join {SFTAPAC2_CCNT_SCHEDULE} cs
		on (cs.WHSE_ID=cg.WHSE_ID)
			and (cs.BLDG_ID=cg.BLDG_ID)
			and (cs.SCHEDULE_NO=cg.SCHEDULE_NO)


WHERE cg.dl_update_timestamp >= '{hwm}' or cs.dl_update_timestamp >= '{hwm}'
        """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_cycle_count_scheduled'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_cycle_count_scheduled' ####Notebook name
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
        
        
        
        ############################ GET source partitions ###############################################
        part_key = ''
        ##################################################################################################
        

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key)

        logger.info('Reading source data...')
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
        primary_keys = ['SOURCE_SYSTEM_KEY','CYCLE_COUNT_SCHEDULED_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1032 and '
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        
        #optimize
#         optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1032')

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

# MAGIC %sql select count(*) from sc360_silver.fact_cycle_count_scheduled where SOURCE_SYSTEM_KEY=1032
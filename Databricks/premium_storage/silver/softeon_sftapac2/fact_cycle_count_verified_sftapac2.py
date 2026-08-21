# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Murugesha M cw000003329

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

dbutils.widgets.text("silver_fact_cycle_count_verified_override_hwm", "","")
dbutils.widgets.get("silver_fact_cycle_count_verified_override_hwm")
override_hwm = getArgument("silver_fact_cycle_count_verified_override_hwm").strip()
logger.debug("silver_fact_cycle_count_verified_override_hwm: " + override_hwm)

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
	, CAST(cv.SCHEDULE_NO as STRING) as SCHEDULE_NO 
	, cv.SEQ_NO
	, cv.VERIFY_SEQ_NO
	, CAST(cv.SCHEDULE_TYPE as STRING ) as SCHEDULE_TYPE 
	, CAST(cv.AISLE as STRING ) as AISLE 
	, CAST(cv.ROW_ID as STRING ) as ROW_ID 
	, CAST(cv.TIER as STRING ) as TIER 
	, CAST(cv.SYS_AISLE as STRING ) as SYS_AISLE 
	, CAST(cv.SYS_ROW_ID as STRING ) as SYS_ROW_ID 
	, CAST(cv.SYS_TIER as STRING ) as SYS_TIER 
	, CAST(cv.PALLET_ID as STRING) as PALLET_ID 
	, CAST(cv.COMPANY_NO as STRING ) as COMPANY_NO 
	, CAST(cv.SYS_COMPANY_NO as STRING ) as SYS_COMPANY_NO 
	, CAST(cv.SKU as STRING ) as SKU 
	, CAST(cv.SYS_SKU as STRING ) as SYS_SKU 
	, sp.MAT_COST
	, CAST(cv.LOT_NO as STRING ) as LOT_NO 
	, CAST(cv.SYS_LOT_NO as STRING ) as SYS_LOT_NO 
	, CAST(cv.UOM as STRING ) as UOM 
	, cv.SYS_ONHAND_QTY

    --, CAST(cv.COUNT_DATE1 AS TIMESTAMP) AS COUNT_DATE1 
    ,cast(substr(cv.COUNT_DATE1 from 1 for 23) as timestamp) as COUNT_DATE1
	--, from_utc_timestamp(cv.COUNT_DATE1, '+00:00')  AS UTC_COUNT_DATE1  
    ,CAST(cv.COUNT_DATE1 AS TIMESTAMP) AS UTC_COUNT_DATE1
	--, CAST(cv.COUNT_DATE1 AS TIMESTAMP)  AS LOFST_COUNT_DATE1
    ,CAST(cv.COUNT_DATE1 AS TIMESTAMP) AS LOFST_COUNT_DATE1

	, cv.NO_OF_LAYERS1
	, cv.CASES_PER_LAYER1
	, cv.FULL_CASES1
	, cv.UNITS_PER_CASE1
	, cv.PARTIAL_UNITS1
	, cv.ONHAND_QTY1
	, cv.CNT_PALLET_WT1

	--, CAST(cv.COUNT_DATE2 AS TIMESTAMP) AS COUNT_DATE2 
    ,cast(substr(cv.COUNT_DATE2 from 1 for 23) as timestamp) as COUNT_DATE2
	--, from_utc_timestamp(cv.COUNT_DATE2 , '+00:00') AS UTC_COUNT_DATE2
    ,CAST(cv.COUNT_DATE2 AS TIMESTAMP) AS UTC_COUNT_DATE2
	--, CAST(cv.COUNT_DATE2 AS TIMESTAMP)  AS LOFST_COUNT_DATE2 
    ,CAST(cv.COUNT_DATE2 AS TIMESTAMP) AS LOFST_COUNT_DATE2


	, cv.NO_OF_LAYERS2
	, cv.CASES_PER_LAYER2
	, cv.FULL_CASES2
	, cv.UNITS_PER_CASE2
	, cv.PARTIAL_UNITS2
	, cv.ONHAND_QTY2
	, cv.CNT_PALLET_WT2
	, cv.VARIANCE_QTY
	, CAST(cv.SKU_VARIANCE_FLAG as STRING ) AS SKU_VARIANCE_FLAG 
	, CAST(cv.LOC_VARIANCE_FLAG as STRING ) AS LOC_VARIANCE_FLAG 
	, CAST(cv.QTY_VARIANCE_FLAG as STRING ) AS QTY_VARIANCE_FLAG 
	, CAST(cv.REASON_CD as STRING ) AS REASON_CD 
	, CAST(cv.RECOUNT_FLAG as STRING ) AS RECOUNT_FLAG 
	, CAST(cv.VERIFY_TYPE as STRING ) AS VERIFY_TYPE 
	, CAST(cv.STATUS_CD as STRING ) AS STATUS_CD 
	, CAST(cv.VERIFIED_AS as STRING ) AS VERIFIED_AS 
	, CAST(cv.REF_PALLET_ID as STRING ) AS REF_PALLET_ID 
	, CAST(cv.MARK_FOR_ADJ as STRING ) AS MARK_FOR_ADJ 


	, CAST(cs.CLOSED_BY as STRING) AS CLOSED_BY 
	--, CAST(cs.CLOSED_TSTAMP AS TIMESTAMP) AS CLOSED_DATE 
    ,cast(substr(cs.CLOSED_TSTAMP from 1 for 23) as timestamp) as CLOSED_DATE
	--, from_utc_timestamp(cs.CLOSED_TSTAMP , '+00:00') AS UTC_CLOSED_DATE 
    ,CAST(cs.CLOSED_TSTAMP AS TIMESTAMP) AS UTC_CLOSED_DATE
	--, CAST(cs.CLOSED_TSTAMP AS TIMESTAMP)   AS LOFST_CLOSED_DATE
    ,CAST(cs.CLOSED_TSTAMP AS TIMESTAMP) AS LOFST_CLOSED_DATE

	, cast(cv.CREATE_USER as STRING ) AS CREATE_USER 
	--, CAST(cv.CREATE_TSTAMP AS TIMESTAMP) AS CREATE_DATE 
    ,cast(substr(cv.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATE_DATE
	--, from_utc_timestamp(cv.CREATE_TSTAMP,  '+00:00') AS UTC_CREATE_DATE 
    ,CAST(cv.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATE_DATE
	--, CAST(cv.CREATE_TSTAMP AS TIMESTAMP)  AS LOFST_CREATE_DATE 
    ,CAST(cv.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATE_DATE


	-- SDUK
	 , CAST(concat(cv.WHSE_ID ,' || ' ,cv.BLDG_ID) AS STRING) AS WAREHOUSE_SDUK  -- TO BE USED TO MAP WAREHOUSE_KEY
    , CAST(cv.COMPANY_NO AS STRING) AS CLIENT_SDUK
    , CAST(concat(cv.COMPANY_NO ,' || ' ,cv.SKU) AS STRING) AS ITEM_SDUK-- TO BE USED TO MAP ITEM_KEY
	, concat(CAST(cv.WHSE_ID AS STRING) , ' || ' , CAST(cv.BLDG_ID AS STRING) , ' || '
							, CAST(cv.SCHEDULE_NO AS STRING) , ' || ' , CAST(cv.SEQ_NO AS STRING) , ' || '
							, CAST(cv.VERIFY_SEQ_NO AS STRING)) AS CYCLE_COUNT_VERIFIED_SDUK
	
	, cv.DMLDATE
    
    ,nvl(greatest(cv.is_deleted,cs.is_deleted),0) as is_deleted
    
from {SFTAPAC2_CCNT_VERIFY} cv 
	left outer join {SFTAPAC2_CCNT_SCHEDULE} cs 
		on cs.WHSE_ID = cv.WHSE_ID
			and cs.BLDG_ID = cv.BLDG_ID
			and cs.SCHEDULE_NO = cv.SCHEDULE_NO
	left outer join {SFTAPAC2_SKU_PROFILE} sp 
		on sp.SKU = cv.SKU
			and sp.COMPANY_NO = cv.COMPANY_NO
            
      WHERE cv.dl_update_timestamp >= '{hwm}' OR cs.dl_update_timestamp>='{hwm}'
      
 
        """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_cycle_count_verified'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_cycle_count_verified_sftapac2' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','CYCLE_COUNT_VERIFIED_SDUK']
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

# MAGIC %sql select count(*) from sc360_silver.fact_cycle_count_verified where SOURCE_SYSTEM_KEY=1032
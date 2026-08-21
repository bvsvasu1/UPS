# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Jayaseeli Balraj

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

dbutils.widgets.text("silver_fact_task_mgr_override_hwm", "","")
dbutils.widgets.get("silver_fact_task_mgr_override_hwm")
override_hwm = getArgument("silver_fact_task_mgr_override_hwm").strip()
logger.debug("silver_fact_task_mgr_override_hwm: " + override_hwm)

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
         
           
with cte as
 (select rpl_req_id
from {SFTAPAC2_REPLENISHMENT_REQUEST}
where status_cd in ( '15','20'))
,cte_task as 
(
SELECT 
1032 SOURCE_SYSTEM_KEY,
CAST(b.task_id AS STRING) TASK_ID,
CAST(b.whse_id AS STRING) WHSE_ID,
CAST(TASK_DTL_SEQ AS STRING) TASK_DTL_SEQ,
CAST(a.status AS STRING) STATUS,
CAST(a.task_group AS STRING) TASK_GROUP,
--cast(task_date as timestamp ) TASK_DATE,
cast(substr(task_date from 1 for 23) as timestamp) as TASK_DATE,

--from_utc_timestamp(a.task_date,"+00:00") UTC_TASK_DATE,
CAST(a.task_date AS TIMESTAMP) AS UTC_TASK_DATE,

--CAST(a.task_date AS timestamp) LOFST_TASK_DATE,
CAST(a.task_date AS TIMESTAMP) AS LOFST_TASK_DATE,

--cast(a.last_skip_tstamp as timestamp ) LAST_SKIP_DATE,
cast(substr(a.last_skip_tstamp from 1 for 23) as timestamp) as LAST_SKIP_DATE,


--from_utc_timestamp(a.last_skip_tstamp,"+00:00") UTC_LAST_SKIP_DATE,
CAST(a.last_skip_tstamp AS TIMESTAMP) AS UTC_LAST_SKIP_DATE,

--CAST(a.last_skip_tstamp AS timestamp) LOFST_LAST_SKIP_DATE,
CAST(a.last_skip_tstamp AS TIMESTAMP) AS LOFST_LAST_SKIP_DATE,

CAST(b.task_Type AS STRING) task_Type,
CAST(b.bldg_id AS STRING) BLDG_ID,
CAST(a.task_ref_value5 AS STRING) TASK_REF_VALUE5,

b.TASK_UNIT_QTY,
b.COMPLETED_UNIT_QTY,
CAST(b.task_ref_type19 AS STRING) TASK_REF_TYPE19,
CAST(CONCAT(a.WHSE_ID ,' || ', a.BLDG_ID) AS STRING) WAREHOUSE_SDUK, 
CAST(b.COMPANY_NO AS STRING) CLIENT_SDUK,
CAST(CONCAT(b.COMPANY_NO , ' || ' , b.SKU )AS STRING) ITEM_SDUK,
CAST(CONCAT(b.task_id,'||',b.whse_id ,'||',b.TASK_DTL_SEQ )AS STRING) TASK_MGR_SDUK,
--CAST(a.CREATE_TSTAMP AS timestamp) CREATE_DATE,
cast(substr(a.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATE_DATE,

--from_utc_timestamp(a.CREATE_TSTAMP,"+00:00") UTC_CREATE_DATE,
CAST(a.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATE_DATE,

--CAST(b.MODIFY_TSTAMP AS timestamp) MODIFY_DATE,
cast(substr(b.MODIFY_TSTAMP from 1 for 23) as timestamp) as MODIFY_DATE,

case when cte.rpl_req_id is not null then 'Y' else 'N'end REPLENISHMENT_TASK_FLAG,
CASE WHEN B.DMLDATE>A.DMLDATE THEN b.DMLDATE ELSE A.DMLDATE END DML_DATE,
nvl(greatest(a.is_deleted, b.is_deleted),0) as is_deleted
from {SFTAPAC2_TASK_MGR_HDR} a
INNER JOIN {SFTAPAC2_TASK_MGR_DTL} b ON a.TASK_ID=b.TASK_ID AND a.WHSE_ID=b.WHSE_ID AND a.BLDG_ID=b.BLDG_ID
left join  cte on CAST(a.task_ref_value4 AS STRING)=CAST(cte.rpl_req_id AS STRING)
WHERE a.dl_update_timestamp  >= '{hwm}'
OR b.dl_update_timestamp  >= '{hwm}'

)
, FACT_TASK_MGR_STG_UPDT as (
SELECT  DISTINCT
FI.SOURCE_SYSTEM_KEY
,TASK_ID
,FI.WHSE_ID
,FI.BLDG_ID
,TASK_DTL_SEQ
,STATUS
,TASK_GROUP
,TASK_DATE
,UTC_TASK_DATE
,LOFST_TASK_DATE
,LAST_SKIP_DATE
,UTC_LAST_SKIP_DATE
,LOFST_LAST_SKIP_DATE
,TASK_TYPE
,TASK_REF_VALUE5
,TASK_UNIT_QTY
,COMPLETED_UNIT_QTY
,TASK_REF_TYPE19
,FI.WAREHOUSE_SDUK
,TASK_MGR_SDUK
,FI.CLIENT_SDUK
,FI.ITEM_SDUK
,FI.CREATE_DATE
,FI.MODIFY_DATE
,null AS CLIENT_KEY
--,ISNULL(C.CUSTOMERKEY,-1) CLIENT_KEY
,null AS ITEM_KEY
--,ISNULL(I.ITEM_KEY,-1) ITEM_KEY
,null AS WAREHOUSE_KEY
--,ISNULL(W.WAREHOUSE_KEY,-1) WAREHOUSE_KEY
,REPLENISHMENT_TASK_FLAG
,FI.UTC_CREATE_DATE
,FI.DML_DATE
,is_deleted
,cast(date_format(cast(FI.DML_DATE  as timestamp),'yyyyMMdd') as int) as DML_DATE_KEY
,ROW_NUMBER()OVER(PARTITION BY TASK_MGR_SDUK,SOURCE_SYSTEM_KEY ORDER BY TASK_MGR_SDUK,SOURCE_SYSTEM_KEY) as RN
 FROM cte_task FI

)
select 
S.SOURCE_SYSTEM_KEY
,S.TASK_ID
,S.WHSE_ID
,S.BLDG_ID
,S.TASK_DTL_SEQ
,S.STATUS
,S.TASK_GROUP
,S.TASK_DATE
,S.UTC_TASK_DATE
,S.LOFST_TASK_DATE
-- ,CONVERT(INT,CONVERT(VARCHAR,S.TASK_DATE,112))
,cast(date_format(cast(S.TASK_DATE  as timestamp),'yyyyMMdd') as int) as TASK_DATE_KEY
,S.LAST_SKIP_DATE
,S.UTC_LAST_SKIP_DATE
,S.LOFST_LAST_SKIP_DATE
-- ,CONVERT(INT,CONVERT(VARCHAR,S.LAST_SKIP_DATE,112))
,cast(date_format(cast(S.LAST_SKIP_DATE  as timestamp),'yyyyMMdd') as int) as LAST_SKIP_DATE_KEY
,S.TASK_TYPE
,S.TASK_REF_VALUE5
,S.TASK_UNIT_QTY
,S.COMPLETED_UNIT_QTY
,S.TASK_REF_TYPE19
,S.WAREHOUSE_SDUK
,S.TASK_MGR_SDUK
,S.WAREHOUSE_KEY
,S.CLIENT_SDUK
,S.CLIENT_KEY
,S.ITEM_SDUK
,S.ITEM_KEY
,S.CREATE_DATE
,cast(date_format(cast(S.CREATE_DATE  as timestamp),'yyyyMMdd') as int) as CREATE_DATE_KEY
,S.MODIFY_DATE
,cast(date_format(cast(S.MODIFY_DATE  as timestamp),'yyyyMMdd') as int) as MODIFY_DATE_KEY
,S.REPLENISHMENT_TASK_FLAG
,S.UTC_CREATE_DATE
,S.DML_DATE 
,S.DML_DATE_KEY 
,is_deleted
from FACT_TASK_MGR_STG_UPDT S where RN = 1

        """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')

    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_task_mgr'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################


    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_task_mgr' ####Notebook name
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
#         part_df =spark.sql(get_query_part(hwm,days_back))
#         check = part_df.first()
#         if check == None:
#             logger.info(f'Processed Skipped as no data to process.')
#             return
#         unique_partitions = partition_key_string(part_df,'["CREATION_DATE_KEY"]')
#         part_key = unique_partitions.replace('t.','')
#         logger.info(f'part_key: {part_key}')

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
        primary_keys = ['SOURCE_SYSTEM_KEY','TASK_MGR_SDUK']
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
        #optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1032')
        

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
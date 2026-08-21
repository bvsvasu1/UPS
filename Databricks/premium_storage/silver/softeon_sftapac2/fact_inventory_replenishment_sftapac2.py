# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Kalpana Mishra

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

dbutils.widgets.text("silver_fact_inventory_replenishment_override_hwm", "","")
dbutils.widgets.get("silver_fact_inventory_replenishment_override_hwm")
override_hwm = getArgument("silver_fact_inventory_replenishment_override_hwm").strip()
logger.debug("silver_fact_inventory_replenishment_override_hwm: " + override_hwm)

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
               WITH CTE AS
(select whse_id,bldg_id,task_id,CAST(task_ref_value4 AS STRING)  task_ref_value4,task_date
from {SFTAPAC2_TASK_MGR_HDR}
where task_ref_value4 <>' '
GROUP BY  whse_id,bldg_id,task_id,task_ref_value4 ,task_date
)
, FACT_INVENTORY_REPLENISHMENT_STG AS (
SELECT 
       1032 SOURCE_SYSTEM_KEY,
       CAST(RH.rpl_ref_id AS STRING) RPL_REF_ID,
       CAST(RD.FROM_PALLET_ID AS STRING) FROM_PALLET_ID,
       CAST(RD.BATCH_ID AS STRING) BATCH_ID,
       CAST(RH.bldg_id AS STRING) BLDG_ID,
       CAST(RH.WHSE_ID AS STRING) WHSE_ID,
       CAST(RD.RPL_REQ_ID AS STRING) RPL_REQ_ID,
       --CAST(pick_tstamp AS TIMESTAMP) PICK_DATE,
       cast(substr(pick_tstamp from 1 for 23) as timestamp) as PICK_DATE,
       --from_utc_timestamp(pick_tstamp, "+00:00") UTC_PICK_DATE,
       CAST(pick_tstamp AS TIMESTAMP) AS UTC_PICK_DATE,

       --CAST(pick_tstamp AS TIMESTAMP) LOFST_PICK_DATE,
       CAST(pick_tstamp AS TIMESTAMP) AS LOFST_PICK_DATE,

       pick_qty PICK_QUANTITY,
       CAST(RH.status_cd AS STRING) STATUS_CODE,
       CAST(RD.status_cd AS STRING) STATUS_CODE_DTL,
       --CAST(RH.create_tstamp AS TIMESTAMP) CREATION_DATE,
       CAST(substr(RH.create_tstamp from 1 for 23) as timestamp) as CREATION_DATE,

       --from_utc_timestamp(RH.create_tstamp, "+00:00") UTC_CREATION_DATE,
       CAST(RH.create_tstamp AS TIMESTAMP) AS UTC_CREATION_DATE,

      -- CAST(RH.create_tstamp AS TIMESTAMP) LOFST_CREATION_DATE,
       CAST(RH.create_tstamp AS TIMESTAMP) AS LOFST_CREATION_DATE,

       --CAST(RH.req_tstamp AS TIMESTAMP) RPL_REQUEST_DATE,
       CAST(substr(RH.req_tstamp from 1 for 23) as timestamp) as RPL_REQUEST_DATE,

       --from_utc_timestamp(rh.req_tstamp, "+00:00") UTC_RPL_REQUEST_DATE,
       CAST(rh.req_tstamp AS TIMESTAMP) AS UTC_RPL_REQUEST_DATE,

       
       --CAST(RH.req_tstamp AS TIMESTAMP) LOFST_RPL_REQUEST_DATE,
       CAST(RH.req_tstamp AS TIMESTAMP) AS LOFST_RPL_REQUEST_DATE,


       CAST(RH.GROUP_ID AS STRING) GROUP_ID,
       CAST(RD.PICK_USER AS STRING) PICK_USER,
       --CAST(RD.DELV_TSTAMP AS TIMESTAMP) DELV_DATE,
       CAST(substr(RD.DELV_TSTAMP from 1 for 23) as timestamp) as DELV_DATE,

       --from_utc_timestamp(RD.DELV_TSTAMP, "+00:00") UTC_DELV_DATE,
       CAST(RD.DELV_TSTAMP AS TIMESTAMP) AS UTC_DELV_DATE,

       --CAST(RD.DELV_TSTAMP AS TIMESTAMP) LOFST_DELV_DATE,
       CAST(RD.DELV_TSTAMP AS TIMESTAMP) AS LOFST_DELV_DATE,

       CAST(RH.AISLE AS STRING) AISLE,
       CAST(RH.ROW_ID AS STRING) ROW_ID,
       CAST(RH.TIER AS STRING) TIER,

       CAST(RH.COMPANY_NO AS STRING) CLIENT_SDUK,
       CAST(CONCAT(RH.WHSE_ID ,' || ', RH.BLDG_ID) AS STRING) WAREHOUSE_SDUK,
       CAST(CONCAT(RH.COMPANY_NO , ' || ' , RH.SKU)  AS STRING) ITEM_SDUK,
       CONCAT( CAST(RH.RPL_REQ_ID AS STRING) ,  CAST(NVL(RD.RPL_REQ_ID, '') AS STRING) , NVL(CONCAT('||', CAST(RD.SEQ_NO AS STRING)), '' ) ) INVENTORY_REPLENISHMENT_SDUK,
       CAST(RH.rpl_ref_id AS STRING) REPLENISHMENT_SDUK, 
       CAST(CTE.TASK_ID AS STRING) TASK_ID,
       --CAST(CTE.TASK_DATE AS TIMESTAMP) TASK_DATE,
       cast(substr(CTE.TASK_DATE from 1 for 23) as timestamp) as TASK_DATE,

       --from_utc_timestamp(CTE.TASK_DATE, "+00:00") UTC_TASK_DATE,
       CAST(CTE.TASK_DATE AS TIMESTAMP) AS UTC_TASK_DATE,

       CASE WHEN RH.DMLDATE > RD.DMLDATE THEN RD.DMLDATE ELSE RH.DMLDATE END AS DML_DATE
from 
{SFTAPAC2_REPLENISHMENT_REQUEST} RH
LEFT JOIN {SFTAPAC2_REPLENISHMENT_REQUEST_DTL} RD
             ON RD.RPL_REQ_ID=RH.RPL_REQ_ID
       LEFT JOIN CTE 
             ON CTE.task_ref_value4 = CAST(RD.RPL_REQ_ID AS STRING)
WHERE RD.dl_update_timestamp  >= '{hwm}'
  OR RH.dl_update_timestamp  >= '{hwm}'
  )
  SELECT DISTINCT
	 FI.SOURCE_SYSTEM_KEY
	,RPL_REF_ID
	,FROM_PALLET_ID
	,FI.BATCH_ID
	,FI.BLDG_ID
	,FI.WHSE_ID
	,FI.RPL_REQ_ID
	,PICK_DATE
	,UTC_PICK_DATE
	,LOFST_PICK_DATE
	,PICK_QUANTITY
	,STATUS_CODE
	,STATUS_CODE_DTL
	,CREATION_DATE
	,UTC_CREATION_DATE
	,LOFST_CREATION_DATE
	,RPL_REQUEST_DATE
	,UTC_RPL_REQUEST_DATE
	,LOFST_RPL_REQUEST_DATE
	,FI.GROUP_ID
	,FI.PICK_USER
	,FI.DELV_DATE
	,FI.UTC_DELV_DATE
	,FI.LOFST_DELV_DATE
	,FI.AISLE
	,FI.ROW_ID
	,FI.TIER

	,REPLENISHMENT_SDUK
	,INVENTORY_REPLENISHMENT_SDUK
	,CLIENT_SDUK
	,FI.WAREHOUSE_SDUK
	,FI.ITEM_SDUK
	,NULL AS CLIENT_KEY
	,NULL AS ITEM_KEY
	,NULL AS WAREHOUSE_KEY
	,FI.TASK_ID
	,TASK_DATE
	,UTC_TASK_DATE
	,FI.DML_DATE
	,CAST(date_format(CAST(FI.PICK_DATE AS timestamp),'yyyyMMdd') AS INT) AS PICK_DATE_KEY
    ,hour(CAST(FI.PICK_DATE AS timestamp)) AS PICK_TIME_KEY
    ,CAST(date_format(CAST(FI.CREATION_DATE AS timestamp),'yyyyMMdd') AS INT) AS CREATION_DATE_KEY
    ,hour(CAST(FI.CREATION_DATE AS timestamp)) AS CREATION_TIME_KEY 
    ,CAST(date_format(CAST(FI.RPL_REQUEST_DATE AS timestamp),'yyyyMMdd') AS INT) AS RPL_REQUEST_DATE_KEY 
    ,hour(CAST(FI.RPL_REQUEST_DATE AS timestamp)) AS RPL_REQUEST_TIME_KEY 
	,CAST(date_format(CAST(FI.DML_DATE AS timestamp),'yyyyMMdd') AS INT) AS DML_DATE_KEY
FROM FACT_INVENTORY_REPLENISHMENT_STG FI

        """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')

    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_inventory_replenishment'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################


    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_inventory_replenishment' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','INVENTORY_REPLENISHMENT_SDUK']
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

# MAGIC %sql select count(*) from sc360_silver.fact_inventory_replenishment where SOURCE_SYSTEM_KEY=1032
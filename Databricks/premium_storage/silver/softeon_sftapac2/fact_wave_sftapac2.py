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

dbutils.widgets.text("silver_fact_wave_override_hwm", "","")
dbutils.widgets.get("silver_fact_wave_override_hwm")
override_hwm = getArgument("silver_fact_wave_override_hwm").strip()
logger.debug("silver_fact_wave_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)


# COMMAND ----------

def FACT_WAVE_STG_UPDT(hwm):
    query = """


        CREATE OR REPLACE TEMP VIEW  FACT_WAVE_STG_UPDT AS
        WITH cte_failedwaves
         AS (
            -- Failed wave at time of creation
            SELECT ori.company_no,
                   wg.whse_id,
                   ori.bldg_id,
                   wg.work_grp,
                   'C' as failed_wave,
                    nvl(wg.is_deleted,0) AS is_deleted
            FROM   {SFTAPAC2_ORDER_RELEASE_INSTANCE} ori 
            INNER JOIN {SFTAPAC2_WHSE_BLDG} bd 
                           ON bd.whse_id = ori.whse_id
                              AND bd.bldg_id = ori.bldg_id
            INNER JOIN {SFTAPAC2_WORK_GROUP} wg  
                           ON wg.ord_rel_instance = ori.instance_id
                              AND wg.whse_id = bd.whse_id
                              AND wg.bldg_id = bd.bldg_id
            WHERE  ori.status > 0
                   AND ori.status <= 50
                   AND wg.status > 0
                   AND wg.status < 20
                   AND EXISTS (SELECT 'x'
                               FROM   {SFTAPAC2_ORDER_HEADER} oh 
                               WHERE  oh.whse_id = ori.whse_id
                                      AND oh.bldg_id = ori.bldg_id
                                      AND oh.ord_rel_instance > ' '
                                      AND oh.ord_rel_instance = Cast(
                                          ori.instance_id AS
                                          VARCHAR(100)))
             UNION
             -- Failed wave at time of launch
             SELECT wl.company_no,
                    wl.whse_id,
                    wl.bldg_id,
                    wl.work_grp,
                    'L' as failed_wave,
                     nvl(wg.is_deleted,0) AS is_deleted
             FROM   {SFTAPAC2_WAVE_LAUNCH_INSTANCE} wl 
                    INNER JOIN {SFTAPAC2_WORK_GROUP} wg 
                            ON wg.work_grp = wl.work_grp
                               AND wg.bldg_id = wl.bldg_id
             WHERE  wl.status = 20
                    AND wg.status > 0
                    AND wg.status <= 30)
          , FACT_WAVE_STG as (
    SELECT 1032
           SOURCE_SYSTEM_KEY,
           CAST(a.whse_id AS STRING)                                   WHSE_ID,
           CAST(a.bldg_id AS STRING)                                   BLDG_ID,
           CAST(a.work_grp AS STRING)                                  WAVE_NUMBER
           ,
           CAST(nvl(b.company_no, fv.company_no) AS STRING)
           COMPANY_NO,
           CAST(a.status AS STRING)                                    STATUS,
           CAST(b.status AS STRING)                                    HDR_STATUS,
           CAST(b.work_grp2 AS STRING)                                 PICK_ROUTE,
           CAST(c.pick_complete_flag AS STRING)
           PICK_COMPLETE_FLAG,
           c.auth_pick_qty AUTH_PICK_QTY,
           c.pick_qty   PICK_QTY,
           CAST(C.work_line_no AS STRING) WORK_LINE_NO,
           CAST(CONCAT(a.whse_id , ' || ' , a.bldg_id) AS STRING) WAREHOUSE_SDUK,
           CAST(nvl(b.company_no, fv.company_no) AS STRING)         CLIENT_SDUK,
           --CAST(a.create_tstamp AS TIMESTAMP) CREATE_DATE,
           cast(substr(a.create_tstamp from 1 for 23) as timestamp) as CREATE_DATE,

           --from_utc_timestamp(a.create_tstamp, "+00:00") UTC_CREATE_DATE,
           CAST(a.create_tstamp AS TIMESTAMP) AS UTC_CREATE_DATE,

           --Cast(a.create_tstamp AS TIMESTAMP) LOFST_CREATE_DATE,
           CAST(a.create_tstamp AS TIMESTAMP) AS LOFST_CREATE_DATE,

           --CAST(a.modify_tstamp AS TIMESTAMP) MODIFY_DATE,
           CAST(substr(a.modify_tstamp from 1 for 23) as timestamp) as MODIFY_DATE,

           
           --from_utc_timestamp(a.modify_tstamp, "+00:00") UTC_MODIFY_DATE,
           CAST(a.modify_tstamp AS TIMESTAMP) AS UTC_MODIFY_DATE,

           --Cast(a.modify_tstamp AS TIMESTAMP) LOFST_MODIFY_DATE,
           CAST(a.modify_tstamp AS TIMESTAMP) AS LOFST_MODIFY_DATE,

           CASE
             WHEN fv.failed_wave = 'C' THEN CAST(CONCAT(a.whse_id , ' || ' ,
                                                             a.work_grp) AS STRING)
             ELSE CONCAT(CAST(CONCAT(a.whse_id ,' || ', a.work_grp ,'||', b.work_grp2) AS STRING)
                  , '||' , CAST(c.work_line_no AS STRING))
           END                                                           WAVE_SDUK,
           CASE
             WHEN fv.failed_wave IS NULL THEN 'N'
             ELSE fv.failed_wave
           END
           FAILED_WAVE_FLAG,
           CAST(CONCAT(c.company_no , ' || ' , c.sku) AS STRING)               ITEM_SDUK,
           CAST(b.work_grp2_type AS STRING) WORK_GRP2_TYPE,
           nvl(greatest(wg.is_deleted, A.is_deleted, b.is_deleted, c.is_deleted),0) as is_deleted
    FROM   (SELECT wgh.whse_id,
                   wg.bldg_id,
                   wg.work_grp,
                   nvl(greatest(wgh.is_deleted, wgd.is_deleted, wg.is_deleted),0) as is_deleted
            FROM   {SFTAPAC2_WORK_GROUP} wg 
                   INNER JOIN {SFTAPAC2_WORK_GROUP2_HDR} wgh 
                           ON wgh.whse_id = wg.whse_id
                              AND wgh.bldg_id = wg.bldg_id
                              AND wgh.work_grp = wg.work_grp
                   INNER JOIN {SFTAPAC2_WORK_GROUP2_DTL} wgd 
                           ON wgd.whse_id = wgh.whse_id
                              AND wgd.work_grp2 = wgh.work_grp2
                   INNER JOIN {SFTAPAC2_WHSE_BLDG} bd 
                           ON bd.whse_id = wg.whse_id
                              AND bd.bldg_id = wg.bldg_id
              WHERE  wg.dl_update_timestamp > '{hwm}'
                      OR wgh.dl_update_timestamp > '{hwm}'
            UNION
            SELECT whse_id,
                   bldg_id,
                   work_grp,
                   0 as is_deleted
            FROM   cte_failedwaves ) wg 
           INNER JOIN {SFTAPAC2_WORK_GROUP} A 
                   ON a.bldg_id = wg.bldg_id
                      AND a.whse_id = wg.whse_id
                      AND a.work_grp = wg.work_grp
           LEFT OUTER JOIN {SFTAPAC2_WORK_GROUP2_HDR} b 
                        ON b.whse_id = a.whse_id
                           AND b.bldg_id = a.bldg_id
                           AND b.work_grp = a.work_grp
           LEFT OUTER JOIN {SFTAPAC2_WORK_GROUP2_DTL} c 
                        ON c.whse_id = b.whse_id
                           AND c.work_grp2 = b.work_grp2
           LEFT OUTER JOIN cte_failedwaves fv 
                        ON fv.bldg_id = a.bldg_id
                           AND fv.whse_id = a.whse_id
                           AND fv.work_grp = a.work_grp
                           )
    ,      FACT_WAVE_STG_UPDT as (                  
    SELECT DISTINCT
    FI.SOURCE_SYSTEM_KEY
    ,FI.WHSE_ID
    ,FI.BLDG_ID
    ,FI.COMPANY_NO
    ,WAVE_NUMBER
    ,STATUS
    ,HDR_STATUS
    ,PICK_ROUTE
    ,PICK_COMPLETE_FLAG
    ,AUTH_PICK_QTY
    ,PICK_QTY
    ,WORK_LINE_NO
    ,FI.WAREHOUSE_SDUK
    ,WAVE_SDUK
    ,FAILED_WAVE_FLAG
    ,FI.CLIENT_SDUK
    ,FI.ITEM_SDUK
    ,FI.WORK_GRP2_TYPE
    ,FI.CREATE_DATE
    ,FI.UTC_CREATE_DATE
    ,FI.LOFST_CREATE_DATE
    ,FI.MODIFY_DATE
    ,FI.UTC_MODIFY_DATE
    ,FI.LOFST_MODIFY_DATE
    ,NULL AS CLIENT_KEY
    ,NULL AS WAREHOUSE_KEY
    ,NULL AS ITEM_KEY
    ,ROW_NUMBER() OVER (PARTITION BY WAVE_SDUK ORDER BY UTC_MODIFY_DATE) AS RW
    ,cast(date_format(cast(CREATE_DATE  as timestamp),'yyyymmdd') as int) as CREATE_DATE_KEY
    ,cast(date_format(cast(MODIFY_DATE  as timestamp),'yyyymmdd') as int) as MODIFY_DATE_KEY
    ,is_deleted
     FROM FACT_WAVE_STG  FI 
    --   LEFT JOIN sc360_silver_sftapac2.DIM_CUSTOMER  C ON FI.CLIENT_SDUK=C.CUSTOMER_ACCOUNT_SDUK AND FI.SOURCE_SYSTEM_KEY=C.SOURCE_SYSTEM_KEY 
    --   LEFT JOIN sc360_silver_sftapac2.DIM_WAREHOUSE W ON FI.WAREHOUSE_SDUK=W.WAREHOUSE_SDUK AND FI.SOURCE_SYSTEM_KEY=W.SOURCE_SYSTEM_KEY
    --   LEFT JOIN sc360_silver_sftapac2.DIM_ITEM I ON FI.ITEM_SDUK=I.ITEM_SDUK AND FI.SOURCE_SYSTEM_KEY=I.SOURCE_SYSTEM_KEY    
    )
    select 
    SOURCE_SYSTEM_KEY
    ,WHSE_ID
    ,BLDG_ID
    ,COMPANY_NO
    ,WAVE_NUMBER
    ,STATUS
    ,HDR_STATUS
    ,PICK_ROUTE
    ,PICK_COMPLETE_FLAG
    ,AUTH_PICK_QTY
    ,PICK_QTY
    ,WORK_LINE_NO
    ,WAREHOUSE_SDUK
    ,WAVE_SDUK
    ,WAREHOUSE_KEY
    ,CLIENT_SDUK
    ,CLIENT_KEY
    ,FAILED_WAVE_FLAG
    ,ITEM_SDUK
    ,ITEM_KEY
    ,WORK_GRP2_TYPE
    ,CREATE_DATE
    ,UTC_CREATE_DATE
    ,LOFST_CREATE_DATE
    ,CREATE_DATE_KEY
    ,MODIFY_DATE
    ,UTC_MODIFY_DATE
    ,LOFST_MODIFY_DATE
    ,MODIFY_DATE_KEY
    ,is_deleted
    from FACT_WAVE_STG_UPDT where RW = 1

    
    """.format(**source_tables_sftapac2, hwm = hwm)
    
    logger.debug("query : " + query)
    return query    

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
select 
SOURCE_SYSTEM_KEY
,WHSE_ID
,BLDG_ID
,COMPANY_NO
,WAVE_NUMBER
,STATUS
,HDR_STATUS
,PICK_ROUTE
,PICK_COMPLETE_FLAG
,AUTH_PICK_QTY
,PICK_QTY
,WORK_LINE_NO
,WAREHOUSE_SDUK
,WAVE_SDUK
,WAREHOUSE_KEY
,CLIENT_SDUK
,CLIENT_KEY
,FAILED_WAVE_FLAG
,ITEM_SDUK
,ITEM_KEY
,WORK_GRP2_TYPE
,CREATE_DATE
,UTC_CREATE_DATE
,LOFST_CREATE_DATE
,CREATE_DATE_KEY
,MODIFY_DATE
,UTC_MODIFY_DATE
,LOFST_MODIFY_DATE
,MODIFY_DATE_KEY
,is_deleted
from FACT_WAVE_STG_UPDT
--union
--select 
--fv.SOURCE_SYSTEM_KEY
--,fv.WHSE_ID
--,fv.BLDG_ID
--,fv.COMPANY_NO
--,fv.WAVE_NUMBER
--,fv.STATUS
--,fv.HDR_STATUS
--,fv.PICK_ROUTE
--,fv.PICK_COMPLETE_FLAG
--,fv.AUTH_PICK_QTY
--,fv.PICK_QTY
--,fv.WORK_LINE_NO
--,fv.WAREHOUSE_SDUK
--,fv.WAVE_SDUK
--,fv.WAREHOUSE_KEY
--,fv.CLIENT_SDUK
--,fv.CLIENT_KEY
--,fv.FAILED_WAVE_FLAG
--,fv.ITEM_SDUK
--,fv.ITEM_KEY
--,fv.WORK_GRP2_TYPE
--,fv.CREATE_DATE
--,fv.UTC_CREATE_DATE
--,fv.LOFST_CREATE_DATE
--,fv.CREATE_DATE_KEY
--,fv.MODIFY_DATE
--,fv.UTC_MODIFY_DATE
--,fv.LOFST_MODIFY_DATE
--,fv.MODIFY_DATE_KEY
--, 1 as is_deleted
--from sc360_silver_sftapac2.fact_wave fv
--    left outer join FACT_WAVE_STG_UPDT s 
--        on s.WAVE_SDUK = fv.WAVE_SDUK
--where fv.SOURCE_SYSTEM_KEY = 1032
--    and fv.FAILED_WAVE_FLAG <> 'N'
--    and s.WAVE_SDUK is null

        """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')

    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_wave'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################


    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_wave' ####Notebook name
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

        spark.sql(FACT_WAVE_STG_UPDT(hwm))
        logger.info("Data Landing Finished")    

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
        primary_keys = ['SOURCE_SYSTEM_KEY','WAVE_SDUK']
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
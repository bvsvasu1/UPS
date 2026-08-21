# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>         :</br>
# MAGIC <b>Author </b>          :Aswajith</br>
# MAGIC <b> version 1.0   </b>  :Pyspark notebook to merge dimensional data for Items.</br>

# COMMAND ----------

# MAGIC %md ###START

# COMMAND ----------

# DBTITLE 1,Importing common Variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common UDFs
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

dbutils.widgets.text("silver_fact_cycle_count_override_hwm", "","")
dbutils.widgets.get("silver_fact_cycle_count_override_hwm")
override_hwm = getArgument("silver_fact_cycle_count_override_hwm").strip()
logger.debug("silver_fact_cycle_count_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)


# COMMAND ----------

# DBTITLE 1,create Temp table
# Creating Temp tables which will be used in main join

spark.sql(""" CREATE OR REPLACE TEMP VIEW vw_ccnt  AS

SELECT
        cv.whse_id, cv.bldg_id, cv.company_no, cv.aisle, cv.row_id, cv.tier, cg.pallet_id, cv.schedule_no,
        cv.create_tstamp, cg.sku, cg.status_cd
    FROM
        {SFTAPAC2_CCNT_SCHEDULE} cs, 
        {SFTAPAC2_CCNT_VERIFY} cv,
        {SFTAPAC2_CCNT_GEN} cg   
  WHERE
        cv.whse_id = cs.whse_id AND cv.bldg_id = cs.bldg_id AND cs.schedule_no = cv.schedule_no AND cs.status_cd <> 'C'
        AND cg.whse_id = cv.whse_id AND cg.bldg_id = cv.bldg_id AND cg.schedule_no = cv.schedule_no AND cg.seq_no = cv.seq_no 
        AND cg.status_cd = 'Y'
        AND cv.verify_seq_no = (
            SELECT  MAX(verify_seq_no)
            FROM
                {SFTAPAC2_CCNT_VERIFY} cvt1
            WHERE
                cvt1.whse_id = cv.whse_id AND cvt1.bldg_id = cv.bldg_id AND cvt1.schedule_no = cv.schedule_no AND cvt1.seq_no = cv.seq_no )
                AND NOT EXISTS (
            SELECT
                'x'
            FROM
                (  SELECT
                        cvt.whse_id, cvt.bldg_id, cvt.schedule_no, cvt.aisle, cvt.row_id, cvt.tier, cvt.pallet_id,
                        MAX(cvt.create_tstamp) AS max_tstamp
                    FROM
                        {SFTAPAC2_CCNT_VERIFY} cvt, 
                        {SFTAPAC2_CCNT_SCHEDULE} cs
                    WHERE
                        cs.whse_id = cvt.whse_id AND cs.bldg_id = cvt.bldg_id AND cs.schedule_no = cvt.schedule_no
                        AND cs.status_cd IN ('G','PV','FV')
                    GROUP BY
                        cvt.whse_id, cvt.bldg_id, cvt.schedule_no,
                        cvt.aisle, cvt.row_id, cvt.tier, cvt.pallet_id
                ) cvt1
            WHERE
                cvt1.whse_id = cv.whse_id AND cvt1.bldg_id = cv.bldg_id
                AND cvt1.schedule_no <> cv.schedule_no AND cvt1.aisle = cv.aisle
                AND cvt1.row_id = cv.row_id AND cvt1.tier = cv.tier
                AND cvt1.pallet_id = 
                    CASE
                         WHEN cv.pallet_id = ' ' THEN ' '
                         ELSE cv.pallet_id 
                    END )""".format(**source_tables_sftapac2)).persist()

# COMMAND ----------

# DBTITLE 1,Source Query new
def get_query(hwm,days_back,part_key):
    logger.debug("higher water mark value: " + str(hwm))
    query =(""" 
    
    SELECT 
 1032 SOURCE_SYSTEM_KEY
 ,cast(v.STATUS_CD as string) STATUS_CD
--,CAST(max(v.CREATE_TSTAMP) AS TIMESTAMP) CREATE_DATE
--cast(substr(CREATE_DATE from 1 for 23) as timestamp) as CREATE_DATE
,CAST (MAX(cast(substr(v.CREATE_TSTAMP from 1 for 23) as timestamp))as Timestamp) as CREATE_DATE
--,CAST(max(v.CREATE_TSTAMP) AS TIMESTAMP) LOFST_CREATE_DATE
,CAST (MAX(cast(substr(v.CREATE_TSTAMP from 1 for 23) as timestamp))as Timestamp) LOFST_CREATE_DATE
--CAST(LOFST_CREATE_DATE AS TIMESTAMP) AS LOFST_CREATE_DATE

--,from_utc_timestamp(v.CREATE_TSTAMP , "+00:00") UTC_CREATE_DATE
,CAST(v.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATE_DATE

,CAST(v.COMPANY_NO as string) COMPANY_NO
,cast(v.WHSE_ID as string) WHSE_ID
,cast(v.BLDG_ID as string) BLDG_ID
,null SEQ_NO
,cast(v.SCHEDULE_NO as string) SCHEDULE_NO 
,cast(v.pallet_id as string) LPN_NUMBER
,cast(v.AISLE as string) AISLE
,cast(v.ROW_ID as string) ROW_ID
,cast(v.TIER as string) TIER
 ,concat(cast(v.COMPANY_NO as string) , ' || ' , cast(v.SKU as string)) ITEM_SDUK
  ,concat(cast(v.WHSE_ID as string) , ' || ' , cast(v.BLDG_ID as string)) WAREHOUSE_SDUK
,cast(v.COMPANY_NO as string) CLIENT_SDUK
,cast(cc.Expected_Counts as decimal(18,0)) EXPECTED_COUNT,
cast(cc.Actual_Counts as decimal(18,0)) ACTUAL_COUNT

FROM
    vw_ccnt v,  
    {SFTAPAC2_WHSE_BLDG} wb,
    (select schedule_no,pallet_id, count(1) as Expected_Counts, case when status_cd = 'Y' then count(1) end as Actual_Counts
    from {SFTAPAC2_CCNT_GEN} 
  group by schedule_no,pallet_id,status_Cd) cc
  
  WHERE
    v.whse_id = wb.whse_id
    AND v.bldg_id = wb.bldg_id
	and v.schedule_no=cc.schedule_no
	AND v.pallet_id=cc.pallet_id
GROUP BY
    v.whse_id,
    v.bldg_id,
    v.company_no,
    v.schedule_no,
	v.pallet_id,
	v.aisle,
    v.row_id,
    v.tier,
	v.sku,
	v.status_cd ,cc.Expected_Counts ,cc.Actual_Counts, v.CREATE_TSTAMP 

    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.debug("query : " + query)
    return query

# COMMAND ----------

# DBTITLE 1,Main Function Over write
def main_new():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_cycle_count'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_cycle_count'  ####Notebook name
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
        
        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                

        ############################ SCD1 processing #####################################################
        logger.info('Overwriting data to delta table')
        src_df.write.format("delta").mode("overwrite").option("replaceWhere",  "SOURCE_SYSTEM_KEY = 1032").saveAsTable(target_table)
        logger.info('Overwriting to delta table finished')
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

# DBTITLE 1,Calling Main Function
main_new()

# COMMAND ----------

# MAGIC %md ###END

# COMMAND ----------

# MAGIC %sql select count(*) from sc360_silver.fact_cycle_count where SOURCE_SYSTEM_KEY=1032
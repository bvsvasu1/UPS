# Databricks notebook source
"""
Author           : Manikanta vema cw000003356
Description      : Pyspark notebook to truncate and load the fact_replenishment table 
"""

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

"""
Global Parameters
"""

dbutils.widgets.text("silver_fact_replenishment_override_hwm", "","")
dbutils.widgets.get("silver_fact_replenishment_override_hwm")
override_hwm = getArgument("silver_fact_replenishment_override_hwm").strip()
logger.debug("silver_fact_replenishment_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

def get_query(hwm,days_back,part_key):
    query="""
WITH CTE AS
(
SELECT 
PD.WHSE_ID,
PD.BLDG_ID,
PD.COMPANY_NO,
PD.ROW_ID,
PD.TIER,
PD.AISLE,
--MAX(PD.PICK_TSTAMP) PICK_DATE
cast(max(cast(substr(PD.PICK_TSTAMP from 1 for 23) as timestamp)) as timestamp) as PICK_DATE

FROM {SFTAPAC2_PCN_DTL} PD  
WHERE
PD.PICK_TSTAMP >= dateadd(year,-1, current_date)
----PD.PICK_TSTAMP >= DATEADD(year,-1,now())
AND 
STATUS>0
GROUP BY 
PD.WHSE_ID,
PD.BLDG_ID,
PD.COMPANY_NO,
PD.ROW_ID,
PD.TIER,
PD.AISLE
)
SELECT 
 1032  SOURCE_SYSTEM_KEY
,CAST(RP.RPL_REF_ID as string) RPL_REF_ID
,CAST(RP.BLDG_ID as string) BLDG_ID
,CAST(RP.WHSE_ID as string) WHSE_ID
,CAST(RP.COMPANY_NO as string) COMPANY_NO
,CAST(RP.SKU as string) SKU
,CAST(RP.AISLE as string) AISLE
,CAST(RP.ROW_ID as string) ROW_ID
,CAST(RP.TIER as string) TIER
,CAST(RP.ACTIVE_FLAG as string) ACTIVE_FLAG
--,CAST(RP.MODIFY_TSTAMP AS TIMESTAMP) MODIFY_DATE
,cast(substr(RP.MODIFY_TSTAMP from 1 for 23) as timestamp) as MODIFY_DATE


--,from_utc_timestamp(RP.MODIFY_TSTAMP,'+00:00') UTC_MODIFY_DATE
,CAST(RP.MODIFY_TSTAMP AS TIMESTAMP) AS UTC_MODIFY_DATE


--,CAST(RP.MODIFY_TSTAMP AS TIMESTAMP) LOFST_MODIFY_DATE
,CAST(RP.MODIFY_TSTAMP AS TIMESTAMP) AS LOFST_MODIFY_DATE

--,CAST(RP.CREATE_TSTAMP AS TIMESTAMP) CREATE_DATE
,cast(substr(RP.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATE_DATE


--,from_utc_timestamp(RP.CREATE_TSTAMP,'+00:00') UTC_CREATE_DATE
,CAST(RP.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATE_DATE


--,CAST(RP.CREATE_TSTAMP AS TIMESTAMP) LOFST_CREATE_DATE
,CAST(RP.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATE_DATE

,CAST(ZONE_ID as string) ZONE_ID
,CAST(RP.PRIMARY_AISLE as string) PRIMARY_AISLE
,CAST(RP.PRIMARY_ROW_ID as string) PRIMARY_ROW_ID
,CAST(RP.PRIMARY_TIER as string) PRIMARY_TIER
--,CAST(CTE.PICK_DATE AS TIMESTAMP) PICK_DATE
,cast(substr(CTE.PICK_DATE from 1 for 23) as timestamp) as PICK_DATE


--,from_utc_timestamp(CTE.PICK_DATE, '+00:00') UTC_PICK_DATE
,CAST(CTE.PICK_DATE AS TIMESTAMP) AS UTC_PICK_DATE


--,CAST(CTE.PICK_DATE AS TIMESTAMP) LOFST_PICK_DATE
,CAST(CTE.PICK_DATE AS TIMESTAMP) AS LOFST_PICK_DATE

,CAST(RP.COMPANY_NO as string) CLIENT_SDUK
,CAST(concat(RP.WHSE_ID,'||',RP.BLDG_ID)as string) WAREHOUSE_SDUK
,CAST(concat(RP.COMPANY_NO,'||',RP.SKU)as string) ITEM_SDUK
,CAST(RP.RPL_REF_ID as string) REPLENISHMENT_SDUK
,RP.MAX_QTY QUANTITY
,CAST(RP.DMLDATE AS TIMESTAMP) AS DMLDATE
,0 as is_deleted
from {SFTAPAC2_REPLENISHMENT_PARAM} RP 
LEFT JOIN CTE ON RP.WHSE_ID=CTE.WHSE_ID 
AND RP.BLDG_ID=CTE.BLDG_ID 
AND RP.COMPANY_NO=CTE.COMPANY_NO 
AND RP.AISLE=CTE.AISLE
AND RP.ROW_ID=CTE.ROW_ID 
AND RP.TIER=CTE.TIER

""".format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key)
    return query

# COMMAND ----------

# DBTITLE 1,MAIN NEW
def main_new():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_replenishment'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_replenishment'  ####Notebook name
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

main_new()

# COMMAND ----------

# MAGIC %md ###END

# COMMAND ----------

# MAGIC %sql select count(*) from sc360_silver.fact_replenishment where SOURCE_SYSTEM_KEY=1032
# Databricks notebook source
"""
Author           : Kalpana Mishra
Description      : Pyspark notebook to truncate and load the fact_putaway table 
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

dbutils.widgets.text("silver_fact_putaway_override_hwm", "","")
dbutils.widgets.get("silver_fact_putaway_override_hwm")
override_hwm = getArgument("silver_fact_putaway_override_hwm").strip()
logger.debug("silver_fact_putaway_override_hwm: " + override_hwm)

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
                    WITH FACT_PUTAWAY_STG as (
select
	1032 AS SOURCE_SYSTEM_KEY
	, CAST(pl.BATCH_ID AS STRING ) AS BATCH_ID
	, CAST(pl.PUTAWAY_TYPE AS STRING ) AS PUTAWAY_TYPE
	, CAST(pl.PALLET_ID AS STRING ) AS PALLET_ID
	, CAST(pl.SKU AS STRING ) AS SKU
	, pl.PALLET_QTY

	, CAST(pl.FROM_AISLE AS STRING ) AS FROM_AISLE
	, CAST(pl.FROM_ROW_ID AS STRING ) AS FROM_ROW_ID
	, CAST(pl.FROM_TIER AS STRING ) AS FROM_TIER
	, CAST(pl.TO_WHSE_ID AS STRING ) AS TO_WHSE_ID
	, CAST(pl.TO_BLDG_ID AS STRING ) AS TO_BLDG_ID
	, CAST(pl.TO_AISLE AS STRING ) AS TO_AISLE
	, CAST(pl.TO_ROW_ID AS STRING ) AS TO_ROW_ID
	, CAST(pl.TO_TIER AS STRING ) AS TO_TIER
	, CAST(pl.SUGG_AISLE AS STRING ) AS SUGG_AISLE
	, CAST(pl.SUGG_ROW_ID AS STRING ) AS SUGG_ROW_ID
	, CAST(pl.SUGG_TIER AS STRING ) AS SUGG_TIER
	, CAST(pl.FROM_DISPLAY_LOC_ID AS STRING ) AS FROM_DISPLAY_LOC_ID
	, CAST(pl.TO_DISPLAY_LOC_ID AS STRING ) AS TO_DISPLAY_LOC_ID
	, CAST(pl.SUGG_DISPLAY_LOC_ID AS STRING ) AS SUGG_DISPLAY_LOC_ID

	, CAST(pl.REASON_CD AS STRING ) AS REASON_CD
	, CAST(pl.STATUS_CD AS STRING ) AS STATUS_CD
	, CAST(pl.PALLET_STATUS AS STRING ) AS PALLET_STATUS
	, CAST(pl.PALLET_DTL_STATUS_CD1 AS STRING ) AS PALLET_DTL_STATUS_CD1
	, CAST(pl.CREATE_USER AS STRING ) AS CREATE_USER
	, CAST(l.rcv_dock_flag AS STRING) AS RCV_DOC_FLAG

	--, CAST(pl.START_TSTAMP AS TIMESTAMP) AS START_DATE
    ,cast(substr(pl.START_TSTAMP from 1 for 23) as timestamp) as START_DATE
	--, from_utc_timestamp(pl.START_TSTAMP, "+00:00") AS UTC_START_DATE
    ,CAST(pl.START_TSTAMP AS TIMESTAMP) AS UTC_START_DATE
	--, CAST(pl.START_TSTAMP AS TIMESTAMP)  AS LOFST_START_DATE
    ,CAST(pl.START_TSTAMP AS TIMESTAMP) AS LOFST_START_DATE

	--, CAST(pl.CREATE_TSTAMP AS TIMESTAMP) AS CREATED_DATE
    ,cast(substr(pl.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATED_DATE
	--, from_utc_timestamp(pl.CREATE_TSTAMP, "+00:00") AS UTC_CREATED_DATE
    ,CAST(pl.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATED_DATE
	--, CAST(pl.CREATE_TSTAMP AS TIMESTAMP)  AS LOFST_CREATED_DATE
    ,CAST(pl.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATED_DATE

	-- SDUK
	, CAST(CONCAT(pl.WHSE_ID , ' || ' , pl.BLDG_ID) AS STRING) AS WAREHOUSE_SDUK
	, CAST(pl.COMPANY_NO AS STRING) AS CLIENT_SDUK
	, CAST(CONCAT(pl.COMPANY_NO , ' || ' , pl.SKU) AS STRING) AS ITEM_SDUK

	, CAST (pl.DMLDATE AS TIMESTAMP) AS DMLDATE

from {SFTAPAC2_PALLET_XFER_LOG} pl 
	left outer join  {SFTAPAC2_LOCATION_INFO} l 
		on l.whse_id = pl.whse_id
			AND l.bldg_id = pl.bldg_id
			AND l.aisle = pl.from_aisle
			and l.row_id = pl.FROM_ROW_ID
			and l.tier = pl.FROM_TIER
-- we need only one day worth of data for kpi's. so bringing in only last 2 days data
--where pl.CREATE_TSTAMP > date_sub(current_timestamp(), 2)
)
SELECT 
	  F.SOURCE_SYSTEM_KEY
	, NULL AS CLIENT_KEY
	, NULL AS WAREHOUSE_KEY
	, NULL AS ITEM_KEY
	, F.BATCH_ID
	, F.PUTAWAY_TYPE
	, F.PALLET_ID
	, F.SKU
	, F.PALLET_QTY
	, F.FROM_AISLE
	, F.FROM_ROW_ID
	, F.FROM_TIER
	, F.TO_WHSE_ID
	, F.TO_BLDG_ID
	, F.TO_AISLE
	, F.TO_ROW_ID
	, F.TO_TIER
	, F.SUGG_AISLE
	, F.SUGG_ROW_ID
	, F.SUGG_TIER
	, F.FROM_DISPLAY_LOC_ID
	, F.TO_DISPLAY_LOC_ID
	, F.SUGG_DISPLAY_LOC_ID
	, F.REASON_CD
	, F.STATUS_CD
	, F.PALLET_STATUS
	, F.PALLET_DTL_STATUS_CD1
	, F.CREATE_USER
	, F.RCV_DOC_FLAG
	, F.START_DATE
	, F.UTC_START_DATE
	, F.LOFST_START_DATE
	, F.CREATED_DATE
	, F.UTC_CREATED_DATE
	, F.LOFST_CREATED_DATE
	, F.WAREHOUSE_SDUK
	, F.CLIENT_SDUK
	, F.ITEM_SDUK
	, F.DMLDATE
FROM FACT_PUTAWAY_STG F

    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key)
    return query

# COMMAND ----------

#silver_db

# COMMAND ----------

# DBTITLE 1,MAIN NEW
def main_new():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_putaway'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_putaway'  ####Notebook name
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

# MAGIC %sql select count(*) from sc360_silver.fact_putaway where SOURCE_SYSTEM_KEY=1032
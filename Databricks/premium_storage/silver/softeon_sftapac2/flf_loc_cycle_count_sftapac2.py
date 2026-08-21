# Databricks notebook source
"""
Author           : Kalpana Mishra
Description      : Pyspark notebook to truncate and load the flf_loc_cycle_count table 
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

dbutils.widgets.text("silver_flf_loc_cycle_count_override_hwm", "","")
dbutils.widgets.get("silver_flf_loc_cycle_count_override_hwm")
override_hwm = getArgument("silver_flf_loc_cycle_count_override_hwm").strip()
logger.debug("silver_flf_loc_cycle_count_override_hwm: " + override_hwm)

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
                    WITH FLF_LOC_CYCLE_COUNT_STG as (
select 
	  1032 as  SOURCE_SYSTEM_KEY
	, CAST(c.whse_id AS STRING) WHSE_ID
	, CAST(c.bldg_id AS STRING) BLDG_ID
	, CAST(c.COMPANY_NO AS STRING) COMPANY_NO
	, CAST(c.aisle AS STRING) AISLE
	, CAST(c.row_id AS STRING) ROW_ID 
	, CAST(c.tier AS STRING) TIER
	, CAST(c.verify_type AS STRING) VERIFY_TYPE
	, CAST(c.sku_variance_flag AS STRING) SKU_VARIANCE_FLAG
	, CAST(c.loc_variance_flag AS STRING) LOC_VARIANCE_FLAG
	, CAST(c.qty_variance_flag AS STRING) QTY_VARIANCE_FLAG
	, CAST(CONCAT(c.WHSE_ID ,' || ', c.BLDG_ID) AS STRING) WAREHOUSE_SDUK
	, CAST(c.COMPANY_NO AS STRING) CLIENT_SDUK
	--, CAST(c.create_tstamp AS TIMESTAMP) CREATE_DATE
    ,CAST(substr(c.create_tstamp from 1 for 23) as timestamp) as CREATE_DATE

	--, from_utc_timestamp(c.create_tstamp, "+00:00") UTC_CREATE_DATE
    ,CAST(c.create_tstamp AS TIMESTAMP) AS UTC_CREATE_DATE

	--, CAST(c.create_tstamp AS TIMESTAMP) LOFST_CREATE_DATE
   , CAST(c.create_tstamp AS TIMESTAMP) AS LOFST_CREATE_DATE


from {SFTAPAC2_CCNT_VERIFY}  c 
where to_date(c.create_tstamp) >= date_sub(to_date(current_timestamp()), 7)
)
SELECT 
	  s.SOURCE_SYSTEM_KEY
	, s.BLDG_ID
	, s.WHSE_ID
	, s.COMPANY_NO
	, s.AISLE
	, s.ROW_ID
	, s.TIER
	, s.VERIFY_TYPE
	, s.LOC_VARIANCE_FLAG
	, s.SKU_VARIANCE_FLAG
	, s.QTY_VARIANCE_FLAG
	, s.CLIENT_SDUK
	, NULL AS CLIENT_KEY 
	, s.WAREHOUSE_SDUK
	, NULL AS WAREHOUSE_KEY
	, s.CREATE_DATE
	, s.UTC_CREATE_DATE
	, s.LOFST_CREATE_DATE
    , 0 as is_deleted 
FROM FLF_LOC_CYCLE_COUNT_STG s

    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key)
    return query

# COMMAND ----------

# DBTITLE 1,MAIN NEW
def main_new():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'flf_loc_cycle_count'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'flf_loc_cycle_count'  ####Notebook name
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

main_new()

# COMMAND ----------

# MAGIC %md ###END

# COMMAND ----------

# MAGIC %sql select count(*) from sc360_silver.flf_loc_cycle_count where SOURCE_SYSTEM_KEY=1032
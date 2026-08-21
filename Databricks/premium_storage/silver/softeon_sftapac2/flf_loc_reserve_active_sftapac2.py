# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>         :</br>
# MAGIC <b>Author </b>          :Pooja/Aswajith</br>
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

dbutils.widgets.text("silver_flf_loc_reserve_active_override_hwm", "","")
dbutils.widgets.get("silver_flf_loc_reserve_active_override_hwm")
override_hwm = getArgument("silver_flf_loc_reserve_active_override_hwm").strip()
logger.debug("silver_flf_loc_reserve_active_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

# DBTITLE 1,Source Query
def get_query(hwm,days_back,part_key):
    logger.debug("higher water mark value: " + str(hwm))
    query =("""
    select 
1032 as  SOURCE_SYSTEM_KEY
,Cast(c.whse_id as string) WHSE_ID
,Cast(c.bldg_id as string) BLDG_ID
,Cast(c.aisle as string) AISLE
,Cast(c.row_id as string) ROW_ID 
,Cast(c.tier as string) TIER
,Cast(c.loc_status as string) LOC_STATUS
,Cast(c.loc_group as string) LOC_GROUP
,Cast(c.loc_type as string) LOC_TYPE
,Cast(c.pallet_track_Flag as string) PALLET_TRACK_FLAG
,Cast(c.zone_id as string) ZONE_ID
,Cast(concat(c.WHSE_ID ,' || ', c.BLDG_ID) as string) WAREHOUSE_SDUK
--,CAST(c.create_tstamp AS TIMESTAMP) CREATE_DATE
,cast(substr(c.create_tstamp from 1 for 23) as timestamp) as CREATE_DATE
--,from_utc_timestamp(c.create_tstamp , '+00:00') UTC_CREATE_DATE
,CAST(c.create_tstamp AS TIMESTAMP) AS UTC_CREATE_DATE
--,CAST(c.create_tstamp AS TIMESTAMP) LOFST_CREATE_DATE
,CAST(c.create_tstamp AS TIMESTAMP) AS LOFST_CREATE_DATE
--,CAST(c.modify_tstamp AS TIMESTAMP) MODIFY_DATE
,cast(substr(c.modify_tstamp from 1 for 23) as timestamp) as MODIFY_DATE
--,from_utc_timestamp(c.modify_tstamp , '+00:00') UTC_MODIFY_DATE
,CAST(c.modify_tstamp AS TIMESTAMP) AS UTC_MODIFY_DATE
--,CAST(c.modify_tstamp AS TIMESTAMP) LOFST_MODIFY_DATE
,CAST(c.modify_tstamp AS TIMESTAMP) AS LOFST_MODIFY_DATE
from 
{SFTAPAC2_LOCATION_INFO} c
--where dl_update_timestamp  >= '{hwm}'
    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.debug("query : " + query)
    return query

#WHERE RD.DMLDATE BETWEEN @LastStartDate AND GETUTCDATE() OR RH.DMLDATE BETWEEN @LastStartDate AND GETUTCDATE()

# COMMAND ----------

#silver_db

# COMMAND ----------

# DBTITLE 1,Main Function Overwrite
def main_new():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'flf_loc_reserve_active'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'flf_loc_reserve_active'  ####Notebook name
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

# MAGIC %sql select count(*) from sc360_silver.flf_loc_reserve_active where SOURCE_SYSTEM_KEY=1032
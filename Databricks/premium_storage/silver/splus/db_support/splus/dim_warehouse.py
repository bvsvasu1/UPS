# Databricks notebook source
# DBTITLE 1,Importing common variables
# MAGIC %run "./common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "./common_udfs"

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

dbutils.widgets.text("silver_dim_warehouse_override_hwm", "","")
dbutils.widgets.get("silver_dim_warehouse_override_hwm")
override_hwm = getArgument("silver_dim_warehouse_override_hwm").strip()
logger.debug("silver_dim_warehouse_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

dbsupport_query = """
WITH loc AS (
  SELECT
    lot.location_code,
    loc.address_line_1,
    loc.address_line_2,
    loc.town_or_city,
    loc.country,
    loc.postal_code,
    loc.region_1,
    loc.region_2
  FROM
    sc360_uat.sc360_bronze_ps.splus_hr_hr_locations_all loc
    INNER JOIN sc360_uat.sc360_bronze_ps.splus_hr_hr_locations_all_tl lot ON loc.location_id = lot.location_id
),
contact AS (
  SELECT
    LOCATION_CODE,
    CONTACT_ID,
    TIME_ZONE_NM,
    LOCATION_CODE_TYPE_CD
  FROM
    sc360_uat.db_support.splus_enterprise_contact
  WHERE
    TIME_ZONE_NM IS NOT NULL
),
location_codes AS (
  SELECT DISTINCT LOCATION_CODE FROM contact WHERE LOCATION_CODE_TYPE_CD = 'wh'
),
warehouse AS (
  SELECT
    ACCOUNT_ID,
    WAREHOUSE_CD,
    CONTACT_ID
  FROM
    sc360_uat.sc360_bronze_ps.splus_nj_enterprise_warehouse
),
sub1 AS (
  SELECT 
    NVL(
      CAST(loc.LOCATION_CODE AS STRING),
      CAST(lc.LOCATION_CODE AS STRING)
    ) WAREHOUSE_CODE,
    1002 SOURCE_SYSTEM_KEY,
    loc.ADDRESS_LINE_1 ADDRESS_LINE_1,
    loc.ADDRESS_LINE_2 ADDRESS_LINE_2,
    loc.TOWN_OR_CITY CITY,
    NVL(loc.REGION_1, loc.REGION_2) PROVINCE,
    loc.POSTAL_CODE POSTAL_CODE,
    loc.COUNTRY COUNTRY,
    NVL(
      CAST(loc.LOCATION_CODE AS STRING),
      CAST(lc.LOCATION_CODE AS STRING)
    ) AS WAREHOUSE_SDUK,
    w.CONTACT_ID
  FROM
    loc
    FULL OUTER JOIN location_codes lc ON loc.location_code = lc.location_code
    LEFT OUTER JOIN warehouse w ON w.WAREHOUSE_CD = NVL(loc.LOCATION_CODE, lc.LOCATION_CODE)
      AND w.ACCOUNT_ID IS NULL
      AND w.CONTACT_ID IS NOT NULL
  WHERE
    NVL(
      CAST(loc.LOCATION_CODE AS STRING),
      CAST(lc.LOCATION_CODE AS STRING)
    ) IS NOT NULL
),
sub2 AS (
  SELECT 
    /*+ BROADCAST(sub1) */
    DISTINCT
    WAREHOUSE_CODE,
    SOURCE_SYSTEM_KEY,
    ADDRESS_LINE_1,
    ADDRESS_LINE_2,
    CITY,
    PROVINCE,
    POSTAL_CODE,
    COUNTRY,
    NVL(CAST(C.TIME_ZONE_NM AS STRING), '') WAREHOUSE_TIME_ZONE,
    WAREHOUSE_SDUK
  FROM
    contact C
    RIGHT JOIN sub1 ON C.CONTACT_ID = sub1.CONTACT_ID
),
res AS (
  SELECT 
  DISTINCT sub2.*,
    UPPER(FS.FACILITY_ID) as GLD_WAREHOUSE_MAPPED_KEY
  FROM
    sub2
    LEFT OUTER JOIN sc360_metadata.facility_system FS ON sub2.WAREHOUSE_CODE = FS.FACILITY_CODE AND 
      FS.SYSTEM_NAME = 'SPLUS'
)
SELECT * FROM res
"""

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'dim_warehouse'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'dim_warehouse'  ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        
        
        ############################ SCD1 Preparation ####################################################
        ## SCD1 dl_hash
        logger.debug("Generating hash")
        columns = src_df.columns
        logger.debug("columns: {columns}".format(columns=columns))
        hash_exclude_col = []
        logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        hash_col = subtract_list(columns, hash_exclude_col)
        logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))
        logger.debug("Adding hash")
        src_df = src_df.withColumn("dl_hash", xxhash64_concat(hash_col))
        
        ## SCD1 primary keys
        primary_keys = ['SOURCE_SYSTEM_KEY','WAREHOUSE_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1002 and '
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid, datetime.now(), datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df, target_table, primary_keys, partition_keys_value_string)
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
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')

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
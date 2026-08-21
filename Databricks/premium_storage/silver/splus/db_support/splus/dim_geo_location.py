# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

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

dbutils.widgets.text("silver_dim_geo_location_override_hwm", "","")
dbutils.widgets.get("silver_dim_geo_location_override_hwm")
override_hwm = getArgument("silver_dim_geo_location_override_hwm").strip()
logger.debug("silver_dim_geo_location_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select
                  distinct C.CREATION_MONTH_KEY
                FROM
                  {splus_nj_enterprise_contact} C
                WHERE
                  C.dl_update_timestamp >= '{hwm}'
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    SELECT
  1002 as SOURCE_SYSTEM_KEY,
  C.CONTACT_ID as LOCATION_ID,
  C.LOCATION_CODE as LOCATION_CODE,
  C.COMPANY as LOCATION_NAME,
  C.ADDRESS1 as ADDRESS_LINE_1,
  C.ADDRESS2 as ADDRESS_LINE_2,
  C.CITY as CITY,
  C.PROVINCE_CD as PROVINCE,
  C.POSTAL_CD as POSTAL_CODE,
  C.COUNTRY_CD as COUNTRY,
  LC.DESCRIPTION as LOCATION_TYPE,
  MTZ.MAPPED_TIME_ZONE_NM_SQL as LOCATION_TIME_ZONE,
  C.CONTACT_ID as GEO_LOCATION_SDUK,
  nvl(C.is_deleted,0) as is_deleted,
  C.CREATION_DATE_KEY,
  c.CREATION_MONTH_KEY
FROM
  {splus_nj_enterprise_contact} C
  LEFT OUTER JOIN {splus_nj_enterprise_location_code_type} LC 
    ON C.LOCATION_CODE_TYPE_CD = LC.LOCATION_CODE_TYPE_CD 
  LEFT OUTER JOIN {map_time_zone} MTZ 
    ON C.TIME_ZONE_NM = MTZ.TIME_ZONE_NM
    WHERE C.{part_key}
        C.dl_update_timestamp >= '{hwm}' and 
           (EXISTS (SELECT 1 FROM (select ORIGIN_CONTACT_ID, DEST_CONTACT_ID from {splus_nj_enterprise_orders}) ORIG WHERE C.CONTACT_ID = ORIG.ORIGIN_CONTACT_ID)
              OR  EXISTS (SELECT 1 FROM (select ORIGIN_CONTACT_ID, DEST_CONTACT_ID from {splus_nj_enterprise_orders}) DEST WHERE C.CONTACT_ID = DEST.DEST_CONTACT_ID))
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# MAGIC %sql
# MAGIC optimize sc360_uat.db_support.splus_enterprise_orders full;

# COMMAND ----------

# MAGIC %sql
# MAGIC optimize sc360_uat.db_support.splus_enterprise_contact full;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DBSUPPORT TUNED QUERY:
# MAGIC SELECT
# MAGIC   /*+ BROADCAST(LC), BROADCAST(MTZ), SHUFFLE_HASH(O), SHUFFLE_HASH(C) */
# MAGIC   1002 as SOURCE_SYSTEM_KEY,
# MAGIC   C.CONTACT_ID as LOCATION_ID,
# MAGIC   C.LOCATION_CODE as LOCATION_CODE,
# MAGIC   C.COMPANY as LOCATION_NAME,
# MAGIC   C.ADDRESS1 as ADDRESS_LINE_1,
# MAGIC   C.ADDRESS2 as ADDRESS_LINE_2,
# MAGIC   C.CITY as CITY,
# MAGIC   C.PROVINCE_CD as PROVINCE,
# MAGIC   C.POSTAL_CD as POSTAL_CODE,
# MAGIC   C.COUNTRY_CD as COUNTRY,
# MAGIC   LC.DESCRIPTION as LOCATION_TYPE,
# MAGIC   MTZ.MAPPED_TIME_ZONE_NM_SQL as LOCATION_TIME_ZONE,
# MAGIC   C.CONTACT_ID as GEO_LOCATION_SDUK,
# MAGIC   nvl(C.is_deleted, 0) as is_deleted,
# MAGIC   C.CREATION_DATE_KEY,
# MAGIC   c.CREATION_MONTH_KEY
# MAGIC FROM
# MAGIC   sc360_uat.db_support.splus_enterprise_contact C
# MAGIC   LEFT SEMI JOIN sc360_uat.db_support.splus_enterprise_orders O ON (O.ORIGIN_CONTACT_ID = C.CONTACT_ID)
# MAGIC   LEFT OUTER JOIN sc360_uat.sc360_bronze_ps.splus_nj_enterprise_location_code_type LC ON C.LOCATION_CODE_TYPE_CD = LC.LOCATION_CODE_TYPE_CD
# MAGIC   LEFT OUTER JOIN sc360_uat.sc360_metadata_ps.map_time_zone MTZ ON C.TIME_ZONE_NM = MTZ.TIME_ZONE_NM

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'dim_geo_location'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'dim_geo_location' ####Notebook name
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
        part_df =spark.sql(get_query_part(hwm,days_back))
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')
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
        primary_keys = ['SOURCE_SYSTEM_KEY','GEO_LOCATION_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1002 and '
        partition_keys_value_string = unique_partitions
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
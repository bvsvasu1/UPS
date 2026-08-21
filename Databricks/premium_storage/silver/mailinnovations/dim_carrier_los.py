# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0  GD000012355@ups.com - Kandregula Sagar - created dim_carrier_los notebook for MailInnovations silver load

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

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

dbutils.widgets.text("silver_dim_carrier_los_override_hwm", "","")
dbutils.widgets.get("silver_dim_carrier_los_override_hwm")
override_hwm = getArgument("silver_dim_carrier_los_override_hwm").strip()
logger.debug("silver_dim_carrier_los_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

def get_query():    
    query ="""
            SELECT
                DISTINCT C.SOURCE_SYSTEM_KEY AS SOURCE_SYSTEM_KEY,
                CAST(C.carrier_Code as string) AS CARRIER_CODE,
                CAST(C.carrier_Name as string) AS CARRIER_NAME,
                CAST(NVL(C.carrier_Type, 'MI') as string) CARRIER_TYPE,
                CAST(NVL(C.service_Code, 'MI') as string) AS LEVEL_OF_SERVICE_CODE, 
                CAST(NVL(REPLACE(C.service_Description, '?', ''),'MI') AS string) AS LEVEL_OF_SERVICE_DESC, 
                NULL AS WAREHOUSE_CODE,
                CAST(CONCAT(nvl(C.carrier_Code, ''), '', nvl(C.carrier_Name, '')) as string) AS CARRIER_GROUP,
                CAST(
                    CONCAT(
                    nvl(C.carrier_Code, ''),
                    ' | ',
                    nvl(C.service_Code, '')
                    ) as string
                ) AS CARRIER_LOS_SDUK,
                CAST (NULL as string) AS CARRIER_NUMERIC_ID,
                CAST(null as string) AS EXT_CARRIER_CODE,
                CAST(null as string) AS CARRIER_HUB_FLAG,
                CAST(0 as int) AS is_deleted
            from {mailinnovations_shipment_details} C
            where C.carrier_Code IS NOT NULL
            AND C.SOURCE_SYSTEM_KEY = 1030
          """.format(**source_tables)
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'dim_carrier_los'
    target_table = f'{schema}.{table_name}'
    source='MAILINNOVATIONS'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'mailinnovations_dim_carrier_los' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
        logger.info('Getting source query')
        source_query = get_query()
               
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
        primary_keys = ['SOURCE_SYSTEM_KEY','CARRIER_LOS_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1030 and '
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
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')

        #optimize
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1030')
        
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
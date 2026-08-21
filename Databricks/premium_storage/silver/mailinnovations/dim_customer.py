# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0  gd000004859@ups.com  -  Kunal Bhattacharyya  - created dim_customer notebook for mailinnovations silver load </br>
# MAGIC # MAGIC c1.1 cw000004231@ups.com  -Bharathi Marisetty - modified changes for account_system_sl </br>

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

dbutils.widgets.text("silver_dim_customer_override_hwm", "","")
dbutils.widgets.get("silver_dim_customer_override_hwm")
override_hwm = getArgument("silver_dim_customer_override_hwm").strip()
logger.debug("silver_dim_customer_override_hwm: " + override_hwm)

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
def get_query():
    query =("""
                SELECT
                    DISTINCT B.SOURCE_SYSTEM_KEY as SOURCE_SYSTEM_KEY,
                    NVL(cast(B.CUSTOMER_ACCOUNT_NUMBER as string), -1) AS INT_CUSTOMER_ACCOUNT_NUMBER,
                    NVL(cast(B.CUSTOMER_ACCOUNT_NUMBER as string), -1) AS INT_CUSTOMER_NUMBER,
                    cast(NULL as string) AS DIVISION,
                    NVL(cast(B.CUSTOMER_ACCOUNT_NUMBER as string), -1) AS EXT_CUSTOMER_ACCOUNT_NUMBER,
                    cast(E.ACCOUNT_NAME as string) AS CUSTOMER_ACCOUNT_NAME,
                    cast(E.ACCOUNT_NAME as string) AS CUSTOMER_NAME,
                    cast(NULL as string) AS ACCOUNT_TYPE,
                    cast(NULL as string) AS ADDRESS_LINE_1,
                    cast(NULL as string) AS ADDRESS_LINE_2,
                    cast(NULL as string) AS CITY,
                    cast(NULL as string) AS PROVINCE,
                    cast(NULL as string) AS POSTAL_CODE,
                    cast(NULL as string) AS COUNTRY,
                    NVL(cast(B.CUSTOMER_ACCOUNT_NUMBER as string), -1) AS CUSTOMER_ACCOUNT_SDUK,
                    cast(C.ACCOUNT_ID as string) AS GLD_ACCOUNT_MAPPED_KEY,
                    cast(NULL as int) AS ENABLE_CARRIER_UPDATE_FLAG,
                    NULL AS MAPPED_WAREHOUSE_CODE,
                    C.serviceline_key AS DP_SERVICELINE_KEY, --c1.1
                    cast(0 as int) AS IS_DELETED
                FROM {mailinnovations_order_details} B
                LEFT JOIN {account_system_sl} C on B.CUSTOMER_ACCOUNT_NUMBER = C.ACCOUNT_NUMBER and C.SYSTEM_NAME = 'MAILINNOVATIONS' --c1.1
                LEFT JOIN {account_type_digital} E on C.ACCOUNT_ID = E.ACCOUNT_ID
                --LEFT JOIN {map_dp_serviceline_key} D on C.ACCOUNT_ID = D.ACCOUNT_ID --c1.1
                WHERE B.CUSTOMER_ACCOUNT_NUMBER IS NOT NULL
                AND B.SOURCE_SYSTEM_KEY = 1030
             """.format(**source_tables))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema = silver_db
    table_name = 'dim_customer'
    target_table = f'{schema}.{table_name}'
    source = 'MAILINNOVATIONS'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'mailinnovations_dim_customer' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','CUSTOMER_ACCOUNT_SDUK']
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
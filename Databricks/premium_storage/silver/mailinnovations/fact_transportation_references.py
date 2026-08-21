# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0  CW000004231@ups.com - Bharathi Marisetty  - created fact_transportation_references notebook for mailinnovations silver load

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

dbutils.widgets.text("silver_fact_transportation_references_override_hwm", "","")
dbutils.widgets.get("silver_fact_transportation_references_override_hwm")
override_hwm = getArgument("silver_fact_transportation_references_override_hwm").strip()
logger.debug("silver_fact_transportation_references_override_hwm: " + override_hwm)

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

def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
            WITH CTE_ODS AS 
            (
                SELECT
                    DISTINCT SR.SOURCE_SYSTEM_KEY AS SOURCE_SYSTEM_KEY,
                    OD.ORDER_NUMBER AS LOAD_ID,
                    OD.ORDER_NUMBER as UPS_ORDER_NUMBER,
                    concat(
                        OD.ORDER_NUMBER,
                        " | ",
                        SR.REFERENCE_VALUE,
                        " | ",
                        SR.REFERENCE_TYPE
                    ) as REFERENCE_SDUK,
                    OD.CUSTOMER_ACCOUNT_NUMBER as CLIENT_SDUK,
                    SR.REFERENCE_TYPE as REFERENCE_TYPE,
                    SR.REFERENCE_VALUE as REFERENCE_VALUE,
                    CAST('SHIPMENT_REFERENCE' AS VARCHAR(100)) AS REFERENCE_LEVEL,
                    NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM-dd')) AS STRING),'1900-01-01') AS CREATION_DATE_KEY,
                    NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM')) AS STRING),'1900-01') AS CREATION_MONTH_KEY
                FROM {mailinnovations_shipment_references} SR
                LEFT JOIN {mailinnovations_order_details} OD on SR.SHIPMENT_DETAILS_SDUK = OD.ORDER_DETAILS_SDUK
                WHERE SR.DL_UPDATE_TIMESTAMP >= '{hwm}'
                AND SR.SOURCE_SYSTEM_KEY = 1030
            )
                select
                    SOURCE_SYSTEM_KEY,
                    LOAD_ID,
                    UPS_ORDER_NUMBER,
                    CLIENT_SDUK,
                    REFERENCE_TYPE,
                    REFERENCE_VALUE,
                    REFERENCE_LEVEL,
                    REFERENCE_SDUK,
                    CREATION_DATE_KEY,
                    CREATION_MONTH_KEY,
                    CAST(0 AS INT) AS is_deleted
                FROM CTE_ODS WHERE REFERENCE_SDUK IS NOT NULL --UPSIT_MIv1.1
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema = silver_db
    table_name = 'fact_transportation_references'
    target_table = f'{schema}.{table_name}'
    source = 'MAILINNOVATIONS'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'mailinnovations_fact_transportation_references' ####Notebook name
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
        
        # SCD1 primary keys
        primary_keys = ['SOURCE_SYSTEM_KEY','REFERENCE_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1030 and '
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ###################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ########################### SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                
        ### Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        ### Audit success
        audit_result['status'] = 'success'
        logger.info('Process finished successfully.')
        
        #optimize
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1030')


    except Exception as e:
        ### Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)

# COMMAND ----------

main()
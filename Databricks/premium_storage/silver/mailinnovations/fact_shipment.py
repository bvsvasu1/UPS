# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0  CW000001913@ups.com - Nilesh  - created fact_shipment notebook for mailinnovations silver load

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
dbutils.widgets.text("silver_fact_shipment_override_hwm", "","")
dbutils.widgets.get("silver_fact_shipment_override_hwm")
override_hwm = getArgument("silver_fact_shipment_override_hwm").strip()
logger.debug("silver_fact_shipment_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

def get_query(hwm, days_back, part_key):
    logger.debug("hwm: " + str(hwm))
    query = """
            select
                first_value(SOURCE_SYSTEM_KEY, True) as SOURCE_SYSTEM_KEY,
                first_value(UPS_ORDER_NUMBER, True) as UPS_ORDER_NUMBER,
                first_value(TRACKING_NUMBER, True) as TRACKING_NUMBER,
                first_value(ORDER_SDUK, True) as ORDER_SDUK,
                first_value(SHIPMENT_SDUK, True) as SHIPMENT_SDUK,
                first_value(LOAD_ID, True) as LOAD_ID,
                CAST(NULL as string) AS SHIPMENT_LENGTH,
                CAST(NULL as string) AS SHIPMENT_WIDTH,
                CAST(NULL as string) AS SHIPMENT_HEIGHT,
                first_value(PACKAGE_WEIGHT, True) AS SHIPMENT_WEIGHT,
                CAST(NULL as string) AS SHIPMENT_QUANTITY,
                first_value(SHIPMENT_DESCRIPTION, True) as SHIPMENT_DESCRIPTION,
                first_value(CARRIER_CODE, True) as CARRIER_CODE,
                first_value(LEVEL_OF_SERVICE_CODE, True) as LEVEL_OF_SERVICE_CODE,
                first_value(CARRIER_TYPE, True) as CARRIER_TYPE,
                first_value(CLIENT_SDUK, True) as CLIENT_SDUK,   --T1.0
                first_value(CREATION_DATE_KEY, True) as CREATION_DATE_KEY,
                first_value(CREATION_MONTH_KEY, True) as CREATION_MONTH_KEY,
                first_value(is_deleted, True) as is_deleted
            FROM
            (
                SELECT
                    DISTINCT SD.SOURCE_SYSTEM_KEY,
                    CAST(SD.SHIPMENT_NUMBER as string) AS UPS_ORDER_NUMBER,
                    CAST(SD.SHIPMENT_NUMBER as string) AS TRACKING_NUMBER,
                    CAST(SD.SHIPMENT_NUMBER as string) AS ORDER_SDUK,
                    CAST(SD.SHIPMENT_NUMBER as string) AS SHIPMENT_SDUK,
                    CAST(SD.SHIPMENT_NUMBER as string) AS LOAD_ID,
                    CAST(SD.CARRIER_SERVICE_DESCRIPTION as string) AS SHIPMENT_DESCRIPTION,
                    CAST(SD.CARRIER_CODE as string) AS CARRIER_CODE,
                    CAST(SD.CARRIER_SERVICE_CODE as string) AS LEVEL_OF_SERVICE_CODE,
                    CAST(CARRIER_TYPE as string) AS CARRIER_TYPE,
                    OD.CUSTOMER_ACCOUNT_NUMBER as CLIENT_SDUK,   --T1.0
                    cast(replace(PACKAGE_WEIGHT,"lbs","") as decimal(22,4)) AS PACKAGE_WEIGHT,
                    NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM-dd')) AS STRING),'1900-01-01') AS CREATION_DATE_KEY,
                    NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM')) AS STRING),'1900-01') AS CREATION_MONTH_KEY,
                    CAST(0 as int) AS is_deleted
                FROM {mailinnovations_shipment_details} as SD
                JOIN {mailinnovations_order_details} OD ON OD.ORDER_DETAILS_SDUK = SD.ORDER_DETAILS_SDUK
                LEFT JOIN {mailinnovations_shipment_references} SR ON SR.SHIPMENT_DETAILS_SDUK = SD.SHIPMENT_DETAILS_SDUK
                WHERE
                (
                    SD.DL_UPDATE_TIMESTAMP >= '{hwm}'
                    OR
                    SR.DL_UPDATE_TIMESTAMP >= '{hwm}'
                )
                AND SD.SOURCE_SYSTEM_KEY = 1030
                ORDER BY CREATION_DATE_KEY DESC
            )
            group by
                SHIPMENT_SDUK,
                SHIPMENT_DESCRIPTION
          """  .format(**source_tables,hwm=hwm)
    logger.info("query : " + query)
    return query

# COMMAND ----------

def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema = silver_db
    table_name = 'fact_shipment'
    target_table = f'{schema}.{table_name}'
    source = 'MAILINNOVATIONS'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'mailinnovations_fact_shipment' ####Notebook name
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
        
        ## SCD1 primary keys
        primary_keys = ['SOURCE_SYSTEM_KEY','SHIPMENT_SDUK']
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
                

        # Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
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
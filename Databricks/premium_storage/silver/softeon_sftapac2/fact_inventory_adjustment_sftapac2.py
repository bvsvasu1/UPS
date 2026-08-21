# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Abhishek
# MAGIC <br> T0.2  Murugesha M : Changes for the datetime localization

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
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

dbutils.widgets.text("silver_fact_inventory_adjustment_override_hwm", "","")
dbutils.widgets.get("silver_fact_inventory_adjustment_override_hwm")
override_hwm = getArgument("silver_fact_inventory_adjustment_override_hwm").strip()
logger.debug("silver_fact_inventory_adjustment_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)


# COMMAND ----------

# MAGIC %md
# MAGIC Indentify Partition

# COMMAND ----------

# def get_query_part(hwm,days_back):
#     logger.debug("hwm: " + str(hwm))
#     query =("""
#  """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back))
#     logger.debug("query : " + query)
#     return(query)
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
           """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query) 

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
        SELECT
    1032 SOURCE_SYSTEM_KEY,
    cast(IVT.PALLET_ID as string) LPN_NUMBER,
    --cast(IVT.TRANS_DATE as TIMESTAMP) ADJUSTMENT_DATE, --CONVERT(DATETIME, CAST(IVT.TRANS_DATE AS DATETIMEOFFSET(6))) ADJUSTMENT_DATE,
    cast(substr(IVT.TRANS_DATE from 1 for 23) as timestamp) as ADJUSTMENT_DATE,

    --from_utc_timestamp(IVT.TRANS_DATE, "+00:00") UTC_ADJUSTMENT_DATE, --CONVERT(DATETIME, SWITCHOFFSET(CAST(IVT.TRANS_DATE AS DATETIMEOFFSET(6)),     '+00:00')) UTC_ADJUSTMENT_DATE,
    
    CAST(IVT.TRANS_DATE AS TIMESTAMP) AS UTC_ADJUSTMENT_DATE,

    --cast(IVT.TRANS_DATE as TIMESTAMP) LOFST_ADJUSTMENT_DATE, --CAST(IVT.TRANS_DATE AS DATETIMEOFFSET(6)) LOFST_ADJUSTMENT_DATE,
    CAST(IVT.TRANS_DATE AS TIMESTAMP) AS LOFST_ADJUSTMENT_DATE,

    
    IVT.TRANS_QTY ADJUSTMENT_QUANTITY,
    IVT.TRANS_QTY * ITM.MAT_COST ADJUSTMENT_VALUE,
    CASE WHEN TRANS_QTY >=0 THEN 'P'
         ELSE 'N'
    END POSITIVE_NEGATIVE_FLAG,
    concat(cast(cast(IVT.TRANS_NO as INT) as string),'||',cast(IVT.WHSE_ID as string),'||',cast(IVT.BLDG_ID as string)) INVENTORY_ADJUSTMENT_SDUK,
    cast(IVT.COMPANY_NO as string) CLIENT_SDUK,
    cast(concat( IVT.WHSE_ID, ' || ', IVT.BLDG_ID) as string) WAREHOUSE_SDUK, --cast((IVT.WHSE_ID +' || '+ IVT.BLDG_ID) as string) WAREHOUSE_SDUK,
    cast(concat(IVT.COMPANY_NO,' || ', IVT.SKU) as string) ITEM_SDUK,  
    cast(TCG.SEND_TO_HOST as string) SEND_TO_HOST,--CAST(TCG.SEND_TO_HOST AS VARCHAR(2)) SEND_TO_HOST,
    cast(IVT.TRANS_CD as string) TRANS_CD, --CAST(IVT.TRANS_CD AS VARCHAR(20)) TRANS_CD,
    --cast(IVT.CREATE_TSTAMP as TIMESTAMP) CREATE_TSTAMP, --CONVERT(DATETIME, CAST(IVT.CREATE_TSTAMP AS DATETIMEOFFSET(6))) CREATE_TSTAMP,
    cast(substr(IVT.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATE_TSTAMP,

    
   -- from_utc_timestamp(IVT.CREATE_TSTAMP, "+00:00") UTC_CREATE_TSTAMP, --CONVERT(DATETIME, SWITCHOFFSET(CAST(IVT.CREATE_TSTAMP AS DATETIMEOFFSET(6)), '+00:00')) UTC_CREATE_TSTAMP,
    
    CAST(IVT.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATE_TSTAMP,

    --cast(IVT.CREATE_TSTAMP as TIMESTAMP) LOFST_CREATE_TSTAMP, --CAST(IVT.CREATE_TSTAMP AS DATETIMEOFFSET(6)) LOFST_CREATE_TSTAMP,
    ONHAND_QTY,
    
    CAST(IVT.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATE_TSTAMP,

    cast(IVT.AISLE as string) AISLE,   --CONVERT(VARCHAR(40),IVT.AISLE) AS AISLE,
    -- TO_DATE('1900-01-01') AS CREATION_DATE_KEY
     --'1900-01' AS CREATION_MONTH_KEY
--    IVT.DMLDATE
nvl(IVT.is_deleted,0) AS is_deleted,
nvl(concat(substr(IVT.TRANS_DATE,24,1),  try_cast(substr(IVT.TRANS_DATE,25,2) as int) + try_cast(substr(IVT.TRANS_DATE,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ADJUSTMENT_DATE, --T0.2
nvl(concat(substr(IVT.CREATE_TSTAMP,24,1),  try_cast(substr(IVT.CREATE_TSTAMP,25,2) as int) + try_cast(substr(IVT.CREATE_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_CREATE_TSTAMP --T0.2
FROM {SFTAPAC2_INV_TRANSACTION} IVT
    INNER JOIN {SFTAPAC2_SKU_PROFILE} ITM
        ON (IVT.SKU = ITM.SKU AND IVT.COMPANY_NO = ITM.COMPANY_NO)
    INNER JOIN {SFTAPAC2_TRANS_CD_GL} TCG
        ON (IVT.WHSE_ID = TCG.WHSE_ID AND IVT.COMPANY_NO = TCG.COMPANY_NO AND IVT.TRANS_CD = TCG.TRANS_CD)

WHERE IVT.dl_update_timestamp >= '{hwm}'
    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_inventory_adjustment'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_inventory_adjustment_sftapac2' ####Notebook name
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
        #part_df =spark.sql(get_query_part(hwm,days_back))
        #check = part_df.first()
        #if check == None:
         #   logger.info(f'Processed Skipped as no data to process.')
          #  return
        #unique_partitions = partition_key_string(part_df,'')
        #part_key = unique_partitions.replace('t.','')
        #logger.info(f'part_key: {part_key}')
        part_key  = ''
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
        primary_keys = ['SOURCE_SYSTEM_KEY','INVENTORY_ADJUSTMENT_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1032 and '
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')
        #display(src_df)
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

main()
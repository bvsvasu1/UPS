# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1 Sanjiv Pardeshi CW000003530
# MAGIC <br>

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

#%run "../../includes/common_variables_dom"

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

# dbutils.widgets.text("silver_fact_inbound_line_override_hwm", "","")
# dbutils.widgets.get("silver_fact_inbound_line_override_hwm")
# override_hwm = getArgument("silver_fact_inbound_line_override_hwm").strip()
# logger.debug("silver_fact_inbound_line_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("source_system_key_list", "","")
dbutils.widgets.get("source_system_key_list")
source_system_key_list = getArgument("source_system_key_list").strip()
logger.debug("source_system_key_list: " + source_system_key_list)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key_list):
    logger.debug("hwm: " + str(hwm))
    query =("""
          select
  SOURCE_SYSTEM_KEY,
  cast(-1 as decimal(18, 0)) as CLIENT_KEY,
  cast(-1 as decimal(18, 0)) as WAREHOUSE_KEY,
  cast(-1 as decimal(18, 0)) as ITEM_KEY,
  SOURCE_INBOUND_HEADER_NUMBER,
  SOURCE_INBOUND_LINE_NUMBER,
  ASN_HEADER_NUMBER,
  ASN_LINE_NUMBER,
  PO_HEADER_NUMBER,
  PO_LINE_NUMBER,
  RCPT_HEADER_NUMBER,
  RCPT_LINE_NUMBER,
  SOURCE_INBOUND_HEADER_TYPE,
  SOURCE_INBOUND_HEADER_STATUS,
  SOURCE_INBOUND_LINE_STATUS,
  INBND_CARRIER_NAME,
  INBND_HDR_CREATION_DATE,
  UTC_INBND_HDR_CREATION_DATE,
  concat(INBND_HDR_CREATION_DATE, ' ',nvl(concat(case when TZ_OFFSET_INBND_HDR_CREATION_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_INBND_HDR_CREATION_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_INBND_HDR_CREATION_DATE,--T0.1
  INBND_LINE_CREATION_DATE,
  UTC_INBND_LINE_CREATION_DATE,
  concat(INBND_LINE_CREATION_DATE, ' ',nvl(concat(case when TZ_OFFSET_INBND_LINE_CREATION_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_INBND_LINE_CREATION_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_INBND_LINE_CREATION_DATE,--T0.1
  INBND_HDR_SHIPPED_DATE,
  UTC_INBND_HDR_SHIPPED_DATE,
  concat(INBND_HDR_SHIPPED_DATE, ' ',nvl(concat(case when TZ_OFFSET_INBND_HDR_SHIPPED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_INBND_HDR_SHIPPED_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_INBND_HDR_SHIPPED_DATE,--T0.1
  IL_FIRST_RCVD_DATE,
  UTC_IL_FIRST_RCVD_DATE,
  concat(IL_FIRST_RCVD_DATE, ' ',nvl(concat(case when TZ_OFFSET_IL_FIRST_RCVD_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_IL_FIRST_RCVD_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_IL_FIRST_RCVD_DATE,--T0.1
  IL_LAST_PUTAWAY_DATE,
  UTC_IL_LAST_PUTAWAY_DATE,
  concat(IL_LAST_PUTAWAY_DATE, ' ',nvl(concat(case when TZ_OFFSET_IL_LAST_PUTAWAY_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_IL_LAST_PUTAWAY_DATE)*3600 as timestamp),12,5)),'+00:00')) as LOFST_IL_LAST_PUTAWAY_DATE,--T0.1
  INBND_LINE_SHIPPED_QTY,
  INBND_LINE_RECEIVED_QTY,
  INBOUND_LINE_SDUK,
  CLIENT_SDUK,
  WAREHOUSE_SDUK,
  ITEM_SDUK,
  dl_insert_timestamp as ETL_INSERT_DATE,
  dl_update_timestamp as ETL_UPDATE_DATE,
  cast(0 as decimal(18, 0)) as ETL_BATCH_NUMBER,
  cast(NULL as int) as INBND_HDR_CREATION_DATE_KEY,
  cast(NULL as int) as INBND_HDR_CREATION_TIME_KEY,
  cast(NULL as int) as INBND_LINE_CREATION_DATE_KEY,
  cast(NULL as int) as INBND_LINE_CREATION_TIME_KEY,
  cast(NULL as int) as INBND_HDR_SHIPPED_DATE_KEY,
  cast(NULL as int) as INBND_HDR_SHIPPED_TIME_KEY,
  cast(NULL as int) as IL_FIRST_RCVD_DATE_KEY,
  cast(NULL as int) as IL_FIRST_RCVD_TIME_KEY,
  cast(NULL as int) as IL_LAST_PUTAWAY_DATE_KEY,
  cast(NULL as int) as IL_LAST_PUTAWAY_TIME_KEY,
  SOURCE_PO_STATUS,
  SOURCE_PO_SUB_STATUS,
  INBND_LINE_RECEIVED_CASES,
  SOURCE_INBOUND_LINE_REFERENCE_2,
  SOURCE_INBOUND_LINE_REFERENCE_10,
  SOURCE_INBOUND_LINE_REFERENCE_11,
  cast(NULL as timestamp) as DML_DATE,
  cast(NULL as int) as DML_DATE_KEY,
  SOURCE_INBOUND_LINE_REFERENCE_1,
  SOURCE_INBOUND_LINE_REFERENCE_3,
  SOURCE_INBOUND_LINE_REFERENCE_4,
  SOURCE_INBOUND_LINE_REFERENCE_5,
  cast(NULL as int) as CASES,
  SOURCE_INBOUND_LINE_REFERENCE_6,
  SOURCE_INBOUND_LINE_REFERENCE_7,
  SOURCE_INBOUND_LINE_REFERENCE_8,
  SOURCE_INBOUND_LINE_REFERENCE_9,
  SOURCE_INBOUND_LINE_REFERENCE_12,
  SOURCE_INBOUND_LINE_REFERENCE_13,
  SOURCE_INBOUND_LINE_REFERENCE_14,
  SOURCE_INBOUND_LINE_REFERENCE_15,
  cast(NULL as timestamp) as RECEIPT_CLOSED_DATE_TIME,
  cast(NULL as string) as DISPOSITION_CODE,
  cast(NULL as decimal(22, 4)) as EXPECTED_UNITS,
  is_deleted
FROM
  sc360_silver.FACT_INBOUND_LINE
          WHERE SOURCE_SYSTEM_KEY in {source_system_key_list}  and dl_update_timestamp > '{hwm}' 
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key_list=source_system_key_list))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_inbound_line'
    target_table = f'{schema}.{table_name}'
    source='reporting_extract'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_inbound_line_reporting' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        # ############################ GET HWM #########################################################
        # logger.info('getting hwm')
        # if override_hwm == '' and overall_override_hwm == '':
        #     logger.info('getting hwm from sql server')
        #     hwm = get_hwm(source,table_name)
        # else:
        #     logger.info('getting override hwm')
        #     if override_hwm == '':
        #         hwm = overall_override_hwm
        #     else:
        #         hwm = override_hwm
        # logger.info('hwm: {hwm}'.format(hwm=hwm))
        # ##################################################################################################
        hwm = overall_override_hwm
        
        
        ############################ GET source partitions ###############################################
        part_key = ''
        ##################################################################################################
        

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key_list)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        
        
        # ############################ SCD1 Preparation ####################################################
        # ## SCD1 dl_hash
        # logger.debug("Generating hash")
        # columns = src_df.schema.fieldNames()
        # logger.debug("columns: {columns}".format(columns=columns))
        # hash_exclude_col = []
        # logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        # hash_col = subtract_list(columns,hash_exclude_col)
        # logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

        # logger.debug("Adding hash")
        # src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        
        # ## SCD1 primary keys
        # primary_keys = ['SOURCE_SYSTEM_KEY','CUSTOMER_ACCOUNT_SDUK']
        # logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        # ## Partition information
        # source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1027 and '
        # partition_keys_value_string = ''
        # partition_keys_value_string = source_system_key_part + partition_keys_value_string
        # logger.info(f'partition_key_string: {partition_keys_value_string}')
        # ##################################################################################################

        
        # logger.debug("Adding audit columns")
        # src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Generating paruet extract : {table_name}')
        src_df.write.mode("overwrite").parquet(f'abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver/{table_name}')

        logger.info(f'Generating paruet extract finished: {table_name}')
        ##################################################################################################
                

        # ## Setting HWM
        # logger.info('setting hwm')
        # res=set_hwm(source,table_name,start_time,pid)
        # logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        
        #optimize
       # optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1027')
        #optimize_silver(source_system_key='1027',schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)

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
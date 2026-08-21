# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Ruby Agarwal cw000003698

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

dbutils.widgets.text("silver_fact_order_reference_override_hwm", "","")
dbutils.widgets.get("silver_fact_order_reference_override_hwm")
override_hwm = getArgument("silver_fact_order_reference_override_hwm").strip()
logger.debug("silver_fact_order_reference_override_hwm: " + override_hwm)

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

def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select '1900-01' AS CREATION_MONTH_KEY
 """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)  

# COMMAND ----------

# DBTITLE 1,Source query
def get_source_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
with FOR_CTE AS (
    SELECT  Row_number() over(partition by RF.ORD_NO order by DMLDATE desc) as rn,
        1032 SOURCE_SYSTEM_KEY
        , CAST(RF.ORD_NO AS string) AS ORDER_REFERENCE_SDUK
        , 1 AS QUERY_SEQUENCE
        , CAST(RF.ORD_NO as string) AS UPS_ORDER_NUMBER
        , 'Route Code' as  ORDER_REF_1_LABEL
        , CAST(RF.REF_ID6 as string) as ORDER_REF_1_VALUE
        , 'Client Order Type' AS ORDER_REF_2_LABEL
        , CAST(RF.ORD_SUBTYPE as string) AS ORDER_REF_2_VALUE
		, NULL AS ORDER_REF_3_LABEL
        , NULL AS ORDER_REF_3_VALUE
		, NULL AS ORDER_REF_4_LABEL
        , NULL AS ORDER_REF_4_VALUE
		, NULL AS ORDER_REF_5_LABEL
        , NULL AS ORDER_REF_5_VALUE
		, NULL AS ORDER_REF_6_LABEL
        , NULL AS ORDER_REF_6_VALUE
		, NULL AS ORDER_REF_7_LABEL
        , NULL AS ORDER_REF_7_VALUE
		, NULL AS ORDER_REF_8_LABEL
        , NULL AS ORDER_REF_8_VALUE
		, NULL AS ORDER_REF_9_LABEL
        , NULL AS ORDER_REF_9_VALUE
		, NULL AS ORDER_REF_10_LABEL
        , NULL AS ORDER_REF_10_VALUE
		, NULL AS ORDER_REF_11_LABEL
        , NULL AS ORDER_REF_11_VALUE
		, NULL AS ORDER_REF_12_LABEL
        , NULL AS ORDER_REF_12_VALUE
		, NULL AS ORDER_REF_13_LABEL
        , NULL AS ORDER_REF_13_VALUE
		, NULL AS ORDER_REF_14_LABEL
        , NULL AS ORDER_REF_14_VALUE
		, NULL AS ORDER_REF_15_LABEL
        , NULL AS ORDER_REF_15_VALUE
        --,date_format(CAST(RF.CREATE_TSTAMP AS TIMESTAMP),'yyyyMMdd')AS CREATION_DATE_KEY
        , TO_DATE('1900-01-01') AS CREATION_DATE_KEY
        , '1900-01' AS CREATION_MONTH_KEY        
        ,  nvl(RF.is_deleted,0) as is_deleted
        ,CAST(RF.COMPANY_NO as string) as CLIENT_SDUK
    FROM BRONZE_SFTAPAC2.SFTAPAC2_ORDER_HEADER RF
       where RF.dl_update_timestamp  >= '{hwm}' 
               AND RF.ORD_NO IS NOT NULL 
               AND isnull(CAST(RF.CREATE_TSTAMP as DATE)) is FALSE
               )
               select 
               SOURCE_SYSTEM_KEY
               , ORDER_REFERENCE_SDUK
               , QUERY_SEQUENCE
               , UPS_ORDER_NUMBER
               , ORDER_REF_1_LABEL
               , ORDER_REF_1_VALUE
               , ORDER_REF_2_LABEL
               , ORDER_REF_2_VALUE
               , ORDER_REF_3_LABEL
               , ORDER_REF_3_VALUE
               , ORDER_REF_4_LABEL
               , ORDER_REF_4_VALUE
               , ORDER_REF_5_LABEL
               , ORDER_REF_5_VALUE
               , ORDER_REF_6_LABEL
               , ORDER_REF_6_VALUE
               , ORDER_REF_7_LABEL
               , ORDER_REF_7_VALUE
               , ORDER_REF_8_LABEL
               , ORDER_REF_8_VALUE
               , ORDER_REF_9_LABEL
               , ORDER_REF_9_VALUE
               , ORDER_REF_10_LABEL
               , ORDER_REF_10_VALUE
               , ORDER_REF_11_LABEL
               , ORDER_REF_11_VALUE
               , ORDER_REF_12_LABEL
               , ORDER_REF_12_VALUE
               , ORDER_REF_13_LABEL
               , ORDER_REF_13_VALUE
               , ORDER_REF_14_LABEL
               , ORDER_REF_14_VALUE
               , ORDER_REF_15_LABEL
               , ORDER_REF_15_VALUE               
               , CREATION_DATE_KEY
               , CREATION_MONTH_KEY
               ,CLIENT_SDUK
               from FOR_CTE
               WHERE rn=1
    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_order_reference'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_order_reference' ####Notebook name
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
        source_query = get_source_query(hwm,days_back,part_key)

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
        primary_keys = ['SOURCE_SYSTEM_KEY','ORDER_REFERENCE_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1032 and '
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
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1032')
        #optimize_silver(source_system_key='1032',schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)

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
# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Murugesha M CW000003329
# MAGIC <br> v0.2  Sanjiv CW000003530 - Changes to remove hwm and add map_dp_serviceline_key join </br>
# MAGIC # MAGIC c0.3 cw000004231@ups.com  -Bharathi Marisetty - modified changes for account_system_sl </br>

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
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    SELECT 
      1032 SOURCE_SYSTEM_KEY
      , CAST(C.COMPANY_NO AS STRING)  AS  INT_CUSTOMER_ACCOUNT_NUMBER
      ,CAST(C.COMPANY_NO AS STRING) as  INT_CUSTOMER_NUMBER
      ,CAST(C.COMPANY_NO AS STRING) As EXT_CUSTOMER_ACCOUNT_NUMBER
      ,C.COMPANY_NAME CUSTOMER_ACCOUNT_NAME
      ,C.NAME2 CUSTOMER_NAME
      ,A.ADDR_LINE1 ADDRESS_LINE_1
      ,A.ADDR_LINE2 ADDRESS_LINE_2
      ,CAST(cas.ACCOUNT_ID  AS STRING) as GLD_ACCOUNT_MAPPED_KEY     --v0.2
      ,A.CITY CITY
      ,A.STATE_CD PROVINCE
      ,A.ZIP POSTAL_CODE
      ,A.COUNTRY_CD COUNTRY
      ,CAST(C.COMPANY_NO AS STRING)  CUSTOMER_ACCOUNT_SDUK
      ,CAST(MAPPED_BLDG_ID AS STRING) as MAPPED_WAREHOUSE_CODE
      ,0 as is_deleted
      ,CAST(cas.SERVICELINE_KEY  AS STRING) DP_SERVICELINE_KEY    --v0.2 --c0.3
   FROM {SFTAPAC2_COMPANY} C
   LEFT OUTER JOIN {SFTAPAC2_ADDRESS} A ON (C.ADDR_ID = A.ADDR_ID)
   
    left join {account_system_sl} cas on CAST(C.COMPANY_NO AS STRING) = cas.ACCOUNT_NUMBER AND CAS.SYSTEM_NAME = 'SOFTEON-APAC2' --c0.3
    --left join {map_dp_serviceline_key} dp on CAST(dp.account_id AS STRING) = cas.ACCOUNT_ID AND CAS.SYSTEM_NAME = 'SOFTEON-APAC2'   -- v0.2 
    --LEFT OUTER JOIN {account_contact_map} B ON A.CONTACT_ID = B.CONTACT_ID   -- v0.2 
    -- LEFT OUTER JOIN {map_dp_serviceline_key} dp ON cas.ACCOUNT_ID = dp.ACCOUNT_ID  AND CAS.SYSTEM_NAME = 'SOFTEON-APAC2'   -- v0.2 --c0.3
   -- WHERE C.dl_update_timestamp >= '{hwm}' OR  A.dl_update_timestamp >= '{hwm}'    --v0.2 commented
        """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'dim_customer'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'dim_customer_sftapac2' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','CUSTOMER_ACCOUNT_SDUK']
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
# Databricks notebook source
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

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("hwm_reference", "","")
dbutils.widgets.get("hwm_reference")
hwm_reference = getArgument("hwm_reference").strip()
logger.debug("hwm_reference: " + hwm_reference)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,source_system_key,part_key=None):
    logger.debug("hwm: " + str(hwm))
    query =("""
          
           SELECT
            md5(concat(nvl(a.Account_id,''),nvl(a.SERVICELINE_KEY,''),nvl(concat(partnerId,',',warehouseInformation_warehouseCode),''))) as id,
            a.Account_id AccountId,
            a.SERVICELINE_KEY as DP_SERVICELINE_KEY,
            --concat(partnerId,',',warehouseInformation_warehouseCode) warehouseId,
            W.warehouseInformation_warehouseCode warehouseId,
            W.warehouseInformation_warehouseCode warehouseCode,  --v0.2
            W.warehouseInformation_warehouseTimeZone  warehouseTimeZone, -- Modified by GG
            --W.ADDRESS_LINE_1 addressLine1,
            --W.ADDRESS_LINE_2 addressLine2,
            W.address_city city, -- Modified bY GG
            W.address_stateProvince stateProvince,
            W.PostalCode postalCode,
            w.address_country country,
            W.partnerId source_system_key
            FROM sc360_uat.bronze_partner.partner_warehouse W
            inner join sc360_uat.sc360_metadata.account_system_serviceline a on upper(a.ACCOUNT_NUMBER) = upper(W.customerAccountNumber)
            --inner join sc360_uat.sc360_metadata.account_system a on a.ACCOUNT_NUMBER =W.customerAccountNumber
            --inner join sc360_uat.sc360_metadata.map_dp_serviceline_key d on d.account_id=a.ACCOUNT_ID            
            WHERE
            concat(partnerId,',',warehouseInformation_warehouseCode) IS NOT NULL
            --and W.dl_update_timestamp >= '{hwm}' 
            --and W.source_system_key in {source_system_key} --T0.1

            GROUP BY
            a.Account_id,
            a.SERVICELINE_KEY,
            concat(partnerId,',',warehouseInformation_warehouseCode),
            W.warehouseInformation_warehouseCode,  --v0.2
            W.warehouseInformation_warehouseTimeZone,
            -- W.ADDRESS_LINE_1,
            -- W.ADDRESS_LINE_2,
            W.address_city,
            W.address_stateProvince,
            W.PostalCode,
            w.address_country,
            W.partnerId
        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema='sc360_uat.sc360_gold_partner'
    table_name = 'digital_summary_warehouse'
    target_table = f'{schema}.{table_name}'
    source = f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_digital_summary_warehouse' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        override_hwm = overall_override_hwm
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
        
        
        
        ############################ Get Delta ###################################################
        #delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        # if hwm!='1900-01-01 00:00:00':
        #     delta.cache() #PS1.1
        #     delta.createOrReplaceTempView("delta") #PS1.1

        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
        #         return
        #     unique_partitions = partition_key_string(part_df,'["source_system_key","CREATION_DATE_KEY"]')
        #     unique_partitions_target=partition_key_string(part_df,'["source_system_key","CREATION_DATE_KEY"]')
        #     unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        #     part_key = unique_partitions.replace('t.','')
        # else:
            
        #     delta.createOrReplaceTempView("delta") #PS1.1

        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
        #         return
        #     unique_partitions=partition_key_string(part_df,'["source_system_key"]')
        #     unique_partitions_target=partition_key_string(part_df,'["source_system_key"]')
        #     part_key = unique_partitions.replace('t.','')
        # logger.info(f'part_key: {part_key}')
        ##################################################################################################
        part_key = ''

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)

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
        primary_keys = ['id']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        # Partition information
        source_system_key_part = ''
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}') #v9.0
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
       
        # Audit success
        #purge_clause = f"source_system_key in {source_system_key} and DateTimeReceived < current_date-({days_back}+10)" ### doubt
        #audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)
        #audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        
        #optimize
        #optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,source_system_key=f"{source_system_key}")  #v9.0

    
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
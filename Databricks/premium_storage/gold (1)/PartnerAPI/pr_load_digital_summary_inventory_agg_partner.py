# Databricks notebook source
# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common udfs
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

# DBTITLE 1,HWM PARAMETERS
"""
Global Parameters
"""

dbutils.widgets.text("summary_orders_override_hwm", "","")
dbutils.widgets.get("summary_orders_override_hwm")
override_hwm = getArgument("summary_orders_override_hwm").strip()
logger.debug("summary_orders_override_hwm: " + override_hwm)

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

# DBTITLE 1,Delta
def get_delta_query(hwm):
  logger.debug("hwm: " + str(hwm))
  query ="""
        create or replace temp view delta_fetch_tv 
        as
          select distinct partnerId,customerAccountNumber from sc360_uat.bronze_partner.partner_inventory_snapshot where dl_update_timestamp>='{hwm}'
        """.format(**source_tables,hwm=hwm)
  logger.debug("query : " + query)
  return(query)

# COMMAND ----------

# DBTITLE 1,Source Query
def get_query(hwm,source_system_key):
  logger.debug("hwm: " + str(hwm))
  query ="""
SELECT 
md5(concat(nvl(i.partnerId,''),nvl(a.ACCOUNT_ID,''),nvl(i.ItemNumber,''),nvl(i.InventorySnapshotId,''),nvl(i.InventorySnapshotDate,''))) as id
,'inventory' type
,cast(i.partnerId as int) AS SourceSystemKey
,a.ACCOUNT_ID AS AccountId
,a.serviceline_key AS DP_SERVICELINE_KEY
,i.warehouseCode warehouseId
,i.warehouseCode AS wse_warehouseCode
,i.WarehouseTimeZone warehouseTimeZone
,NULL AS addressLine1
,NULL AS addressLine2
,i.address_city city
,i.address_stateProvince stateProvince
,NULL AS postalCode
,i.address_country country
,0 AS lpnOnHandCount
,i.availableQuantity AS sum_onHandQuantity
from sc360_uat.bronze_partner.partner_inventory_snapshot i
join delta_fetch_tv d
on i.partnerId = d.partnerId
inner join sc360_uat.sc360_metadata.account_system_serviceline a
on a.ACCOUNT_NUMBER = i.customerAccountNumber
where 
i.partnerId in {source_system_key}
and i.warehouseCode is not null
and a.SYSTEM_NAME = 'PARTNER'
group by
'inventory'
,i.partnerId
,a.ACCOUNT_ID
,i.ItemNumber
,i.InventorySnapshotId
,i.InventorySnapshotDate
,a.serviceline_key
--,i.FacilityId
,i.warehouseCode 
,i.WarehouseTimeZone
-- ,wse.ADDRESS_LINE_1
-- ,wse.ADDRESS_LINE_2
,i.address_City
,i.address_StateProvince
--,i.WarehousePostalCode
,i.address_Country
,i.availableQuantity
        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key=source_system_key)
  logger.debug("query : " + query)
  return(query)

# COMMAND ----------

# DBTITLE 1,MAIN
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema='sc360_uat.sc360_gold_partner'
    table_name = 'digital_summary_inventory_agg'
    target_table = f'{schema}.{table_name}'
    source=f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_digital_summary_inventory_agg' ####Notebook name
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
        
        
        
        ############################ Get Delta ###################################################
        delta =spark.sql(get_delta_query(hwm))
        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        # if hwm!='1900-01-01 00:00:00':
        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
        #         return
        #     # unique_partitions = partition_key_string(part_df,'["SOURCESYSTEMKEY","CREATION_DATE_KEY"]') #c3.0
        #     unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        #     unique_partitions = partition_key_string(part_df,'["Source_system_key","CREATION_DATE_KEY"]') #c3.0
        #     unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey","CREATION_DATE_KEY"]') #c3.0
        #     part_key = unique_month_partitions.replace('t.','')
        # else:
        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
        #         return
        #     #unique_partitions=partition_key_string(part_df,'["SOURCESYSTEMKEY"]') #c3.0
        #     unique_partitions=partition_key_string(part_df,'["Source_system_key"]')  #c3.0
        #     unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')  #c3.0
        #     part_key = unique_partitions.replace('t.','') #c3.0
        #     #part_key ="CREATION_DATE_KEY >= '1900-01-01' and "
        # logger.info(f'part_key: {part_key}') 

          
        ##################################################################################################
        part_key = ''
        
        logger.info('Getting source query')
        source_query = get_query(hwm,source_system_key)

        logger.info('Reading source data ...')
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
                
        ## Partition information
        source_system_key_part = ''
        # partition_keys_value_string = unique_partitions_target
        # partition_keys_value_string = source_system_key_part + partition_keys_value_string
        partition_keys_value_string =''
        logger.info(f'partition_key_string: {partition_keys_value_string}') #c3.0
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')
        # src_df.display()
        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        #Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid,3600)
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
        # purge_clause = f"sourcesystemkey in {source_system_key} and SummaryDateTimeReceived < current_date-({days_back}+10)"
        #audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)  
                      
        logger.info('Process finished successfully.')
        
        #optimize
        # optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}") #c3.0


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
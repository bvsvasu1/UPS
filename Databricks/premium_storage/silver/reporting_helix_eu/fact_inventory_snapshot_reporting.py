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

# dbutils.widgets.text("silver_fact_inventory_snapshot_override_hwm", "","")
# dbutils.widgets.get("silver_fact_inventory_snapshot_override_hwm")
# override_hwm = getArgument("silver_fact_inventory_snapshot_override_hwm").strip()
# logger.debug("silver_fact_inventory_snapshot_override_hwm: " + override_hwm)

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
   select SOURCE_SYSTEM_KEY,
  cast(-1 as decimal(18,0)) as CLIENT_KEY,
  cast(-1 as decimal(18,0)) as WAREHOUSE_KEY,
  cast(-1 as decimal(18,0)) as ITEM_KEY,
  max(LPN_NUMBER) as LPN_NUMBER,
  concat_ws(',', collect_set(DISPOSITION_CODE)) as DISPOSITION_CODE,
  max(SERIAL_OR_LOT) as SERIAL_OR_LOT,
  max(LPN_HDR_CREATION_DATE) as                         LPN_HDR_CREATION_DATE,
  max(UTC_LPN_HDR_CREATION_DATE) as                       UTC_LPN_HDR_CREATION_DATE,
  max(concat(LPN_HDR_CREATION_DATE, ' ',nvl(concat(case when TZ_OFFSET_LPN_HDR_CREATION_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_LPN_HDR_CREATION_DATE)*3600 as timestamp),12,5)),'+00:00'))) as LOFST_LPN_HDR_CREATION_DATE, --T0.1
  max(RECEIVED_DATE) as                                   RECEIVED_DATE,
  max(UTC_RECEIVED_DATE) as                               UTC_RECEIVED_DATE,
  max(concat(RECEIVED_DATE, ' ',nvl(concat(case when TZ_OFFSET_RECEIVED_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_RECEIVED_DATE)*3600 as timestamp),12,5)),'+00:00'))) as LOFST_RECEIVED_DATE,--T0.1
  max(EXPIRATION_DATE) as                               EXPIRATION_DATE,
  max(UTC_EXPIRATION_DATE) as                           UTC_EXPIRATION_DATE,
  max(concat(EXPIRATION_DATE, ' ',nvl(concat(case when TZ_OFFSET_EXPIRATION_DATE < 0 then '-' else '+' end, substr(cast(abs(TZ_OFFSET_EXPIRATION_DATE)*3600 as timestamp),12,5)),'+00:00'))) as LOFST_EXPIRATION_DATE,--T0.1
  sum(RECEIVED_QUANTITY) as                               RECEIVED_QUANTITY,
  sum(ON_HAND_QUANTITY) as                                ON_HAND_QUANTITY,
  sum(ON_HOLD_QUANTITY) as                                ON_HOLD_QUANTITY,
  sum(ALLOCATED_QUANTITY) as                              ALLOCATED_QUANTITY,
  sum(AVAILABLE_QUANTITY) as                              AVAILABLE_QUANTITY,
  sum(UNALLOCATABLE_QUANTITY) as                          UNALLOCATABLE_QUANTITY,
  sum(PRN_QUANTITY) as                                    PRN_QUANTITY,
  sum(QUARANTINE_QUANTITY) as                             QUARANTINE_QUANTITY,
  sum(POTENTIAL_VARIANCE_QUANTITY) as                     POTENTIAL_VARIANCE_QUANTITY,
  sum(GOOD_QUANTITY) as                                   GOOD_QUANTITY,
  sum(NEW_QUANTITY) as                                    NEW_QUANTITY,
  INVENTORY_SDUK,
  CLIENT_SDUK,
  WAREHOUSE_SDUK,
  ITEM_SDUK,
  AVAILABLE_FLAG,
  max(dl_insert_timestamp)  as                  ETL_INSERT_DATE,
  max(dl_update_timestamp)  as                  ETL_UPDATE_DATE,
  cast(0 as decimal(18,0)) as                   ETL_BATCH_NUMBER,
  max(DESIGNATOR) as                            DESIGNATOR,
  max(VENDOR_SERIAL_NUMBER) as                  VENDOR_SERIAL_NUMBER,
  max(VENDOR_LOT_NUMBER) as                     VENDOR_LOT_NUMBER,
  max(INV_REF_1) as                             INV_REF_1,
  max(INV_REF_2) as                             INV_REF_2,
  max(INV_REF_3) as                             INV_REF_3,
  max(INV_REF_4) as                             INV_REF_4,
  max(INV_REF_5) as                             INV_REF_5,
  max(HOLD_CODE) as                             HOLD_CODE,
  max(PRODUCT_STATUS) as                        PRODUCT_STATUS,
  max(BATCH_STATUS) as                          BATCH_STATUS,
  max(SHELF_LIFE) as                            SHELF_LIFE,
  max(STORAGE_TYPE) as                          STORAGE_TYPE,
  max(BATCH_HOLD_REASON) as                     BATCH_HOLD_REASON,
  max(HOLD_DESCRIPTION) as                      HOLD_DESCRIPTION,
  max(cast(NET_AVAILABLE_UNITS as decimal(22,4))) as NET_AVAILABLE_UNITS,
  sum(INTRANSIT_QUANTITY) as                  INTRANSIT_QUANTITY,
  max(CATEGORY) as                            CATEGORY,
  sum(Rework_QUANTITY) as                     REWORK_QUANTITY,
  sum(cast(QC_HOLD_QTY as numeric(22,4))) as  QC_HOLD_QTY
  --sum(DUE_IN_QUANTITY) as                     DUE_IN_QUANTITY
          FROM sc360_silver.FACT_INVENTORY_SNAPSHOT
          WHERE SOURCE_SYSTEM_KEY in  {source_system_key_list}  and dl_update_timestamp > '{hwm}' 
          group by SOURCE_SYSTEM_KEY,
            INVENTORY_SDUK,
            CLIENT_SDUK,
            WAREHOUSE_SDUK,
            ITEM_SDUK,
            AVAILABLE_FLAG
           
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key_list=source_system_key_list))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_inventory_snapshot'
    target_table = f'{schema}.{table_name}'
    source='reporting_extract'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_inventory_snapshot_reporting' ####Notebook name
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
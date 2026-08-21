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

# DBTITLE 1,Importing softeon common variables
# %run "../../includes/common_variables"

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

# dbutils.widgets.text("silver_fact_inventory_snapshot_reporting_override_hwm", "","")
# dbutils.widgets.get("silver_fact_inventory_snapshot_reporting_override_hwm")
# override_hwm = getArgument("silver_fact_inventory_snapshot_reporting_override_hwm").strip()
# logger.debug("silver_fact_inventory_snapshot_reporting_override_hwm: " + override_hwm)

dbutils.widgets.text("hwm_reference", "","")
dbutils.widgets.get("hwm_reference")
hwm_reference = getArgument("hwm_reference").strip()
logger.debug("hwm_reference: " + hwm_reference)

dbutils.widgets.text("target_folder", "","")
dbutils.widgets.get("target_folder")
target_folder = getArgument("target_folder").strip()
logger.debug("target_folder: " + target_folder)

dbutils.widgets.text("overall_override_hwm", "1900-01-01 00:00:00")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

# dbutils.widgets.text("overall_override_hwm", "","")
# dbutils.widgets.get("overall_override_hwm")
# overall_override_hwm = getArgument("overall_override_hwm").strip()
# logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("source_system_key_list", "","")
dbutils.widgets.get("source_system_key_list")
source_system_key_list = getArgument("source_system_key_list").strip()
logger.debug("source_system_key_list: " + source_system_key_list)

# COMMAND ----------

df_cust=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_CUSTOMER/")
df_cust_inv=df_cust.select('source_system_key','CUSTOMER_ACCOUNT_SDUK','customerkey').distinct()
df_cust_inv.createOrReplaceTempView("DIM_CUSTOMER_INV_vw")
# df_cust.display()

# COMMAND ----------

df_wh_dist=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_WAREHOUSE/")
df_warehouse=df_wh_dist.select('source_system_key','warehouse_key','WAREHOUSE_SDUK').distinct()
df_warehouse.createOrReplaceTempView("dim_warehouse_inv_vw")
# df_warehouse.display()

# COMMAND ----------

df_item_dist=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_ITEM/")
df_item=df_item_dist.select('source_system_key','item_key','item_sduk').distinct()
df_item.createOrReplaceTempView("dim_item_inv_vw")
# df_item.display()

# COMMAND ----------

# DBTITLE 1,Source query
# def get_query(hwm,days_back,part_key,source_system_key_list):
#     logger.debug("hwm: " + str(hwm))
#     query =("""
#           select SOURCE_SYSTEM_KEY,
#   cast(-1 as decimal(18,0)) as CLIENT_KEY,
#   cast(-1 as decimal(18,0)) as WAREHOUSE_KEY,
#   cast(-1 as decimal(18,0)) as ITEM_KEY,
#   max(LPN_NUMBER) as LPN_NUMBER,
#   concat_ws(',', collect_set(DISPOSITION_CODE)) as DISPOSITION_CODE,
#   max(SERIAL_OR_LOT) as SERIAL_OR_LOT,
#   max(LPN_HDR_CREATION_DATE) as                         LPN_HDR_CREATION_DATE,
#   max(UTC_LPN_HDR_CREATION_DATE) as                       UTC_LPN_HDR_CREATION_DATE,
#   max(LOFST_LPN_HDR_CREATION_DATE) as                     LOFST_LPN_HDR_CREATION_DATE,
#   max(RECEIVED_DATE) as                                   RECEIVED_DATE,
#   max(UTC_RECEIVED_DATE) as                               UTC_RECEIVED_DATE,
#   max(LOFST_RECEIVED_DATE) as                           LOFST_RECEIVED_DATE,
#   max(EXPIRATION_DATE) as                               EXPIRATION_DATE,
#   max(UTC_EXPIRATION_DATE) as                           UTC_EXPIRATION_DATE,
#   max(LOFST_EXPIRATION_DATE) as                         LOFST_EXPIRATION_DATE,
#   sum(RECEIVED_QUANTITY) as                               RECEIVED_QUANTITY,
#   sum(ON_HAND_QUANTITY) as                                ON_HAND_QUANTITY,
#   sum(ON_HOLD_QUANTITY) as                                ON_HOLD_QUANTITY,
#   sum(ALLOCATED_QUANTITY) as                              ALLOCATED_QUANTITY,
#   sum(AVAILABLE_QUANTITY) as                              AVAILABLE_QUANTITY,
#   sum(UNALLOCATABLE_QUANTITY) as                          UNALLOCATABLE_QUANTITY,
#   sum(PRN_QUANTITY) as                                    PRN_QUANTITY,
#   sum(QUARANTINE_QUANTITY) as                             QUARANTINE_QUANTITY,
#   sum(POTENTIAL_VARIANCE_QUANTITY) as                     POTENTIAL_VARIANCE_QUANTITY,
#   sum(GOOD_QUANTITY) as                                   GOOD_QUANTITY,
#   sum(NEW_QUANTITY) as                                    NEW_QUANTITY,
#   INVENTORY_SDUK,
#   CLIENT_SDUK,
#   WAREHOUSE_SDUK,
#   ITEM_SDUK,
#   AVAILABLE_FLAG,
#   max(dl_insert_timestamp)  as                  ETL_INSERT_DATE,
#   max(dl_update_timestamp)  as                  ETL_UPDATE_DATE,
#   cast(0 as decimal(18,0)) as                   ETL_BATCH_NUMBER,
#   max(DESIGNATOR) as                            DESIGNATOR,
#   max(VENDOR_SERIAL_NUMBER) as                  VENDOR_SERIAL_NUMBER,
#   max(VENDOR_LOT_NUMBER) as                     VENDOR_LOT_NUMBER,
#   max(INV_REF_1) as                             INV_REF_1,
#   max(INV_REF_2) as                             INV_REF_2,
#   max(INV_REF_3) as                             INV_REF_3,
#   max(INV_REF_4) as                             INV_REF_4,
#   max(INV_REF_5) as                             INV_REF_5,
#   max(HOLD_CODE) as                             HOLD_CODE,
#   max(PRODUCT_STATUS) as                        PRODUCT_STATUS,
#   max(BATCH_STATUS) as                          BATCH_STATUS,
#   max(SHELF_LIFE) as                            SHELF_LIFE,
#   max(STORAGE_TYPE) as                          STORAGE_TYPE,
#   max(BATCH_HOLD_REASON) as                     BATCH_HOLD_REASON,
#   max(HOLD_DESCRIPTION) as                      HOLD_DESCRIPTION,
#   max(cast(NET_AVAILABLE_UNITS as decimal(22,4))) as NET_AVAILABLE_UNITS,
#   sum(INTRANSIT_QUANTITY) as                  INTRANSIT_QUANTITY,
#   max(CATEGORY) as                            CATEGORY,
#   sum(Rework_QUANTITY) as                     REWORK_QUANTITY,
#   sum(cast(QC_HOLD_QTY as numeric(22,4))) as  QC_HOLD_QTY
#   --sum(DUE_IN_QUANTITY) as                     DUE_IN_QUANTITY
#           FROM sc360_silver.FACT_INVENTORY_SNAPSHOT
#           WHERE SOURCE_SYSTEM_KEY in {source_system_key_list}  and dl_update_timestamp > '{hwm}' 
#           group by SOURCE_SYSTEM_KEY,
#             INVENTORY_SDUK,
#             CLIENT_SDUK,
#             WAREHOUSE_SDUK,
#             ITEM_SDUK,
#             AVAILABLE_FLAG
           
#         """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key_list=source_system_key_list))
#     logger.info("query : " + query)
#     return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key_list):
    logger.debug("hwm: " + str(hwm))
    query =("""
with cte as 
(
 select INV.SOURCE_SYSTEM_KEY,
  -- cast(-1 as decimal(18,0)) as CLIENT_KEY,
  --cast(nvl(dc.customerkey,-1)as decimal(18, 0)) as CLIENT_KEY,
   --cast(-1 as decimal(18,0)) as WAREHOUSE_KEY,
  --cast(nvl(dw.WAREHOUSE_KEY,-1)as decimal(18, 0)) as WAREHOUSE_KEY,
  -- cast(-1 as decimal(18,0)) as ITEM_KEY,
  --cast(nvl(di.ITEM_KEY,-1)as decimal(18, 0)) as ITEM_KEY,
  max(LPN_NUMBER) as LPN_NUMBER,
  concat_ws(',', collect_set(DISPOSITION_CODE)) as DISPOSITION_CODE,
  max(INV.SERIAL_OR_LOT) as SERIAL_OR_LOT,
  max(LPN_HDR_CREATION_DATE) as                         LPN_HDR_CREATION_DATE,
  max(UTC_LPN_HDR_CREATION_DATE) as                       UTC_LPN_HDR_CREATION_DATE,
  max(LOFST_LPN_HDR_CREATION_DATE) as                     LOFST_LPN_HDR_CREATION_DATE,
  max(RECEIVED_DATE) as                                   RECEIVED_DATE,
  max(UTC_RECEIVED_DATE) as                               UTC_RECEIVED_DATE,
  max(LOFST_RECEIVED_DATE) as                           LOFST_RECEIVED_DATE,
  max(EXPIRATION_DATE) as                               EXPIRATION_DATE,
  max(UTC_EXPIRATION_DATE) as                           UTC_EXPIRATION_DATE,
  max(LOFST_EXPIRATION_DATE) as                         LOFST_EXPIRATION_DATE,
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
  INV.CLIENT_SDUK,
  INV.WAREHOUSE_SDUK,
  INV.ITEM_SDUK,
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
          FROM sc360_silver.FACT_INVENTORY_SNAPSHOT INV
          WHERE INV.SOURCE_SYSTEM_KEY in {source_system_key_list}  and INV.dl_update_timestamp > '{hwm}' 
          group by INV.SOURCE_SYSTEM_KEY,
          INVENTORY_SDUK,
          INV.CLIENT_SDUK,
          INV.WAREHOUSE_SDUK,
          INV.ITEM_SDUK,
          AVAILABLE_FLAG
          )
          select cte.*,
           cast(nvl(dc.customerkey,-1)as decimal(18, 0)) as CLIENT_KEY,
           cast(nvl(dw.WAREHOUSE_KEY,-1)as decimal(18, 0)) as WAREHOUSE_KEY,
           cast(nvl(di.ITEM_KEY,-1)as decimal(18, 0)) as ITEM_KEY
   from cte 
          left join DIM_CUSTOMER_INV_vw dc on dc.CUSTOMER_ACCOUNT_SDUK=cte.CLIENT_SDUK and  cte.SOURCE_SYSTEM_KEY=dc.SOURCE_SYSTEM_KEY
          left join dim_warehouse_inv_vw dw on dw.WAREHOUSE_SDUK=cte.WAREHOUSE_SDUK and  cte.SOURCE_SYSTEM_KEY=dw.SOURCE_SYSTEM_KEY
          left join dim_item_inv_vw di on di.item_sduk=cte.item_sduk and cte.SOURCE_SYSTEM_KEY=di.SOURCE_SYSTEM_KEY
          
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
    source=f'{hwm_reference}'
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
        
        # logger.debug("Adding audit columns")
        # src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Generating paruet extract : {table_name}')
        src_df.write.mode("overwrite").parquet(f'abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver/{target_folder}/{table_name}')

        logger.info(f'Generating paruet extract finished: {table_name}')
        ##################################################################################################
                

        # ## Setting HWM
        # logger.info('setting hwm')
        # res=set_hwm(source,table_name,start_time,pid)
        # logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')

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
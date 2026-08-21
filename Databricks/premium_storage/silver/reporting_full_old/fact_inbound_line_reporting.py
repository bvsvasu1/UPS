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

# dbutils.widgets.text("silver_fact_inbound_line_reporting_override_hwm", "","")
# dbutils.widgets.get("silver_fact_inbound_line_reporting_override_hwm")
# override_hwm = getArgument("silver_fact_inbound_line_reporting_override_hwm").strip()
# logger.debug("silver_fact_inbound_line_reporting_override_hwm: " + override_hwm)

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

# %python
# df=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_CUSTOMER")
# df.createOrReplaceTempView("dim_customer_vw")

# COMMAND ----------

df_cust=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_CUSTOMER/")
df_cust_fil=df_cust.select('source_system_key','CUSTOMER_ACCOUNT_SDUK','customerkey').distinct()
df_cust_fil.createOrReplaceTempView("DIM_CUSTOMER_FIL_vw")
# df_cust.display()

# COMMAND ----------

# %python
# df1=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_ITEM")
# df1.createOrReplaceTempView("dim_item_vw")

# COMMAND ----------

df_item_dist=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_ITEM/")
df_item_fil=df_item_dist.select('source_system_key','item_key','item_sduk').distinct()
df_item_fil.createOrReplaceTempView("dim_item_fil_vw")
# df_item.display()

# COMMAND ----------

# %python
# df2=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_WAREHOUSE")
# df2.createOrReplaceTempView("dim_warehouse_vw")

# COMMAND ----------

df_wh_dist=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_WAREHOUSE/")
df_warehousefil=df_wh_dist.select('source_system_key','warehouse_key','WAREHOUSE_SDUK').distinct()
df_warehousefil.createOrReplaceTempView("dim_warehouse_fil_vw")
# df_warehouse.display()

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key_list):
    logger.debug("hwm: " + str(hwm))
    query =("""
          select 
  i.SOURCE_SYSTEM_KEY as SOURCE_SYSTEM_KEY,
  -- cast(-1 as decimal(18, 0)) as CLIENT_KEY,
  cast(nvl(dc.customerkey,-1)as decimal(18, 0)) as CLIENT_KEY,
  --cast(-1 as decimal(18, 0)) as WAREHOUSE_KEY,
  cast(nvl(dw.WAREHOUSE_KEY,-1)as decimal(18, 0)) as WAREHOUSE_KEY,
  -- cast(-1 as decimal(18, 0)) as ITEM_KEY,
  cast(nvl(di.ITEM_KEY,-1)as decimal(18, 0)) as ITEM_KEY,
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
  LOFST_INBND_HDR_CREATION_DATE,
  INBND_LINE_CREATION_DATE,
  UTC_INBND_LINE_CREATION_DATE,
  LOFST_INBND_LINE_CREATION_DATE,
  INBND_HDR_SHIPPED_DATE,
  UTC_INBND_HDR_SHIPPED_DATE,
  LOFST_INBND_HDR_SHIPPED_DATE,
  IL_FIRST_RCVD_DATE,
  UTC_IL_FIRST_RCVD_DATE,
  LOFST_IL_FIRST_RCVD_DATE,
  IL_LAST_PUTAWAY_DATE,
  UTC_IL_LAST_PUTAWAY_DATE,
  LOFST_IL_LAST_PUTAWAY_DATE,
  INBND_LINE_SHIPPED_QTY,
  INBND_LINE_RECEIVED_QTY,
  INBOUND_LINE_SDUK,
  CLIENT_SDUK,
  i.WAREHOUSE_SDUK as WAREHOUSE_SDUK,
  i.ITEM_SDUK as ITEM_SDUK,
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
  sc360_silver.FACT_INBOUND_LINE i
  left join dim_customer_fil_vw dc ON i.CLIENT_SDUK = dc.CUSTOMER_ACCOUNT_SDUK AND i.source_system_key = dc.SOURCE_SYSTEM_KEY
  left join dim_item_fil_vw di ON i.item_sduk = di.item_sduk	AND i.source_system_key = di.SOURCE_SYSTEM_KEY
  left join dim_warehouse_fil_vw dw ON i.WAREHOUSE_SDUK = dw.WAREHOUSE_SDUK AND i.source_system_key = dw.SOURCE_SYSTEM_KEY
    WHERE i.SOURCE_SYSTEM_KEY in {source_system_key_list}  and i.dl_update_timestamp > '{hwm}' 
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
    source=f'{hwm_reference}'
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
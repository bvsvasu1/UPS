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

# dbutils.widgets.text("silver_fact_order_line_reporting_override_hwm", "","")
# dbutils.widgets.get("silver_fact_order_line_reporting_override_hwm")
# override_hwm = getArgument("silver_fact_order_line_reporting_override_hwm").strip()
# logger.debug("silver_fact_order_line_reporting_override_hwm: " + override_hwm)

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

df=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_CUSTOMER")
df.createOrReplaceTempView("dim_customer_vw")

# COMMAND ----------

df1=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_CARRIER_LOS")
df1.createOrReplaceTempView("dim_carrier_los_vw")

# COMMAND ----------

df3=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_WAREHOUSE")
df3.createOrReplaceTempView("dim_warehouse_vw")

# COMMAND ----------

# %python
# df2=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/silver_Reporting_fullload/DIM_GEO_LOCATION")
# df2.createOrReplaceTempView("dim_geo_location_vw")

# COMMAND ----------

# %python
# df4=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/gld_to_adls_parquet/dim_service")
# df4.createOrReplaceTempView("dim_service_vw")

# COMMAND ----------

df5=spark.read.parquet("abfss://interface@sasailuateastus2.dfs.core.windows.net/outbound/gldreporting/gld_to_adls_parquet/DIM_ITEM")
df5.createOrReplaceTempView("dim_item_vw")

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key_list):
    logger.debug("hwm: " + str(hwm))
    query =("""
            select 
  FOL.SOURCE_SYSTEM_KEY as SOURCE_SYSTEM_KEY,
  --cast(-1 as decimal(18, 0)) as CLIENT_KEY,
  cast(nvl(dc.customerkey,-1)as decimal(18, 0)) as CLIENT_KEY,
  --cast(-1 as decimal(18, 0)) as WAREHOUSE_KEY,
  cast(nvl(dw.WAREHOUSE_KEY,-1)as decimal(18, 0)) as WAREHOUSE_KEY,
  --cast(-1 as decimal(18, 0)) as CARRIER_LOS_KEY,
  cast(nvl(dcl.CARRIER_LOS_KEY,-1)as decimal(18, 0)) as CARRIER_LOS_KEY,
  cast(-1 as decimal(18, 0)) as SERVICE_KEY,
  -- cast(nvl(SERVICE_KEY,-1)as decimal(18, 0)) as SERVICE_KEY,
  cast(-1 as decimal(18, 0)) as ORIGIN_LOCATION_KEY,
  -- cast(nvl(GEO_LOCATION_KEY,-1)as decimal(18, 0)) as ORIGIN_LOCATION_KEY,
  cast(-1 as decimal(18, 0)) as DESTINATION_LOCATION_KEY,
  -- cast(nvl(GEO_LOCATION_KEY,-1)as decimal(18, 0)) as DESTINATION_LOCATION_KEY,
  --cast(-1 as decimal(18, 0)) as ITEM_KEY,
  cast(nvl(di.ITEM_KEY,-1)as decimal(18, 0)) as ITEM_KEY,
  UPS_ORDER_NUMBER,
  UPS_ORDER_LINE_NUMBER,
  DC_FSL_FLAG,
  SOURCE_ORDER_LINE_STATUS,
  SOURCE_ORDER_LINE_SUB_STATUS,
  ORDER_CANCELLED_FLAG,
  ORDER_LINE_CANCELLED_FLAG,
  ORDER_PLACED_DATE,
  UTC_ORDER_PLACED_DATE,
  LOFST_ORDER_PLACED_DATE,
  ORDER_LINE_CREATED_DATE,
  UTC_ORDER_LINE_CREATED_DATE,
  LOFST_ORDER_LINE_CREATED_DATE,
  OL_PICK_RELEASED_DATE,
  UTC_OL_PICK_RELEASED_DATE,
  LOFST_OL_PICK_RELEASED_DATE,
  OL_PICKED_DATE,
  UTC_OL_PICKED_DATE,
  LOFST_OL_PICKED_DATE,
  OL_SHIPPED_DATE,
  UTC_OL_SHIPPED_DATE,
  LOFST_OL_SHIPPED_DATE,
  OL_CANCELLED_DATE,
  UTC_OL_CANCELLED_DATE,
  LOFST_OL_CANCELLED_DATE,
  ORDER_PLACED_DATE_KEY,
  ORDER_PLACED_TIME_KEY,
  OL_CREATED_DATE_KEY,
  OL_CREATED_TIME_KEY,
  OL_PICK_RELEASED_DATE_KEY,
  OL_PICK_RELEASED_TIME_KEY,
  OL_PICKED_DATE_KEY,
  OL_PICKED_TIME_KEY,
  OL_SHIPPED_DATE_KEY,
  OL_SHIPPED_TIME_KEY,
  OL_CANCELLED_DATE_KEY,
  OL_CANCELLED_TIME_KEY,
  ORDER_LINE_COUNT,
  ORDER_LINE_QUANTITY,
  ORDER_LINE_SDUK,
  CLIENT_SDUK,
  FOL.WAREHOUSE_SDUK,
  FOL.CARRIER_LOS_SDUK,
  SERVICE_SDUK,
  FOL.ORIGIN_LOCATION_SDUK,
  FOL.DESTINATION_LOCATION_SDUK,
  FOL.ITEM_SDUK,
  dl_insert_timestamp as ETL_INSERT_DATE,
  dl_update_timestamp as ETL_UPDATE_DATE,
  cast(0 as decimal(18, 0)) as ETL_BATCH_NUMBER,
  SHIPPED_QUANTITY,
  CANCEL_REASON,
  FOL.STD_SKU_FLAG,
  cast(NULL as timestamp) as DML_DATE,
  cast(NULL as int) as DML_DATE_KEY,
  UPS_ORDER_LINE_REF_VALUE_1,
  UPS_ORDER_LINE_REF_VALUE_2,
  UPS_ORDER_LINE_REF_VALUE_3,
  UPS_ORDER_LINE_REF_VALUE_4,
  UPS_ORDER_LINE_REF_VALUE_5,
  cast(NULL as decimal(18, 4)) as OrderWeight,
  cast(NULL as decimal(18, 4)) as TotalWeight,
  cast(NULL as bigint) as BoxHUCount,
  cast(NULL as decimal(14, 5)) as UnitsRequested,
  cast(NULL as timestamp) as OrderStartDate,
  cast(NULL as timestamp) as OrderReceivedDate,
  cast(NULL as string) as PONumber,
  UTC_ORDER_PLACED_MONTH_PART_KEY,
  is_deleted,
  DOM_ORDER_NUMBER,
  ALLOC_QTY,
  SHIPPED_QTY,
  CANCEL_QTY,
  BACKORD_QTY
FROM
   sc360_silver.FACT_ORDER_LINE FOL
  left join DIM_CUSTOMER_vw dc ON FOL.CLIENT_SDUK = dc.CUSTOMER_ACCOUNT_SDUK AND FOL.source_system_key = dc.SOURCE_SYSTEM_KEY
  left join dim_carrier_los_vw dcl ON FOL.carrier_los_sduk = dcl.carrier_los_sduk AND FOL.source_system_key = dcl.SOURCE_SYSTEM_KEY
  left join dim_warehouse_vw dw ON FOL.WAREHOUSE_SDUK = dw.WAREHOUSE_SDUK AND FOL.source_system_key = dw.SOURCE_SYSTEM_KEY
  left join dim_item_vw di ON FOL.item_sduk = di.item_sduk AND FOL.source_system_key = di.SOURCE_SYSTEM_KEY  
  -- left join dim_service_vw ds on ds.SERVICE_SDUK=i.SERVICE_SDUK and  FOL.SOURCE_SYSTEM_KEY=ds.SOURCE_SYSTEM_KEY
  -- left join dim_geo_location_vw dgo  ON FOL.origin_location_sduk = dgo.GEO_LOCATION_SDUK AND FOL.source_system_key = dgo.SOURCE_SYSTEM_KEY
  -- left join dim_geo_location_vw dgd ON FOL.destination_location_SDUK = dgd.GEO_LOCATION_SDUK AND FOL.source_system_key = dgd.SOURCE_SYSTEM_KEY
        WHERE FOL.SOURCE_SYSTEM_KEY in {source_system_key_list}  and FOL.dl_update_timestamp > '{hwm}' 
              qualify row_number() over (partition by ORDER_LINE_SDUK order by UPS_ORDER_NUMBER) = 1

        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key_list=source_system_key_list))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_order_line'
    target_table = f'{schema}.{table_name}'
    source=f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_order_line_reporting' ####Notebook name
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
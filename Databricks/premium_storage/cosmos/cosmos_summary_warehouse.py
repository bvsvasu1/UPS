# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780</br>
# MAGIC v0.2  Sanjiv - Updated warehouseCode for Softeon 
# MAGIC </br>T0.1 Parameterizing source system key - Ruby
# MAGIC </br>c0.1 offboarding softdeletion

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../includes/common_udfs"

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

# DBTITLE 1,Cosmos connection
#Cosmos connection
cosmosContainerName = "dim_warehouse"

cfg = {
  "spark.cosmos.accountEndpoint" : cosmosEndpoint,
  "spark.cosmos.accountKey" : cosmosMasterKey,
  "spark.cosmos.database" : cosmosDatabaseName,
  "spark.cosmos.container" : cosmosContainerName
}

# COMMAND ----------

# DBTITLE 1,Parameters
"""
Global Parameters
"""

dbutils.widgets.text("cosmos_warehouse_override_hwm", "","")
dbutils.widgets.get("cosmos_warehouse_override_hwm")
override_hwm = getArgument("cosmos_warehouse_override_hwm").strip()
logger.debug("cosmos_warehouse_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

#T0.1 start 
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("hwm_reference_cosmos", "","")
dbutils.widgets.get("hwm_reference_cosmos")
hwm_reference_cosmos = getArgument("hwm_reference_cosmos").strip()
logger.debug("hwm_reference_cosmos: " + hwm_reference_cosmos)
#T0.1 end

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,source_system_key,part_key=None):
    logger.debug("hwm: " + str(hwm))
    query =("""
          
           SELECT
            md5(concat(nvl(C.GLD_ACCOUNT_MAPPED_KEY,''),nvl(c.DP_SERVICELINE_KEY,''),nvl(W.GLD_WAREHOUSE_MAPPED_KEY,''))) as id,
            C.GLD_ACCOUNT_MAPPED_KEY AccountId,
            c.DP_SERVICELINE_KEY,
            W.GLD_WAREHOUSE_MAPPED_KEY warehouseId,
            CASE WHEN SS.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' THEN BUILDING_CODE ELSE WAREHOUSE_CODE END warehouseCode,  --v0.2
            W.WAREHOUSE_TIME_ZONE warehouseTimeZone,
            W.ADDRESS_LINE_1 addressLine1,
            W.ADDRESS_LINE_2 addressLine2,
            W.CITY city,
            W.PROVINCE stateProvince,
            W.POSTAL_CODE postalCode,
            W.COUNTRY country,
            W.SOURCE_SYSTEM_KEY,
            0 as is_deleted,    -- c0.1
            -1 as ttl           -- c0.1
            FROM {dim_customer} C
            INNER JOIN {account_type_digital} GLAT ON C.GLD_ACCOUNT_MAPPED_KEY = GLAT.ACCOUNT_ID
            INNER JOIN {dim_warehouse} W on C.SOURCE_SYSTEM_KEY = W.SOURCE_SYSTEM_KEY
            INNER JOIN {dim_source_system} SS ON c.SOURCE_SYSTEM_KEY = SS.SOURCE_SYSTEM_KEY
            WHERE
            array_contains(transform(split(C.Mapped_Warehouse_code,','),x -> trim(x)), TRIM(CASE WHEN SS.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' THEN W.BUILDING_CODE ELSE W.WAREHOUSE_CODE END))   --v0.2
            and W.GLD_WAREHOUSE_MAPPED_KEY IS NOT NULL
            and (W.dl_update_timestamp >= '{hwm}' or C.dl_update_timestamp >= '{hwm}'
            -- or GLAT.dl_update_timestamp >= '{hwm}'
             )
             and C.SOURCE_SYSTEM_KEY in {source_system_key} --T0.1

            GROUP BY
            C.GLD_ACCOUNT_MAPPED_KEY,
            c.DP_SERVICELINE_KEY,
            W.GLD_WAREHOUSE_MAPPED_KEY,
            CASE WHEN SS.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' THEN BUILDING_CODE ELSE WAREHOUSE_CODE END,  --v0.2
            W.WAREHOUSE_TIME_ZONE,
            W.ADDRESS_LINE_1,
            W.ADDRESS_LINE_2,
            W.CITY,
            W.PROVINCE,
            W.POSTAL_CODE,
            W.COUNTRY,
            W.SOURCE_SYSTEM_KEY

            --c0.1 start
            UNION     

            SELECT EX.id,
            EX.AccountId,
            EX.DP_SERVICELINE_KEY,
            EX.warehouseId,
            EX.warehouseCode,
            EX.warehouseTimeZone,
            EX.addressLine1,
            EX.addressLine2,
            EX.city,
            EX.stateProvince,
            EX.postalCode,
            EX.country,
            EX.SOURCE_SYSTEM_KEY,
            1 as is_deleted,
            60 as ttl 
            from existing_doc EX
            LEFT JOIN {dim_customer} C on EX.AccountId=c.GLD_ACCOUNT_MAPPED_KEY and 
            EX.DP_SERVICELINE_KEY=c.DP_SERVICELINE_KEY and EX.SOURCE_SYSTEM_KEY= c.SOURCE_SYSTEM_KEY
            where c.GLD_ACCOUNT_MAPPED_KEY is null and c.DP_SERVICELINE_KEY is null and EX.ACCOUNTID is not null 
            and ex.DP_SERVICELINE_KEY is not null 
            and ex.source_system_key in {source_system_key}
            --c0.1 end




        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema = f'{hwm_reference_cosmos}'
    table_name = 'cosmos_digital_summary_warehouse'
    target_table = f'{schema}.{table_name}'
    source=schema
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'cosmos_summary_warehouse' ####Notebook name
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
        

        existing_df=spark.read.format("cosmos.oltp").options(**cfg).load()   ##c0.1
        existing_df.createOrReplaceTempView("existing_doc")     ##c0.1

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,source_system_key)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        
        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
        
        logger.info("Counting delta records...")
        cnt=src_df.count()
        logger.info('count is {cnt}'.format(cnt=cnt))
                
            
        ############################ Cosmos Write #####################################################
        logger.info('Writing to Cosmos: {container_name}'.format(container_name=cosmosContainerName))
        src_df.write.format("cosmos.oltp").options(**cfg).mode("APPEND").save()
        audit_result['numTargetRowsInserted'] = cnt
        logger.info(f'Write Finished')
        ##################################################################################################
                

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
        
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
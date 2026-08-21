# Databricks notebook source
# DBTITLE 1,Version History
# MAGIC %md
# MAGIC | Version | Date | UPS Id | Employee Name | Description |
# MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
# MAGIC | PS-0.1 | 2023-April-14 | GD000012780 | Prashant Gupta | Initial version |
# MAGIC | PS-0.2 | 2023-August-06 | CW000001745 | Nikhil Dhand |  Added account id filter |
# MAGIC # MAGIC c0.1 cw000004231@ups.com  -Bharathi Marisetty - modified changes for account_system_sl </br>

# COMMAND ----------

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

#PS-0.2
dbutils.widgets.text("Account_id", "","")
dbutils.widgets.get("Account_id")
Account_id = getArgument("Account_id").strip()
Account_id = "','".join(Account_id.split(','))
Account_id = Account_id if Account_id == "" else f"('{Account_id}')"
logger.debug("Account_id: " + Account_id)


# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,cond):
    logger.debug("hwm: " + str(hwm))
    query =("""
select
  1013 SOURCE_SYSTEM_KEY,
  A.ACCOUNT_ID as CUSTOMER_ACCOUNT_SDUK,
  A.ACCOUNT_ID AS INT_CUSTOMER_ACCOUNT_NUMBER,
  A.EXTERNAL_ACCOUNT_NUMBER AS INT_CUSTOMER_NUMBER,
  NULL DIVISION,
  A.EXTERNAL_ACCOUNT_NUMBER EXT_CUSTOMER_ACCOUNT_NUMBER,
  B.UC_COMPANY CUSTOMER_ACCOUNT_NAME,
  B.COMPANY CUSTOMER_NAME,
  UPPER(cas.account_type) ACCOUNT_TYPE,
  B.ADDRESS1 ADDRESS_LINE_1,
  B.ADDRESS2 ADDRESS_LINE_2,
  B.CITY CITY,
  B.PROVINCE_CD PROVINCE,
  B.POSTAL_CD POSTAL_CODE,
  B.COUNTRY_CD COUNTRY,
  CAS.ACCOUNT_ID as GLD_ACCOUNT_MAPPED_KEY,
  0 ENABLE_CARRIER_UPDATE_FLAG,
  NULL AS MAPPED_WAREHOUSE_CODE,
  cas.SERVICELINE_KEY DP_SERVICELINE_KEY, --c0.1
  null as DP_ORGENTITY_KEY,
  null as CARRIER_HUB_FLAG,
  nvl(a.is_deleted, 0) as is_deleted
from
  {master50_ent_account} A
  left semi join {master50_ent_orders} o
  on A.account_id = o.account_id
  LEFT JOIN {account_system_sl} cas ---- no join is satisfied and we are not able to get the GLD_ACCOUNT_MAPPED_KEY --c0.1
  on A.EXTERNAL_ACCOUNT_NUMBER = cas.ACCOUNT_NUMBER
  AND cas.SYSTEM_NAME = 'EC'
  LEFT JOIN {master50_ent_contact} B 
  on A.CONTACT_ID = B.CONTACT_ID
 -- LEFT JOIN {map_dp_serviceline_key} dp  ON cas.ACCOUNT_ID = dp.ACCOUNT_ID --c0.1
  where {cond}  --PS-0.2
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,cond=cond))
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
    source='SPLUS_EC'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'dim_customer' ####Notebook name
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
        #PS-0.2
        cond = '1=1' if Account_id == '' else 'CAS.ACCOUNT_ID in {Account_id}'.format(Account_id = Account_id)
        source_query = get_query(hwm,days_back,part_key,cond)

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
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1013 and '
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

        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1013')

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
# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Murugesha M cw000003329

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

dbutils.widgets.text("silver_fact_asn_override_hwm", "","")
dbutils.widgets.get("silver_fact_asn_override_hwm")
override_hwm = getArgument("silver_fact_asn_override_hwm").strip()
logger.debug("silver_fact_asn_override_hwm: " + override_hwm)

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
	, CAST(asn.WHSE_ID AS string) AS WHSE_ID
	, CAST(asn.RECEIPT_NO AS string) AS RECEIPT_NO
	, CAST(asn.PO_NO AS string) AS PO_NO
	, CAST(asn.supplier_id AS string) AS SUPPLIER_ID
	, asn.ISSUE_NO
	, asn.PO_LINE_NO
	, CAST(asn.PALLET_ID AS string) AS PALLET_ID
	, CAST(asn.BLDG_ID AS string) AS BLDG_ID
	, CAST(asn.SHIPMENT_REF_NO AS string) AS SHIPMENT_REF_NO
	, asn.SEQ_NO
	, CAST(asn.ASN_LINE_NO AS string) AS ASN_LINE_NO
	, CAST(asn.SKU AS string) AS SKU
    
	, asn.RCV_QTY as RECEIVED_QTY  
	, asn.RCV_WT as RECEIVED_WT   

    --,CAST(asn.MODIFY_TSTAMP AS TIMESTAMP) AS MODIFIED_DATE
    ,cast(substr(asn.MODIFY_TSTAMP from 1 for 23) as timestamp) as MODIFIED_DATE
    
    --,from_utc_timestamp(asn.MODIFY_TSTAMP , "+00:00") AS UTC_MODIFIED_DATE
    ,CAST(asn.MODIFY_TSTAMP AS TIMESTAMP) AS UTC_MODIFIED_DATE
    
    --,CAST(asn.MODIFY_TSTAMP AS TIMESTAMP) AS LOFST_MODIFIED_DATE
    ,CAST(asn.MODIFY_TSTAMP AS TIMESTAMP) AS LOFST_MODIFIED_DATE

    --,CAST(asn.CREATE_TSTAMP AS TIMESTAMP) AS CREATED_DATE
    ,cast(substr(asn.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATED_DATE
    
    --,from_utc_timestamp(asn.CREATE_TSTAMP, "+00:00") AS UTC_CREATED_DATE
    ,CAST(asn.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATED_DATE
    
    --,CAST(asn.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATED_DATE
    ,CAST(asn.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATED_DATE

	, asn.DMLDATE
   
	-- SKU'S
	,CAST(concat(asn.WHSE_ID,' || ' ,asn.BLDG_ID) as string) AS WAREHOUSE_SDUK  -- TO BE USED TO MAP WAREHOUSE_KEY
    ,CAST(asn.COMPANY_NO AS string) AS CLIENT_SDUK
    ,cast(concat(asn.COMPANY_NO ,' || ' ,asn.SKU) as string ) AS ITEM_SDUK -- TO BE USED TO MAP ITEM_KEY
	,concat(CAST(asn.WHSE_ID AS STRING) , CAST(asn.RECEIPT_NO AS STRING) , CAST(asn.PO_NO AS STRING)
				, CAST(asn.supplier_id AS STRING) , CAST(asn.ISSUE_NO AS STRING)
				, CAST(asn.PO_LINE_NO AS STRING) , CAST(asn.PALLET_ID AS STRING)
				, CAST(asn.BLDG_ID AS STRING) , CAST(asn.SHIPMENT_REF_NO AS STRING)
				, CAST(asn.SEQ_NO AS STRING) ) AS ASN_SDUK
                
                , nvl(asn.is_deleted,0) AS is_deleted
               
                
    FROM {SFTAPAC2_RCV_PO_ASN_DTL} asn
    
    where asn.dl_update_timestamp >= '{hwm}'
    
        """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_asn'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_asn_sftapac2' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','ASN_SDUK']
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
#         optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1032')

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

# COMMAND ----------

# MAGIC %sql select count(*) from sc360_silver.fact_asn where source_system_key='1032'
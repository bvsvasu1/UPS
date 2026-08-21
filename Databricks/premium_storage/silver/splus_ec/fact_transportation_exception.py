# Databricks notebook source
# DBTITLE 1,Version history
# MAGIC %md
# MAGIC | Version | Date | UPS Id | Employee Name | Description |
# MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
# MAGIC | PS-0.1 | 2023-April-18 | GD000012780 | Prashant Gupta | Initial version |
# MAGIC | PS-0.2 | 2023-August-06 | CW000001745 | Nikhil Dhand |  Added account id filter |
# MAGIC | c1.0   | 2023-September-21 | CW000003111 | Nihanth |  Timezone Localization changes |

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

dbutils.widgets.text("silver_fact_transportation_exception_override_hwm", "","")
dbutils.widgets.get("silver_fact_transportation_exception_override_hwm")
override_hwm = getArgument("silver_fact_transportation_exception_override_hwm").strip()
logger.debug("silver_fact_transportation_exception_override_hwm: " + override_hwm)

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
    SELECT
    DISTINCT -- BASED ON OBSERVATION EXCEPTION_PRIMARY_INDICATOR =1 INSTEAD OF DISTINCT IS BETTER NEEDS TESTING
    1013 SOURCE_SYSTEM_KEY,
    O.ORDER_sduk UPS_ORDER_NUMBER,
    QN.QC_NOTE_DTM UTC_EXCEPTION_CREATED_DATE,
    from_utc_timestamp(QN.QC_NOTE_DTM, CASE WHEN o.origin_LOCATION_TIME_ZONE = 'Not Available' THEN NULL ELSE o.origin_LOCATION_TIME_ZONE END) EXCEPTION_CREATED_DATE_OTZ,
    QN.QC_NOTE_DTM UTC_EXCEPTION_CREATED_DATE_OTZ,--c1.0
    cast((timestampdiff(minute,QN.QC_NOTE_DTM,from_utc_timestamp(QN.QC_NOTE_DTM, CASE WHEN o.origin_LOCATION_TIME_ZONE = 'Not Available' THEN NULL ELSE o.origin_LOCATION_TIME_ZONE END))/60) as decimal(4,2)) as TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ,--c1.0
    QN.QC_NOTE_DTM LOFST_EXCEPTION_CREATED_DATE_OTZ,
    from_utc_timestamp(QN.QC_NOTE_DTM, CASE WHEN o.DESTINATION_LOCATION_TIME_ZONE = 'Not Available' THEN NULL ELSE o.DESTINATION_LOCATION_TIME_ZONE END) EXCEPTION_CREATED_DATE_DTZ,
    QN.QC_NOTE_DTM UTC_EXCEPTION_CREATED_DATE_DTZ,--c1.0
    cast((timestampdiff(minute,QN.QC_NOTE_DTM,from_utc_timestamp(QN.QC_NOTE_DTM, CASE WHEN o.DESTINATION_LOCATION_TIME_ZONE = 'Not Available' THEN NULL ELSE o.DESTINATION_LOCATION_TIME_ZONE END))/60) as decimal(4,2)) as TZ_OFFSET_EXCEPTION_CREATED_DATE_DTZ,--c1.0
    QN.QC_NOTE_DTM LOFST_EXCEPTION_CREATED_DATE_DTZ,
    QN.QC_NOTE EXCEPTION_DESCRIPTION,
    QET.QC_EVENT_DESC AS EXCEPTION_EVENT,
    QR.QC_REASON_NM AS EXCEPTION_REASON,
    QRT.DESCRIPTION AS EXCEPTION_REASON_TYPE,
    QR.QC_CATEGORY_CD AS EXCEPTION_CATEGORY,
    QN.RESPONSIBLE_PARTY AS RESPONSIBLE_PARTY,
    QN.PRIMARY_IND EXCEPTION_PRIMARY_INDICATOR,
    1 AS EXCEPTION_COUNT,
    QN.QC_NOTE_ID AS TRANSPORTATION_EXCEPTION_SDUK,
    nvl(O.is_deleted,0) as is_deleted
  FROM
    {master50_ent_qc_note} QN
    INNER JOIN {master50_ent_qc_reason}  QR ON QN.QC_REASON_ID = QR.QC_REASON_ID
    INNER JOIN {master50_ent_qc_reason_type} QRT ON QR.QC_REASON_TYPE_CD = QRT.QC_REASON_TYPE_CD
    INNER JOIN {master50_ent_qc_event_type} QET ON QN.QC_EVENT_CD = QET.QC_EVENT_CD
	INNER JOIN {fact_order} o on QN.ORDER_ID = O.ORDER_sduk and o.source_system_key = 1013
    
    WHERE
    QN.dl_update_timestamp >= '{hwm}' AND {cond} --PS-0.2

        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,cond=cond))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_transportation_exception'
    target_table = f'{schema}.{table_name}'
    source='SPLUS_EC'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_transportation_exception' ####Notebook name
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
        cond = '1=1' if Account_id == '' else '''o.cust_GLD_ACCOUNT_MAPPED_KEY in {Account_id}'''.format(Account_id = Account_id)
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
        primary_keys = ['SOURCE_SYSTEM_KEY','TRANSPORTATION_EXCEPTION_SDUK']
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
        src_df.createOrReplaceTempView('final_view')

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
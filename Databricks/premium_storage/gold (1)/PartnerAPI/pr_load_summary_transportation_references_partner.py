# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC T0.1  Arnab - Initial Version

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

dbutils.widgets.text("summary_transport_references_override_hwm", "","")
dbutils.widgets.get("summary_transport_references_override_hwm")
override_hwm = getArgument("summary_transport_references_override_hwm").strip()
logger.debug("summary_transport_references_override_hwm: " + override_hwm)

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

# DBTITLE 1,For Check load
def get_check_load_query(hwm):
  logger.debug("hwm: " + str(hwm))
  query ="""
       select ups_order_number  from {fact_transportation_references}   
       where dl_update_timestamp>'{hwm}'
        """.format(**source_tables,hwm=hwm)
  logger.debug("query : " + query)
  return(query)

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
    create or replace temp view delta_fetch_tv as
    WITH UpsDelta AS (
            select case when NVL(FTTR.TRANS_ONLY_FLAG,'NULL') = 'NON_TRANS' and UPS_WMS_ORDER_NUMBER is not null 
                            then  UPS_WMS_ORDER_NUMBER
                            else UPS_ORDER_NUMBER                 
                    end as ups_order_number
                    ,FTTR.source_system_key 
            from {fact_transportation} FTTR
            where dl_update_timestamp>='{hwm}'
                and source_system_key = 1011
            union
            select  UPS_ORDER_NUMBER 
                    ,SOURCE_SYSTEM_KEY
            from {fact_transportation_references} TREF  
            where dl_update_timestamp>='{hwm}'
            and source_system_key = 1011
    )
    ,PartnerDelta as (
                SELECT CAST(C.partnerId AS INT) AS source_system_key
                    ,C.shipmentNumber AS ups_order_Number
                    ,'PartnerData' as DataType
                FROM sc360_uat.bronze_partner.partner_orders C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND CAST(C.partnerId AS INT) in {source_system_key}

                UNION

                SELECT CAST(C.partnerId AS INT) AS source_system_key
                      ,C.shipmentNumber as ups_order_Number
                      ,'PartnerData' as DataType
                  FROM sc360_uat.bronze_partner.partner_orders C
                INNER JOIN sc360_uat.sc360_silver.fact_transportation FTTR on (
                              CASE 
                                WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
                                  THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, CAST(C.partnerId AS INT))
                                ELSE FTTR.SOURCE_SYSTEM_KEY
                                END in (CAST(C.partnerId AS INT),1009)
                              AND CASE 
                                WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
                                  THEN FTTR.UPS_WMS_ORDER_NUMBER
                                ELSE FTTR.UPS_ORDER_NUMBER
                                END = C.shipmentNumber
                              )
                INNER JOIN UpsDelta ud on FTTR.SOURCE_SYSTEM_KEY = ud.SOURCE_SYSTEM_KEY AND FTTR.UPS_ORDER_NUMBER = ud.UPS_ORDER_NUMBER
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND CAST(C.partnerId AS INT) in {source_system_key}
        )
        SELECT  source_system_key
               ,ups_order_Number
          FROM  PartnerDelta             
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""

WITH final as (
  SELECT distinct
    md5(concat_ws(',',TREF.UPS_ORDER_NUMBER,TREF.SOURCE_SYSTEM_KEY,concat(FO.partnerId,'||',CONCAT(FO.shipmentNumber,'||',FO.customerAccountNumber)),concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK),concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK))) AS id,
  TREF.UPS_ORDER_NUMBER As UPSOrderNumber,
  TREF.SOURCE_SYSTEM_KEY As SourceSystemKey,
  TREF.SHIPUNIT_ID As LOAD_ID,
  TREF.LOAD_ID As ShipUnitId,
  TREF.REFERENCE_TYPE As ReferenceType,
  TREF.REFERENCE_VALUE As ReferenceValue,
  TREF.REFERENCE_LEVEL As ReferenceLevel,
  concat(FO.shipmentNumber,'||',FO.customerAccountNumber) as ORDER_SDUK,
  concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK) as REFERENCE_SDUK, 
  concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK,
  0 is_deleted,
  FO.partnerId as PartnerSourceSystemKey
 FROM sc360_uat.bronze_partner.partner_orders FO  
  INNER JOIN delta_fetch_tv FTV on (FO.shipmentNumber = FTV.UPS_ORDER_NUMBER)
  INNER JOIN {fact_transportation} FTTR  ON       
         (CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,CAST(FO.partnerId AS INT)) ELSE FTTR.SOURCE_SYSTEM_KEY END IN (CAST(FO.partnerId AS INT),1009) 
      AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = FO.shipmentNumber) 
  INNER JOIN {fact_transportation_references} TREF ON FTTR.UPS_ORDER_NUMBER = TREF.UPS_ORDER_NUMBER AND FTTR.SOURCE_SYSTEM_KEY = TREF.SOURCE_SYSTEM_KEY 
  AND TREF.LOAD_ID = FTTR.LOAD_ID
  LEFT JOIN {map_multileg_customer} MLC                                                                        
             ON TREF.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND TREF.CLIENT_SDUK = MLC.CustomerAccountNumber          
  WHERE FTTR.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg is NULL 

UNION
  
SELECT distinct
    md5(concat_ws(',',TREF.UPS_ORDER_NUMBER,TREF.SOURCE_SYSTEM_KEY,concat(FO.partnerId,'||',CONCAT(FO.shipmentNumber,'||',FO.customerAccountNumber)),concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK),concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK))) AS id,
  TREF.UPS_ORDER_NUMBER As UPSOrderNumber,
  TREF.SOURCE_SYSTEM_KEY As SourceSystemKey,
  TREF.SHIPUNIT_ID As LOAD_ID,
  TREF.LOAD_ID As ShipUnitId,
  TREF.REFERENCE_TYPE As ReferenceType,
  TREF.REFERENCE_VALUE As ReferenceValue,
  TREF.REFERENCE_LEVEL As ReferenceLevel,
  concat(FO.shipmentNumber,'||',FO.customerAccountNumber) as ORDER_SDUK,
  concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK) as REFERENCE_SDUK, 
  concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK,
  0 is_deleted,
  FO.partnerId as PartnerSourceSystemKey
 FROM sc360_uat.bronze_partner.partner_orders FO  
  INNER JOIN delta_fetch_tv FTV on (FO.shipmentNumber = FTV.UPS_ORDER_NUMBER)
  JOIN {fact_transportation} FTTR  ON       
         (CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,CAST(FO.partnerId AS INT))  ELSE FTTR.SOURCE_SYSTEM_KEY END = CAST(FO.partnerId AS INT)
      AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = FO.shipmentNumber)
  JOIN {fact_transportation_references} TREF ON FTTR.UPS_ORDER_NUMBER = TREF.UPS_ORDER_NUMBER AND FTTR.SOURCE_SYSTEM_KEY = TREF.SOURCE_SYSTEM_KEY 
  AND TREF.LOAD_ID = FTTR.LOAD_ID
  LEFT JOIN {map_multileg_customer} MLC                                                                         
             ON TREF.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND TREF.CLIENT_SDUK = MLC.CustomerAccountNumber           
  WHERE FTTR.SOURCE_SYSTEM_KEY = 1011 
  AND MLC.is_Multileg = 'Y' AND TREF.ATTRIBUTE4 IS NOT NULL AND TREF.UPS_ORDER_NUMBER = TREF.ATTRIBUTE4 

UNION
  
SELECT distinct
    md5(concat_ws(',',TREF.UPS_ORDER_NUMBER,TREF.SOURCE_SYSTEM_KEY,concat(FO.partnerId,'||',CONCAT(FO.shipmentNumber,'||',FO.customerAccountNumber)),concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK),concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK))) AS id,
  TREF.UPS_ORDER_NUMBER As UPSOrderNumber,
  TREF.SOURCE_SYSTEM_KEY As SourceSystemKey,
  TREF.SHIPUNIT_ID As LOAD_ID,
  TREF.LOAD_ID As ShipUnitId,
  TREF.REFERENCE_TYPE As ReferenceType,
  TREF.REFERENCE_VALUE As ReferenceValue,
  TREF.REFERENCE_LEVEL As ReferenceLevel,
  concat(FO.shipmentNumber,'||',FO.customerAccountNumber) as ORDER_SDUK,
  concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK) as REFERENCE_SDUK, 
  concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK,
  0 is_deleted,
  FO.partnerId as PartnerSourceSystemKey
 FROM sc360_uat.bronze_partner.partner_orders FO  
  INNER JOIN delta_fetch_tv FTV on (FO.shipmentNumber = FTV.UPS_ORDER_NUMBER)
  JOIN {fact_transportation} FTTR  ON       
         (CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,CAST(FO.partnerId AS INT)) ELSE FTTR.SOURCE_SYSTEM_KEY END = CAST(FO.partnerId AS INT)     
      AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = FO.shipmentNumber)  
  JOIN {fact_transportation_references} TREF ON FTTR.UPS_ORDER_NUMBER = TREF.UPS_ORDER_NUMBER AND FTTR.SOURCE_SYSTEM_KEY = TREF.SOURCE_SYSTEM_KEY 
  AND TREF.LOAD_ID = FTTR.LOAD_ID
  LEFT JOIN {map_multileg_customer} MLC                                                                     
             ON TREF.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND TREF.CLIENT_SDUK = MLC.CustomerAccountNumber           
  WHERE FTTR.SOURCE_SYSTEM_KEY = 1011 
  AND MLC.is_Multileg = 'Y' AND TREF.ATTRIBUTE4 IS NULL 
)
SELECT id 
      ,UPSOrderNumber
      ,SourceSystemKey
      ,LOAD_ID
      ,ShipUnitId
      ,ReferenceType
      ,ReferenceValue
      ,ReferenceLevel
      ,ORDER_SDUK
      ,REFERENCE_SDUK
      ,TRANSPORTATION_SDUK
      ,is_deleted
 FROM final WHERE PartnerSourceSystemKey IN {source_system_key}
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema='sc360_uat.sc360_gold_partner'
    table_name = 'digital_summary_transportation_references'
    target_table = f'{schema}.{table_name}'
    source = f'{hwm_reference}'
    ################################################################################################

    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_transportation_references' ####Notebook name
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
        
        ##############################Delta##############################################################
        delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################

        ##################################################################################################
        check_load = spark.sql(get_check_load_query(hwm)).count()
        ##################################################################################################
        if check_load > 0:
            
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
            primary_keys = ['SourceSystemKey','UPSOrderNumber','ORDER_SDUK','REFERENCE_SDUK','TRANSPORTATION_SDUK']
            logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                    
            ## Partition information
            partition_keys_value_string = ''
            logger.info(f'partition_key_string: {partition_keys_value_string}')
            ##################################################################################################

            logger.debug("Adding audit columns")
            src_df = add_audit_columns(src_df, '00',datetime.now(),datetime.now())

            ############################ SCD1 processing #####################################################
            logger.info(f'Merging to delta table : {target_table}')

            mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
            logger.info(f'Merging to delta table finished: {target_table}')
            ##################################################################################################
        else:
            logger.info('Nothing to process')       

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,'00')
        logger.info(res)
        
        ## Audit success
        purge_clause = f"sourcesystemkey in {source_system_key} and DateTimeReceived < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)        
        audit_result['status'] = 'success'

                        
        logger.info('Process finished successfully.')  
        #optimize
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")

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
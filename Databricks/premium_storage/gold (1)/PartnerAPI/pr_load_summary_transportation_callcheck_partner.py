# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC T0.1 : Initial Version -- Arnab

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

dbutils.widgets.text("summary_transportation_callcheck_override_hwm", "","")
dbutils.widgets.get("summary_transportation_callcheck_override_hwm")
override_hwm = getArgument("summary_transportation_callcheck_override_hwm").strip()
logger.debug("summary_transportation_callcheck_override_hwm: " + override_hwm)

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

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
CREATE OR replace TEMP VIEW delta AS             
WITH UpsDelta AS (
          select CASE  WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                       THEN FTTR.UPS_WMS_ORDER_NUMBER
                       ELSE FTTR.UPS_ORDER_NUMBER
                       END AS UPS_ORDER_NUMBER
                ,CASE  WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                            THEN FTTR.UPS_WMS_SOURCE_SYSTEM_KEY
                        ELSE FTTR.SOURCE_SYSTEM_KEY
                        END AS SOURCE_SYSTEM_KEY
                ,client_sduk 
                ,'UPSData_fact_transportation' as DataType
          from {fact_transportation} FTTR
          where  dl_update_timestamp>='{hwm}'
            and Source_System_key = 1011 
       union
         select  UPS_ORDER_NUMBER 
                ,SOURCE_SYSTEM_KEY 
                ,client_sduk 
                ,'UPSData_fact_transportation_callcheck' as DataType
         from {fact_transportation_callcheck}
         where dl_update_timestamp>='{hwm}' and SOURCE_SYSTEM_KEY = 1011
) 
,PartnerDelta as (
                SELECT CAST(C.partnerId AS INT) AS source_system_key
                    ,C.shipmentNumber AS ups_order_Number
                    ,C.customerAccountNumber AS client_sduk
                    ,'PartnerData' as DataType
                FROM sc360_uat.bronze_partner.partner_orders C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND CAST(C.partnerId AS INT) in {source_system_key}

                union

                SELECT CAST(C.partnerId AS INT) AS source_system_key
                      ,C.shipmentNumber as ups_order_Number
                      ,C.customerAccountNumber AS client_sduk
                      ,'PartnerData' as DataType
                  FROM sc360_uat.bronze_partner.partner_orders C
                INNER JOIN sc360_uat.sc360_silver.fact_transportation FTTR on (
                              CASE 
                                WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
                                  THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, CAST(C.partnerId AS INT))
                                ELSE FTTR.SOURCE_SYSTEM_KEY
                                END IN (CAST(C.partnerId AS INT),1009)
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
SELECT source_system_key
      ,ups_order_Number
      ,client_sduk
  FROM PartnerDelta                  
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Cosmos query
def get_query(hwm,days_back,part_key,source_system_key ):
    logger.debug("hwm: " + str(hwm))
    query =("""
    WITH fact_order_summary
    as ( SELECT 
        FTO.shipmentNumber AS UPS_ORDER_NUMBER,
        a.ACCOUNT_ID AS cust_GLD_ACCOUNT_MAPPED_KEY,            
        a.serviceline_key AS cust_DP_SERVICELINE_KEY,
        CAST(FTO.partnerId AS INT) AS SOURCE_SYSTEM_KEY,             
        CAST(FTO.partnerId AS INT) SOURCE_SYSTEM_NAME,               
        FTTR.UPS_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER, 
        FTTR.SOURCE_SYSTEM_KEY AS UPS_TRANSPORT_SOURCE_SYSTEM_KEY,
        FTO.isManaged AS IS_MANAGED,
        CASE WHEN lower(FTO.docflow) == 'inbound' THEN 1 ELSE 0 END AS IS_INBOUND,
        CONCAT(FTO.shipmentNumber,'||',FTO.customerAccountNumber) as ORDER_SDUK,
        concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK,
        FTO.customerAccountNumber AS client_sduk
    FROM sc360_uat.bronze_partner.partner_orders FTO
	INNER JOIN delta d on CAST(FTO.partnerId AS INT) = d.source_system_key and FTO.shipmentNumber = d.ups_order_Number        
    INNER JOIN sc360_uat.sc360_metadata.account_system_serviceline a on UPPER(a.ACCOUNT_NUMBER)=UPPER(FTO.customerAccountNumber) 
    LEFT JOIN {fact_transportation} FTTR  ON (
        CASE WHEN 
                    FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  
             THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,CAST(FTO.partnerId AS INT))  
             ELSE FTTR.SOURCE_SYSTEM_KEY END IN (CAST(FTO.partnerId AS INT),1009)
        AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = FTO.shipmentNumber) 
    WHERE NVL2(a.ACCOUNT_ID,1,0) = 1
    and CAST(FTO.partnerId AS INT) in {source_system_key}  ) 
    ,initial_temp_check as (
        SELECT CC.UPS_ORDER_NUMBER, CC.SOURCE_SYSTEM_KEY,  MAX(CC.COMPLETE_DATE) AS COMPLETE_DATE
        FROM {fact_transportation_callcheck} CC
        INNER JOIN delta d on (d.ups_order_number= CC.UPS_ORDER_NUMBER AND d.SOURCE_SYSTEM_KEY = CC.SOURCE_SYSTEM_KEY)
        WHERE CC.STATUSDETAILTYPE = 'TemperatureTracking' and CC.SOURCE_SYSTEM_KEY in (1011)
        GROUP BY CC.UPS_ORDER_NUMBER,  CC.SOURCE_SYSTEM_KEY
        )
    ,temp_call_check as (
        SELECT CC.UPS_ORDER_NUMBER,  CC.COMPLETE_DATE, CC.SOURCE_SYSTEM_KEY, CC.STATUSDETAIL, 'Y' AS IS_LATEST_TEMPERATURE
        FROM {fact_transportation_callcheck}  CC
        INNER JOIN initial_temp_check CTE 
        ON CTE.COMPLETE_DATE = CC.COMPLETE_DATE AND  CTE.UPS_ORDER_NUMBER = CC.UPS_ORDER_NUMBER AND  CTE.SOURCE_SYSTEM_KEY = CC.SOURCE_SYSTEM_KEY
        WHERE CC.STATUSDETAILTYPE = 'TemperatureTracking' and CC.SOURCE_SYSTEM_KEY in (1011) 
        )

     SELECT  distinct  md5(concat_ws(',', FTO.SOURCE_SYSTEM_KEY, FTO.UPS_ORDER_NUMBER, FTC.CALLCHECK_SDUK)) AS id,
        FTC.UPS_ORDER_NUMBER as UPSOrderNumber,
        FTC.SOURCE_SYSTEM_KEY as SourceSystemKey,
        FTO.cust_GLD_ACCOUNT_MAPPED_KEY as AccountId,
        FTO.cust_DP_SERVICELINE_KEY as DP_SERVICELINE_KEY,
        FTO.UPS_TRANSPORT_ORDER_NUMBER as UPSTransportShipmentNumber,
        FTC.STATUSDETAIL as TemperatureValue,
        FTC.CITY as TemperatureCity,
        FTC.STATEPROVINCE as TemperatureState,
        FTC.COUNTRYCODE as TemperatureCountry,
        date_format(FTC.COMPLETE_DATE,'yyyy-MM-dd HH:mm:ss.SSS') AS TemperatureDateTime, 
        nvl(try_cast(substr(right(FTC.TZ_OFFSET_COMPLETE_DATE,6),0,3) as int) + try_cast(substr(right(FTC.TZ_OFFSET_COMPLETE_DATE,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_TemperatureDateTime, 
        date_format(FTC.UTC_COMPLETE_DATE,'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_TemperatureDateTime, 
        CASE WHEN NVL(TMP.IS_LATEST_TEMPERATURE,'')='' THEN 'N' ELSE TMP.IS_LATEST_TEMPERATURE END AS Is_Latest_Temperature
        ,FTC.Latitude
        ,FTC.Longitude
        ,FTC.DeviceTagId
        ,FTC.LocationMethod
        ,FTC.IsMotionDetected
        ,FTC.Pressure
        ,FTC.IsButtonPushed
        ,FTC.TemperatureC as TemperatureInCelsius
        ,FTC.TemperatureF as TemperatureInFahrenheit
        ,FTC.BatteryPercent
        ,FTC.Humidity
        ,FTC.Light
        ,FTC.IsShockExceeded
        ,FTO.is_inbound
        ,0 as is_deleted
        ,FTC.STATUSDETAILTYPE
        ,FTC.IS_TEMPERATURE
        ,FTC.COMPLETE_DATE
        ,nvl(try_cast(substr(right(FTC.TZ_OFFSET_COMPLETE_DATE,6),0,3) as int) + try_cast(substr(right(FTC.TZ_OFFSET_COMPLETE_DATE,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_COMPLETE_DATE 
        ,FTC.UTC_COMPLETE_DATE  
        ,FTO.CLIENT_SDUK 
        ,FTC.ACTIVITYTYPE  
        ,FTC.SourceName
        FROM fact_order_summary FTO
        INNER JOIN {fact_transportation_callcheck}  FTC
             ON CASE WHEN IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = FTC.UPS_ORDER_NUMBER 
             AND CASE WHEN IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = FTC.SOURCE_SYSTEM_KEY
        LEFT JOIN temp_call_check TMP
            ON CASE WHEN IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = TMP.UPS_ORDER_NUMBER				
             AND CASE WHEN IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = TMP.SOURCE_SYSTEM_KEY	
             AND FTC.COMPLETE_DATE = TMP.COMPLETE_DATE
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    gold_db = 'sc360_uat.sc360_gold_partner'
    schema=gold_db
    table_name = 'digital_summary_transportation_callcheck'
    target_table = f'{schema}.{table_name}'
    source = f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_transportation_callcheck' ####Notebook name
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
        delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##########################################################################################
        
        part_key = ''

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)
        
        logger.info('Reading source data ...')
        src_df = spark.sql(source_query)
        
        ############################ SCD1 Preparation ####################################################
        # SCD1 dl_hash
        logger.debug("Generating hash")
        columns = src_df.schema.fieldNames()
        logger.debug("columns: {columns}".format(columns=columns))
        hash_exclude_col = []
        logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        hash_col = subtract_list(columns,hash_exclude_col)
        logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

        logger.debug("Adding hash")
        src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        
        # SCD1 primary keys
        primary_keys = ['id']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        # Partition information
        partition_keys_value_string = '' 
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################
        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        #Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid,30)
        logger.info(res)
       
        ## Audit success
        purge_clause = f"sourcesystemkey in {source_system_key} and DateTimeReceived < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)  
        audit_result['status'] = 'success'
                     
        logger.info('Process finished successfully.')
        
        #optimize
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")

    except Exception as e:
        # Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)

# COMMAND ----------

main()
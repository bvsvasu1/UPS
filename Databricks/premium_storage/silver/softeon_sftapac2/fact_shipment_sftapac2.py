# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Mayur and Kiran
# MAGIC <br> T0.2  Murugesha M : Changes for the datetime localization
# MAGIC <br> T0.3  Kiran C : Shipment_SDUK column logic updated
# MAGIC <br> T0.4  Kajol S : SSIS Package Updates
# MAGIC <br> c0.1 Nihanth: Updated the is_deleted logic for the bug 131486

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

dbutils.widgets.text("silver_fact_shipment_override_hwm", "","")
dbutils.widgets.get("silver_fact_shipment_override_hwm")
override_hwm = getArgument("silver_fact_shipment_override_hwm").strip()
logger.debug("silver_fact_shipment_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""
             select '1900-01' AS CREATION_MONTH_KEY
              
 """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source-View
def get_query_q1(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
create or replace temp view shipment_view as (
with main_cte as (
SELECT 1032 as  SOURCE_SYSTEM_KEY,
 cast(PCN.PCN_NO as string)  SHIPMENT_NUMBER,
 cast(OH.ORD_NO as string)  UPS_ORDER_NUMBER,
     cast(OH.COMPANY_NO as string) CLIENT_SDUK,
NULL SHIPMENT_SEQUENCE_NUMBER,
 cast(PCN.TRACKING_NO as string)  TRACKING_NUMBER,
 cast(OH.CARR_CD as string)  CARRIER_CODE,
 cast(OH.CARR_DELV_TYPE as string)  LEVEL_OF_SERVICE_CODE,
 
 --CAST(PCN.CREATE_TSTAMP AS timestamp)  SHIPMENT_CREATION_DATE,
 cast(substr(PCN.CREATE_TSTAMP from 1 for 23) as timestamp) AS SHIPMENT_CREATION_DATE,
 
 --from_utc_timestamp(PCN.CREATE_TSTAMP , "+00:00") UTC_SHIPMENT_CREATION_DATE,
 CAST(PCN.CREATE_TSTAMP AS TIMESTAMP) AS UTC_SHIPMENT_CREATION_DATE,
 
CAST(PCN.CREATE_TSTAMP AS timestamp) LOFST_SHIPMENT_CREATION_DATE,

MAX(PCN.DIM_LENGTH) SHIPMENT_LENGTH,
MAX(PCN.DIM_WIDTH) SHIPMENT_WIDTH,
MAX(PCN.DIM_HEIGHT) SHIPMENT_HEIGHT,
MAX(PCN.ACT_WT) SHIPMENT_WEIGHT,
NULL CUBAGE,
-- (SELECT SUM(PICK_QTY) FROM SFTAPAC2.PCN_DTL PD WHERE PD.WHSE_ID = PCN.WHSE_ID AND PD.PCN_NO = PCN.PCN_NO) SHIPMENT_QUANTITY,
-- S.SHIPMENT_QUANTITY as SHIPMENT_QUANTITY,
--SUM(PX.PICK_QTY) OVER (PARTITION BY PCN.WHSE_ID, PCN.PCN_NO) SHIPMENT_QUANTITY2,
 cast(concat(PCN.WHSE_ID , ' || ' , PCN.PCN_NO , ' || ' , OH.ORD_NO) as string)  SHIPMENT_SDUK,
 cast(OH.ORD_NO as string)  ORDER_SDUK,
MIN(PCN.DMLDATE) as DMLDATE,
PCN.WHSE_ID
,PCN.PCN_NO
,CASE when min(POM.IS_DELETED) = 0 THEN max(nvl(greatest(PCN.IS_DELETED,OH.IS_DELETED),0)) ELSE 1 END as IS_DELETED --c0.1
,nvl(concat(substr(PCN.CREATE_TSTAMP,24,1),  try_cast(substr(PCN.CREATE_TSTAMP,25,2) as int) + try_cast(substr(PCN.CREATE_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_SHIPMENT_CREATION_DATE --T0.2
FROM bronze_sftapac2.SFTAPAC2_PCN_ORDER_MAP POM
INNER JOIN bronze_sftapac2.SFTAPAC2_PCN_HDR PCN ON (POM.WHSE_ID = PCN.WHSE_ID AND POM.PCN_NO = PCN.PCN_NO)
INNER JOIN bronze_sftapac2.SFTAPAC2_ORDER_HEADER OH ON (POM.COMPANY_NO = OH.COMPANY_NO AND POM.ORD_NO = OH.ORD_NO)
LEFT JOIN  bronze_sftapac2.SFTAPAC2_CARRIER  C ON C.CARR_CD = OH.CARR_CD
--left join  bronze_sftapac2.SFTAPAC2_PCN_DTL PX on  PX.WHSE_ID = PCN.WHSE_ID AND PX.PCN_NO = PCN.PCN_NO
-- LEFT JOIN (SELECT PD.WHSE_ID , PD.PCN_NO, SUM(PICK_QTY) SHIPMENT_QUANTITY FROM bronze_sftapac2.SFTAPAC2_PCN_DTL PD  GROUP BY PD.WHSE_ID , PD.PCN_NO )  S on  S.WHSE_ID = PCN.WHSE_ID AND S.PCN_NO = PCN.PCN_NO
WHERE C.CARR_GRP <> 'LTL' AND PCN.dl_update_timestamp  >= '{hwm}'
--AND PCN.DMLDATE  >= '{hwm}'

GROUP BY OH.ORD_NO, PCN.TRACKING_NO,OH.CARR_CD,OH.CARR_DELV_TYPE,PCN.CREATE_TSTAMP,PCN.WHSE_ID,PCN.PCN_NO,OH.COMPANY_NO
)
select PCN.*,S.SHIPMENT_QUANTITY as SHIPMENT_QUANTITY from main_cte PCN
LEFT JOIN (SELECT PD.WHSE_ID , PD.PCN_NO, SUM(PICK_QTY) SHIPMENT_QUANTITY FROM bronze_sftapac2.SFTAPAC2_PCN_DTL PD  GROUP BY PD.WHSE_ID , PD.PCN_NO )  S on  S.WHSE_ID = PCN.WHSE_ID AND S.PCN_NO = PCN.PCN_NO
)
""".format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
SELECT 
SOURCE_SYSTEM_KEY,
SHIPMENT_NUMBER,
UPS_ORDER_NUMBER,
SHIPMENT_SEQUENCE_NUMBER,
TRACKING_NUMBER,
CARRIER_CODE,
LEVEL_OF_SERVICE_CODE,
SHIPMENT_CREATION_DATE,
UTC_SHIPMENT_CREATION_DATE,
LOFST_SHIPMENT_CREATION_DATE,
SHIPMENT_LENGTH,
SHIPMENT_WIDTH,
SHIPMENT_HEIGHT,
SHIPMENT_WEIGHT,
--CUBAGE, --T0.4
SHIPMENT_QUANTITY,
SHIPMENT_SDUK,
ORDER_SDUK,
-- DMLDATE,
cast(date_format(SHIPMENT_CREATION_DATE, "yyyyMMdd") as int) SHIPMENT_CREATION_DATE_KEY,
HOUR(CAST(SHIPMENT_CREATION_DATE AS TIMESTAMP)) as SHIPMENT_CREATION_TIME_KEY,
IS_DELETED,
TO_DATE('1900-01-01') AS CREATION_DATE_KEY,
'1900-01' AS CREATION_MONTH_KEY,
CLIENT_SDUK,
TZ_OFFSET_SHIPMENT_CREATION_DATE --T0.2
FROM shipment_view
   --------------------------------T0.4 starts
/*
UNION ALL

 SELECT 1032 as  SOURCE_SYSTEM_KEY,
 cast(NULL as string)  SHIPMENT_NUMBER,
 cast(SH.ORD_GROUP_NO as string)  UPS_ORDER_NUMBER,
NULL SHIPMENT_SEQUENCE_NUMBER,
 cast(TM.PRO_NO as string)  TRACKING_NUMBER,
 cast(OH.CARR_CD as string)  CARRIER_CODE,
 cast(OH.CARR_DELV_TYPE as string)  LEVEL_OF_SERVICE_CODE,
 
 --CAST(SH.CREATE_TSTAMP AS  timestamp)  SHIPMENT_CREATION_DATE,
 cast(substr(SH.CREATE_TSTAMP from 1 for 23) as timestamp) as SHIPMENT_CREATION_DATE,
 
  --from_utc_timestamp(SH.CREATE_TSTAMP , "+00:00") UTC_SHIPMENT_CREATION_DATE,
  CAST(SH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_SHIPMENT_CREATION_DATE,
  
CAST(SH.CREATE_TSTAMP AS timestamp) LOFST_SHIPMENT_CREATION_DATE,
--CAST(SH.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_SHIPMENT_CREATION_DATE,

NULL SHIPMENT_LENGTH,
NULL SHIPMENT_WIDTH,
NULL SHIPMENT_HEIGHT,
MAX(SH.GROSS_WT) SHIPMENT_WEIGHT,
-- MAX(SH.SPN_CUBAGE) CUBAGE,
NULL SHIPMENT_QUANTITY,
--cast(concat(COALESCE(SH.WHSE_ID,'') , ' || ' , COALESCE(TM.PRO_NO,'') , ' || ' , COALESCE(SH.ORD_GROUP_NO,'') , ' || ' , date_format(CAST(SH.CREATE_TSTAMP AS timestamp), "yyyy-MM-dd HH:mm:ss.SSS")) as string) as SHIPMENT_SDUK,
cast(concat(COALESCE(SH.WHSE_ID,'') , ' || ' , COALESCE(TM.PRO_NO,'') , ' || ' , COALESCE(SH.ORD_GROUP_NO,'') , ' || ' , date_format(cast(substr(SH.CREATE_TSTAMP from 1 for 23) as timestamp), "yyyy-MM-dd HH:mm:ss.SSS")) as string) as SHIPMENT_SDUK,  -- T0.3
 cast(SH.ORD_GROUP_NO as string)  ORDER_SDUK,
-- MIN(SH.DMLDATE) as DMLDATE
cast(date_format(CAST(SH.CREATE_TSTAMP AS  timestamp), "yyyyMMdd") as int) SHIPMENT_CREATION_DATE_KEY,
HOUR(CAST(CAST(SH.CREATE_TSTAMP AS  timestamp) AS TIMESTAMP)) as SHIPMENT_CREATION_TIME_KEY,
max(nvl(greatest(SH.IS_DELETED,TM.IS_DELETED,OH.IS_DELETED),0)) as IS_DELETED, 
TO_DATE('1900-01-01') AS CREATION_DATE_KEY,
'1900-01' AS CREATION_MONTH_KEY,
cast(OH.COMPANY_NO as string) CLIENT_SDUK,
nvl(concat(substr(SH.CREATE_TSTAMP,24,1),  try_cast(substr(SH.CREATE_TSTAMP,25,2) as int) + try_cast(substr(SH.CREATE_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_SHIPMENT_CREATION_DATE --T0.2

FROM {SFTAPAC2_ORDER_HEADER} OH
LEFT JOIN {SFTAPAC2_SPN_HDR} SH ON SH.ORD_GROUP_NO = OH.ORD_NO
LEFT JOIN  {SFTAPAC2_TRUCK_ORDER_GROUP_MAP} TM ON TM.WHSE_ID = SH.WHSE_ID AND SH.TRUCK_REF_NO=TM.TRUCK_REF_NO
LEFT JOIN  {SFTAPAC2_CARRIER}  C ON C.CARR_CD = OH.CARR_CD
WHERE C.CARR_GRP = 'LTL'  --and SH.ORD_GROUP_NO = '3689285'
AND  NVL(SH.ORD_GROUP_NO,'')  <> ''
--AND SH.DMLDATE  >= '{hwm}'
AND SH.dl_update_timestamp >= '{hwm}'
group by  cast(SH.ORD_GROUP_NO as string) ,TM.PRO_NO,OH.CARR_CD,OH.CARR_DELV_TYPE,

cast(substr(SH.CREATE_TSTAMP from 1 for 23) as timestamp) ,
 CAST(SH.CREATE_TSTAMP AS TIMESTAMP)  ,
--CAST(SH.CREATE_TSTAMP AS timestamp),
--cast(concat(COALESCE(SH.WHSE_ID,'') , ' || ' , COALESCE(TM.PRO_NO,'') , ' || ' , COALESCE(SH.ORD_GROUP_NO,'') , ' || ' , date_format(CAST(SH.CREATE_TSTAMP AS timestamp), "yyyy-MM-dd HH:mm:ss.SSS")) as string)  ,
cast(concat(COALESCE(SH.WHSE_ID,'') , ' || ' , COALESCE(TM.PRO_NO,'') , ' || ' , COALESCE(SH.ORD_GROUP_NO,'') , ' || ' , date_format(cast(substr(SH.CREATE_TSTAMP from 1 for 23) as timestamp), "yyyy-MM-dd HH:mm:ss.SSS")) as string) ,  -- T0.3
 cast(SH.ORD_GROUP_NO as string) ,
 cast(OH.COMPANY_NO as string),
 SH.CREATE_TSTAMP   */     ----T0.4

UNION ALL

SELECT DISTINCT
 1032 SOURCE_SYSTEM_KEY
, cast(RH.SHIPMENT_REF_NO as string)  AS SHIPMENT_NUMBER
, cast(RH.RECEIPT_NO as string)  AS UPS_ORDER_NUMBER
,NULL AS SHIPMENT_SEQUENCE_NUMBER
, cast(RD.REF_VALUE10 as string)  AS TRACKING_NUMBER
, cast(RH.CARR_CD as string)  AS CARRIER_CODE
,NULL AS LEVEL_OF_SERVICE_CODE
, cast(RH.CREATE_TSTAMP as timestamp)  AS SHIPMENT_CREATION_DATE
, cast(RH.CREATE_TSTAMP as timestamp)  AS UTC_SHIPMENT_CREATION_DATE
, cast(RH.CREATE_TSTAMP as timestamp)   AS LOFST_SHIPMENT_CREATION_DATE
,CAST(NULL AS DECIMAL(22,4)) AS SHIPMENT_LENGTH
,CAST(NULL AS DECIMAL(22,4)) AS SHIPMENT_WIDTH
,CAST(NULL AS DECIMAL(22,4)) AS SHIPMENT_HEIGHT
,CAST(NULL AS DECIMAL(18,4)) AS SHIPMENT_WEIGHT
--,NULL CUBAGE
,RH.EXPECTED_UNITS AS SHIPMENT_QUANTITY
, cast(concat(RH.RECEIPT_NO , ' || ' , RH.SHIPMENT_REF_NO) as string)  AS SHIPMENT_SDUK
, cast(RH.RECEIPT_NO as string)  AS ORDER_SDUK,
-- ,RH.DMLDATE AS DMLDATE 
cast(date_format(cast(RH.CREATE_TSTAMP as timestamp), "yyyyMMdd") as int) SHIPMENT_CREATION_DATE_KEY,
HOUR(CAST(cast(RH.CREATE_TSTAMP as timestamp) AS TIMESTAMP)) as SHIPMENT_CREATION_TIME_KEY,
(nvl(greatest(RD.IS_DELETED,RH.IS_DELETED),0)) as IS_DELETED, 
TO_DATE('1900-01-01') AS CREATION_DATE_KEY,
'1900-01' AS CREATION_MONTH_KEY,
 cast(RH.COMPANY_NO as string),
 nvl(concat(substr(RH.CREATE_TSTAMP,24,1),  try_cast(substr(RH.CREATE_TSTAMP,25,2) as int) + try_cast(substr(RH.CREATE_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_SHIPMENT_CREATION_DATE --T0.2

FROM {SFTAPAC2_RCV_HDR} RH 
INNER JOIN {SFTAPAC2_EDI_RECEIPT_DTL} RD  ON (RH.RECEIPT_NO = RD.RECEIPT_NO AND RH.COMPANY_NO = RD.COMPANY_NO AND RH.WHSE_ID = RD.WHSE_ID)
WHERE RH.RECPT_TYPE ='N' --AND RH.STATUS_CD = 'RC' 
AND RH.EDI_FLAG = 'Y' AND nvl(RD.REF_VALUE10,'') <> ''
AND (RH.dl_update_timestamp >= '{hwm}' OR RD.dl_update_timestamp >= '{hwm}') --T0.4
qualify row_number() over (partition by RH.RECEIPT_NO ,  RH.SHIPMENT_REF_NO order by RD.dl_update_timestamp desc) = 1   

        """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# silver_db= 'sc360_silver_softeon'

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_shipment'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_shipment_sftapac2'  ####Notebook name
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
        part_df =spark.sql(get_query_part(hwm,days_back))
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')
        ##################################################################################################
        
        logger.info('Reading Q1 ...')
        spark.sql(get_query_q1(hwm,days_back,part_key))
        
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
        primary_keys = ['SOURCE_SYSTEM_KEY','SHIPMENT_SDUK']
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
        #optimize_silver(source_system_key='1032',schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1032')
           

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
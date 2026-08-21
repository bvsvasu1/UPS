# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Murugesha M cw000003329
# MAGIC <br>c0.1 Updated the join condition with is_deleted=0 as part of defect 1902
# MAGIC <br>T0.2 TCS :Changes for the datetime localization
# MAGIC <br>T0.4 TCS :Added new SSIS package chnages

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

dbutils.widgets.text("silver_fact_inbound_line_override_hwm", "","")
dbutils.widgets.get("silver_fact_inbound_line_override_hwm")
override_hwm = getArgument("silver_fact_inbound_line_override_hwm").strip()
logger.debug("silver_fact_inbound_line_override_hwm: " + override_hwm)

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
             select 
             '1900-01' AS CREATION_MONTH_KEY
              
 """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
WITH CTE
AS
(
SELECT CAST(CONCAT(RD.RECEIPT_NO ,' || ', RD.SKU,' || ', RD.PO_NO,' || ', RD.DISPOSITION_CD,' || ', RH.COMPANY_NO) AS STRING) INBOUND_LINE_SDUK, ------T0.3 added newly RD.DISPOSITION_CD and RH.COMPANY_NO

max(greatest(RH.is_deleted,RD.is_deleted) ) as is_deleted,
SUM(RD.RECEIPT_QTY) RECEIVED_QTY,
CASE WHEN NVL(MAX(RD.RCVD_TSTAMP),'') <> '' THEN SUM(RD.RECEIPT_QTY) ELSE NULL END as INBND_LINE_RECEIVED_QTY,
SUM(RD.RECEIPT_QTY) INBND_LINE_SHIPPED_QTY,
sum(RD.NO_CASES)+sum(RD.PARTIAL_CASES) AS INBND_LINE_RECEIVED_CASES
--MAX(RD.is_deleted) as is_deleted
FROM  {SFTAPAC2_RCV_HDR} RH
INNER JOIN {SFTAPAC2_RCV_DTL} RD ON (RH.WHSE_ID = RD.WHSE_ID AND RH.RECEIPT_NO = RD.RECEIPT_NO) AND RD.is_deleted =0 ---c0.1
group by CAST(CONCAT(RD.RECEIPT_NO ,' || ', RD.SKU,' || ', RD.PO_NO,' || ', RD.DISPOSITION_CD,' || ', RH.COMPANY_NO) AS STRING) ------T0.3 added newly RD.DISPOSITION_CD and RH.COMPANY_NO

,greatest(RH.is_deleted,RD.is_deleted)
)
, FACT_INBOUND_LINE_STG AS (
SELECT  
 1032 SOURCE_SYSTEM_KEY,
CAST(RD.RECEIPT_NO AS STRING) SOURCE_INBOUND_HEADER_NUMBER,
CAST(RD.SKU AS STRING) SOURCE_INBOUND_LINE_NUMBER,
CAST(RH.SHIPMENT_REF_NO AS STRING) ASN_HEADER_NUMBER ,
NULL ASN_LINE_NUMBER,
CAST(RD.PO_NO AS STRING) PO_HEADER_NUMBER,
NULL PO_LINE_NUMBER,
CAST(RD.RECEIPT_NO AS STRING) RCPT_HEADER_NUMBER ,
 CAST(RD.SKU AS STRING) RCPT_LINE_NUMBER,
CAST(RH.RECPT_TYPE AS STRING) SOURCE_INBOUND_HEADER_TYPE,
CAST(RH.STATUS_CD AS STRING) SOURCE_INBOUND_HEADER_STATUS,
NULL SOURCE_INBOUND_LINE_STATUS,
CAST(RH.CARR_CD AS STRING) INBND_CARRIER_NAME,

---CAST(RH.CREATE_TSTAMP AS TIMESTAMP) INBND_HDR_CREATION_DATE,
cast(substr(RH.CREATE_TSTAMP from 1 for 23) as timestamp) as INBND_HDR_CREATION_DATE,
---from_utc_timestamp(RH.CREATE_TSTAMP, '+00:00') UTC_INBND_HDR_CREATION_DATE,
CAST(RH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_INBND_HDR_CREATION_DATE,
CAST(RH.CREATE_TSTAMP AS TIMESTAMP) LOFST_INBND_HDR_CREATION_DATE,
RH.CREATE_TSTAMP AS INBND_HDR_CREATION_DATE_VAL,  --T0.2

/* T0.2 commented for localization changes
---CAST(MIN(RD.CREATE_TSTAMP) AS TIMESTAMP) INBND_LINE_CREATION_DATE,
CAST (MIN(cast(substr(RD.CREATE_TSTAMP from 1 for 23) as timestamp))as Timestamp) as INBND_LINE_CREATION_DATE,
---from_utc_timestamp(MIN(RD.CREATE_TSTAMP),'+00:00') UTC_INBND_LINE_CREATION_DATE,
CAST(MIN(CAST(RD.CREATE_TSTAMP AS TIMESTAMP))as Timestamp) AS UTC_INBND_LINE_CREATION_DATE,
--CAST(MIN(RD.CREATE_TSTAMP) AS TIMESTAMP) LOFST_INBND_LINE_CREATION_DATE,
CAST(MIN(CAST(RD.CREATE_TSTAMP AS TIMESTAMP)) As TIMESTAMP) AS LOFST_INBND_LINE_CREATION_DATE,
*/
MIN(RD.CREATE_TSTAMP) as INBND_LINE_CREATION_DATE_VAL,  --T0.2

NULL INBND_HDR_SHIPPED_DATE,
NULL UTC_INBND_HDR_SHIPPED_DATE,
NULL LOFST_INBND_HDR_SHIPPED_DATE,
--CAST(MIN(RH.TRUCK_ARRIVAL_TSTAMP) AS TIMESTAMP) IL_FIRST_RCVD_DATE, --T0.2 commented
--from_utc_timestamp(MIN(RH.TRUCK_ARRIVAL_TSTAMP), '+00:00') UTC_IL_FIRST_RCVD_DATE,  --T0.2 commented
--CAST(MIN(RH.TRUCK_ARRIVAL_TSTAMP) AS TIMESTAMP) LOFST_IL_FIRST_RCVD_DATE,  --T0.2 commented

MIN(RH.TRUCK_ARRIVAL_TSTAMP)  IL_FIRST_RCVD_DATE_VAL,  --T0.2

--CAST(MAX(RD.PUTAWAY_TSTAMP) AS TIMESTAMP) IL_LAST_PUTAWAY_DATE,
--CAST (Max(cast(substr(RD.PUTAWAY_TSTAMP from 1 for 23) as timestamp))as Timestamp) as IL_LAST_PUTAWAY_DATE,  --v2.0  --T0.2 commented

--from_utc_timestamp(MAX(RD.PUTAWAY_TSTAMP), '+00:00') UTC_IL_LAST_PUTAWAY_DATE,  --T0.2 commented
--CAST(MAX(RD.PUTAWAY_TSTAMP) AS TIMESTAMP) LOFST_IL_LAST_PUTAWAY_DATE,   --T0.2 commented

Max(RD.PUTAWAY_TSTAMP) as IL_LAST_PUTAWAY_DATE_VAL,  --T0.2

--SUM(RD.RECEIPT_QTY) INBND_LINE_SHIPPED_QTY,
MAX(CTE.INBND_LINE_SHIPPED_QTY) as INBND_LINE_SHIPPED_QTY,

--CASE WHEN NVL(MAX(RD.RCVD_TSTAMP),'') <> '' THEN SUM(RD.RECEIPT_QTY) ELSE NULL END as INBND_LINE_RECEIVED_QTY, --SUM(RD.RECEIPT_QTY) RECEIVED_QTY,
MAX(CTE.INBND_LINE_RECEIVED_QTY) as INBND_LINE_RECEIVED_QTY,

CAST(CONCAT(RD.RECEIPT_NO ,' || ', RD.SKU,' || ', RD.PO_NO,' || ', RD.DISPOSITION_CD,' || ', RH.COMPANY_NO) AS STRING ) INBOUND_LINE_SDUK, ------T0.3 added newly RD.DISPOSITION_CD and RH.COMPANY_NO

CAST(RH.COMPANY_NO AS STRING) CLIENT_SDUK,
CAST(CONCAT(RH.WHSE_ID ,' || ', RH.BLDG_ID)AS STRING) WAREHOUSE_SDUK,
CAST(CONCAT(RH.COMPANY_NO , ' || ' , RD.SKU ) AS STRING) ITEM_SDUK,

---sum(RD.NO_CASES)+sum(RD.PARTIAL_CASES) AS INBND_LINE_RECEIVED_CASES
max(INBND_LINE_RECEIVED_CASES) as INBND_LINE_RECEIVED_CASES

,max(nvl(RD.is_deleted,0)) as is_deleted,

CAST(substr(RH.RECEIPT_CLOSE_DATE from 1 for 23) as timestamp) AS RECEIPT_CLOSED_DATE_TIME,  -----T0.3 added newly RECEIPT_CLOSED_DATE_TIME
CAST(RD.DISPOSITION_CD AS STRING) AS DISPOSITION_CODE, ----T0.3 added newly DISPOSITION_CODE
CAST(SUM(CASE WHEN ERD.ONHAND_QTY IS NULL THEN 0 ELSE ERD.ONHAND_QTY END) AS decimal(22,5)) AS EXPECTED_UNITS -----T0.3 added newly EXPECTED_UNITS

FROM {SFTAPAC2_RCV_HDR} RH
INNER JOIN {SFTAPAC2_RCV_DTL} RD ON (RH.WHSE_ID = RD.WHSE_ID AND RH.RECEIPT_NO = RD.RECEIPT_NO) AND RD.is_deleted =0 ---c0.1
INNER JOIN CTE ON CTE.INBOUND_LINE_SDUK =  CAST(CONCAT(RD.RECEIPT_NO ,' || ', RD.SKU,' || ', RD.PO_NO,' || ', RD.DISPOSITION_CD,' || ', RH.COMPANY_NO) AS STRING) ----T0.3 added newly RD.DISPOSITION_CD and RH.COMPANY_NO

LEFT JOIN {SFTAPAC2_EDI_RECEIPT_DTL} ERD  ON (ERD.WHSE_ID = RD.WHSE_ID AND ERD.BLDG_ID = RD.BLDG_ID AND ERD.COMPANY_NO = RD.COMPANY_NO AND ERD.RECEIPT_NO = RD.RECEIPT_NO AND ERD.SKU = RD.SKU) ------T0.3 added NEW JOIN

WHERE RH.dl_update_timestamp >='{hwm}' OR RD.dl_update_timestamp >='{hwm}' 

GROUP BY
RD.RECEIPT_NO,
RD.SKU,
RH.SHIPMENT_REF_NO,
RD.PO_NO,
RH.RECPT_TYPE,
RH.STATUS_CD,
RH.CARR_CD,
RH.COMPANY_NO,
RH.WHSE_ID,
RH.BLDG_ID,
RH.CREATE_TSTAMP,
---CTE.RECEIVED_QTY
RH.RECEIPT_CLOSE_DATE, ---T0.3 added newly
RD.DISPOSITION_CD --T0.3 added newly

)

SELECT FI.SOURCE_SYSTEM_KEY
      ,FI.SOURCE_INBOUND_HEADER_NUMBER
      ,FI.SOURCE_INBOUND_LINE_NUMBER
      ,FI.ASN_HEADER_NUMBER
      ,FI.ASN_LINE_NUMBER
      ,FI.PO_HEADER_NUMBER
      ,FI.PO_LINE_NUMBER
      ,FI.RCPT_HEADER_NUMBER
      ,FI.RCPT_LINE_NUMBER
      ,FI.SOURCE_INBOUND_HEADER_TYPE
      ,FI.SOURCE_INBOUND_HEADER_STATUS
      ,FI.SOURCE_INBOUND_LINE_STATUS
      ,FI.INBND_CARRIER_NAME
      ,FI.INBND_HDR_CREATION_DATE
      ,FI.UTC_INBND_HDR_CREATION_DATE
      ,FI.LOFST_INBND_HDR_CREATION_DATE
      --T0.2 start
      ,CAST (substr(INBND_LINE_CREATION_DATE_VAL from 1 for 23) as Timestamp) AS INBND_LINE_CREATION_DATE
      ,CAST (INBND_LINE_CREATION_DATE_VAL as Timestamp) AS UTC_INBND_LINE_CREATION_DATE
      ,CAST (INBND_LINE_CREATION_DATE_VAL as Timestamp) AS LOFST_INBND_LINE_CREATION_DATE
      ,FI.INBND_HDR_SHIPPED_DATE
      ,FI.UTC_INBND_HDR_SHIPPED_DATE
      ,FI.LOFST_INBND_HDR_SHIPPED_DATE
      ,CAST (substr(IL_FIRST_RCVD_DATE_VAL from 1 for 23) as Timestamp) AS IL_FIRST_RCVD_DATE
      ,CAST (IL_FIRST_RCVD_DATE_VAL as Timestamp) AS UTC_IL_FIRST_RCVD_DATE
      ,CAST (IL_FIRST_RCVD_DATE_VAL as Timestamp) AS LOFST_IL_FIRST_RCVD_DATE
      ,CAST (substr(IL_LAST_PUTAWAY_DATE_VAL from 1 for 23) as Timestamp) AS IL_LAST_PUTAWAY_DATE
      ,CAST (IL_LAST_PUTAWAY_DATE_VAL as Timestamp) AS UTC_IL_LAST_PUTAWAY_DATE
      ,CAST (IL_LAST_PUTAWAY_DATE_VAL as Timestamp) AS LOFST_IL_LAST_PUTAWAY_DATE
      --T0.2 end
      ,FI.INBND_LINE_SHIPPED_QTY
      ,FI.INBND_LINE_RECEIVED_QTY
      ,FI.INBOUND_LINE_SDUK
      ,FI.CLIENT_SDUK
      ,FI.WAREHOUSE_SDUK
      ,FI.ITEM_SDUK    
      ,CAST(NVL(FI.CLIENT_SDUK, -1) AS STRING) CLIENT_KEY
      ,CAST(NVL(FI.ITEM_SDUK, -1) AS STRING) ITEM_KEY
      ,CAST(NVL(FI.WAREHOUSE_SDUK, -1) AS STRING) WAREHOUSE_KEY
	  ,FI.INBND_LINE_RECEIVED_CASES
      ,TO_DATE('1900-01-01') AS CREATION_DATE_KEY
      ,'1900-01' AS CREATION_MONTH_KEY
      ,nvl(FI.is_deleted,0) as is_deleted
     ,nvl(try_cast(substr(right(FI.INBND_HDR_CREATION_DATE_VAL,6),0,3) as int) + try_cast(substr(right(FI.INBND_HDR_CREATION_DATE_VAL,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_INBND_HDR_CREATION_DATE      --T0.2

     ,nvl(try_cast(substr(right(FI.INBND_LINE_CREATION_DATE_VAL,6),0,3) as int) + try_cast(substr(right(FI.INBND_LINE_CREATION_DATE_VAL,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_INBND_LINE_CREATION_DATE  --T0.2

     ,nvl(try_cast(substr(right(FI.IL_FIRST_RCVD_DATE_VAL,6),0,3) as int) + try_cast(substr(right(FI.IL_FIRST_RCVD_DATE_VAL,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_IL_FIRST_RCVD_DATE   --T0.2

     ,nvl(try_cast(substr(right(FI.IL_LAST_PUTAWAY_DATE_VAL,6),0,3) as int) + try_cast(substr(right(FI.IL_LAST_PUTAWAY_DATE_VAL,6),5,2)/60 as decimal(4,2)),0) AS  TZ_OFFSET_IL_LAST_PUTAWAY_DATE   --T0.2


    ,NULL TZ_OFFSET_INBND_HDR_SHIPPED_DATE
    ,FI.RECEIPT_CLOSED_DATE_TIME -----T0.3 added newly
	  ,FI.DISPOSITION_CODE -----T0.3 added newly
	  ,FI.EXPECTED_UNITS -----T0.3 added newly
  FROM FACT_INBOUND_LINE_STG FI
  -- LEFT JOIN CTE ON CTE.INBOUND_LINE_SDUK =  FI.INBOUND_LINE_SDUK
 
 """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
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
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_inbound_line_sftapac2'  ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','INBOUND_LINE_SDUK']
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
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1032')
#         optimize_silver(source_system_key='1032',schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)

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
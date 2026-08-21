# Databricks notebook source
"""
Author           : Kalpana Mishra
Description      : Pyspark notebook to truncate and load the fact_inventory table 
"""

# COMMAND ----------

# MAGIC %md ###START

# COMMAND ----------

# DBTITLE 1,Importing common Variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common UDFs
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

"""
Global Parameters
"""

dbutils.widgets.text("silver_fact_inventory_override_hwm", "","")
dbutils.widgets.get("silver_fact_inventory_override_hwm")
override_hwm = getArgument("silver_fact_inventory_override_hwm").strip()
logger.debug("silver_fact_inventory_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

def get_query(hwm,days_back,part_key):
    query="""
                   
with FACT_INVENTORY_STG AS (
SELECT 
1032 SOURCE_SYSTEM_KEY,
CAST(PH.PALLET_ID as string) LPN_NUMBER,
CAST(PH.DISPOSITION_CD as string) DISPOSITION_CODE,
--cast(PH.CREATE_TSTAMP as timestamp ) LPN_HDR_CREATION_DATE,
cast(substr(PH.CREATE_TSTAMP from 1 for 23) as timestamp) as LPN_HDR_CREATION_DATE,

--from_utc_timestamp(PH.CREATE_TSTAMP,"+00:00") UTC_LPN_HDR_CREATION_DATE,
CAST(PH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_LPN_HDR_CREATION_DATE,

--cast(PH.CREATE_TSTAMP as timestamp ) LOFST_LPN_HDR_CREATION_DATE,
CAST(PH.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_LPN_HDR_CREATION_DATE,

--cast(PH.RCVD_TSTAMP as timestamp ) RECEIVED_DATE,
cast(substr(PH.RCVD_TSTAMP from 1 for 23) as timestamp) as RECEIVED_DATE,

--from_utc_timestamp(PH.RCVD_TSTAMP, "+00:00") UTC_RECEIVED_DATE,
CAST(PH.RCVD_TSTAMP AS TIMESTAMP) AS UTC_RECEIVED_DATE,

--CAST(PH.RCVD_TSTAMP AS timestamp) LOFST_RECEIVED_DATE,
CAST(PH.RCVD_TSTAMP AS TIMESTAMP) AS LOFST_RECEIVED_DATE,

PD.RECEIPT_QTY RECEIVED_QUANTITY,
PD.ONHAND_QTY ON_HAND_QUANTITY,
PD.NO_CASES AS NO_OF_CASES,
PD.QC_HOLD_QTY ON_HOLD_QUANTITY,
0 ALLOCATED_QUANTITY,
PD.ONHAND_QTY AVAILABLE_QUANTITY,
CASE WHEN LI.INTRANSIT_FLAG != 'Y' AND LI.INV_ALLOCATABLE_FLAG != 'Y' THEN PD.ONHAND_QTY ELSE 0 END UNALLOCATABLE_QUANTITY,
CAST(LI.rcv_dock_flag as string) RCV_DOC_FLAG, --rcv_dock_flag,
CAST(LI.loc_status as string) loc_status,
CAST(LI.loc_group as string) loc_group,
CAST(LI.row_id as string) row_id,
CAST(LI.pallet_track_flag as string) pallet_track_flag,
CAST(LI.intransit_flag as string) intransit_flag,
--cast(LP.create_tstamp as timestamp ) LP_create_tstamp,
cast(substr(LP.create_tstamp from 1 for 23) as timestamp) as LP_create_tstamp,

CAST(LP.aisle as string) aisle,
CAST(LT.LOC_TYPE_DESC as string) LOCATION_TYPE_DESC,
CAST(PH.receipt_no as string) receipt_no,
CAST(PH.PALLET_STATUS as string) PALLET_STATUS,
CAST(LI.STAGE_LOC_FLAG AS string) STAGE_LOC_FLAG, 
CAST(CONCAT(PD.PALLET_ID , ' || ' , PD.WHSE_ID , ' || ' , PD.BLDG_ID , ' || ', PD.SKU) AS STRING) INVENTORY_SDUK,
CAST(CONCAT(LP.WHSE_ID,'||',LP.BLDG_ID,'||',LP.AISLE,'||',LP.ROW_ID,'||', LP.TIER) AS STRING) LOCATION_SDUK,
CAST(PH.COMPANY_NO AS STRING) CLIENT_SDUK,
CAST(CONCAT(PH.WHSE_ID ,' || ', PH.BLDG_ID) AS STRING) WAREHOUSE_SDUK,
CAST(CONCAT(PD.COMPANY_NO , ' || ' , PD.SKU )AS STRING) ITEM_SDUK,
CAST(LP.TIER AS STRING) TIER,
CAST(LI.RET_DOCK_FLAG AS STRING) RET_DOCK_FLAG,
--cast(PD.MODIFY_TSTAMP as timestamp ) PD_MODIFY_DATE,
cast(substr(PD.MODIFY_TSTAMP from 1 for 23) as timestamp) as PD_MODIFY_DATE,

--from_utc_timestamp(PD.MODIFY_TSTAMP, "+00:00") UTC_PD_MODIFY_DATE
CAST(PD.MODIFY_TSTAMP AS TIMESTAMP) AS UTC_PD_MODIFY_DATE

FROM 
{SFTAPAC2_PALLET_DTL} PD
INNER JOIN {SFTAPAC2_PALLET_HDR} PH ON (PD.PALLET_ID = PH.PALLET_ID AND PD.WHSE_ID = PH.WHSE_ID AND PD.BLDG_ID = PH.BLDG_ID)
LEFT OUTER JOIN {SFTAPAC2_LOC_PAL} LP ON (LP.WHSE_ID = PD.WHSE_ID AND LP.BLDG_ID = PD.BLDG_ID AND LP.PALLET_ID = PD.PALLET_ID)
LEFT OUTER JOIN {SFTAPAC2_LOCATION_INFO} LI ON (LI.WHSE_ID = LP.WHSE_ID AND LI.BLDG_ID = LP.BLDG_ID AND LI.AISLE = LP.AISLE AND LI.ROW_ID = LP.ROW_ID AND LI.TIER = LP.TIER)
LEFT OUTER JOIN {SFTAPAC2_LOC_TYPE_INFO} LT ON (LT.WHSE_ID = LP.WHSE_ID AND LT.BLDG_ID = LP.BLDG_ID AND LT.LOC_GROUP=LP.LOC_GROUP AND LT.LOC_TYPE=LP.LOC_TYPE)
--WHERE from_utc_timestamp(PH.CREATE_TSTAMP,"+00:00")>'{hwm}' --BETWEEN @LastStartDate  AND GETUTCDATE()
)
SELECT FI.SOURCE_SYSTEM_KEY
      ,LPN_NUMBER
      ,DISPOSITION_CODE
      ,LPN_HDR_CREATION_DATE
      ,UTC_LPN_HDR_CREATION_DATE
      ,LOFST_LPN_HDR_CREATION_DATE
      ,RECEIVED_DATE
      ,UTC_RECEIVED_DATE
      ,LOFST_RECEIVED_DATE
      ,RECEIVED_QUANTITY
      ,ON_HAND_QUANTITY
	  ,cast(NO_OF_CASES as decimal(14,5))
      ,ON_HOLD_QUANTITY
      ,ALLOCATED_QUANTITY
      ,AVAILABLE_QUANTITY
	  ,cast(UNALLOCATABLE_QUANTITY as decimal(14,5))
      ,RCV_DOC_FLAG
      ,FI.LOC_STATUS
      ,FI.LOC_GROUP
      ,FI.ROW_ID
      ,FI.PALLET_TRACK_FLAG
      ,FI.INTRANSIT_FLAG
	  ,LP_create_tstamp
      ,FI.AISLE
      ,LOCATION_TYPE_DESC
      ,RECEIPT_NO
      ,FI.STAGE_LOC_FLAG
      ,INVENTORY_SDUK
      ,FI.CLIENT_SDUK
      ,FI.WAREHOUSE_SDUK
      ,FI.ITEM_SDUK
	  ,FI.RET_DOCK_FLAG
	  ,FI.PD_MODIFY_DATE
	  ,FI.UTC_PD_MODIFY_DATE
	
	  ,PALLET_STATUS
      ,null CLIENT_KEY
	  ,null ITEM_KEY
	  ,null WAREHOUSE_KEY
	,FI.TIER
  FROM FACT_INVENTORY_STG FI
--   LEFT JOIN sc360_silver_sftapac2.DIM_CUSTOMER C ON FI.CLIENT_SDUK=C.CUSTOMER_ACCOUNT_SDUK AND FI.SOURCE_SYSTEM_KEY=C.SOURCE_SYSTEM_KEY 
--   LEFT JOIN sc360_silver_sftapac2.DIM_WAREHOUSE W ON FI.WAREHOUSE_SDUK=W.WAREHOUSE_SDUK AND FI.SOURCE_SYSTEM_KEY=W.SOURCE_SYSTEM_KEY 
--   LEFT JOIN sc360_silver_sftapac2.DIM_ITEM I ON FI.ITEM_SDUK=I.ITEM_SDUK AND FI.SOURCE_SYSTEM_KEY=I.SOURCE_SYSTEM_KEY


    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key)
    return query

# COMMAND ----------

#silver_db

# COMMAND ----------

# DBTITLE 1,MAIN NEW
def main_new():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_inventory'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_inventory'  ####Notebook name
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
        
        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                

        ############################ SCD1 processing #####################################################
        logger.info('Overwriting data to delta table')
        src_df.write.format("delta").mode("overwrite").option("replaceWhere",  "SOURCE_SYSTEM_KEY = 1032").saveAsTable(target_table)
        logger.info('Overwriting to delta table finished')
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

main_new()

# COMMAND ----------

# MAGIC %md ###END

# COMMAND ----------

# MAGIC %sql select count(*) from sc360_silver.fact_inventory where SOURCE_SYSTEM_KEY=1032
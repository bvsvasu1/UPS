# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>         :</br>
# MAGIC <b>Author </b>          :Pooja/Aswajith</br>
# MAGIC <b> version 1.0   </b>  :Pyspark notebook to merge dimensional data for Items.</br>
# MAGIC <b> version c1.0   </b> :Kandregula Sagar Added QC_HOLD_QTY column CL60845 .</br>
# MAGIC <b>version T2.0 </b> : Changes for the datetime localization <br/>
# MAGIC <b>version T2.1 </b> : Sourav Chakraborty : SSIS Package Code Changes </br> 
# MAGIC <b>version T2.2 </b> : Kiran C : Added Disposition Code and Pallet_id </br>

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

# DBTITLE 1,Parameters
"""
Global Parameters
"""

dbutils.widgets.text("silver_fact_inventory_snapshot_override_hwm", "","")
dbutils.widgets.get("silver_fact_inventory_snapshot_override_hwm")
override_hwm = getArgument("silver_fact_inventory_snapshot_override_hwm").strip()
logger.debug("silver_fact_inventory_snapshot_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

# COMMAND ----------

# DBTITLE 1,Source Query
def get_query(hwm,days_back,part_key):
    logger.debug("higher water mark value: " + str(hwm))
    query =("""
    SELECT 
              1014 SOURCE_SYSTEM_KEY, 
              NULL LPN_NUMBER,
              --NULL DISPOSITION_CODE,  --T2.2          
              NULL SERIAL_OR_LOT,
              NULL LPN_HDR_CREATION_DATE, 
              NULL UTC_LPN_HDR_CREATION_DATE,
              NULL LOFST_LPN_HDR_CREATION_DATE,
              NULL RECEIVED_DATE,
              NULL UTC_RECEIVED_DATE,
              NULL LOFST_RECEIVED_DATE,    
              NULL EXPIRATION_DATE,
              NULL UTC_EXPIRATION_DATE,
              NULL LOFST_EXPIRATION_DATE,
              NULL RECEIVED_QUANTITY,  
              
              --SUM(GOOD_QUANTITY) + SUM(NEW_QUANTITY) ON_HAND_QUANTITY,
	          cast(SUM(ON_HAND_QUANTITY) as decimal(22,4)) ON_HAND_QUANTITY,
              cast(SUM(ON_HOLD_QUANTITY) as decimal(22,4)) ON_HOLD_QUANTITY,
              cast(SUM(ALLOCATEDQUANTITY) as decimal(22,4)) ALLOCATED_QUANTITY,
              cast((SUM(GOOD_QUANTITY) + SUM(NEW_QUANTITY)) as decimal(22,4)) AVAILABLE_QUANTITY,
              cast(SUM(UNALLOCATABLE_QUANTITY) as decimal(22,4)) UNALLOCATABLE_QUANTITY,
              cast(SUM(PRN_QUANTITY) as decimal(22,4)) PRN_QUANTITY,
              cast(SUM(QUARANTINE_QUANTITY) as decimal(22,4)) QUARANTINE_QUANTITY,
              cast(SUM(POTENTIAL_VARIANCE_QUANTITY) as decimal(22,4)) POTENTIAL_VARIANCE_QUANTITY,
              cast(SUM(REWORK_QUANTITY) as decimal(22,5)) REWORK_QUANTITY, -- T2.1
              cast(SUM(GOOD_QUANTITY) as decimal(22,4)) GOOD_QUANTITY,
              cast(SUM(NEW_QUANTITY) as decimal(22,4)) NEW_QUANTITY,
              cast(SUM(QC_HOLD_QTY) as decimal(22,4)) QC_HOLD_QTY, --c1.0
              INVENTORY_SDUK,
              CLIENT_SDUK,
              WAREHOUSE_SDUK,
              ITEM_SDUK,
	      AVAILABLE_FLAG,
	      cast((SUM(ON_HAND_QUANTITY) - (SUM(CASE WHEN AVAILABLE_FLAG <> 'N' THEN ALLOCATEDQUANTITY ELSE 0 END) + SUM(QC_HOLD_QTY) + SUM(REJECT_QTY) + 
	        SUM(CASE WHEN AVAILABLE_FLAG <> 'N' THEN UNALLOCATABLE_QUANTITY ELSE 0 END))) as int ) NET_AVAILABLE_UNITS,
	    -- SUM(INTRANSIT_QTY) INTRANSIT_QTY, -- CL482
         cast(SUM(INTRANSIT_QTY) as decimal(22,4)) INTRANSIT_QUANTITY,
	     CATEGORY, --CL482
         CAST(IFNULL(ITEM_SDUK, -1) AS STRING) ITEM_KEY,
         CAST(IFNULL(CLIENT_SDUK, -1) AS STRING) CLIENT_KEY,
         IS_DELETED,
         DISPOSITION_CODE,  --T2.2
         PALLET_ID, --T2.2
         NULL TZ_OFFSET_LPN_HDR_CREATION_DATE, ---T2.0
         NULL TZ_OFFSET_RECEIVED_DATE, ---T2.0
         NULL TZ_OFFSET_EXPIRATION_DATE  ---T2.0
FROM (
SELECT
              B.WHSE_ID,
              B.BLDG_ID,  
              B.COMPANY_NO,
              C.SKU,                  
              CASE WHEN B.DISPOSITION_CD <> '' AND C.LOC_TYPE <> 'INT' THEN C.ONHAND_QTY ELSE 0 END ON_HAND_QUANTITY,
              0 ALLOCATEDQUANTITY,                
            --  0 UNALLOCATABLE_QUANTITY,
	          CASE WHEN LTI.INV_ALLOCATABLE_FLAG <> 'Y' AND B.DISPOSITION_CD <> '' THEN C.ONHAND_QTY ELSE 0 END AS UNALLOCATABLE_QUANTITY,
              CASE WHEN B.DISPOSITION_CD IN ('NEW') THEN C.ONHAND_QTY ELSE 0 END NEW_QUANTITY, 
              CASE WHEN B.DISPOSITION_CD IN ('GOOD') THEN C.ONHAND_QTY ELSE 0 END GOOD_QUANTITY, 
              CASE WHEN B.DISPOSITION_CD IN ('RD') THEN C.ONHAND_QTY ELSE 0 END PRN_QUANTITY, 
              CASE WHEN B.DISPOSITION_CD IN ('QU') THEN C.ONHAND_QTY ELSE 0 END QUARANTINE_QUANTITY,
              CASE WHEN B.DISPOSITION_CD IN ('CC') THEN C.ONHAND_QTY ELSE 0 END POTENTIAL_VARIANCE_QUANTITY,
              CASE WHEN B.DISPOSITION_CD IN ('RW') THEN C.ONHAND_QTY ELSE 0 END REWORK_QUANTITY, -- T2.1
              CASE WHEN B.DISPOSITION_CD IN ('DAMAGE','DM','RW','UNDL','USED','ZZ','EXPIRED','EX','QH','PI','QA','RT','WD','QF','QC') THEN C.ONHAND_QTY ELSE 0 END ON_HOLD_QUANTITY,
              concat(B.COMPANY_NO , ' || ' , C.SKU) INVENTORY_SDUK,
              B.COMPANY_NO CLIENT_SDUK,
              concat(B.WHSE_ID ,' || ', B.BLDG_ID) WAREHOUSE_SDUK,
              concat(B.COMPANY_NO , ' || ' , C.SKU) ITEM_SDUK,
			  CASE WHEN PHT.HOLD_REASON_CD IS NOT NULL THEN 'N' ELSE 'Y' END AVAILABLE_FLAG,
			  C.QC_HOLD_QTY AS QC_HOLD_QTY, --c1.0
			  CASE WHEN LTI.INV_ALLOCATABLE_FLAG = 'Y' AND C.STATUS_CD1 = 'PR' AND B.DISPOSITION_CD <> '' THEN C.ONHAND_QTY ELSE 0 END AS REJECT_QTY,
			 
             -- CASE WHEN C.LOC_TYPE = 'INT' THEN C.ONHAND_QTY ELSE 0 END AS INTRANSIT_QUANTITY, --CL482
              CASE WHEN C.LOC_TYPE = 'INT' THEN cast(C.ONHAND_QTY as decimal(25,5)) ELSE cast(0 as decimal(22,4))   END AS INTRANSIT_QTY, --CL482
			  SF.SKU_GRP1 AS CATEGORY --CL482
              ,nvl(greatest(B.is_deleted,LP.is_deleted,PHT.is_deleted),0) as is_deleted
              ,B.DISPOSITION_CD as DISPOSITION_CODE --T2.2
              ,B.PALLET_ID --T2.2
FROM {SFTAPAC2_PALLET_HDR} B               
       INNER JOIN {SFTAPAC2_PALLET_DTL} C 
              ON B.PALLET_ID = C.PALLET_ID AND B.WHSE_ID = C.WHSE_ID AND B.BLDG_ID = C.BLDG_ID AND B.COMPANY_NO = C.COMPANY_NO -- CL482:Added company_no join

	    LEFT JOIN {SFTAPAC2_LOC_PAL} LP 
				ON LP.WHSE_ID = C.WHSE_ID AND LP.BLDG_ID = C.BLDG_ID AND LP.PALLET_ID = C.PALLET_ID

		LEFT JOIN {SFTAPAC2_LOCATION_INFO} LI 
				ON  LI.WHSE_ID = LP.WHSE_ID AND LI.BLDG_ID = LP.BLDG_ID AND LI.AISLE = LP.AISLE AND LI.ROW_ID = LP.ROW_ID AND LI.TIER = LP.TIER

		LEFT JOIN {SFTAPAC2_LOC_TYPE_INFO} LTI 
				ON LI.WHSE_ID = LTI.WHSE_ID AND LI.BLDG_ID = LTI.BLDG_ID AND LI.LOC_GROUP = LTI.LOC_GROUP AND LI.LOC_TYPE = LTI.LOC_TYPE
				AND LTI.INTRANSIT_FLAG <> 'Y'

	    LEFT JOIN {SFTAPAC2_PALLET_HOLD_DTL} PHT
	         ON B.PALLET_ID = PHT.PALLET_ID AND B.WHSE_ID = PHT.WHSE_ID AND B.BLDG_ID = PHT.BLDG_ID AND C.SKU = PHT.SKU
             AND B.DISPOSITION_CD = PHT.HOLD_REASON_CD --c1.0
              
		LEFT JOIN {SFTAPAC2_SKU_PROFILE} SF  --CL482
			ON B.COMPANY_NO = SF.COMPANY_NO AND B.WHSE_ID = SF.WHSE_ID AND C.SKU = SF.SKU

WHERE --B.DISPOSITION_CD <> '' AND
               C.ONHAND_QTY > '0' 
			   	AND C.IS_DELETED=0  		          
UNION ALL

-------------------  T2.1 STARTS -----------
SELECT DISTINCT B.WHSE_ID 
                ,B.BLDG_ID
                ,B.COMPANY_NO
                ,C.SKU
                ,0 ON_HAND_QUANTITY
                ,0 ALLOCATEDQUANTITY
                ,0 UNALLOCATABLE_QUANTITY
                ,0 NEW_QUANTITY
                ,0 GOOD_QUANTITY
                ,0 PRN_QUANTITY
                ,0 QUARANTINE_QUANTITY
                ,0 POTENTIAL_VARIANCE_QUANTITY
                ,0 REWORK_QUANTITY
                ,0 ON_HOLD_QUANTITY
                ,B.COMPANY_NO + ' || ' + C.SKU INVENTORY_SDUK
                ,B.COMPANY_NO CLIENT_SDUK
                ,B.WHSE_ID +' || '+ B.BLDG_ID WAREHOUSE_SDUK
                ,B.COMPANY_NO + ' || ' + C.SKU ITEM_SDUK
                ,'Y' AVAILABLE_FLAG
                ,0 QC_HOLD_QTY
                ,0 REJECT_QTY
                ,0 INTRANSIT_QTY --CL482
                ,SF.SKU_GRP1 AS CATEGORY --CL482
                ,nvl(greatest(B.is_deleted,C.is_deleted),0) as is_deleted
                ,B.DISPOSITION_CD as DISPOSITION_CODE --T2.2
                ,B.PALLET_ID --T2.2 
                FROM {SFTAPAC2_PALLET_HDR} B 
                INNER JOIN {SFTAPAC2_PALLET_DTL} C ON B.PALLET_ID = C.PALLET_ID AND B.WHSE_ID = C.WHSE_ID AND B.BLDG_ID = C.BLDG_ID AND B.COMPANY_NO = C.COMPANY_NO
              LEFT JOIN {SFTAPAC2_LOC_PAL} LP ON LP.WHSE_ID = C.WHSE_ID AND LP.BLDG_ID = C.BLDG_ID AND LP.PALLET_ID = C.PALLET_ID LEFT JOIN {SFTAPAC2_LOCATION_INFO} LI ON LI.WHSE_ID = LP.WHSE_ID AND LI.BLDG_ID = LP.BLDG_ID AND LI.AISLE = LP.AISLE AND LI.ROW_ID = LP.ROW_ID AND LI.TIER = LP.TIER 
              LEFT JOIN {SFTAPAC2_LOC_TYPE_INFO} LTI ON LI.WHSE_ID = LTI.WHSE_ID AND LI.BLDG_ID = LTI.BLDG_ID AND LI.LOC_GROUP = LTI.LOC_GROUP AND LI.LOC_TYPE = LTI.LOC_TYPE AND LTI.INTRANSIT_FLAG <> 'Y' 
              LEFT JOIN {SFTAPAC2_PALLET_HOLD_DTL} PHT ON B.PALLET_ID = PHT.PALLET_ID AND B.WHSE_ID = PHT.WHSE_ID AND B.BLDG_ID = PHT.BLDG_ID AND C.SKU = PHT.SKU and B.DISPOSITION_CD = PHT.HOLD_REASON_CD 
              LEFT JOIN {SFTAPAC2_SKU_PROFILE} SF ON B.COMPANY_NO = SF.COMPANY_NO AND B.WHSE_ID = SF.WHSE_ID AND C.SKU = SF.SKU  --CL482 
UNION ALL 
----------------------T2.1 ENDS ----------


SELECT 
              A.WHSE_ID,
              A.LOC_INV_GRP2,  
              A.ACCT_COMPANY_NO,
              A.SKU,                  
              0 ON_HAND_QUANTITY,
              A.ALLOC_QTY ALLOCATEDQUANTITY,                
              A.UNALLOCATABLE_QTY UNALLOCATABLE_QUANTITY,
              0 NEW_QUANTITY, 
              0 GOOD_QUANTITY, 
              0 PRN_QUANTITY, 
              0 QUARANTINE_QUANTITY,
              0 POTENTIAL_VARIANCE_QUANTITY,
              0 REWORK_QUANTITY,  -- T2.1
              0 ON_HOLD_QUANTITY,
              concat(A.ACCT_COMPANY_NO , ' || ' , A.SKU) INVENTORY_SDUK,
              A.ACCT_COMPANY_NO CLIENT_SDUK,
              concat(A.WHSE_ID ,' || ', A.LOC_INV_GRP2) WAREHOUSE_SDUK,
              concat(A.ACCT_COMPANY_NO , ' || ' , A.SKU) ITEM_SDUK,
			  'N' AVAILABLE_FLAG,
			  0 QC_HOLD_QTY,
			  0 REJECT_QTY,
			 -- 0 INTRANSIT_QUANTITY, --CL482
               cast(0 as decimal(22,4)) INTRANSIT_QTY, --CL482
			  SF.SKU_GRP1 AS CATEGORY --CL482
               --,0 is_deleted
               ,nvl(SF.is_deleted,0) AS is_deleted  -- T2.1
               ,null as DISPOSITION_CODE -- T2.2
               ,null as PALLET_ID -- T2.2
FROM {SFTAPAC2_SKU_GROUP_INV} A 
	LEFT JOIN {SFTAPAC2_SKU_PROFILE} SF  --CL482
			ON A.ACCT_COMPANY_NO = SF.COMPANY_NO AND A.WHSE_ID = SF.WHSE_ID AND A.SKU = SF.SKU
WHERE (A.ALLOC_QTY <> 0 OR A.UNALLOCATABLE_QTY <> 0)

) A
GROUP BY 
INVENTORY_SDUK,
CLIENT_SDUK,
WAREHOUSE_SDUK,
ITEM_SDUK,    
AVAILABLE_FLAG
,CATEGORY --CL482    
,IS_DELETED
,DISPOSITION_CODE  -- T2.2
,PALLET_ID -- T2.2
    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.debug("query : " + query)
    return query

#WHERE RD.DMLDATE BETWEEN @LastStartDate AND GETUTCDATE() OR RH.DMLDATE BETWEEN @LastStartDate AND GETUTCDATE()

# COMMAND ----------

# DBTITLE 1,Main Function Overwrite
def main_new():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_inventory_snapshot'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_inventory_snapshot'  ####Notebook name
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
        src_df.write.format("delta").mode("overwrite").option("replaceWhere",  "SOURCE_SYSTEM_KEY = 1014").saveAsTable(target_table)
        logger.info('Overwriting to delta table finished')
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

# DBTITLE 1,Calling Main Function
main_new()

# COMMAND ----------

# MAGIC %md ###END
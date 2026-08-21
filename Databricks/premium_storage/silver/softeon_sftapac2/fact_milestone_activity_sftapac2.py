# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Ruby Agarwal cw000003698
# MAGIC
# MAGIC v0.2 Sourav Chakraborty
# MAGIC <br>CL C1.0 : Bug - 32122 - updated logic to populate the latest activity date for putway milestone.
# MAGIC <br>CL C2.0 : Bug - 97891 - update the logic to populate activity Data and Rank order and update joining condition for activity code = 20 | Venkata & Supratim 
# MAGIC <br>CL T3.0 : Changes for the datetime localization.
# MAGIC <br>CL T4.0 : SSIS package updates. 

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

dbutils.widgets.text("silver_fact_milestone_activity_override_hwm", "","")
dbutils.widgets.get("silver_fact_milestone_activity_override_hwm")
override_hwm = getArgument("silver_fact_milestone_activity_override_hwm").strip()
logger.debug("silver_fact_milestone_activity_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)


# COMMAND ----------

# MAGIC %md
# MAGIC Indentify Partition

# COMMAND ----------

# def get_query_part(hwm,days_back):
#     logger.debug("hwm: " + str(hwm))
#     query =("""
#  """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back))
#     logger.debug("query : " + query)
#     return(query)
# def get_query_part(hwm,days_back):
#     logger.debug("hwm: " + str(hwm))
#     query =("""select '1900-01-01' AS CREATION_DATE_KEY
#  """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back))
#     logger.debug("query : " + query)
#     return(query) 
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select '1900-01' AS CREATION_MONTH_KEY
 """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query) 

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
        with data_landing_inbound as
        (
        select * from
        (
        SELECT
        ROW_NUMBER() OVER (PARTITION BY QRY.UPS_ORDER_NUMBER ORDER BY QRY.ACTIVITY_DATE DESC) AS ROWNUM
        ,QRY.*
        FROM(
        SELECT
        1032 AS SOURCE_SYSTEM_KEY
        ,cast (RH.RECEIPT_NO as string) UPS_ORDER_NUMBER
        ,cast(SHIPMENT_REF_NO as string)  CLIENT_ASN
        ,cast('RECS' as string) AS ACTIVITY_CODE
        ,NULL AS ACTIVITY_DESCRIPTION
        --,MIN(cast(RD.RCVD_TSTAMP as TIMESTAMP)) AS ACTIVITY_DATE
        ,cast(min(cast(substr(RD.RCVD_TSTAMP from 1 for 23) as timestamp)) as timestamp) as ACTIVITY_DATE

        
        ,MIN(cast(RD.RCVD_TSTAMP as TIMESTAMP)) AS MILESTONE_DATE
        ,cast(concat(RH.RECEIPT_NO,' || ', RH.COMPANY_NO,' || ', 'RECS') as string) AS LOAD_TRACK_SDUK
        ,cast(RH.COMPANY_NO as string) CUSTOMER_ACCOUNT_SDUK
        ,cast(concat( RH.WHSE_ID, ' || ',RH.BLDG_ID) as string) WAREHOUSE_SDUK
        ,MIN(RH.DMLDATE) DMLDATE
        ,CAST(RD.RCVD_TSTAMP AS TIMESTAMP) AS UTC_ACTIVITY_DATE ---T3.0
        ,nvl(concat(substr(RD.RCVD_TSTAMP,24,1),  try_cast(substr(RD.RCVD_TSTAMP,25,2) as int) + try_cast(substr(RD.RCVD_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ACTIVITY_DATE  ---T3.0
        ,CAST(RD.RCVD_TSTAMP AS TIMESTAMP) AS UTC_MILESTONE_DATE  ---T3.0
        ,nvl(concat(substr(RD.RCVD_TSTAMP,24,1),  try_cast(substr(RD.RCVD_TSTAMP,25,2) as int) + try_cast(substr(RD.RCVD_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_MILESTONE_DATE ---T3.0
        FROM {SFTAPAC2_RCV_HDR} RH
        INNER JOIN {SFTAPAC2_RCV_DTL} RD ON RH.RECEIPT_NO = RD.RECEIPT_NO AND RH.WHSE_ID = RD.WHSE_ID AND RH.BLDG_ID = RD.BLDG_ID
        AND RD.STATUS_CD != 'RD'
        WHERE RH.RECPT_TYPE<>'R' 
        AND  (RH.dl_update_timestamp  >= '{hwm}' OR RD.dl_update_timestamp >= '{hwm}') --T4.0
        --AND CONVERT(DATETIME, SWITCHOFFSET(CAST(RH.MODIFY_TSTAMP AS DATETIMEOFFSET(6)), '+00:00')) BETWEEN @LastStartDate AND GETUTCDATE()
        
        GROUP BY
          cast (RH.RECEIPT_NO as string)
         ,cast(SHIPMENT_REF_NO as string)
         ,cast(concat(RH.RECEIPT_NO,' || ', RH.COMPANY_NO,' || ', 'RECS') as string)
         ,cast(RH.COMPANY_NO as string)
         ,cast(concat(RH.WHSE_ID, ' || ',RH.BLDG_ID) as string)
         ,RD.RCVD_TSTAMP
         ,RD.PUTAWAY_TSTAMP 
        HAVING MIN(cast(RD.RCVD_TSTAMP as string)) IS NOT NULL
        )QRY
        )a
        WHERE a.ROWNUM=1

        UNION ALL

        select * from
        (
        SELECT
        ROW_NUMBER() OVER (PARTITION BY QRY.UPS_ORDER_NUMBER ORDER BY QRY.ACTIVITY_DATE DESC) AS ROWNUM
        ,QRY.*
        FROM(
        SELECT
        1032 AS SOURCE_SYSTEM_KEY
        ,cast (RH.RECEIPT_NO as string) UPS_ORDER_NUMBER
        ,cast(SHIPMENT_REF_NO as string) CLIENT_ASN
        ,cast('PUTA' as string) AS ACTIVITY_CODE
        ,NULL AS ACTIVITY_DESCRIPTION
        --,MAX(cast(RD.PUTAWAY_TSTAMP as TIMESTAMP)) AS ACTIVITY_DATE
        ,cast(max(cast(substr(RD.PUTAWAY_TSTAMP from 1 for 23) as timestamp)) as timestamp) as ACTIVITY_DATE

        ,MAX(cast(RD.PUTAWAY_TSTAMP as TIMESTAMP)) AS MILESTONE_DATE
        ,cast(concat(RH.RECEIPT_NO,' || ', RH.COMPANY_NO, ' || ','PUTA') as string) AS LOAD_TRACK_SDUK
        ,cast(RH.COMPANY_NO as string) CUSTOMER_ACCOUNT_SDUK
        ,cast(concat( RH.WHSE_ID,' || ', RH.BLDG_ID) as string) WAREHOUSE_SDUK
        ,MIN(RH.DMLDATE) DMLDATE
        ,CAST(RD.PUTAWAY_TSTAMP AS TIMESTAMP) AS UTC_ACTIVITY_DATE ---T3.0
        ,nvl(concat(substr(RD.PUTAWAY_TSTAMP,24,1),  try_cast(substr(RD.PUTAWAY_TSTAMP,25,2) as int) + try_cast(substr(RD.PUTAWAY_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ACTIVITY_DATE ---T3.0
        ,CAST(RD.PUTAWAY_TSTAMP AS TIMESTAMP) AS UTC_MILESTONE_DATE ---T3.0
        ,nvl(concat(substr(RD.PUTAWAY_TSTAMP,24,1),  try_cast(substr(RD.PUTAWAY_TSTAMP,25,2) as int) + try_cast(substr(RD.PUTAWAY_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_MILESTONE_DATE ---T3.0
        FROM {SFTAPAC2_RCV_HDR} RH
        INNER JOIN {SFTAPAC2_RCV_DTL} RD ON RH.RECEIPT_NO = RD.RECEIPT_NO AND RH.WHSE_ID = RD.WHSE_ID AND RH.BLDG_ID = RD.BLDG_ID 
        AND RD.STATUS_CD = 'RC'
        WHERE RH.RECPT_TYPE<>'R' 
        AND(RH.dl_update_timestamp >= '{hwm}' OR RD.dl_update_timestamp >= '{hwm}') --C1.0
        --AND CONVERT(DATETIME, SWITCHOFFSET(CAST(RH.MODIFY_TSTAMP AS DATETIMEOFFSET(6)), '+00:00')) BETWEEN @LastStartDate AND GETUTCDATE()
        
        GROUP BY
         cast (RH.RECEIPT_NO as string)
        ,cast(SHIPMENT_REF_NO as string)
        ,cast(concat( RH.RECEIPT_NO, ' || ',RH.COMPANY_NO, ' || ','PUTA') as string)
        ,cast(RH.COMPANY_NO as string)
        ,cast(concat( RH.WHSE_ID,' || ', RH.BLDG_ID) as string)
        ,RD.RCVD_TSTAMP
        ,RD.PUTAWAY_TSTAMP
        HAVING MAX(CAST(RD.PUTAWAY_TSTAMP as TIMESTAMP)) IS NOT NULL
        )QRY 
        )a
        WHERE a.ROWNUM=1

        UNION ALL

        SELECT
         ROW_NUMBER() OVER (PARTITION BY RH.RECEIPT_NO ORDER BY RH.CREATE_TSTAMP DESC) AS ROWNUM
        ,1032 AS SOURCE_SYSTEM_KEY
        ,cast (RH.RECEIPT_NO as string) UPS_ORDER_NUMBER
        ,cast(SHIPMENT_REF_NO as string) CLIENT_ASN
        ,cast('ASNC' as string) AS ACTIVITY_CODE
        ,NULL AS ACTIVITY_DESCRIPTION
        --,CONVERT(DATETIME, SWITCHOFFSET(CAST(RH.CREATE_TSTAMP AS DATETIMEOFFSET(6)), '+00:00')) AS [ACTIVITY_DATE]
        --,CONVERT(DATETIME, SWITCHOFFSET(CAST(RH.CREATE_TSTAMP AS DATETIMEOFFSET(6)), '+00:00')) AS [MILESTONE_DATE]
        --,cast(RH.CREATE_TSTAMP as TIMESTAMP) AS ACTIVITY_DATE
        ,cast(substr(RH.CREATE_TSTAMP from 1 for 23) as timestamp) as ACTIVITY_DATE

        ,cast(RH.CREATE_TSTAMP as TIMESTAMP) AS MILESTONE_DATE
        ,cast(concat(RH.RECEIPT_NO,' || ', RH.COMPANY_NO, ' || ','ASNC') as string) AS LOAD_TRACK_SDUK
        ,cast(RH.COMPANY_NO as string) CUSTOMER_ACCOUNT_SDUK
        ,cast(concat(RH.WHSE_ID,' || ',  RH.BLDG_ID) as string) WAREHOUSE_SDUK 
        ,RH.DMLDATE
        ,CAST(RH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_ACTIVITY_DATE ---T3.0
        ,nvl(concat(substr(RH.CREATE_TSTAMP,24,1),  try_cast(substr(RH.CREATE_TSTAMP,25,2) as int) + try_cast(substr(RH.CREATE_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ACTIVITY_DATE ---T3.0
        ,CAST(RH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_MILESTONE_DATE ---T3.0
        ,nvl(concat(substr(RH.CREATE_TSTAMP,24,1),  try_cast(substr(RH.CREATE_TSTAMP,25,2) as int) + try_cast(substr(RH.CREATE_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_MILESTONE_DATE  ---T3.0 
        FROM {SFTAPAC2_RCV_HDR} RH
        WHERE RH.RECPT_TYPE<>'R' 
        --AND  UPPER(RH.WHSE_ID)<>'UPSXX'                      --T4.0
        AND RH.dl_update_timestamp  >= '{hwm}'
        ),

        data_staging_inbound(
        SELECT 
         --RANK as RANK
         DLI.SOURCE_SYSTEM_KEY
        ,UPS_ORDER_NUMBER
        ,NULL as TRACKING_NUMBER
        ,ACTIVITY_CODE
        ,MA.ActivityName AS ACTIVITY_NOTES
        ,ACTIVITY_DATE	
        ,NULL as CARRIER_TYPE
        --,MILESTONE_DATE	
        ,DLI.LOAD_TRACK_SDUK as LOAD_TRACK_SDUK	
        ,DLI.CUSTOMER_ACCOUNT_SDUK as CLIENT_SDUK
        ,DLI.CUSTOMER_ACCOUNT_SDUK as CUSTOMER_ACCOUNT_SDUK
        ,NULL as DESTINATION_LOCATION_SDUK
        ,NULL as ITEM_SDUK
        ,NULL as LOGI_NEXT_FLAG
        ,NULL AS ORIGIN_LOCATION_SDUK
        ,NULL as PROOF_OF_DELIVERY_LOCATION
        ,NULL as PROOF_OF_DELIVERY_NAME
        ,NULL as SEGMENT_ID
        ,NULL as SERVICE_SDUK
        ,NULL as TIME_ZONE
        ,NULL as VENDOR_NAME
        ,DLI.WAREHOUSE_SDUK
        ,UTC_ACTIVITY_DATE ---T3.0
        ,TZ_OFFSET_ACTIVITY_DATE ---T3.0
        ,UTC_MILESTONE_DATE ---T3.0
        ,TZ_OFFSET_MILESTONE_DATE ---T3.0	
        --,ISNULL(C.CUSTOMERKEY,-1) CLIENT_KEY
        --,ISNULL(WSE.WAREHOUSE_KEY,-1) WAREHOUSE_KEY
        --,1 IS_INBOUND
        --,DLI.CLIENT_ASN
        --,DLI.DMLDATE as DML_DATE
        --,date_format(DLI.DMLDATE,"yyyyMMdd") as DML_DATE_KEY
        --,NULL as CARRIER_TYPE
        --,DLI.CUSTOMER_ACCOUNT_SDUK as CUSTOMER_ACCOUNT_SDUK
        --,NULL as CREATION_DATE_KEY

         FROM data_landing_inbound DLI
         LEFT JOIN sc360_silver_ps.dim_customer C ON DLI.CUSTOMER_ACCOUNT_SDUK=C.CUSTOMER_ACCOUNT_SDUK AND DLI.SOURCE_SYSTEM_KEY=C.SOURCE_SYSTEM_KEY 
         LEFT JOIN sc360_silver_ps.dim_warehouse WSE ON DLI.WAREHOUSE_SDUK=WSE.WAREHOUSE_SDUK AND DLI.SOURCE_SYSTEM_KEY=WSE.SOURCE_SYSTEM_KEY 
         LEFT JOIN {map_milestone_activity} MA ON DLI.ACTIVITY_CODE = MA.ActivityCode AND MA.SOURCE_SYSTEM_KEY = 1032
        ),
        CTE AS(
           SELECT ROW_NUMBER()OVER(PARTITION BY DSI.LOAD_TRACK_SDUK,DSI.SOURCE_SYSTEM_KEY ORDER BY DSI.LOAD_TRACK_SDUK,DSI.SOURCE_SYSTEM_KEY) as RANK, DSI.*
           FROM data_staging_inbound DSI
        ),
        CTE2 as(
            Select * from CTE where RANK = 1 
            ),

        data_landing as(
            ---- Start C2.0 -------    
        SELECT * FROM(
        select
        row_number () over(Partition by OSH.ORD_NO,OSH.ORD_SUB_STATUS ORDER  by OSH.CREATE_TSTAMP ASC) as RANK,
        1032 AS SOURCE_SYSTEM_KEY
        ,cast (OSH.ORD_NO as string) UPS_ORDER_NUMBER
        ,NULL AS LOAD_ID
        ,NULL AS TRACKING_NUMBER
        ,cast(OSH.ORD_SUB_STATUS as string) AS ACTIVITY_CODE
        ,NULL AS ACTIVITY_DESCRIPTION
        --,cast(cast(OSH.PROCESS_TSTAMP AS TIMESTAMP) AS TIMESTAMP) AS ACTIVITY_DATE
        ,cast(substr(OH.CREATE_TSTAMP from 1 for 23) as timestamp) as ACTIVITY_DATE

        ,NULL AS UTC_MILESTONEDATE
        ,NULL AS LOFST_MILESTONEDATE
        ,NULL AS MILESTONEDATE_DATE_KEY
        ,NULL AS MILESTONEDATE_TIME_KEY
        ,NULL AS PLANNED_MILESTONEDATE
        ,NULL AS UTC_PLANNED_MILESTONEDATE
        ,NULL AS LOFST_PLANNED_MILESTONEDATE
        ,cast(concat(OSH.ORD_NO,' || ', cast(OSH.ORD_SUB_STATUS as string)) as string) AS LOAD_TRACK_SDUK        
        ,cast(OH.COMPANY_NO as string) CUSTOMER_ACCOUNT_SDUK
        ,cast(concat(OH.WHSE_ID,' || ',OH.BLDG_ID) as string) WAREHOUSE_SDUK
        ,cast(OH.SHIP_TO_ADDR_ID as string) DESTINATION_LOCATION_SDUK
        ,'' AS ACTIVITY_COMPLETION_FLAG
        ,'' AS MILESTONE_COMPLETION_FLAG    
        ,NULL AS SHIPMENT_SDUK
        ,OSH.DMLDATE
        ,CAST(OSH.PROCESS_TSTAMP AS TIMESTAMP) AS UTC_ACTIVITY_DATE ---T3.0
        ,nvl(concat(substr(OSH.PROCESS_TSTAMP,24,1),  try_cast(substr(OSH.PROCESS_TSTAMP,25,2) as int) + try_cast(substr(OSH.PROCESS_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ACTIVITY_DATE ---T3.0
        --,NULL AS TZ_OFFSET_PLANNED_MILESTONEDATE ---T3.0
        from {SFTAPAC2_ORDER_STATUS_HISTORY} OSH
        INNER JOIN {SFTAPAC2_ORDER_HEADER} OH
        ON OH.ORD_NO=OSH.ORD_NO AND OSH.ORD_SUB_STATUS='20'
        WHERE (OSH.dl_update_timestamp  >= '{hwm}' OR OH.dl_update_timestamp  >= '{hwm}') 
        )QRY  
        WHERE RANK=1
        --)
        
        UNION
        ---- END C2.0 -------

        SELECT * FROM(
        select
        row_number () over(Partition by OSH.ORD_NO,OSH.ORD_SUB_STATUS ORDER  by OSH.CREATE_TSTAMP desc) as RANK,
        1032 AS SOURCE_SYSTEM_KEY
        ,cast (OSH.ORD_NO as string) UPS_ORDER_NUMBER
        ,NULL AS LOAD_ID
        ,NULL AS TRACKING_NUMBER
        ,cast(OSH.ORD_SUB_STATUS as string) AS ACTIVITY_CODE
        ,NULL AS ACTIVITY_DESCRIPTION
        --,cast(cast(OSH.PROCESS_TSTAMP AS TIMESTAMP) AS TIMESTAMP) AS ACTIVITY_DATE
        ,cast(substr(OSH.PROCESS_TSTAMP from 1 for 23) as timestamp) as ACTIVITY_DATE

        ,NULL AS UTC_MILESTONEDATE
        ,NULL AS LOFST_MILESTONEDATE
        ,NULL AS MILESTONEDATE_DATE_KEY
        ,NULL AS MILESTONEDATE_TIME_KEY
        ,NULL AS PLANNED_MILESTONEDATE
        ,NULL AS UTC_PLANNED_MILESTONEDATE
        ,NULL AS LOFST_PLANNED_MILESTONEDATE
        ,cast(concat(OSH.ORD_NO,' || ', cast(OSH.ORD_SUB_STATUS as string)) as string) AS LOAD_TRACK_SDUK        
        ,cast(OH.COMPANY_NO as string) CUSTOMER_ACCOUNT_SDUK
        ,cast(concat(OH.WHSE_ID,' || ',OH.BLDG_ID) as string) WAREHOUSE_SDUK
        ,cast(OH.SHIP_TO_ADDR_ID as string) DESTINATION_LOCATION_SDUK
        ,'' AS ACTIVITY_COMPLETION_FLAG
        ,'' AS MILESTONE_COMPLETION_FLAG    
        ,NULL AS SHIPMENT_SDUK
        ,OSH.DMLDATE
        ,CAST(OSH.PROCESS_TSTAMP AS TIMESTAMP) AS UTC_ACTIVITY_DATE ---T3.0
        ,nvl(concat(substr(OSH.PROCESS_TSTAMP,24,1),  try_cast(substr(OSH.PROCESS_TSTAMP,25,2) as int) + try_cast(substr(OSH.PROCESS_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ACTIVITY_DATE ---T3.0
        --,NULL AS TZ_OFFSET_PLANNED_MILESTONEDATE ---T3.0
        from {SFTAPAC2_ORDER_STATUS_HISTORY} OSH
        INNER JOIN {SFTAPAC2_ORDER_HEADER} OH
        ON OH.ORD_NO=OSH.ORD_NO AND OSH.ORD_SUB_STATUS <> '20' --c2.0
        WHERE (OSH.dl_update_timestamp  >= '{hwm}'  OR OH.dl_update_timestamp  >= '{hwm}') --c2.0
        )QRY  
        WHERE RANK=1
        ),
/*            ------ T4.0
        UNION

        SELECT * FROM(
        select
        row_number () over(Partition by OSH.ORD_NO,OSH.ORD_SUB_STATUS ORDER  by OSH.CREATE_TSTAMP desc) as RANK,
        1032 AS SOURCE_SYSTEM_KEY
        ,cast (OSH.ORD_NO as string) UPS_ORDER_NUMBER
        ,NULL AS LOAD_ID
        ,NULL AS TRACKING_NUMBER
        ,cast('ASHIP' as string) AS ACTIVITY_CODE
        ,NULL AS ACTIVITY_DESCRIPTION
        --,cast(cast(OSH.PROCESS_TSTAMP AS TIMESTAMP) AS TIMESTAMP) AS ACTIVITY_DATE
        ,cast(substr(OSH.PROCESS_TSTAMP from 1 for 23) as timestamp) as ACTIVITY_DATE

        ,NULL AS UTC_MILESTONEDATE
        ,NULL AS LOFST_MILESTONEDATE
        ,NULL AS MILESTONEDATE_DATE_KEY
        ,NULL AS MILESTONEDATE_TIME_KEY
        ,NULL AS PLANNED_MILESTONEDATE
        ,NULL AS UTC_PLANNED_MILESTONEDATE
        ,NULL AS LOFST_PLANNED_MILESTONEDATE
        
        ,cast(concat(OSH.ORD_NO,' || ', cast('ASHIP' as string)) as string) AS LOAD_TRACK_SDUK 
        ,cast(OH.COMPANY_NO as string) CUSTOMER_ACCOUNT_SDUK
        ,cast(concat(OH.WHSE_ID,' || ',OH.BLDG_ID) as string) WAREHOUSE_SDUK
        ,cast(OH.SHIP_TO_ADDR_ID as string) DESTINATION_LOCATION_SDUK
        ,'' ACTIVITY_COMPLETION_FLAG
        ,'' AS MILESTONE_COMPLETION_FLAG 
        ,NULL AS SHIPMENT_SDUK
        ,OSH.DMLDATE
        ,CAST(OSH.PROCESS_TSTAMP AS TIMESTAMP) AS UTC_ACTIVITY_DATE ---T3.0
        ,nvl(concat(substr(OSH.PROCESS_TSTAMP,24,1),  try_cast(substr(OSH.PROCESS_TSTAMP,25,2) as int) + try_cast(substr(OSH.PROCESS_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ACTIVITY_DATE ---T3.0
        --,NULL AS TZ_OFFSET_PLANNED_MILESTONEDATE ---T3.0
        from {SFTAPAC2_ORDER_STATUS_HISTORY} OSH
        INNER JOIN {SFTAPAC2_ORDER_HEADER} OH
        ON OH.ORD_NO=OSH.ORD_NO
        WHERE OSH.ORD_SUB_STATUS = 80
        and OSH.dl_update_timestamp  >= '{hwm}'
        )QRY  
        WHERE RANK=1
        ),
    */                                                           --T4.0
        data_staging as (
        SELECT 
        RANK as RANK
        ,DL.SOURCE_SYSTEM_KEY
        ,UPS_ORDER_NUMBER		
        ,TRACKING_NUMBER
        ,ACTIVITY_CODE
        --,ACTIVITY_DESCRIPTION as ACTIVITY_NOTES
        ,CAST(NULL AS STRING) AS ACTIVITY_NOTES -- v0.2
        ,ACTIVITY_DATE	
        ,NULL as CARRIER_TYPE
        ,LOAD_TRACK_SDUK
        ,DL.CUSTOMER_ACCOUNT_SDUK as CLIENT_SDUK
        ,DL.CUSTOMER_ACCOUNT_SDUK as CUSTOMER_ACCOUNT_SDUK
        ,DL.DESTINATION_LOCATION_SDUK as DESTINATION_LOCATION_SDUK
        ,NULL as ITEM_SDUK
        ,NULL as LOGI_NEXT_FLAG
        ,NULL AS ORIGIN_LOCATION_SDUK
        ,NULL as PROOF_OF_DELIVERY_LOCATION
        ,NULL as PROOF_OF_DELIVERY_NAME
        ,NULL as SEGMENT_ID
        ,NULL as SERVICE_SDUK
        ,NULL as TIME_ZONE
        ,NULL as VENDOR_NAME
        ,DL.WAREHOUSE_SDUK
        ,UTC_ACTIVITY_DATE ---T3.0
        ,TZ_OFFSET_ACTIVITY_DATE ---T3.0	
        --,NULL as CREATION_DATE_KEY
        --,ACTIVITY_COMPLETION_FLAG	
        --,NULL as GLD_MILESTONE_ID	
        --,NULL as GLD_ACTIVITY_ID	
        --,MILESTONE_COMPLETION_FLAG	
        --,SHIPMENT_SDUK
        --,ISNULL(C.CUSTOMERKEY,-1) CLIENT_KEY
        --,ISNULL(WSE.WAREHOUSE_KEY,-1) WAREHOUSE_KEY
        --,DL.DMLDATE as DML_DATE
        --,date_format(DL.DMLDATE,"yyyyMMdd") as DML_DATE_KEY
        --,NULL as CARRIER_TYPE
         FROM data_landing DL
         LEFT JOIN {dim_customer} C ON DL.CUSTOMER_ACCOUNT_SDUK=C.CUSTOMER_ACCOUNT_SDUK AND DL.SOURCE_SYSTEM_KEY=C.SOURCE_SYSTEM_KEY
         LEFT JOIN {dim_warehouse} WSE ON DL.WAREHOUSE_SDUK=WSE.WAREHOUSE_SDUK AND DL.SOURCE_SYSTEM_KEY=WSE.SOURCE_SYSTEM_KEY
         ),

         data_union as 
         (Select RANK,SOURCE_SYSTEM_KEY,UPS_ORDER_NUMBER,TRACKING_NUMBER,ACTIVITY_CODE,CAST(NULL AS STRING) AS ACTIVITY_NOTES
         ,ACTIVITY_DATE	
        ,CARRIER_TYPE
        ,LOAD_TRACK_SDUK
        ,CLIENT_SDUK
        ,CUSTOMER_ACCOUNT_SDUK
        ,DESTINATION_LOCATION_SDUK
        ,ITEM_SDUK
        ,LOGI_NEXT_FLAG
        ,ORIGIN_LOCATION_SDUK
        ,PROOF_OF_DELIVERY_LOCATION
        ,PROOF_OF_DELIVERY_NAME
        ,SEGMENT_ID
        ,SERVICE_SDUK
        ,TIME_ZONE
        ,VENDOR_NAME
        ,WAREHOUSE_SDUK
        ,UTC_ACTIVITY_DATE ---T3.0
        ,TZ_OFFSET_ACTIVITY_DATE ---T3.0 
        from CTE2
         union
         Select * from data_staging
         )

         Select *, 
         TO_DATE('1900-01-01') AS CREATION_DATE_KEY
         ,'1900-01' AS CREATION_MONTH_KEY
         , 0 as is_deleted
         from data_union
        where LOAD_TRACK_SDUK is not  null
    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_milestone_activity'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_milestone_activity_sftapac2' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','LOAD_TRACK_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1032 and '
        partition_keys_value_string = unique_partitions
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')
        #display(src_df)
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
        #optimize_silver(source_system_key='1032',schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)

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
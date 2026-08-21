# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Ruby Agarwal cw000003698
# MAGIC <br> c0.1: As part defect 1902 Updated the logic for is_deleted flag
# MAGIC <br> c0.2: Added union block in get changed transactions - Nilesh cw000001913 
# MAGIC <br> T0.3: Changes for the datetime localization. 
# MAGIC <br>T0.4: Add TZ_OFFSET_ORIGIN and TZ_OFFSET_DESTINATION columns
# MAGIC <br>V0.5: TCS:update TZ_OFFSET_ORIGIN and TZ_OFFSET_DESTINATION columns
# MAGIC <br>c0.3: Kandregula Sagar Updated mapping for customer po number inbound
# MAGIC <br>T0.6: Update Destination location timezone for inbound orders
# MAGIC <br>T0.7: SSIS Package Changes
# MAGIC <br>T0.8: is_deleted column added for shipment_count cte
# MAGIC <br>C0.4 : Adding new field Cust_ID as part of Feature 107839 April release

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

dbutils.widgets.text("silver_fact_order_override_hwm", "","")
dbutils.widgets.get("silver_fact_order_override_hwm")
override_hwm = getArgument("silver_fact_order_override_hwm").strip()
logger.debug("silver_fact_order_override_hwm: " + override_hwm)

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

# DBTITLE 1,Last 90 days partitions
from pyspark.sql.functions import explode, sequence, to_date

def check_dim_changes(hwm,days_back,schema,table_name,start_time,pid,interval=1):
    
    hwm_new=hwm
    if hwm == '1900-01-01 00:00:00':
        return hwm
    back = 1
    last_run_ts = get_hwm(f'dimChanges_sftapac2_{schema}',table_name)
    last_run_ts = datetime.strptime(last_run_ts,'%Y-%m-%d %H:%M:%S') if isinstance(last_run_ts,str) else last_run_ts
    cond = ( (datetime.now() - last_run_ts ).seconds//3600 >= interval )
    
    last_update = int(cond)
    set_hwm(schema=f'dimChanges_sftapac2_{schema}',table_name=table_name,hwm=start_time,pid=pid,adjustment=0)
    
    logger.debug("last_update " + str(last_update))
    
    current_date =datetime.now(tz=timezone(time_zone))
    if last_update > 0:
        back = days_back
        d = timedelta(days = back)
        back_date=current_date - d
        hwm_new = back_date.strftime("%Y-%m-%d") + ' 00:00:00'
        logger.info("days_back " + str(days_back))
    
    
    d = timedelta(days = back)
    back_date=current_date - d
    beginDate = back_date.strftime("%Y-%m-%d")
    logger.debug("beginDate: " + beginDate)
    
    endDate = current_date.strftime("%Y-%m-%d")
    logger.debug("endDate: " + endDate)
    
    
    (
      spark.sql(f"select explode(sequence(to_date('{beginDate}'), to_date('{endDate}'), interval 1 day)) as calendarDate")
        .createOrReplaceTempView('dates')
    )
    
    return hwm_new

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,hwm_new,days_back):
    logger.debug("hwm: " + str(hwm))
    logger.debug("hwm_new: " + str(hwm_new))
    query =(""" CREATE
                    OR replace TEMP VIEW delta AS

                    select 
                    POM.ORD_NO as ORD_NO ,
                    POM.COMPANY_NO as COMPANY_NO
                    from bronze_sftapac2.sftapac2_pcn_order_map  POM
                    WHERE POM.dl_update_timestamp >= '{hwm_new}'
                    -- WHERE POM.dl_update_timestamp >= '1900-01-01'

                    union 

                    --c0.2
                    select
                    OH.ORD_NO as ORD_NO ,
                    OH.COMPANY_NO as COMPANY_NO
                    from bronze_sftapac2.sftapac2_order_header  OH
                    WHERE OH.ORD_SUB_STATUS = 0
                    AND OH.dl_update_timestamp >= '{hwm_new}'
                    --c0.2

                    union 

                    select 
                    OH.ORD_NO as ORD_NO ,
                    OH.COMPANY_NO  as COMPANY_NO
                    from bronze_sftapac2.sftapac2_order_header OH
                    INNER JOIN bronze_sftapac2.sftapac2_order_group_hdr OGH
                           ON OH.ORD_GROUP_NO = OGH.ORD_GROUP_NO AND OH.COMPANY_NO = OGH.COMPANY_NO AND OH.WHSE_ID = OGH.WHSE_ID AND OH.BLDG_ID = OGH.BLDG_ID
                    WHERE OGH.CLOSE_TSTAMP IS NOT NULL AND OH.ORD_SUB_STATUS = 80
                                      AND OGH.dl_update_timestamp >='{hwm_new}'
                    --                  AND OGH.dl_update_timestamp >='1900-01-01'

                    union 

                    select 
                    OSH.ORD_NO as ORD_NO ,
                    OSH.COMPANY_NO  as COMPANY_NO
                    from bronze_sftapac2.sftapac2_order_status_history OSH
                    WHERE OSH.dl_update_timestamp >='{hwm_new}'
                    -- WHERE OSH.dl_update_timestamp >='1900-01-01'

 """.format(**source_tables_sftapac2,hwm=hwm,hwm_new=hwm_new,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,hwm_new,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    logger.debug("hwm_new: " + str(hwm_new))
    query =("""

        with CTE AS
            (
            SELECT ORD_SUB_TYPE,COMPANY_NO,ORD_SUB_TYPE_DESC
            FROM BRONZE_SFTAPAC2.sftapac2_order_sub_type_info
            GROUP BY ORD_SUB_TYPE,COMPANY_NO,ORD_SUB_TYPE_DESC
            ),

       -- CTE2 AS
         --    (
         --    SELECT COMPANY_NO,MAX(TMS_REQUIRED) TMS_REQUIRED FROM BRONZE_SFTAPAC2.--sftapac2_company_bldg_map GROUP BY COMPANY_NO
           --  ),                   --T0.7

        hazmat_count as(
               SELECT OL.ORD_NO as ORD_NO, OL.COMPANY_NO as COMPANY_NO,SK.HAZMAT_FLAG as HAZMAT_FLAG,count(UPPER(CASE
                                                                                                            WHEN LTRIM(RTRIM(HAZMAT_FLAG)) = 'Y'
                                                                                                            THEN 1
                                                                                                            END)) as count
               FROM bronze_sftapac2.sftapac2_ORDER_DETAIL OL 
               join bronze_sftapac2.sftapac2_SKU_PROFILE SK
               on OL.SKU = SK.SKU AND OL.COMPANY_NO = SK.COMPANY_NO
               join bronze_sftapac2.sftapac2_order_header OH
               on OL.ORD_NO = OH.ORD_NO AND OH.COMPANY_NO = OL.COMPANY_NO
               group by 1,2,3
                  ),

        FACT_ORDER_STG as
            (
             SELECT 1032 SOURCE_SYSTEM_KEY,
             'SOFTEON-APAC2' as SOURCE_SYSTEM_NAME,
             CAST(OH.ORD_NO as string) UPS_ORDER_NUMBER, 
             CAST(OH.REF_ORD_NO as String) CUSTOMER_ORDER_NUMBER, 
             CAST(OH.EXT_ORD_NO as string) REFERENCE_ORDER_NUMBER, 
             CAST(NULL AS STRING) AS UPS_PO_Number,
             CAST(OH.PO_NO as String) CUSTOMER_PO_NUMBER, 
             CAST('DC' as STRING) DC_FSL_FLAG, 
             CAST(OH.ORD_TYPE as String) SOURCE_ORDER_TYPE, 
             CAST(CTE.ORD_SUB_TYPE_DESC as String) SOURCE_ORDER_SUB_TYPE,
             CAST(NULL AS STRING) ORIGIN_TIME_ZONE, 
             CAST(NULL AS STRING) DESTINATION_TIME_ZONE, 
             CAST(OH.ORD_STATUS as string) SOURCE_ORDER_STATUS, 
             CAST(OH.ORD_SUB_STATUS as string) SOURCE_ORDER_SUB_STATUS,
             CASE
                 WHEN OH.ORD_SUB_STATUS = '0'
                 THEN 'Y'
                 ELSE 'N'
             END ORDER_CANCELLED_FLAG, 
             cast(substr(OH.CREATE_TSTAMP from 1 for 23) as timestamp) as ORDER_PLACED_DATE,
             CAST(OH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_ORDER_PLACED_DATE,
             CAST(OH.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_ORDER_PLACED_DATE,
             CASE
                 WHEN ORD_SUB_STATUS = 0
                 THEN CAST(substr(OH.MODIFY_TSTAMP from 1 for 23) as timestamp)
                 ELSE CAST(NULL AS TIMESTAMP)        
             END ORDER_CANCELLED_DATE, 
             CASE
                 WHEN ORD_SUB_STATUS = 0
                 THEN CAST(OH.MODIFY_TSTAMP AS TIMESTAMP)
                 ELSE CAST(NULL AS TIMESTAMP)     
             END UTC_ORDER_CANCELLED_DATE, 
              CASE
                 WHEN ORD_SUB_STATUS = 0
                 THEN CAST(OH.MODIFY_TSTAMP AS TIMESTAMP)
                 ELSE CAST(NULL AS TIMESTAMP)
             END LOFST_ORDER_CANCELLED_DATE,
             cast(date_format(CAST(OH.CREATE_TSTAMP AS TIMESTAMP),'yyyyMMdd')as int) AS ORDER_PLACED_DATE_KEY, 
             HOUR(cast(substr(OH.CREATE_TSTAMP from 1 for 23) as TIMESTAMP)) ORDER_PLACED_TIME_KEY,
             CASE
                 WHEN ORD_SUB_STATUS = 0
                 THEN date_format(CAST(OH.MODIFY_TSTAMP AS TIMESTAMP),'yyyyMMdd')
                 ELSE NULL    
             END   ORDER_CANCELLED_DATE_KEY,   
             CASE
                 WHEN ORD_SUB_STATUS = 0
                 THEN HOUR(cast(OH.CREATE_TSTAMP as TIMESTAMP))
                 ELSE  NULL
             END   ORDER_CANCELLED_TIME_KEY  ,
             CAST(CASE
                 WHEN UPPER(OH.ORD_SUBTYPE) = 'ZCRA'
                 THEN 1
                 ELSE 0
             END  as INT) SCRAP_ORDER_COUNT,
             CAST(CASE
                 WHEN UPPER(OH.ORD_SUBTYPE) IN('ZPCC', 'ZTCC', 'ZNL')
                 THEN 1
                 ELSE 0
             END as INT) STO_ORDER_COUNT,
             CAST(CASE
                 WHEN HC.count = 1
                 THEN 1
                 ELSE 0
             END as INT) as HAZMAT_ORDER_COUNT,
             CAST(0 as INT) MEDICAL_ORDER_COUNT, 
             CAST(1 as INT) ORDER_COUNT, 
             CAST(concat(OH.ORD_NO,' || ',OH.COMPANY_NO) as String) ORDER_SDUK, 
             CAST(OH.COMPANY_NO as string) CUSTOMER_ACCOUNT_SDUK,
             CAST(concat(OH.WHSE_ID,' || ', OH.BLDG_ID) as string) WAREHOUSE_SDUK,
             CAST(concat(OH.WHSE_ID,' || ',OH.CARR_CD,' || ',OH.CARR_DELV_TYPE)as string) CARRIER_LOS_SDUK,
             CAST(concat(OH.WHSE_ID,' || ',OH.BLDG_ID ) as string) ORIGIN_LOCATION_SDUK,
             CAST(OH.SHIP_TO_ADDR_ID as string) DESTINATION_LOCATION_SDUK,
             cast(substr(OH.CREATE_TSTAMP from 1 for 23) as timestamp) as ORDER_REC_CREATED_DATE,
             CAST(OH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_REC_CREATED_DATE,
             CAST(OH.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_REC_CREATED_DATE,
            -- CAST(CASE CTE2.TMS_REQUIRED 
            --      WHEN 'Y' 
            --      THEN CASE 
             --          WHEN  OH.tms_exec_indicator <>'3' 
              --         THEN 1 ELSE 0 END 
              --    ELSE 0 
            -- END as INT) IS_MANAGED,                      --T0.7
             CAST(CASE WHEN  OH.tms_exec_indicator <>'3'      
                  THEN 1 ELSE 0 END as INT) IS_MANAGED,     --T0.7  
             CAST(0 as INT) IS_INBOUND,
             cast(null as int) as IS_ASN,
             CAST(substr(DONOT_SHIP_BEFORE_DATE from 1 for 23) as timestamp) as DONOT_SHIP_BEFORE_DATE,
             CAST(substr(OH.MODIFY_TSTAMP from 1 for 23) as timestamp) as MODIFY_TSTAMP,
             CAST(OH.DMLDATE AS TIMESTAMP) AS UTC_DML_DATE,
             CAST(OH.COMPANY_NO as string) CLIENT_SDUK,
             CAST(OH.MODIFY_TSTAMP AS TIMESTAMP) AS UTC_MODIFY_TSTAMP,
             nvl(OH.is_deleted,0) as is_deleted,
             nvl(concat(substr(OH.CREATE_TSTAMP,24,1),  try_cast(substr(OH.CREATE_TSTAMP,25,2) as int) + try_cast(substr(OH.CREATE_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ORDER_PLACED_DATE, ---T0.3
             nvl(concat(substr(OH.MODIFY_TSTAMP,24,1),  try_cast(substr(OH.MODIFY_TSTAMP,25,2) as int) + try_cast(substr(OH.MODIFY_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ORDER_CANCELLED_DATE, ---T0.3
             nvl(concat(substr(OH.CREATE_TSTAMP,24,1),  try_cast(substr(OH.CREATE_TSTAMP,25,2) as int) + try_cast(substr(OH.CREATE_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ORDER_REC_CREATED_DATE, ---T0.3
             cast(OH.CREATE_TSTAMP  as timestamp) as UTC_ORDER_REC_CREATED_DATE,---T0.3
             nvl(concat(substr(DONOT_SHIP_BEFORE_DATE,24,1),  try_cast(substr(DONOT_SHIP_BEFORE_DATE,25,2) as int) + try_cast(substr(DONOT_SHIP_BEFORE_DATE,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_DONOT_SHIP_BEFORE_DATE, ---T0.3
             nvl(concat(substr(DONOT_SHIP_AFTER_DATE,24,1),  try_cast(substr(DONOT_SHIP_AFTER_DATE,25,2) as int) + try_cast(substr(DONOT_SHIP_AFTER_DATE,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_DONOT_SHIP_AFTER_DATE, ---T0.3
             CAST(DONOT_SHIP_AFTER_DATE as timestamp) AS UTC_DONOT_SHIP_AFTER_DATE, ---T0.3
             CAST(DONOT_SHIP_BEFORE_DATE as timestamp) AS UTC_DONOT_SHIP_BEFORE_DATE, ---T0.3 
             CAST(OH.CUST_ID as string) AS CUST_ID,         --C0.4
             1 ROW_NUM
             FROM bronze_sftapac2.sftapac2_order_header OH
             inner join delta d on OH.ORD_NO = d.ORD_NO and OH.COMPANY_NO = d.COMPANY_NO   --v1.2
             LEFT JOIN CTE ON OH.ORD_SUBTYPE = CTE.ORD_SUB_TYPE AND OH.COMPANY_NO=CTE.COMPANY_NO
            -- LEFT JOIN CTE2 ON OH.COMPANY_NO = CTE2.COMPANY_NO     --T0.7
             LEFT JOIN HAZMAT_COUNT HC ON OH.COMPANY_NO = HC.COMPANY_NO AND OH.ORD_NO = HC.ORD_NO
             --WHERE OH.dl_update_timestamp >= '{hwm}'

             ),
        FACT_ORDER_STG_UPD as
        (
        Select FO.*,
          CASE WHEN FO.IS_MANAGED = 0 THEN 0 else
                    case WHEN DGL.COUNTRY <> OGL.COUNTRY THEN 1 
                    ELSE 0 END end IS_INTERNATIONAL
        from FACT_ORDER_STG FO
        LEFT JOIN sc360_silver_ps.DIM_WAREHOUSE OGL ON FO.ORIGIN_LOCATION_SDUK=OGL.WAREHOUSE_SDUK AND FO.SOURCE_SYSTEM_KEY=OGL.SOURCE_SYSTEM_KEY 
        LEFT JOIN sc360_silver_ps.DIM_GEO_LOCATION DGL ON FO.DESTINATION_LOCATION_SDUK=DGL.GEO_LOCATION_SDUK AND FO.SOURCE_SYSTEM_KEY=DGL.SOURCE_SYSTEM_KEY
        ),
        ORDER_SHIPMENT_COUNT as
            (
            SELECT 1032 SOURCE_SYSTEM_KEY,
            cast(concat(POM.ORD_NO,' || ',POM.COMPANY_NO) as string) ORDER_SDUK,
            COUNT(DISTINCT POM.PCN_NO) SHIPMENT_COUNT ,
            cast(MIN(POM.DMLDATE)as timestamp) AS DMLDATE
            FROM bronze_sftapac2.sftapac2_pcn_order_map POM 
            inner join delta d on POM.ORD_NO = d.ORD_NO and POM.COMPANY_NO = d.COMPANY_NO   --v1.2
            where POM.is_deleted = 0 -- T0.8
        --     WHERE EXISTS (SELECT 1 FROM bronze_sftapac2.sftapac2_pcn_order_map POMINC 
        --                   WHERE POM.ORD_NO = POMINC.ORD_NO 
        --                   AND POM.COMPANY_NO = POMINC.COMPANY_NO
        --                   AND POMINC.dl_update_timestamp >= '{hwm}'-- here replace with proper delta logic
        --                   )
            GROUP BY concat(POM.ORD_NO,' || ',POM.COMPANY_NO)
            ),  
        ORDER_SHIPPED_DATE as
              (
               SELECT 1032 SOURCE_SYSTEM_KEY,
               CAST(concat(OH.ORD_NO ,' || ', OH.COMPANY_NO) as string) ORDER_SDUK,
               CAST (MAX(cast(substr(OGH.CLOSE_TSTAMP from 1 for 23) as timestamp))as Timestamp) as ORDER_SHIPPED_DATE, 
               CAST(MAX(CAST(OGH.CLOSE_TSTAMP AS TIMESTAMP))as Timestamp) AS UTC_ORDER_SHIPPED_DATE,
               CAST (MAX(cast(OGH.CLOSE_TSTAMP as timestamp))as Timestamp) as LOFST_ORDER_SHIPPED_DATE,
               cast(MIN(OGH.DMLDATE) as timestamp) AS DMLDATE,
               nvl(concat(substr(OGH.CLOSE_TSTAMP,24,1),  try_cast(substr(OGH.CLOSE_TSTAMP,25,2) as int) + try_cast(substr(OGH.CLOSE_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ORDER_SHIPPED_DATE ---T0.3
               FROM bronze_sftapac2.sftapac2_order_header OH
               INNER JOIN bronze_sftapac2.sftapac2_order_group_hdr OGH
               ON OH.ORD_GROUP_NO = OGH.ORD_GROUP_NO AND OH.COMPANY_NO = OGH.COMPANY_NO AND OH.WHSE_ID = OGH.WHSE_ID AND OH.BLDG_ID = OGH.BLDG_ID
               inner join delta d on OH.ORD_NO = d.ORD_NO and OH.COMPANY_NO = d.COMPANY_NO   --v1.2
               WHERE OGH.CLOSE_TSTAMP IS NOT NULL AND OH.ORD_SUB_STATUS = 80
               --          AND OGH.dl_update_timestamp >='{hwm}'
               GROUP BY OH.ORD_NO,OH.COMPANY_NO,OGH.CLOSE_TSTAMP
               ),
        ORDER_LATEST_ACTIVITY_DATE as 
              (
               SELECT 1032 SOURCE_SYSTEM_KEY,
               CAST(concat(OSH.ORD_NO ,' || ',OSH.COMPANY_NO)as string) as ORDER_SDUK, 
               CAST (MAX(cast(substr(OSH.PROCESS_TSTAMP from 1 for 23) as timestamp))as Timestamp) as ORDER_LATEST_ACTIVITY_DATE,
               CAST(MAX(CAST(OSH.PROCESS_TSTAMP AS TIMESTAMP))as Timestamp) AS UTC_ORDER_LATEST_ACTIVITY_DATE,
               CAST(MAX(CAST(OSH.PROCESS_TSTAMP AS TIMESTAMP))as Timestamp) as LOFST_ORDER_LATEST_ACTIVITY_DATE,
               CAST(MIN(OSH.DMLDATE) as timestamp) AS DMLDATE,
               nvl(concat(substr(OSH.PROCESS_TSTAMP,24,1),  try_cast(substr(OSH.PROCESS_TSTAMP,25,2) as int) + try_cast(substr(OSH.PROCESS_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE ---T0.3
               FROM bronze_sftapac2.sftapac2_order_status_history OSH
               inner join delta d on OSH.ORD_NO = d.ORD_NO and OSH.COMPANY_NO = d.COMPANY_NO   --v1.2
               group by OSH.COMPANY_NO,OSH.ORD_NO,OSH.PROCESS_TSTAMP
               ),

        FACT_ORDER_INBOUND_STG as (
              SELECT DISTINCT
              1032 SOURCE_SYSTEM_KEY,
              'SOFTEON-APAC2' SOURCE_SYSTEM_NAME,
              CAST(RH.RECEIPT_NO as string) UPS_ORDER_NUMBER, 
              CAST(RH.SHIPMENT_REF_NO as string) CUSTOMER_ORDER_NUMBER, 
              CAST(NULL AS STRING) REFERENCE_ORDER_NUMBER, 
              CAST(NULL AS STRING) as UPS_PO_Number,   
              CAST(RH.po_no AS STRING) as CUSTOMER_PO_NUMBER, --c0.3
              CAST(NULL AS STRING) DC_FSL_FLAG, 
              CAST(NULL AS STRING) SOURCE_ORDER_TYPE, 
              CAST(NULL AS STRING) SOURCE_ORDER_SUB_TYPE,
              CAST(NULL AS STRING) ORIGIN_TIME_ZONE, 
              CAST(NULL AS STRING) DESTINATION_TIME_ZONE, 
              CAST(NULL AS STRING) SOURCE_ORDER_STATUS, 
              CAST(NULL AS STRING) SOURCE_ORDER_SUB_STATUS,
              CAST(NULL AS STRING) ORDER_CANCELLED_FLAG, 
              cast(substr(RH.CREATE_TSTAMP from 1 for 23) as timestamp) as ORDER_PLACED_DATE,
              CAST(RH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_ORDER_PLACED_DATE,
              CAST(RH.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_ORDER_PLACED_DATE,
              CAST(NULL AS TIMESTAMP) ORDER_CANCELLED_DATE,
              CAST(NULL AS TIMESTAMP) UTC_ORDER_CANCELLED_DATE,
              CAST(NULL AS TIMESTAMP) LOFST_ORDER_CANCELLED_DATE,
              cast(date_format(CAST(RH.CREATE_TSTAMP AS TIMESTAMP),'yyyyMMdd')as int) ORDER_PLACED_DATE_KEY,
              HOUR(cast(substr(RH.CREATE_TSTAMP from 1 for 23) as TIMESTAMP)) ORDER_PLACED_TIME_KEY,
              NULL ORDER_CANCELLED_DATE_KEY,
              NULL  ORDER_CANCELLED_TIME_KEY,
              CAST(NULL AS INT) SCRAP_ORDER_COUNT,
              CAST(NULL AS INT) STO_ORDER_COUNT,
              CAST(NULL AS INT) HAZMAT_ORDER_COUNT,
              CAST(NULL AS INT) MEDICAL_ORDER_COUNT,
              CAST(NULL AS INT) ORDER_COUNT, 
              CAST(concat(RH.RECEIPT_NO , ' || ', RH.COMPANY_NO )as String) ORDER_SDUK, 
              CAST(RH.COMPANY_NO as STRING) CUSTOMER_ACCOUNT_SDUK ,
              CAST(concat(RH.WHSE_ID, ' || ',  RH.BLDG_ID )as String) WAREHOUSE_SDUK,
              CAST(concat(RH.WHSE_ID, ' || ', RH.CARR_CD) as String) CARRIER_LOS_SDUK,
              CAST(NULL as STRING) ORIGIN_LOCATION_SDUK,
              CAST(concat(RH.WHSE_ID, ' || ',  RH.BLDG_ID )as String) DESTINATION_LOCATION_SDUK,
              cast(substr(current_date() from 1 for 23) as timestamp) as ORDER_REC_CREATED_DATE,
              CAST(current_date() AS TIMESTAMP) AS UTC_REC_CREATED_DATE,
              CAST(current_date() AS TIMESTAMP) AS LOFST_REC_CREATED_DATE,
              CAST(0 as INT) AS IS_MANAGED,
              CAST(1 as INT) AS IS_INBOUND,
              1 AS IS_ASN,
              NULL DONOT_SHIP_BEFORE_DATE,
              NULL MODIFY_TSTAMP,
              NULL UTC_DML_DATE,
              CAST(RH.COMPANY_NO as STRING) as CLIENT_SDUK,
              NULL UTC_MODIFY_TSTAMP,
              --nvl(RH.is_deleted,0) as is_deleted 
              CASE WHEN RH.STATUS_CD='RD' THEN 1 ELSE nvl(RH.is_deleted,0) END AS is_deleted,  ---c0.1
              nvl(concat(substr(RH.CREATE_TSTAMP,24,1),  try_cast(substr(RH.CREATE_TSTAMP,25,2) as int) + try_cast(substr(RH.CREATE_TSTAMP,28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ORDER_PLACED_DATE, ---T0.3
              NULL  TZ_OFFSET_ORDER_CANCELLED_DATE, ---T0.3
              nvl(concat(substr(current_date(),24,1),  try_cast(substr(current_date(),25,2) as int) + try_cast(substr(current_date(),28,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ORDER_REC_CREATED_DATE, ---T0.3
              cast(NULL  as timestamp) as UTC_ORDER_REC_CREATED_DATE,---T0.3
              NULL as TZ_OFFSET_DONOT_SHIP_BEFORE_DATE, ---T0.3
              NULL as TZ_OFFSET_DONOT_SHIP_AFTER_DATE, ---T0.3
              CAST(NULL as timestamp) AS UTC_DONOT_SHIP_BEFORE_DATE, ---T0.3
              CAST(NULL as timestamp) AS UTC_DONOT_SHIP_AFTER_DATE, ---T0.3
              CAST(RH.CUST_ID as string) CUST_ID --C0.4 
              FROM bronze_sftapac2.sftapac2_rcv_hdr RH
              WHERE RH.RECPT_TYPE<>'R'
              AND RH.dl_update_timestamp >='{hwm_new}'
              ),
        FACT_ORDER_INBOUND_STG_UPD as
              (
              SELECT FOIS.*, 
              ROW_NUMBER()OVER(PARTITION BY FOIS.ORDER_SDUK,FOIS.SOURCE_SYSTEM_KEY ORDER BY FOIS.ORDER_SDUK,FOIS.SOURCE_SYSTEM_KEY) as ROW_NUM ,
              CAST(0 as INT) AS IS_INTERNATIONAL
              from FACT_ORDER_INBOUND_STG FOIS
              ),

        FACT_ORDER_INBOUND_STG_MERGE as
              (
              Select * 
              from FACT_ORDER_INBOUND_STG_UPD
              where ROW_NUM = 1
              ),
        STAGE_UNION as
              ( Select * from FACT_ORDER_STG_UPD
              UNION 
              Select * from FACT_ORDER_INBOUND_STG_MERGE
              ),

        FINAL as (SELECT 
                FOS.*,
                ROW_NUMBER() OVER (PARTITION BY FOS.ORDER_SDUK ORDER BY FOS.UPS_ORDER_NUMBER DESC) RANK,
                'NA' as SERVICE_SDUK,
                C.CUSTOMER_ACCOUNT_SDUK as cust_CUSTOMER_ACCOUNT_SDUK, 
                C.INT_CUSTOMER_ACCOUNT_NUMBER as cust_INT_CUSTOMER_ACCOUNT_NUMBER, 
                C.INT_CUSTOMER_NUMBER as cust_INT_CUSTOMER_NUMBER, 
                C.DIVISION as cust_DIVISION, 
                C.EXT_CUSTOMER_ACCOUNT_NUMBER as cust_EXT_CUSTOMER_ACCOUNT_NUMBER, 
                C.CUSTOMER_ACCOUNT_NAME as cust_CUSTOMER_ACCOUNT_NAME,
                C.CUSTOMER_NAME as cust_CUSTOMER_NAME,
                C.ACCOUNT_TYPE as cust_ACCOUNT_TYPE,
                C.ADDRESS_LINE_1 as cust_ADDRESS_LINE_1,
                C.ADDRESS_LINE_2 as cust_ADDRESS_LINE_2,
                C.CITY as cust_CITY,
                C.PROVINCE as cust_PROVINCE,
                C.POSTAL_CODE as cust_POSTAL_CODE,
                C.COUNTRY as cust_COUNTRY,
                C.GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY,
                C.ENABLE_CARRIER_UPDATE_FLAG as cust_ENABLE_CARRIER_UPDATE_FLAG,
                C.DP_SERVICELINE_KEY as cust_DP_SERVICELINE_KEY ,
                C.DP_ORGENTITY_KEY as cust_DP_ORGENTITY_KEY,
                C.MAPPED_WAREHOUSE_CODE as cust_MAPPED_WAREHOUSE_CODE,
                C.CARRIER_HUB_FLAG as cust_CARRIER_HUB_FLAG,
                W.WAREHOUSE_CODE as warehosue_WAREHOUSE_CODE,
                W.BUILDING_CODE as warehosue_BUILDING_CODE,
                W.ADDRESS_LINE_1 as warehosue_ADDRESS_LINE_1,
                W.ADDRESS_LINE_2 as warehosue_ADDRESS_LINE_2,
                W.CITY as warehosue_CITY,
                W.PROVINCE as warehosue_PROVINCE,
                W.POSTAL_CODE as warehosue_POSTAL_CODE,
                W.COUNTRY as warehosue_COUNTRY,
                W.WAREHOUSE_TIME_ZONE as warehosue_WAREHOUSE_TIME_ZONE,
                W.WAREHOUSE_SDUK as warehosue_WAREHOUSE_SDUK,
                nvl(W.GLD_WAREHOUSE_MAPPED_KEY,'Not Available') as warehosue_GLD_WAREHOUSE_MAPPED_KEY,
                nvl(CLOS.CARRIER_LOS_SDUK, -1) as CARRIER_LOS_KEY,
                nvl(CLOS.CARRIER_LOS_SDUK,'Not Available') as CARRIER_CARRIER_LOS_SDUK,
                
                nvl(CLOS.CARRIER_CODE, 'Not Available') CARRIER_CARRIER_CODE,
                nvl(CLOS.CARRIER_NAME, 'Not Available') CARRIER_CARRIER_NAME,
                nvl(CLOS.CARRIER_TYPE, 'Not Available') CARRIER_CARRIER_TYPE,
                nvl(CLOS.LEVEL_OF_SERVICE_CODE, 'Not Available') CARRIER_LEVEL_OF_SERVICE_CODE,
                nvl(CLOS.LEVEL_OF_SERVICE_DESC, 'Not Available') CARRIER_LEVEL_OF_SERVICE_DESC,                
                
                CLOS.WAREHOUSE_CODE as CARRIER_WAREHOUSE_CODE,
                CLOS.CARRIER_NUMERIC_ID as CARRIER_CARRIER_NUMERIC_ID,
                CLOS.EXT_CARRIER_CODE as CARRIER_EXT_CARRIER_CODE,
                CLOS.CARRIER_GROUP as CARRIER_CARRIER_GROUP,
                CLOS.GLD_CARRIER_MAPPED_KEY as CARRIER_GLD_CARRIER_MAPPED_KEY,

                  --T0.6 start
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.WAREHOUSE_SDUK ELSE DGL.GEO_LOCATION_SDUK END as DESTINATION_GEO_LOCATION_SDUK,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.WAREHOUSE_CODE ELSE DGL.LOCATION_ID END as DESTINATION_LOCATION_ID  ,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.BUILDING_CODE ELSE DGL.LOCATION_CODE END as DESTINATION_LOCATION_CODE,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.ADDRESS_LINE_3 ELSE DGL.LOCATION_NAME END as DESTINATION_LOCATION_NAME,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.ADDRESS_LINE_1 ELSE DGL.ADDRESS_LINE_1 END as DESTINATION_ADDRESS_LINE_1,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.ADDRESS_LINE_2 ELSE DGL.ADDRESS_LINE_2 END as DESTINATION_ADDRESS_LINE_2,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.CITY ELSE DGL.CITY END as DESTINATION_CITY,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.PROVINCE ELSE DGL.PROVINCE END as DESTINATION_PROVINCE,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.POSTAL_CODE ELSE DGL.POSTAL_CODE END as DESTINATION_POSTAL_CODE,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.COUNTRY ELSE DGL.COUNTRY END as DESTINATION_COUNTRY,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.GLD_WAREHOUSE_MAPPED_KEY ELSE DGL.LOCATION_TYPE END as DESTINATION_LOCATION_TYPE,
                CASE WHEN FOS.IS_INBOUND = 1 THEN DGL_in.WAREHOUSE_TIME_ZONE ELSE DGL.LOCATION_TIME_ZONE END as DESTINATION_LOCATION_TIME_ZONE,
                  --T0.6 end

                -- DGL.GEO_LOCATION_SDUK as DESTINATION_GEO_LOCATION_SDUK,
                -- DGL.LOCATION_ID as DESTINATION_LOCATION_ID  ,
                -- DGL.LOCATION_CODE as DESTINATION_LOCATION_CODE,
                -- DGL.LOCATION_NAME as DESTINATION_LOCATION_NAME,
                -- DGL.ADDRESS_LINE_1 as DESTINATION_ADDRESS_LINE_1,
                -- DGL.ADDRESS_LINE_2 as DESTINATION_ADDRESS_LINE_2,
                -- DGL.CITY as DESTINATION_CITY,
                -- DGL.PROVINCE as DESTINATION_PROVINCE,
                -- DGL.POSTAL_CODE as DESTINATION_POSTAL_CODE,
                -- DGL.COUNTRY as DESTINATION_COUNTRY,
                -- DGL.LOCATION_TYPE as DESTINATION_LOCATION_TYPE,
                -- DGL.LOCATION_TIME_ZONE as DESTINATION_LOCATION_TIME_ZONE,

                OGL.WAREHOUSE_SDUK as origin_GEO_LOCATION_SDUK,
                OGL.WAREHOUSE_CODE as origin_LOCATION_ID,
                OGL.BUILDING_CODE as origin_LOCATION_CODE,
                OGL.ADDRESS_LINE_3 as origin_LOCATION_NAME,
                OGL.ADDRESS_LINE_1 as origin_ADDRESS_LINE_1,
                OGL.ADDRESS_LINE_2 as origin_ADDRESS_LINE_2,
                --OGL.CITY as origin_CITY,
                CASE WHEN FOS.IS_INBOUND = 1 THEN  C.CITY ELSE OGL.CITY END as origin_CITY,
                --OGL.PROVINCE as origin_PROVINCE,
                CASE WHEN FOS.IS_INBOUND = 1 THEN  C.PROVINCE ELSE OGL.PROVINCE END as origin_PROVINCE,
                --OGL.POSTAL_CODE as origin_POSTAL_CODE,
                CASE WHEN FOS.IS_INBOUND = 1 THEN  C.POSTAL_CODE ELSE OGL.POSTAL_CODE END as origin_POSTAL_CODE,
                --OGL.COUNTRY as origin_COUNTRY,
                CASE WHEN FOS.IS_INBOUND = 1 THEN  C.COUNTRY ELSE OGL.COUNTRY END as origin_COUNTRY,
                OGL.GLD_WAREHOUSE_MAPPED_KEY as origin_LOCATION_TYPE,
                OGL.WAREHOUSE_TIME_ZONE as origin_LOCATION_TIME_ZONE,
                TTM.TransactionTypeName as ttm_TransactionTypeName,
                TTM.MilestoneId as ttm_MilestoneId,
                TTM.MilestoneName as ttm_MilestoneName,
                TTM.MilestoneOrder as ttm_MilestoneOrder,
                TTM.Is_Managed as ttm_Is_Managed,
                TTM.Is_Inbound as ttm_Is_Inbound,
                TTM.Is_International as ttm_Is_International,
                TTM.SOURCE_SYSTEM_KEY as ttm_SOURCE_SYSTEM_KEY,
                TTM.IS_FTZ as ttm_IS_FTZ,
                CAST(NULL AS STRING) As local_ID,
                CAST(NULL AS STRING) as local_SOURCE_SYSTEM_KEY,
                CAST(NULL AS STRING) as local_SERVICE_NAME,
                CAST(NULL AS STRING) as local_CARRIERNAME,
                CAST(NULL AS STRING) as local_SERVICELEVELNAME,
                
                DS.SERVICE_SDUK AS service_SERVICE_SDUK,
                DS.SERVICE_CODE AS service_SERVICE_CODE,
                DS.SERVICE_NAME AS service_SERVICE_NAME, 
                
                DS.E2K_SERVICE_CODE as service_E2K_SERVICE_CODE,
                DS.E2K_CHARGE_CODE as service_E2K_CHARGE_CODE,
                DS.TRANSPORTATION_NOT_REQUIRED as service_TRANSPORTATION_NOT_REQUIRED,
                OSD.ORDER_SHIPPED_DATE,       
                OSD.UTC_ORDER_SHIPPED_DATE,
                OSD.LOFST_ORDER_SHIPPED_DATE,
                cast(to_date(cast(OSD.ORDER_SHIPPED_DATE as timestamp), 'yyyyMMdd') as string) as ORDER_SHIPPED_DATE_KEY,
                HOUR(cast(OSD.ORDER_SHIPPED_DATE as TIMESTAMP)) ORDER_SHIPPED_TIME_KEY,
                cast(OSC.SHIPMENT_COUNT as INT),
                OLA.ORDER_LATEST_ACTIVITY_DATE,
                OLA.UTC_ORDER_LATEST_ACTIVITY_DATE,
                OLA.LOFST_ORDER_LATEST_ACTIVITY_DATE,
                nvl(C.CUSTOMER_ACCOUNT_SDUK, '-1') CLIENT_KEY,
                nvl(W.WAREHOUSE_SDUK, '-1') WAREHOUSE_KEY,
                nvl(DS.SERVICE_SDUK, '-1') SERVICE_KEY,
                nvl(OGL.WAREHOUSE_SDUK, '-1') ORIGIN_LOCATION_KEY,
                nvl(DGL.GEO_LOCATION_SDUK, '-1') DESTINATION_LOCATION_KEY,
                CAST(NULL AS STRING) as FREIGHT_CARRIER_CODE,
                CAST(NULL AS STRING) as WAYBILL_AIRBILL_NUM,
                TTM.TransactionTypeId as TRANSACTION_TYPE_ID,
                OSS.OrderStatusName as OrderStatusName,
                CAST(NULL AS STRING) as ITEM_SDUK,
                case when ATD.ACCOUNT_ID is not null then 1 else 0 end  as onboarded_customer_flag,
                --1 as onboarded_customer_flag,    
                CAST(NULL AS STRING) as TIME_ZONE,
                TO_DATE('1900-01-01') AS CREATION_DATE_KEY,
                '1900-01' AS CREATION_MONTH_KEY,
                OSD.TZ_OFFSET_ORDER_SHIPPED_DATE, ---T0.3
                OLA.TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE ---T0.3
                 ---------------Start T0.4: Add TZ_OFFSET_ORIGIN and TZ_OFFSET_DESTINATION columns-----------------------------           
                ,TRY_CAST (
                    --T0.6 start
                  CASE WHEN FOS.IS_INBOUND = 1 
                  THEN  
                        CASE WHEN cy_org_in.Country_CD IS NOT NULL
                        THEN
                                    NVL2(dst_TTD_ORG.DST_START_DT,NVL(cy_org_in.DST_OFFSET,0),NVL(cy_org_in.NORMAL_OFFSET,0))
                        ELSE
                                    CASE WHEN ST_ORG_in.STATE_CD IS NOT NULL
                                    THEN
                                                NVL2(dst_TTD_ORG.DST_START_DT,NVL(ST_ORG_in.DST_OFFSET,0),NVL(ST_ORG_in.NORMAL_OFFSET,0))
                                    ELSE
                                                CASE WHEN CT_ORG_IN.CITY_NM IS NOT NULL
                                                THEN
                                                            NVL2(dst_TTD_ORG.DST_START_DT,NVL(CT_ORG_IN.DST_OFFSET,0),NVL(CT_ORG_IN.NORMAL_OFFSET,0))
                                                ELSE
                                                            CASE WHEN CT_ORG_IN_single.CITY_NM IS NOT NULL   --V0.5
                                                            THEN
                                                                  NVL2(dst_TTD_ORG.DST_START_DT,NVL(CT_ORG_IN_single.DST_OFFSET,0),NVL(CT_ORG_IN_single.NORMAL_OFFSET,0))   --V0.5
                                                            ELSE    --V0.5
                                                                  CASE WHEN ZT_ORG_in.postal_cd_tz IS NOT NULL
                                                                  THEN
                                                                              NVL2(dst_TTD_ORG.DST_START_DT,NVL(ZT_ORG_in.DST_OFFSET,0),NVL(ZT_ORG_in.NORMAL_OFFSET,0))
                                                                  ELSE
                                                                              NULL
                                                                  END
                                                            END   --V0.5
                                                      
                                                END
                                    END
                        END
                  ELSE
                        --T0.6 

                              CASE WHEN cy_org.Country_CD IS NOT NULL
                              THEN
                                          NVL2(dst_TTD_ORG.DST_START_DT,NVL(cy_org.DST_OFFSET,0),NVL(cy_org.NORMAL_OFFSET,0))
                              ELSE
                                          CASE WHEN ST_ORG.STATE_CD IS NOT NULL
                                          THEN
                                                      NVL2(dst_TTD_ORG.DST_START_DT,NVL(ST_ORG.DST_OFFSET,0),NVL(ST_ORG.NORMAL_OFFSET,0))
                                          ELSE
                                                      CASE WHEN CT_ORG.CITY_NM IS NOT NULL
                                                      THEN
                                                                  NVL2(dst_TTD_ORG.DST_START_DT,NVL(CT_ORG.DST_OFFSET,0),NVL(CT_ORG.NORMAL_OFFSET,0))
                                                      ELSE
                                                                  CASE WHEN ct_org_single.CITY_NM IS NOT NULL   --V0.5
                                                                  THEN
                                                                        NVL2(dst_TTD_ORG.DST_START_DT,NVL(ct_org_single.DST_OFFSET,0),NVL(ct_org_single.NORMAL_OFFSET,0))   --V0.5
                                                                  ELSE    --V0.5

                                                                        CASE WHEN ZT_ORG.postal_cd_tz IS NOT NULL
                                                                        THEN
                                                                                    NVL2(dst_TTD_ORG.DST_START_DT,NVL(ZT_ORG.DST_OFFSET,0),NVL(ZT_ORG.NORMAL_OFFSET,0))
                                                                        ELSE
                                                                                    NULL
                                                                        END
                                                                  END   --V0.5
                                                            
                                                      END
                                          END
                              END
                  END --T0.6
                        as decimal(4,2)) AS TZ_OFFSET_ORIGIN  --T0.6
                ,TRY_CAST (
                  --T0.6 start
                  CASE WHEN FOS.IS_INBOUND = 1 THEN  
                        CASE WHEN cy_dest_in.Country_CD IS NOT NULL
                              THEN
                                          NVL2(dst_TTD_ORG.DST_START_DT,NVL(cy_dest_in.DST_OFFSET,0),NVL(cy_dest_in.NORMAL_OFFSET,0))
                              else
                                    CASE WHEN ST_dest_in.STATE_CD IS NOT NULL
                                          THEN
                                                NVL2(dst_TTD_ORG.DST_START_DT,NVL(ST_dest_in.DST_OFFSET,0),NVL(ST_dest_in.NORMAL_OFFSET,0))
                                          ELSE
                                                CASE WHEN CT_dest_in.CITY_NM IS NOT NULL
                                                      THEN
                                                            NVL2(dst_TTD_ORG.DST_START_DT,NVL(CT_dest_in.DST_OFFSET,0),NVL(CT_dest_in.NORMAL_OFFSET,0))
                                                      ELSE
                                                      CASE WHEN CT_dest_in_single.CITY_NM IS NOT NULL   --V0.5
                                                            THEN
                                                                  NVL2(dst_TTD_ORG.DST_START_DT,NVL(CT_dest_in_single.DST_OFFSET,0),NVL(CT_dest_in_single.NORMAL_OFFSET,0))   --V0.5
                                                            ELSE    --V0.5

                                                                  CASE WHEN ZT_dest_in.postal_cd_tz IS NOT NULL
                                                                        THEN
                                                                              NVL2(dst_TTD_ORG.DST_START_DT,NVL(ZT_dest_in.DST_OFFSET,0),NVL(ZT_dest_in.NORMAL_OFFSET,0))
                                                                        ELSE
                                                                              NULL
                                                                  END
                                                            END   --V0.5
                                                      END
                                          END
                              END
                  ELSE  
                  --T0.6 end
                        CASE WHEN cy_dest.Country_CD IS NOT NULL
                              THEN
                                          NVL2(dst_TTD_DEST.DST_START_DT,NVL(cy_dest.DST_OFFSET,0),NVL(cy_dest.NORMAL_OFFSET,0))
                              else
                                    CASE WHEN ST_DEST.STATE_CD IS NOT NULL
                                          THEN
                                                NVL2(dst_TTD_DEST.DST_START_DT,NVL(ST_DEST.DST_OFFSET,0),NVL(ST_DEST.NORMAL_OFFSET,0))
                                          ELSE
                                                CASE WHEN CT_DEST.CITY_NM IS NOT NULL
                                                      THEN
                                                            NVL2(dst_TTD_DEST.DST_START_DT,NVL(CT_DEST.DST_OFFSET,0),NVL(CT_DEST.NORMAL_OFFSET,0))
                                                      ELSE
                                                      CASE WHEN ct_dest_single.CITY_NM IS NOT NULL    --V0.5
                                                            THEN  --V0.5
                                                                  NVL2(dst_TTD_DEST.DST_START_DT,NVL(ct_dest_single.DST_OFFSET,0),NVL(ct_dest_single.NORMAL_OFFSET,0))  --V0.5
                                                            ELSE  --V0.5                                               

                                                                  CASE WHEN ZT_DEST.postal_cd_tz IS NOT NULL
                                                                        THEN
                                                                              NVL2(dst_TTD_DEST.DST_START_DT,NVL(ZT_DEST.DST_OFFSET,0),NVL(ZT_DEST.NORMAL_OFFSET,0))
                                                                        ELSE
                                                                              NULL
                                                                  END
                                                            END --V0.5
                                                      END
                                          END
                              END

                  END  --T0.6
                  as decimal(4,2)) AS TZ_OFFSET_DESTINATION  

                --------------------END T0.4: Add TZ_OFFSET_ORIGIN and TZ_OFFSET_DESTINATION columns------------------------
                 

        FROM STAGE_UNION FOS
        LEFT JOIN sc360_silver_ps.dim_customer C ON FOS.CUSTOMER_ACCOUNT_SDUK=C.CUSTOMER_ACCOUNT_SDUK AND FOS.SOURCE_SYSTEM_KEY=C.SOURCE_SYSTEM_KEY
        LEFT JOIN sc360_silver_ps.dim_warehouse W ON FOS.WAREHOUSE_SDUK=W.WAREHOUSE_SDUK AND FOS.SOURCE_SYSTEM_KEY=W.SOURCE_SYSTEM_KEY 
        LEFT JOIN sc360_silver_ps.dim_carrier_los CLOS ON FOS.CARRIER_LOS_SDUK=CLOS.CARRIER_LOS_SDUK AND FOS.SOURCE_SYSTEM_KEY=CLOS.SOURCE_SYSTEM_KEY 
        LEFT JOIN sc360_silver_ps.dim_geo_location DGL ON FOS.DESTINATION_LOCATION_SDUK=DGL.GEO_LOCATION_SDUK AND FOS.SOURCE_SYSTEM_KEY=DGL.SOURCE_SYSTEM_KEY
        LEFT JOIN sc360_silver_ps.dim_warehouse OGL ON FOS.ORIGIN_LOCATION_SDUK = OGL.WAREHOUSE_SDUK AND FOS.SOURCE_SYSTEM_KEY=OGL.SOURCE_SYSTEM_KEY
        --T0.6 start
        LEFT JOIN sc360_silver_ps.dim_geo_location OGL_in ON FOS.ORIGIN_LOCATION_SDUK=OGL_in.GEO_LOCATION_SDUK AND FOS.SOURCE_SYSTEM_KEY=OGL_in.SOURCE_SYSTEM_KEY
        LEFT JOIN sc360_silver_ps.dim_warehouse DGL_in ON FOS.DESTINATION_LOCATION_SDUK = DGL_in.WAREHOUSE_SDUK AND FOS.SOURCE_SYSTEM_KEY=DGL_in.SOURCE_SYSTEM_KEY
        --T0.6 end
        LEFT JOIN sc360_silver_ps.dim_service DS ON FOS.ORIGIN_LOCATION_SDUK = DS.SERVICE_SDUK AND FOS.SOURCE_SYSTEM_KEY=DS.SOURCE_SYSTEM_KEY
        LEFT JOIN ORDER_SHIPPED_DATE OSD ON FOS.ORDER_SDUK = OSD.ORDER_SDUK AND FOS.SOURCE_SYSTEM_KEY=OSD.SOURCE_SYSTEM_KEY
        LEFT JOIN ORDER_SHIPMENT_COUNT OSC ON FOS.ORDER_SDUK = OSC.ORDER_SDUK AND FOS.SOURCE_SYSTEM_KEY=OSC.SOURCE_SYSTEM_KEY
        LEFT JOIN ORDER_LATEST_ACTIVITY_DATE OLA ON FOS.ORDER_SDUK = OLA.ORDER_SDUK AND FOS.SOURCE_SYSTEM_KEY=OLA.SOURCE_SYSTEM_KEY
        LEFT JOIN sc360_metadata_ps.map_ordersearchstatus OSS ON lower(FOS.SOURCE_ORDER_STATUS) = lower(OSS.OrderStatusCode) AND FOS.SOURCE_SYSTEM_KEY=OSS.SOURCE_SYSTEM_KEY
        LEFT JOIN sc360_metadata_ps.account_type_digital ATD ON C.GLD_ACCOUNT_MAPPED_KEY = ATD.ACCOUNT_ID
        LEFT JOIN sc360_metadata_ps.map_transactiontype_milestone TTM ON 
                    (CASE when FOS.SOURCE_SYSTEM_KEY  = 1002 or FOS.SOURCE_SYSTEM_KEY  = 1013 
                            or FOS.SOURCE_SYSTEM_KEY  = 1024 or FOS.SOURCE_SYSTEM_KEY  = 1026
                    then
                        FOS.IS_INBOUND = TTM.IS_INBOUND 
                        AND FOS.IS_INTERNATIONAL=TTM.IS_INTERNATIONAL 
                        AND FOS.IS_MANAGED=TTM.IS_MANAGED
                        and TTM.SOURCE_SYSTEM_KEY = FOS.SOURCE_SYSTEM_KEY
                    else
                        FOS.IS_INBOUND = TTM.IS_INBOUND 
                        AND FOS.IS_INTERNATIONAL=TTM.IS_INTERNATIONAL 
                        AND FOS.IS_MANAGED=TTM.IS_MANAGED
                        and TTM.SOURCE_SYSTEM_KEY is null
                    END)
        -----------------------Start T0.4: Add TZ_OFFSET_ORIGIN and TZ_OFFSET_DESTINATION columns JOINS--------------------------                
        LEFT JOIN {country_timezone} cy_org 
                ON cy_org.Country_CD = OGL.COUNTRY
        LEFT JOIN {state_timezone} st_org 
                ON st_org.Country_CD = OGL.COUNTRY
                AND st_org.STATE_CD = OGL.PROVINCE
        LEFT JOIN {city_timezone} ct_org
                ON ct_org.CITY_NM = upper(OGL.CITY)  
                AND ct_org.STATE_CD = OGL.PROVINCE 
                AND ct_org.COUNTRY_CD = OGL.COUNTRY 
        LEFT JOIN {single_country_city_timezone} ct_org_single   --V0.5
                ON ct_org_single.CITY_NM = upper(OGL.CITY)     --V0.5
                AND ct_org_single.COUNTRY_CD = OGL.COUNTRY     --V0.5            
        LEFT JOIN {postal_code_timezone} zt_org
                ON zt_org.POSTAL_CD = case when OGL.COUNTRY = 'US' THEN left(OGL.POSTAL_CODE,5) ELSE upper(OGL.POSTAL_CODE) END 
                AND zt_org.COUNTRY_CD = OGL.COUNTRY 
        LEFT JOIN {day_light_saving_dates} dst_TTD_org
                ON dst_TTD_org.COUNTRY_CD = OGL.COUNTRY
                AND dst_TTD_org.YEAR = YEAR(FOS.ORDER_PLACED_DATE)
                AND FOS.ORDER_PLACED_DATE BETWEEN dst_TTD_org.DST_START_DT AND dst_TTD_org.DST_END_DT

         LEFT JOIN {country_timezone} cy_dest 
                ON cy_dest.Country_CD = DGL.COUNTRY
        LEFT JOIN {state_timezone} st_dest 
                ON st_dest.Country_CD = DGL.COUNTRY
                AND st_dest.STATE_CD = DGL.PROVINCE
        LEFT JOIN {city_timezone} ct_dest
                ON ct_dest.CITY_NM = upper(DGL.CITY)  
                AND ct_dest.STATE_CD = DGL.PROVINCE 
                AND ct_dest.COUNTRY_CD = DGL.COUNTRY  
        LEFT JOIN {single_country_city_timezone} ct_dest_single    --V0.5
                ON ct_dest_single.CITY_NM = upper(DGL.CITY)       --V0.5         
                AND ct_dest_single.COUNTRY_CD = DGL.COUNTRY       --V0.5                  
        LEFT JOIN {postal_code_timezone} zt_dest
                ON zt_dest.POSTAL_CD = case when DGL.COUNTRY = 'US' THEN left(DGL.POSTAL_CODE,5) ELSE upper(DGL.POSTAL_CODE) END
                AND zt_dest.COUNTRY_CD = DGL.COUNTRY 
        LEFT JOIN {day_light_saving_dates} dst_TTD_dest
                ON dst_TTD_dest.COUNTRY_CD = DGL.COUNTRY
                AND dst_TTD_dest.YEAR = YEAR(FOS.ORDER_PLACED_DATE)
                AND FOS.ORDER_PLACED_DATE BETWEEN dst_TTD_dest.DST_START_DT AND dst_TTD_dest.DST_END_DT
                
        -------------------------END T0.4: Add TZ_OFFSET_ORIGIN and TZ_OFFSET_DESTINATION columns JOINS------------------------------------
                    
        -------------------------Start T0.6: Add TZ_OFFSET_ORIGIN and TZ_OFFSET_DESTINATION columns JOINS------------------------------------
        LEFT JOIN {country_timezone} cy_org_in 
                ON cy_org_in.Country_CD = C.COUNTRY
        LEFT JOIN {state_timezone} st_org_in
                ON st_org_in.Country_CD = C.COUNTRY
                AND st_org_in.STATE_CD = C.PROVINCE
        LEFT JOIN {city_timezone} ct_org_in
                ON ct_org_in.CITY_NM = upper(C.CITY)  
                AND ct_org_in.STATE_CD = C.PROVINCE 
                AND ct_org_in.COUNTRY_CD = C.COUNTRY 
        LEFT JOIN {single_country_city_timezone} ct_org_in_single   --V0.5
                ON ct_org_in_single.CITY_NM = upper(C.CITY)     --V0.5
                AND ct_org_in_single.COUNTRY_CD = C.COUNTRY     --V0.5            
        LEFT JOIN {postal_code_timezone} zt_org_in
                ON zt_org_in.POSTAL_CD = case when C.COUNTRY = 'US' THEN left(C.POSTAL_CODE,5) ELSE upper(C.POSTAL_CODE) END 
                AND zt_org_in.COUNTRY_CD = C.COUNTRY 
        LEFT JOIN {day_light_saving_dates} dst_TTD_org_in
                ON dst_TTD_org_in.COUNTRY_CD = C.COUNTRY
                AND dst_TTD_org_in.YEAR = YEAR(FOS.ORDER_PLACED_DATE)
                AND FOS.ORDER_PLACED_DATE BETWEEN dst_TTD_org_in.DST_START_DT AND dst_TTD_org_in.DST_END_DT

        LEFT JOIN {country_timezone} cy_dest_in 
                ON cy_dest_in.Country_CD = DGL_in.COUNTRY
        LEFT JOIN {state_timezone} st_dest_in 
                ON st_dest_in.Country_CD = DGL_in.COUNTRY
                AND st_dest_in.STATE_CD = DGL_in.PROVINCE
        LEFT JOIN {city_timezone} ct_dest_in
                ON ct_dest_in.CITY_NM = upper(DGL_in.CITY)  
                AND ct_dest_in.STATE_CD = DGL_in.PROVINCE 
                AND ct_dest_in.COUNTRY_CD = DGL_in.COUNTRY 
        LEFT JOIN {single_country_city_timezone} ct_dest_in_single   --V0.5
                ON ct_dest_in_single.CITY_NM = upper(DGL_in.CITY)     --V0.5
                AND ct_dest_in_single.COUNTRY_CD = DGL_in.COUNTRY     --V0.5            
        LEFT JOIN {postal_code_timezone} zt_dest_in
                ON zt_dest_in.POSTAL_CD = case when DGL_in.COUNTRY = 'US' THEN left(DGL_in.POSTAL_CODE,5) ELSE upper(DGL_in.POSTAL_CODE) END 
                AND zt_dest_in.COUNTRY_CD = DGL_in.COUNTRY 
        LEFT JOIN {day_light_saving_dates} dst_TTD_dest_in
                ON dst_TTD_dest_in.COUNTRY_CD = DGL_in.COUNTRY
                AND dst_TTD_dest_in.YEAR = YEAR(FOS.ORDER_PLACED_DATE)
                AND FOS.ORDER_PLACED_DATE BETWEEN dst_TTD_dest_in.DST_START_DT AND dst_TTD_dest_in.DST_END_DT
        -------------------------Start T0.6: Add TZ_OFFSET_ORIGIN and TZ_OFFSET_DESTINATION columns JOINS------------------------------------            
                    )

        Select * from FINAL WHERE RANK = 1 AND ORDER_SDUK IS NOT NULL


    """.format(**source_tables_sftapac2,hwm=hwm,hwm_new=hwm_new,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_order'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_order_sftapac2' ####Notebook name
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
        
        ############################ Check dim changes ###################################################
        hwm_new=check_dim_changes(hwm,days_back,schema,table_name,start_time,pid)
        logger.info('hwm_new: {hwm_new}'.format(hwm_new=hwm_new))
        ##################################################################################################          
        
        ############################ Get Delta ###################################################
        delta =spark.sql(get_delta(hwm,hwm_new,days_back))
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
        source_query = get_query(hwm,hwm_new,days_back,part_key)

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
        primary_keys = ['SOURCE_SYSTEM_KEY','ORDER_SDUK']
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
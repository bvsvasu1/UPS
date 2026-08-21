# Databricks notebook source
# DBTITLE 1,Version history
# MAGIC %md
# MAGIC | Version | Date | UPS Id | Employee Name | Description |
# MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
# MAGIC | PS-0.1 | 2023-April-14 | GD000012780 | Prashant Gupta | Initial version |
# MAGIC | PS-0.2 | 2023-July-07 | GD000012733 | Vishal Sharma | Updated version | IS_INBOUND=4 ,IS_MANAGED=0
# MAGIC | PS-0.3 | 2023-August-06 | CW000001745 | Nikhil Dhand |  Added account id filter |
# MAGIC | c1.0 | 2023-September-21 | CW000003111 | Nihanth  |  Timezone Localization changes |
# MAGIC | c2.0 | 2023-October-19 | GD000011487 | Venkata Ramayanam  |  Added new columns TZ_OFFSET_ORIGIN,TZ_OFFSET_DESTINATION for Localization changes |
# MAGIC | c3.0 | 2024-November-05 | CW000003111 | Nihanth  |  Added offboarding changes |
# MAGIC | c4.0 | 2025-January-08 | CW000003111 | Nihanth  |  Revert offboarding changes |
# MAGIC <br>T1.1 :is_semi_orchestrated for CTP (click to porch) cw000006256 - SAnjay Singh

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

#PS-0.3
dbutils.widgets.text("Account_id", "","")
dbutils.widgets.get("Account_id")
Account_id = getArgument("Account_id").strip()
Account_id = "','".join(Account_id.split(','))
Account_id = Account_id if Account_id == "" else f"('{Account_id}')"
logger.debug("Account_id: " + Account_id)

# COMMAND ----------

# DBTITLE 1,CHECK 90 DAYS PARTITION
from pyspark.sql.functions import explode, sequence, to_date

def check_dim_changes(hwm,days_back,schema,table_name,start_time,pid,interval=1):
    
    hwm_new=hwm
    if hwm == '1900-01-01 00:00:00':
        return hwm
    back = 1
    last_run_ts = get_hwm(f'dimChanges_{schema}',table_name)
    last_run_ts = datetime.strptime(last_run_ts,'%Y-%m-%d %H:%M:%S') if isinstance(last_run_ts,str) else last_run_ts
    cond = ( (datetime.now() - last_run_ts ).seconds//3600 >= interval )
    
    last_update = int(cond)
    set_hwm(schema=f'dimChanges_{schema}',table_name=table_name,hwm=start_time,pid=pid,adjustment=0)
    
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

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select distinct
                  o.CREATION_MONTH_KEY,
                  o.CREATION_DATE_KEY
                from
                  {master50_ent_orders} O
                WHERE
                  O.dl_update_timestamp >= '{hwm}'
                   union 
                select date_format(calendarDate,'yyyy-MM') as CREATION_MONTH_KEY,
                  date_format(calendarDate,'yyyy-MM-dd') CREATION_DATE_KEY from dates ---for last 90 days
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,hwm_new,days_back,part_key,cond):
    logger.debug("hwm: " + str(hwm))
    query =("""WITH carrier_los
AS (
	SELECT DISTINCT A.ORDER_SDUK
		,A.CARRIER_LOS_SDUK
		,A.SOURCE_SYSTEM_KEY
		,nvl(B.CARRIER_LOS_SDUK, - 1) CARRIER_LOS_KEY
		,B.CARRIER_CODE
		,B.CARRIER_NAME
		,B.CARRIER_TYPE
		,B.LEVEL_OF_SERVICE_CODE
		,B.LEVEL_OF_SERVICE_DESC
		,B.WAREHOUSE_CODE
		,B.CARRIER_NUMERIC_ID
		,B.EXT_CARRIER_CODE
		,B.CARRIER_GROUP
		,B.GLD_CARRIER_MAPPED_KEY
	FROM (
		SELECT ord.ORDER_ID ORDER_SDUK
			,ord.CARRIER_LOS_SDUK
			,1013 SOURCE_SYSTEM_KEY
		FROM (
			SELECT S.ORDER_ID
				,S.SCHEDULE_ID
				,nvl(R.VENDOR_CD, R.VENDOR_ID) || ' || ' || COALESCE(R.VENDOR_SERVICE_NM, 'N/A') CARRIER_LOS_SDUK
				,MAX(S.SCHEDULE_ID) OVER (PARTITION BY S.ORDER_ID) MAX_SCHEDULE_ID
			FROM {master50_ent_schedule} S
			INNER JOIN {master50_ent_route_segment} R ON (S.SCHEDULE_ID = R.SCHEDULE_ID)
			INNER JOIN {master50_ent_orders} O ON (S.ORDER_ID = O.ORDER_ID)
			WHERE S.HISTORY_SEQ_ID = 0
				AND R.SEGMENT_ID = 0
 				and o.{part_key} O.dl_update_timestamp >= '{hwm_new}'
			) ord
		WHERE SCHEDULE_ID = MAX_SCHEDULE_ID
		) A
	LEFT JOIN {dim_carrier_los} B ON A.CARRIER_LOS_SDUK = B.CARRIER_LOS_SDUK
		AND A.SOURCE_SYSTEM_KEY = B.SOURCE_SYSTEM_KEY
	)
    ,shipped_date
AS (	
	SELECT 1013 SOURCE_SYSTEM_KEY
		,O.ORDER_ID
		,from_utc_timestamp(MAX(R.SCH_PICKUP_DTM),MAX(MTZO.MAPPED_TIME_ZONE_NM)) ORDER_SHIPPED_DATE  --c1.0
		,MAX(R.SCH_PICKUP_DTM) UTC_ORDER_SHIPPED_DATE
    ,cast((timestampdiff(minute,MAX(R.SCH_PICKUP_DTM),from_utc_timestamp(MAX(R.SCH_PICKUP_DTM),MAX(MTZO.MAPPED_TIME_ZONE_NM)))/60) as decimal(4,2)) TZ_OFFSET_ORDER_SHIPPED_DATE --c1.0
		,MAX(R.SCH_PICKUP_DTM) LOFST_ORDER_SHIPPED_DATE
	FROM {master50_ent_orders} O
	INNER JOIN {master50_ent_schedule} S ON (O.ORDER_ID = S.ORDER_ID)
	INNER JOIN {master50_ent_route_segment} R ON (S.SCHEDULE_ID = R.SCHEDULE_ID)
	LEFT JOIN {map_time_zone} MTZO ON (O.ORIGIN_TIME_ZONE_NM = MTZO.TIME_ZONE_NM)
	WHERE S.HISTORY_SEQ_ID = 0
		AND R.SEGMENT_ID = 0
		AND UPPER(O.ORDER_TYPE_CD) = 'TRA'
		and o.{part_key} O.dl_update_timestamp >= '{hwm_new}'
	GROUP BY O.ORDER_ID
	)

select
  1 ROW_NUM,
  1013 SOURCE_SYSTEM_KEY,
  'EC' AS SOURCE_SYSTEM_NAME,
  O.INVENTORY_ORDER_TYPE DC_FSL_FLAG,
  O.ACCOUNT_ID CLIENT_SDUK,
  los.CARRIER_LOS_SDUK,
  O.ORDER_ID UPS_ORDER_NUMBER,
  --ORF1.VALUE CUSTOMER_ORDER_NUMBER,
  O.SEC_ORDER_ID CUSTOMER_ORDER_NUMBER,-- change done
  ORF1.VALUE REFERENCE_ORDER_NUMBER,
  NULL UPS_PO_NUMBER,
  ORF3.VALUE AS CUSTOMER_PO_NUMBER,
  OT.DESCRIPTION SOURCE_ORDER_TYPE,
  CASE
    WHEN OT.DESCRIPTION = 'Transportation' 
      THEN OT.DESCRIPTION
    ELSE O.ORDER_SUBTYPE
  END SOURCE_ORDER_SUB_TYPE, --v1.0 Sprint 66 Change
  O.ORIGIN_TIME_ZONE_NM ORIGIN_TIME_ZONE,
  O.DEST_TIME_ZONE_NM DESTINATION_TIME_ZONE,
  CASE
    WHEN UPPER(O.ORDER_TYPE_CD) = 'TRA' 
      THEN OS.ORDER_STATE_NM
    WHEN UPPER(O.ORDER_TYPE_CD) = 'INV' 
      THEN NULL--IO.INVENTORY_ORDER_STATUS_CD
  END SOURCE_ORDER_STATUS,
  NULL SOURCE_ORDER_SUB_STATUS,
  CASE
    WHEN O.CANCELLED_IND = 1 
      THEN 'Y'
    ELSE 'N'
  END ORDER_CANCELLED_FLAG,
  O.ORDER_DTM ORDER_PLACED_DATE,
  to_utc_timestamp(O.ORDER_DTM,o.ORIGIN_TIME_ZONE_NM) UTC_ORDER_PLACED_DATE,
  cast((timestampdiff(minute,to_utc_timestamp(O.ORDER_DTM,o.ORIGIN_TIME_ZONE_NM),O.ORDER_DTM)/60) as decimal(4,2)) TZ_OFFSET_ORDER_PLACED_DATE,--c1.0
  O.ORDER_DTM LOFST_ORDER_PLACED_DATE,
  CASE WHEN O.CANCELLED_IND = 1 
          THEN from_utc_timestamp(to_utc_timestamp(o.ORDER_COMPLETION_TIME,o.ORIGIN_TIME_ZONE_NM ),o.DEST_TIME_ZONE_NM)
       ELSE NULL 
  END ORDER_CANCELLED_DATE,
  CASE WHEN O.CANCELLED_IND = 1 
          THEN to_utc_timestamp(O.ORDER_COMPLETION_TIME,CO.LOCATION_TIME_ZONE)
        ELSE NULL
  END UTC_ORDER_CANCELLED_DATE,
  cast((timestampdiff(minute,CASE WHEN O.CANCELLED_IND = 1 
          THEN to_utc_timestamp(O.ORDER_COMPLETION_TIME,CO.LOCATION_TIME_ZONE)
        ELSE NULL
  END,CASE WHEN O.CANCELLED_IND = 1 
          THEN from_utc_timestamp(to_utc_timestamp(o.ORDER_COMPLETION_TIME,o.ORIGIN_TIME_ZONE_NM ),o.DEST_TIME_ZONE_NM)
       ELSE NULL 
  END)/60) as decimal(4,2)) as TZ_OFFSET_ORDER_CANCELLED_DATE,--c1.0
  CASE WHEN O.CANCELLED_IND = 1 
          THEN from_utc_timestamp(O.ORDER_COMPLETION_TIME,CO.LOCATION_TIME_ZONE)
       ELSE NULL
  END LOFST_ORDER_CANCELLED_DATE,
  replace(date_format(O.ORDER_DTM,'yyyy-MM-dd'),'-','') ORDER_PLACED_DATE_KEY,
  hour(O.ORDER_DTM) ORDER_PLACED_TIME_KEY,
  CASE WHEN O.CANCELLED_IND = 1 
          THEN replace(date_format(O.ORDER_DTM,'yyyy-MM-dd'),'-','')
       ELSE NULL
  END ORDER_CANCELLED_DATE_KEY,
  CASE WHEN O.CANCELLED_IND = 1 
          THEN hour(O.ORDER_DTM)
       ELSE NULL
  END ORDER_CANCELLED_TIME_KEY,
  from_utc_timestamp(to_utc_timestamp(o.ORDER_COMPLETION_TIME,o.ORIGIN_TIME_ZONE_NM ),o.DEST_TIME_ZONE_NM) ORDER_COMPLETION_TIME,
  to_utc_timestamp(o.ORDER_COMPLETION_TIME,o.ORIGIN_TIME_ZONE_NM ) AS UTC_ORDER_COMPLETION_TIME,--c1.0
  cast((timestampdiff(minute,to_utc_timestamp(o.ORDER_COMPLETION_TIME,o.ORIGIN_TIME_ZONE_NM ),from_utc_timestamp(to_utc_timestamp(o.ORDER_COMPLETION_TIME,o.ORIGIN_TIME_ZONE_NM ),o.DEST_TIME_ZONE_NM))/60) as decimal(4,2)) as TZ_OFFSET_ORDER_COMPLETION_TIME ,--c1.0
  0 AS HAZMAT_ORDER_COUNT,
  0 AS SCRAP_ORDER_COUNT,
  null STO_ORDER_COUNT,
  null MEDICAL_ORDER_COUNT,
  1 ORDER_COUNT,
  O.ORDER_ID ORDER_SDUK,
  O.ACCOUNT_ID CUSTOMER_ACCOUNT_SDUK,
  null WAREHOUSE_SDUK,
  O.SERVICE_ID SERVICE_SDUK,
  o.ORIGIN_CONTACT_ID ORIGIN_LOCATION_SDUK,
  O.DEST_CONTACT_ID DESTINATION_LOCATION_SDUK,
  from_utc_timestamp(O.CREATED_DTM, CO.LOCATION_TIME_ZONE) ORDER_REC_CREATED_DATE,
  O.CREATED_DTM UTC_REC_CREATED_DATE,
  cast((timestampdiff(minute,O.CREATED_DTM,from_utc_timestamp(O.CREATED_DTM, CO.LOCATION_TIME_ZONE))/60) as decimal(4,2)) as TZ_OFFSET_ORDER_REC_CREATED_DATE,--c1.0
  O.CREATED_DTM LOFST_REC_CREATED_DATE,
  0 IS_MANAGED,   --PS-0.2
  --CASE WHEN OT.DESCRIPTION = 'Transportation' THEN 2 ELSE 0 END IS_INBOUND, --v1.0 Sprint 66 Change
  4 IS_INBOUND,   --PS-0.2
  0 IS_INTERNATIONAL,
  O.LAST_UPDATED_DTM AS MODIFY_TSTAMP,
  O.dl_update_timestamp AS UTC_DML_DATE,
  O.LAST_UPDATED_DTM AS UTC_MODIFY_TSTAMP,
  CAST(NULL AS DECIMAL) ITEM_SDUK,
  CAST(NULL AS INT) IS_ASN,
  CAST(NULL AS STRING) TIME_ZONE,
  CAST(NULL AS STRING) FREIGHT_CARRIER_CODE,
  CAST(NULL AS STRING) WAYBILL_AIRBILL_NUM,
  cast(NULL AS string) DONOT_SHIP_BEFORE_DATE,
  cast(NULL AS string) UTC_DONOT_SHIP_BEFORE_DATE,  --c1.0
  cast(NULL AS decimal(4,2)) TZ_OFFSET_DONOT_SHIP_BEFORE_DATE --c1.0
  ,TTM.TransactionTypeId AS TRANSACTION_TYPE_ID
  ,nvl(ACC.CUSTOMER_ACCOUNT_SDUK, '-1') CLIENT_KEY
  ,-1 WAREHOUSE_KEY
  ,nvl(O.SERVICE_ID, '-1') SERVICE_KEY
  ,nvl(o.ORIGIN_CONTACT_ID, '-1') ORIGIN_LOCATION_KEY
  ,nvl(O.DEST_CONTACT_ID, '-1') DESTINATION_LOCATION_KEY
  ----- all columns from TTM----
  ,TTM.TransactionTypeName ttm_TransactionTypeName
  ,TTM.MilestoneId ttm_MilestoneId
  ,TTM.MilestoneName ttm_MilestoneName
  ,TTM.MilestoneOrder ttm_MilestoneOrder
  ,TTM.Is_Managed ttm_Is_Managed
  ,TTM.Is_Inbound ttm_Is_Inbound
  ,TTM.Is_International ttm_Is_International
  ,TTM.SOURCE_SYSTEM_KEY ttm_SOURCE_SYSTEM_KEY
  ,TTM.IS_FTZ ttm_IS_FTZ
  ----- all columns from dim_customer----
  ,nvl(ACC.CUSTOMER_ACCOUNT_SDUK, 'Not Available') cust_CUSTOMER_ACCOUNT_SDUK
  ,nvl(ACC.INT_CUSTOMER_ACCOUNT_NUMBER, 'Not Available') cust_INT_CUSTOMER_ACCOUNT_NUMBER
  ,nvl(ACC.INT_CUSTOMER_NUMBER, 'Not Available') cust_INT_CUSTOMER_NUMBER
  ,ACC.DIVISION cust_DIVISION
  ,nvl(ACC.EXT_CUSTOMER_ACCOUNT_NUMBER, 'Not Available') cust_EXT_CUSTOMER_ACCOUNT_NUMBER
  ,nvl(ACC.CUSTOMER_ACCOUNT_NAME, 'Not Available') cust_CUSTOMER_ACCOUNT_NAME
  ,nvl(ACC.CUSTOMER_NAME, 'Not Available') cust_CUSTOMER_NAME
  ,nvl(ACC.ACCOUNT_TYPE, 'Not Available') cust_ACCOUNT_TYPE
  ,nvl(ACC.ADDRESS_LINE_1, 'Not Available') cust_ADDRESS_LINE_1
  ,ACC.ADDRESS_LINE_2 cust_ADDRESS_LINE_2
  ,nvl(ACC.CITY, 'Not Available') cust_CITY
  ,ACC.PROVINCE cust_PROVINCE
  ,ACC.POSTAL_CODE cust_POSTAL_CODE
  ,nvl(ACC.COUNTRY, 'Not Available') cust_COUNTRY
  ,nvl(ACC.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') cust_GLD_ACCOUNT_MAPPED_KEY
  ,nvl(ACC.ENABLE_CARRIER_UPDATE_FLAG, 0) cust_ENABLE_CARRIER_UPDATE_FLAG
  ,ACC.DP_SERVICELINE_KEY cust_DP_SERVICELINE_KEY
  ,ACC.DP_ORGENTITY_KEY cust_DP_ORGENTITY_KEY
  ,ACC.MAPPED_WAREHOUSE_CODE cust_MAPPED_WAREHOUSE_CODE
  ,ACC.CARRIER_HUB_FLAG cust_CARRIER_HUB_FLAG
  ----- all columns from warehouse----
  ,NULL warehosue_WAREHOUSE_CODE
  ,NULL warehosue_BUILDING_CODE
  ,NULL warehosue_ADDRESS_LINE_1
  ,NULL warehosue_ADDRESS_LINE_2
  ,NULL warehosue_CITY
  ,NULL warehosue_PROVINCE
  ,NULL warehosue_POSTAL_CODE
  ,NULL warehosue_COUNTRY
  ,NULL warehosue_WAREHOUSE_TIME_ZONE
  ,NULL warehosue_WAREHOUSE_SDUK
  ,NULL warehosue_GLD_WAREHOUSE_MAPPED_KEY
  ----- all columns from service----
  ,nvl(S.SERVICE_SDUK, 'Not Available') service_SERVICE_SDUK
  ,nvl(S.SERVICE_CODE, 'Not Available') service_SERVICE_CODE
  ,nvl(S.SERVICE_NAME, 'Not Available') service_SERVICE_NAME
  ,S.E2K_SERVICE_CODE service_E2K_SERVICE_CODE
  ,S.E2K_CHARGE_CODE service_E2K_CHARGE_CODE
  ,nvl(S.TRANSPORTATION_NOT_REQUIRED, 0) service_TRANSPORTATION_NOT_REQUIRED
  ,nvl(S.ServiceType, 'Not Available') service_ServiceType
  ----- all columns from source geo location----
  ,nvl(CO.GEO_LOCATION_SDUK, 'Not Available') origin_GEO_LOCATION_SDUK
  ,nvl(CO.LOCATION_ID, 0) origin_LOCATION_ID
  ,CO.LOCATION_CODE origin_LOCATION_CODE
  ,nvl(CO.LOCATION_NAME, 'Not Available') origin_LOCATION_NAME
  ,nvl(CO.ADDRESS_LINE_1, 'Not Available') origin_ADDRESS_LINE_1
  ,CO.ADDRESS_LINE_2 origin_ADDRESS_LINE_2
  ,nvl(CO.CITY, 'Not Available') origin_CITY
  ,CO.PROVINCE origin_PROVINCE
  ,CO.POSTAL_CODE origin_POSTAL_CODE
  ,nvl(CO.COUNTRY, 'Not Available') origin_COUNTRY
  ,nvl(CO.LOCATION_TYPE, 'Not Available') origin_LOCATION_TYPE
  ,nvl(CO.LOCATION_TIME_ZONE, 'Not Available') origin_LOCATION_TIME_ZONE
  ----- all columns from destination geo location----
  ,nvl(CD.GEO_LOCATION_SDUK, 'Not Available') DESTINATION_GEO_LOCATION_SDUK
  ,nvl(CD.LOCATION_ID, 0) DESTINATION_LOCATION_ID
  ,CD.LOCATION_CODE DESTINATION_LOCATION_CODE
  ,nvl(CD.LOCATION_NAME, 'Not Available') DESTINATION_LOCATION_NAME
  ,nvl(CD.ADDRESS_LINE_1, 'Not Available') DESTINATION_ADDRESS_LINE_1
  ,CD.ADDRESS_LINE_2 DESTINATION_ADDRESS_LINE_2
  ,nvl(CD.CITY, 'Not Available') DESTINATION_CITY
  ,CD.PROVINCE DESTINATION_PROVINCE
  ,CD.POSTAL_CODE DESTINATION_POSTAL_CODE
  ,nvl(CD.COUNTRY, 'Not Available') DESTINATION_COUNTRY
  ,nvl(CD.LOCATION_TYPE, 'Not Available') DESTINATION_LOCATION_TYPE
  ,nvl(CD.LOCATION_TIME_ZONE, 'Not Available') DESTINATION_LOCATION_TIME_ZONE
  ----- all columns from carrier los ----	
  ,los.CARRIER_LOS_KEY
  ,nvl(los.CARRIER_LOS_SDUK, 'Not Available') CARRIER_CARRIER_LOS_SDUK
  ,nvl(los.CARRIER_CODE, 'Not Available') CARRIER_CARRIER_CODE
  ,nvl(los.CARRIER_NAME, 'Not Available') CARRIER_CARRIER_NAME
  ,nvl(los.CARRIER_TYPE, 'Not Available') CARRIER_CARRIER_TYPE
  ,nvl(los.LEVEL_OF_SERVICE_CODE, 'Not Available') CARRIER_LEVEL_OF_SERVICE_CODE
  ,nvl(los.LEVEL_OF_SERVICE_DESC, 'Not Available') CARRIER_LEVEL_OF_SERVICE_DESC
  ,los.WAREHOUSE_CODE CARRIER_WAREHOUSE_CODE
  ,los.CARRIER_NUMERIC_ID CARRIER_CARRIER_NUMERIC_ID
  ,los.EXT_CARRIER_CODE CARRIER_EXT_CARRIER_CODE
  ,los.CARRIER_GROUP CARRIER_CARRIER_GROUP
  ,nvl(los.GLD_CARRIER_MAPPED_KEY, - 1) CARRIER_GLD_CARRIER_MAPPED_KEY
  -----all columns from local_courier_service-----------
  ,LC.ID AS local_ID
  ,LC.SOURCE_SYSTEM_KEY AS local_SOURCE_SYSTEM_KEY
  ,LC.SERVICE_NAME AS local_SERVICE_NAME
  ,LC.CARRIERNAME AS local_CARRIERNAME
  ,LC.SERVICELEVELNAME AS local_SERVICELEVELNAME
  ----- all columns from map_ordersearchstatus ----	
  ,MS.OrderStatusName
  ----- all columns from shipped date ----	
  ,sdt.ORDER_SHIPPED_DATE
  ,sdt.UTC_ORDER_SHIPPED_DATE
  ,sdt.TZ_OFFSET_ORDER_SHIPPED_DATE --c1.0
  ,sdt.LOFST_ORDER_SHIPPED_DATE
  ,CAST(NULL AS STRING) ORDER_SHIPPED_DATE_KEY
  ,CAST(NULL AS STRING) ORDER_SHIPPED_TIME_KEY
  ----- all columns from shipment count ----	
  ,CAST(NULL AS STRING) SHIPMENT_COUNT
  ----- all columns from activity date ----	
  ,CAST(NULL AS STRING) ORDER_LATEST_ACTIVITY_DATE
  ,CAST(NULL AS STRING) UTC_ORDER_LATEST_ACTIVITY_DATE
  ,CAST(NULL AS DECIMAL(4,2)) TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE --c1.0 
  ,CAST(NULL AS STRING) LOFST_ORDER_LATEST_ACTIVITY_DATE,      
  --------Account_type_digital---------
  case when GLAT.ACCOUNT_ID is not null then 1 else 0 end  onboarded_customer_flag,
  NULL RANK,
  O.CREATION_DATE_KEY,
  O.CREATION_MONTH_KEY,
  O.is_deleted,
  cast((timestampdiff(minute,to_utc_timestamp(O.ORDER_DTM,o.ORIGIN_TIME_ZONE_NM),O.ORDER_DTM)/60) as decimal(4,2)) TZ_OFFSET_ORIGIN, --c2.0
  cast((timestampdiff(minute,to_utc_timestamp(NVL(O.ORDER_COMPLETION_TIME,O.ORDER_DTM),O.DEST_TIME_ZONE_NM),NVL(O.ORDER_COMPLETION_TIME,O.ORDER_DTM))/60) as decimal(4,2)) TZ_OFFSET_DESTINATION  --c2.0
FROM
  {master50_ent_orders} O
  INNER JOIN {master50_ent_order_type} OT ON O.ORDER_TYPE_CD = OT.ORDER_TYPE_CD
  INNER JOIN {dim_customer} ACC ON O.ACCOUNT_ID = ACC.CUSTOMER_ACCOUNT_SDUK and ACC.SOURCE_SYSTEM_KEY=1013
  LEFT JOIN {account_type_digital} GLAT ON ACC.GLD_ACCOUNT_MAPPED_KEY = GLAT.ACCOUNT_ID
  LEFT JOIN {dim_geo_location} CO ON O.ORIGIN_CONTACT_ID = CO.GEO_LOCATION_SDUK and CO.SOURCE_SYSTEM_KEY=1013
  LEFT JOIN {dim_geo_location} CD ON O.DEST_CONTACT_ID = CD.GEO_LOCATION_SDUK and CD.SOURCE_SYSTEM_KEY=1013
  LEFT JOIN {master50_ent_order_state} OS ON O.ORDER_STATE_CD = OS.ORDER_STATE_CD 
  LEFT JOIN {master50_ent_reference_field} ORF1 ON O.ORDER_ID = ORF1.ORDER_ID AND ORF1.FIELD_LABEL = 'Reference 1' -- Change done
  LEFT JOIN shipped_date sdt ON O.ORDER_ID = sdt.ORDER_ID AND sdt.SOURCE_SYSTEM_KEY=1013
  LEFT JOIN {master50_ent_reference_field}  ORF2 ON O.ORDER_ID = ORF2.ORDER_ID
  AND ORF2.FIELD_LABEL IN ('Delivery Number ', 'Delivery No')
  LEFT JOIN {master50_ent_reference_field}  ORF3 ON O.ORDER_ID = ORF3.ORDER_ID
  AND ORF3.FIELD_LABEL IN (
    'PO number',
    'PO Number',
    'Po number'
  ) 
  LEFT JOIN {map_transactiontype_milestone} TTM 
   ON TTM.SOURCE_SYSTEM_KEY = 1013
            AND TTM.IS_INBOUND = 4  --PS-0.2
            AND TTM.IS_INTERNATIONAL = 0
            AND TTM.IS_MANAGED = 0   --PS-0.2
            AND TTM.is_semi_orchestrated = 0             --T1.1
  LEFT JOIN {dim_service} S ON O.SERVICE_ID = S.SERVICE_SDUK
		AND S.SOURCE_SYSTEM_KEY = 1013
  LEFT JOIN carrier_los los ON O.ORDER_ID = los.ORDER_SDUK
  LEFT JOIN {local_courier_service} lc ON LC.SOURCE_SYSTEM_KEY = 1013
		AND LC.SERVICE_NAME = S.SERVICE_NAME
	LEFT JOIN {map_ordersearchstatus} MS ON MS.SOURCE_SYSTEM_KEY = 1013
		AND LOWER(MS.OrderStatusCode) = LOWER(CASE
    WHEN UPPER(O.ORDER_TYPE_CD) = 'TRA' 
      THEN OS.ORDER_STATE_NM
    WHEN UPPER(O.ORDER_TYPE_CD) = 'INV' 
      THEN NULL--IO.INVENTORY_ORDER_STATUS_CD
  END)
  	--WHERE o.{part_key} (O.dl_update_timestamp >= '{hwm_new}' OR ACC.dl_update_timestamp >= '{hwm_new}') AND {cond} --PS-0.3  --c3.0  --c4.0
      WHERE o.{part_key} O.dl_update_timestamp >= '{hwm_new}' AND {cond}  --c4.0
        """.format(**source_tables,hwm=hwm,hwm_new=hwm_new,days_back=days_back,part_key=part_key,cond=cond))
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
    source='SPLUS_EC'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_order' ####Notebook name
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
        hwm_new=check_dim_changes(hwm,days_back,source,table_name,start_time,pid)
        logger.info('hwm_new: {hwm_new}'.format(hwm_new=hwm_new))
        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        if hwm!='1900-01-01 00:00:00':
            part_df =spark.sql(get_query_part(hwm,days_back))
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return
            unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
            part_key = unique_partitions.replace('t.','')
            
        else:
            unique_partitions=''
            part_key ="CREATION_DATE_KEY >= '1900-01-01' and "
            
    
        logger.info(f'part_key: {part_key}')
        ##################################################################################################
        

        logger.info('Getting source query')
        #PS-0.3
        cond = '1=1' if Account_id == '' else '''nvl(ACC.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') in {Account_id}'''.format(Account_id = Account_id)
        source_query = get_query(hwm,hwm_new,days_back,part_key,cond)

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
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1013 and '
        partition_keys_value_string = unique_partitions
        # partition_keys_value_string = ''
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
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1013')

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


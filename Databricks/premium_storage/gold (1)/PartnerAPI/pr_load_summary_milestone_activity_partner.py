# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  TCS
# MAGIC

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

dbutils.widgets.text("summary_milestone_activity_override_hwm", "","")
dbutils.widgets.get("summary_milestone_activity_override_hwm")
override_hwm = getArgument("summary_milestone_activity_override_hwm").strip()
logger.debug("summary_milestone_activity_override_hwm: " + override_hwm)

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
#end T2.2           

# COMMAND ----------

# --UAT Specific Linkage
def get_delta_silver(hwm,days_back,source_system_key):     
    logger.debug("hwm: " + str(hwm))
    query =("""
CREATE OR REPLACE TEMP VIEW delta_fetch_tv_ma as   --v1.2
with cte_delta_fetch_tv_ma as (
  select
    FA.UPS_ORDER_NUMBER UPS_TRANSPORT_ORDER_NUMBER,
    FA.SOURCE_SYSTEM_KEY UPS_TRANSPORT_SOURCE_SYSTEM_KEY,
    cast(1052 as int) AS SOURCE_SYSTEM_KEY,
    CASE
      WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY' THEN FTTRS.UPS_WMS_ORDER_NUMBER
      ELSE FTTRS.UPS_ORDER_NUMBER
    END AS UPS_ORDER_NUMBER 
    ,FA.CLIENT_SDUK --T2.3
  FROM sc360_uat.sc360_silver.fact_milestone_activity FA
    INNER JOIN sc360_uat.sc360_silver.fact_transportation FTTRS ON (
      FTTRS.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY
      AND FTTRS.UPS_ORDER_NUMBER = FA.UPS_ORDER_NUMBER
    )
  Where
    FA.source_system_key = 1011 
    AND FTTRS.source_system_key = 1011 
    AND FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY in (1009) 
    -- AND FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY in {source_system_key}
    AND FA.dl_update_timestamp >= '{hwm}'
    AND FTTRS.dl_update_timestamp >= '{hwm}'
    -- and (FA.ACTIVITY_DATE between case when date('2024-01-01') = '1900-01-01' then current_date else  date('2024-01-01') end - 90 and case when date('2024-01-01') = '1900-01-01' then current_date else  date('2024-01-01') end + 90
    --      or
    --      case when date('2024-01-01') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
    --      )        
     QUALIFY ROW_NUMBER() OVER(PARTITION BY FA.CLIENT_SDUK, FA.UPS_ORDER_NUMBER, FA.SOURCE_SYSTEM_KEY ORDER BY FA.dl_update_timestamp DESC ) = 1
)
select * from cte_delta_fetch_tv_ma
--where SOURCE_SYSTEM_KEY in {source_system_key}
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key=source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# def get_delta_silver(hwm,days_back,source_system_key):     
#     logger.debug("hwm: " + str(hwm))
#     query =("""
# CREATE OR REPLACE TEMP VIEW delta_fetch_tv_ma as   --v1.2
# with cte_delta_fetch_tv_ma as (
#   select
#     FA.UPS_ORDER_NUMBER UPS_TRANSPORT_ORDER_NUMBER,
#     FA.SOURCE_SYSTEM_KEY UPS_TRANSPORT_SOURCE_SYSTEM_KEY,
#     CASE
#       WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY' THEN nvl(
#         FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY,
#         FA.SOURCE_SYSTEM_KEY
#       )
#       ELSE FTTRS.SOURCE_SYSTEM_KEY
#     END AS SOURCE_SYSTEM_KEY,
#     CASE
#       WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY' THEN FTTRS.UPS_WMS_ORDER_NUMBER
#       ELSE FTTRS.UPS_ORDER_NUMBER
#     END AS UPS_ORDER_NUMBER 
#     ,FA.CLIENT_SDUK --T2.3
#   FROM sc360_uat.sc360_silver.fact_milestone_activity FA
#     INNER JOIN sc360_uat.sc360_silver.fact_transportation FTTRS ON (
#       FTTRS.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY
#       AND FTTRS.UPS_ORDER_NUMBER = FA.UPS_ORDER_NUMBER
#     )
#   Where
#     FA.source_system_key = 1011 
#     AND FTTRS.source_system_key = 1011 
#     AND FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY in (1052) 
    # -- AND FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY in {source_system_key}
    # AND FA.fact_milestone_activity >= '{hwm}'
    # AND FTTRS.fact_milestone_activity >= '{hwm}'
#     -- and (FA.ACTIVITY_DATE between case when date('2024-01-01') = '1900-01-01' then current_date else  date('2024-01-01') end - 90 and case when date('2024-01-01') = '1900-01-01' then current_date else  date('2024-01-01') end + 90
#     --      or
#     --      case when date('2024-01-01') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
#     --      )        
#      QUALIFY ROW_NUMBER() OVER( PARTITION BY FA.CLIENT_SDUK, FA.UPS_ORDER_NUMBER, FA.SOURCE_SYSTEM_KEY ORDER BY FA.dl_update_timestamp DESC ) = 1
# )
# select * from cte_delta_fetch_tv_ma
# -- where SOURCE_SYSTEM_KEY in (1052) 
#  """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key=source_system_key))
#     logger.debug("query : " + query)
#     return(query)

# COMMAND ----------

def get_delta(hwm,days_back,source_system_key):     
    logger.debug("hwm: " + str(hwm))
    query =("""
CREATE OR REPLACE TEMP VIEW delta as   --v1.2                
                SELECT CAST(C.partnerId AS INT) AS source_system_key
                    ,C.shipmentNumber as ups_order_Number
                    ,'PartnerData' as DataType  
                    ,C.customerAccountNumber as customerAccountNumber
                    ,NULL AS  UPS_TRANSPORT_ORDER_NUMBER
                    ,NULL AS UPS_TRANSPORT_SOURCE_SYSTEM_KEY
                FROM sc360_uat.bronze_partner.partner_orders C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                --AND CAST(C.partnerId AS INT) in (1052)
               
                UNION
                
                SELECT CAST(C.partnerId AS INT) AS source_system_key
                    ,C.shipmentNumber as ups_order_Number
                    ,'PartnerData' as DataType 
                    ,C.customerAccountNumber as customerAccountNumber                               
                    ,NULL AS  UPS_TRANSPORT_ORDER_NUMBER
                    ,NULL AS UPS_TRANSPORT_SOURCE_SYSTEM_KEY                    
                FROM sc360_uat.bronze_partner.partner_milestone_activity C
                WHERE C.dl_update_timestamp >='{hwm}'
                -- AND CAST(C.partnerId AS INT) in (1052)

                UNION
                
                SELECT SOURCE_SYSTEM_KEY AS source_system_key
                    ,C.UPS_ORDER_NUMBER as ups_order_Number
                    ,'TMSData' as DataType 
                    ,C.client_sduk as customerAccountNumber                               
                    ,UPS_TRANSPORT_ORDER_NUMBER AS  UPS_TRANSPORT_ORDER_NUMBER
                    ,UPS_TRANSPORT_SOURCE_SYSTEM_KEY AS UPS_TRANSPORT_SOURCE_SYSTEM_KEY                    
                FROM delta_fetch_tv_ma C
                -- WHERE C.dl_update_timestamp >='2023-01-01'
                --  AND SOURCE_SYSTEM_KEY in (1052)

                --  UNION
                -- SELECT FTO_SOURCE_SYSTEM_KEY AS source_system_key
                --     ,FTO_UPS_ORDER_NUMBER as ups_order_Number
                --     ,'PartnerData' as DataType 
                --     ,C.customerAccountNumber as customerAccountNumber                               
                -- FROM delta_fetch_tv_ma C
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key=source_system_key))
    logger.debug("query : " + query)
    return(query)                

# COMMAND ----------

def get_fto(hwm,days_back,source_system_key):     
    logger.debug("hwm: " + str(hwm))
    query =("""
create or replace temp view fact_order as 	
  SELECT  FTO.shipmentNumber UPS_ORDER_NUMBER
        ,FTO.customerAccountNumber AS CLIENT_SDUK                                  
        ,a.ACCOUNT_ID GLD_ACCOUNT_MAPPED_KEY
        ,a.SERVICELINE_KEY DP_SERVICELINE_KEY 
        ,fto.warehouseInformation_warehouseCode GLD_WAREHOUSE_MAPPED_KEY
        ,CAST(FTO.partnerId as INT) AS SOURCE_SYSTEM_KEY
        ,'' as SOURCE_SYSTEM_NAME --version 1.1
        ,d.UPS_TRANSPORT_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER
        ,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
        ,00 AS TransactionTypeId
        ,cast(fto.isManaged as int) as IS_MANAGED
        ,CASE WHEN lower(FTO.DocFlow) = 'inbound' THEN 1 ELSE 0 END as is_inbound
        ,fto.carrier_carrierCode as CARRIER_CARRIER_CODE
        ,FTO.serviceLevel as service_SERVICE_NAME
        ,FTO.serviceLevel as local_SERVICE_NAME
        ,FTO.carrier_carrierName  as local_CARRIERNAME
        ,FTO.carrier_carrierName  as CARRIER_CARRIER_NAME
        ,FTO.serviceLevel  as local_SERVICELEVELNAME
        ,FTO.carrierServiceDescription as CARRIER_LEVEL_OF_SERVICE_DESC
        ,FTO.carrierServiceCode as CARRIER_LEVEL_OF_SERVICE_CODE
        ,fto.customerAccountNumber cust_EXT_CUSTOMER_ACCOUNT_NUMBER
		    ,0 is_deleted
        ,FTO.serviceCode                 AS 	LEVEL_OF_SERVICE_CODE
        ,FTO.carrier_carrierCode         AS 	CARRIER_CODE
    	  ,0 as TZ_OFFSET_Origin 
        ,0 as TZ_OFFSET_Destination
	FROM sc360_uat.bronze_partner.partner_orders FTO
  --join delta d on CAST(FTO.partnerId as INT) = d.source_system_key and FTO.shipmentNumber = d.ups_order_Number  --UAT Specific Linkage
  join delta d on FTO.shipmentNumber = d.ups_order_Number AND d.source_system_key in {source_system_key}
  left join sc360_uat.sc360_metadata.account_system_serviceline a on upper(a.ACCOUNT_NUMBER) =upper(FTO.customerAccountNumber)
    -- left join sc360_uat.sc360_metadata.account_system a on a.ACCOUNT_NUMBER =FTO.customerAccountNumber
    -- left join sc360_uat.sc360_metadata.map_dp_serviceline_key d on d.account_id=a.ACCOUNT_ID
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key=source_system_key))
    logger.debug("query : " + query)
    return(query)    

# COMMAND ----------

# DBTITLE 1,Source Query

def get_query(hwm,days_back,part_key,source_system_key):#T2.2
    logger.debug("hwm: " + str(hwm))
    query =("""
WITH fact_order
AS (
	SELECT  *
  FROM fact_order FTO
    --QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
	)
	
,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
AS (	
SELECT TBL.SOURCE_SYSTEM_KEY AS SourceSystemKey
	,TBL.SOURCE_SYSTEM_NAME AS SourceSystemName
	,TBL.GLD_ACCOUNT_MAPPED_KEY AS AccountId
	,TBL.GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
    ,TBL.CLIENT_SDUK --T2.3 
	,TBL.UPSOrderNumber
	,TBL.UPSASNNumber
	,TBL.TRACKING_NUMBER AS TrackingNumber
	,TBL.TransactionTypeId
	,cast(null as string) AS MilestoneId
	,upper(TM.MilestoneName) AS MilestoneName
    ,TM.TransactionTypeName
	,cast(null as string) AS ActivityId
	,TBL.ActivityName AS ActivityName
	,TBL.ACTIVITY_DATE AS ActivityDate
	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_ActivityDate  -- T3.3
	,TBL.UTC_ACTIVITY_DATE AS UTC_ActivityDate -- T3.3
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END AS ActivityCompletionFlag
	,TBL.PLANNED_MILESTONE_DATE AS PlannedMilestoneDate
 	,TBL.TZ_OFFSET_PLANNED_MILESTONE_DATE AS TZ_OFFSET_PlannedMilestoneDate  -- T3.3
	,TBL.UTC_PLANNED_MILESTONE_DATE AS UTC_PlannedMilestoneDate  -- T3.3
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.ACTIVITY_DATE
		END AS MilestoneDate
	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_MilestoneDate  -- T3.3
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.UTC_ACTIVITY_DATE
		END AS UTC_MilestoneDate  -- T3.3
	,CASE 
		WHEN TBL.Milestone_Completion_Flag <> 'Y'
			THEN 'N'
		ELSE TBL.Milestone_Completion_Flag
		END AS MilestoneCompletionFlag
	,TM.MilestoneOrder
	,'' AS CurrentMilestoneFlag
	,TBL.SEGMENT_ID
	,TBL.ACTIVITY_NOTES
	,TBL.VENDOR_NAME
	,TBL.PROOF_OF_DELIVERY_NAME
	,TBL.CARRIER_TYPE
	,0 AS P_Flag
	,TBL.LOAD_TRACK_SDUK
	,TBL.ActivityCode
	,TBL.FTZ_STATUS
	,TBL.TIME_ZONE TimeZone
	,TBL.LOGI_NEXT_FLAG
	,TBL.PROOF_OF_DELIVERY_LOCATION
	,TBL.PROOF_OF_DELIVERY_DATE_TIME
	,TBL.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  --T3.3
	,TBL.UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,TBL.CREATION_MONTH_KEY
    ,TBL.DOM_ORDER_NUMBER --T1.3
    ,TBL.SCH_PICKUP_DTM             --v3.1
	,TBL.TZ_OFFSET_SCH_PICKUP_DTM   --- T3.3
	,TBL.UTC_SCH_PICKUP_DTM   --- T3.3
	,TBL.ACT_PICKUP_DTM             --v3.1
	,TBL.TZ_OFFSET_ACT_PICKUP_DTM  --T3.3
	,TBL.UTC_ACT_PICKUP_DTM  --T3.3
	,TBL.DEPARTURE_STATUS           --v3.1
	,TBL.SCH_DROPOFF_DTM            --v3.1
	,TBL.TZ_OFFSET_SCH_DROPOFF_DTM --T3.3
	,TBL.UTC_SCH_DROPOFF_DTM --T3.3
	,TBL.ACT_DROPOFF_DTM            --v3.1
	,TBL.TZ_OFFSET_ACT_DROPOFF_DTM -- T3.3
	,TBL.UTC_ACT_DROPOFF_DTM	-- T3.3
	,TBL.ARRIVAL_STATUS             --v3.1
	,TBL.VENDOR_SERVICE_NM          --v3.1
	,TBL.PICKUP_TIMEZONE_NM         --v3.1
	,TBL.DROPOFF_TIMEZONE_NM        --v3.1
	,TBL.PICKUP_LOCATION_ID         --v3.1
	,TBL.DROPOFF_LOCATION_ID        --v3.1
	,TBL.TRANSPORTATION_MODE        --v3.1
	,TBL.ORIGIN                     --v3.1
	,TBL.DESTINATION                --v3.1
	,TBL.CARRIER                    --v3.1
	,TBL.FLIGHTVOYAGENUMBER         --v3.1
	,TBL.PICKUP_CITY		--T3.2
	,TBL.PICKUP_PROVINCE	--T3.2
	,TBL.PICKUP_POSTAL		--T3.2
	,TBL.PICKUP_COUNTRY		--T3.2
 	,TBL.TZ_OFFSET_Origin 		--T3.4
    ,TBL.TZ_OFFSET_Destination 	--T3.4
    ,TBL.userId  --CH2.0---
FROM (
	
SELECT
  FTO.GLD_ACCOUNT_MAPPED_KEY,
  FTO.GLD_WAREHOUSE_MAPPED_KEY,
  FTO.CLIENT_SDUK,
  FTO.SOURCE_SYSTEM_KEY,
  FTO.SOURCE_SYSTEM_NAME,
  FTO.TransactionTypeId,
  MA.MilestoneName,
  MA.ActivityCode,
  MA.ActivityName,
  MA.Milestone_Completion_Flag,
  nvl(FTO.UPS_TRANSPORT_INBOUND_ORDER_NUMBER,FTO.UPS_ORDER_NUMBER) AS UPSOrderNumber,
  CASE
    WHEN FTO.IS_INBOUND = 1 THEN FTO.UPS_ORDER_NUMBER
    ELSE NULL
  END UPSASNNumber,
  --date_format(cast(left(FA.localDateTime,len(FA.localDateTime)-6) as timestamp),'yyyy-MM-dd HH:mm:ss.SSS') as MILESTONE_DATE,
  date_format(cast(left(FA.localDateTime,len(FA.localDateTime)-6) as timestamp),'yyyy-MM-dd HH:mm:ss.SSS') as ACTIVITY_DATE,
  nvl(concat(left(right(FA.localDateTime,6),1), try_cast(left(right(FA.localDateTime,5),2) as int) + try_cast(right(FA.localDateTime,2)/60 as decimal(4,2))),0) as TZ_OFFSET_ACTIVITY_DATE, --TBD
  date_format(cast(FA.localDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS  UTC_ACTIVITY_DATE,
  --cast(null as string) as ACTIVITY_COMPLETION_FLAG,
  CASE WHEN localDateTime IS NULL THEN 'N' ELSE 'Y' END ACTIVITY_COMPLETION_FLAG,
  CASE
    WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.PlannedMilestoneDate
    ELSE cast(null as string)
  END as PLANNED_MILESTONE_DATE,
  CASE
    WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN 
    --null --FA.TZ_OFFSET_PLANNED_MILESTONE_DATE TBD
    concat(left(right(FA.PlannedMilestoneDate,6),1), try_cast(left(right(FA.PlannedMilestoneDate,5),2) as int) + try_cast(right(FA.PlannedMilestoneDate,2)/60 as decimal(4,2)))
    ELSE cast(null as decimal(4, 2))
  END as TZ_OFFSET_PLANNED_MILESTONE_DATE,
  CASE
    WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN 
    date_format(cast(FA.PlannedMilestoneDate as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') 
    ELSE cast(null as string)
  END as UTC_PLANNED_MILESTONE_DATE,
  FA.trackingNumber as TRACKING_NUMBER,
  cast(FA.SegmentId as int) as SEGMENT_ID,
  concat(activityLocation_city,",",activityLocation_country) as ACTIVITY_NOTES,
  FA.VendorName as VENDOR_NAME,
  FA.PodSignedBy as PROOF_OF_DELIVERY_NAME,
  FA.carrier_carrierType as CARRIER_TYPE,
  concat(nvl(FA.OrderNumber,''),"||",nvl(cast(SegmentId as int),''),"||",nvl(FA.ActivityID,'')) as LOAD_TRACK_SDUK,
  --cast(null as string) as FTZ_STATUS,
  FA.FtzStatus as FTZ_STATUS,                            --Added
  null as TIME_ZONE,
  'N' AS LOGI_NEXT_FLAG,
  concat(nvl(FA.activityLocation_city,''),',',nvl(FA.activityLocation_country,'')) as PROOF_OF_DELIVERY_LOCATION,
  FA.podSignedOn as PROOF_OF_DELIVERY_DATE_TIME,
  nvl(concat(left(right(FA.PodSignedOn,6),1), try_cast(left(right(FA.PodSignedOn,5),2) as int) + try_cast(right(FA.PodSignedOn,2)/60 as decimal(4,2))),0) as TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME, --TBD
  cast(left(FA.PodSignedOn,len(FA.PodSignedOn)-6) as timestamp) as UTC_PROOF_OF_DELIVERY_DATE_TIME,
  --date_format(cast(PodSignedOn as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_PROOF_OF_DELIVERY_DATE_TIME,
  activityLocation_latitude LATITUDE,
  activityLocation_longitude LONGITUDE,
  0 is_deleted,
  null as CREATION_DATE_KEY, --TBD
  NULL as CREATION_MONTH_KEY, --TBD
  null as DOM_ORDER_NUMBER, --TBD
  --null as SCH_PICKUP_DTM, --TBD
  FA.EstimatedDeparture as SCH_PICKUP_DTM, 
  null as TZ_OFFSET_SCH_PICKUP_DTM, --TBD
  --nvl(concat(left(right(cast(FA.estimatedDeparture as timestamp),6),1), try_cast(left(right(cast(FA.estimatedDeparture as timestamp),5),2) as int) + try_cast(right(cast(FA.estimatedDeparture as timestamp),2)/60 as decimal(4,2))),0) AS TZ_OFFSET_SCH_PICKUP_DTM,
  --null as UTC_SCH_PICKUP_DTM, --TBD
  date_format(cast(FA.EstimatedDeparture as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SCH_PICKUP_DTM,
  --null as ACT_PICKUP_DTM, --TBD
  FA.ActualDeparture as ACT_PICKUP_DTM,
  null as TZ_OFFSET_ACT_PICKUP_DTM, --TBD
  --nvl(concat(left(right(cast(FA.ActualDeparture as timestamp),6),1), try_cast(left(right(cast(FA.ActualDeparture as timestamp),5),2) as int) + try_cast(right(cast(FA.ActualDeparture as timestamp),2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ACT_PICKUP_DTM,
  --null as UTC_ACT_PICKUP_DTM, --TBD
  date_format(cast(FA.ActualDeparture as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ACT_PICKUP_DTM,
  --null as DEPARTURE_STATUS,
  FA.departureStatus as DEPARTURE_STATUS,
  --null as SCH_DROPOFF_DTM,
  FA.EstimatedArrival as SCH_DROPOFF_DTM,
  null as TZ_OFFSET_SCH_DROPOFF_DTM,
  --nvl(concat(left(right(cast(FA.EstimatedArrival as timestamp),6),1), try_cast(left(right(cast(FA.EstimatedArrival as timestamp),5),2) as int) + try_cast(right(cast(FA.EstimatedArrival as timestamp),2)/60 as decimal(4,2))),0) AS TZ_OFFSET_SCH_DROPOFF_DTM,
  --null as UTC_SCH_DROPOFF_DTM,
  date_format(cast(FA.EstimatedArrival as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SCH_DROPOFF_DTM ,
  --null as ACT_DROPOFF_DTM,
  FA.actualArrival as ACT_DROPOFF_DTM,
  null as TZ_OFFSET_ACT_DROPOFF_DTM,
  --nvl(concat(left(right(cast(FA.actualArrival as timestamp),6),1), try_cast(left(right(cast(FA.actualArrival as timestamp),5),2) as int) + try_cast(right(cast(FA.actualArrival as timestamp),2)/60 as decimal(4,2))),0) AS TZ_OFFSET_ACT_DROPOFF_DTM,
  null as UTC_ACT_DROPOFF_DTM,
  --date_format(cast(FA.EstimatedArrival as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SCH_DROPOFF_DTM,
  --null as ARRIVAL_STATUS,
  FA.ArrivalStatus as ARRIVAL_STATUS,
  null as VENDOR_SERVICE_NM,
  null as PICKUP_TIMEZONE_NM,
  null as DROPOFF_TIMEZONE_NM,
  FA.PickupLocationId as PICKUP_LOCATION_ID,
  FA.DropOffLocationId as DROPOFF_LOCATION_ID,
  CASE
    WHEN FA.VendorServiceName = 'pud' THEN 'TRUCK'
    WHEN FA.VendorServiceName in ('air', 'cha') THEN 'FLIGHT'
  END TRANSPORTATION_MODE,  --TBD VENDOR_TYPE_CD
  Origin ORIGIN,
  Destination DESTINATION,
  --'' as MasterBill,
  CONCAT_WS(
    ' ',
    FA.VendorName,
    FA.VendorServiceName
  ) CARRIER,
 -- CONCAT_WS(' ', FA.VendorName, FA.VendorServiceName) FLIGHTVOYAGENUMBER,
  FA.FlightVoyageNumber as FlightVoyageNumber,                       --Added
  --  '' as IsEcFlag,                               --Added
  --FA.VendorName as VendorName,                --Added
  --FA.VendorServiceName as VendorServiceName,   -Added
  --FA.FlightVoyageNumber as FlightVoyageNumber,  --Added
  null as PICKUP_CITY,
  null as PICKUP_PROVINCE,
  null as PICKUP_POSTAL,
  null as PICKUP_COUNTRY,
  null as TZ_OFFSET_Origin,
  null as TZ_OFFSET_Destination,
  '' as userId
FROM
  fact_order FTO
  INNER JOIN sc360_uat.bronze_partner.partner_milestone_activity FA ON FA.shipmentNumber = FTO.UPS_ORDER_NUMBER  AND FTO.SOURCE_SYSTEM_KEY = FA.partnerId
  left join sc360_uat.sc360_metadata.map_milestone_activity ma on lower(ma.ActivityName) = lower(FA.activityID) and ma.SOURCE_SYSTEM_KEY = FA.partnerId 
        
    UNION ALL  --v1.2 start 
Select
  GLD_ACCOUNT_MAPPED_KEY,
  GLD_WAREHOUSE_MAPPED_KEY,
  CLIENT_SDUK,
  SOURCE_SYSTEM_KEY,
  SOURCE_SYSTEM_NAME,
  TransactionTypeId,
  MilestoneName,
  ActivityCode,
  ActivityName,
  Milestone_Completion_Flag,
  UPSOrderNumber,
  UPSASNNumber,
  ACTIVITY_DATE,
  TZ_OFFSET_ACTIVITY_DATE,
  UTC_ACTIVITY_DATE,
  ACTIVITY_COMPLETION_FLAG,
  PLANNED_MILESTONE_DATE,
  TZ_OFFSET_PLANNED_MILESTONE_DATE,
  UTC_PLANNED_MILESTONE_DATE,
  TRACKING_NUMBER,
  SEGMENT_ID,
  ACTIVITY_NOTES,
  VENDOR_NAME,
  PROOF_OF_DELIVERY_NAME,
  CARRIER_TYPE,
  LOAD_TRACK_SDUK,
  FTZ_STATUS,
  TIME_ZONE,
  LOGI_NEXT_FLAG,
  PROOF_OF_DELIVERY_LOCATION,
  PROOF_OF_DELIVERY_DATE_TIME,
  TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,
  UTC_PROOF_OF_DELIVERY_DATE_TIME,
  LATITUDE,
  LONGITUDE,
  is_deleted,
  CREATION_DATE_KEY,
  CREATION_MONTH_KEY,
  DOM_ORDER_NUMBER,
  SCH_PICKUP_DTM,
  TZ_OFFSET_SCH_PICKUP_DTM,
  UTC_SCH_PICKUP_DTM,
  ACT_PICKUP_DTM,
  TZ_OFFSET_ACT_PICKUP_DTM,
  UTC_ACT_PICKUP_DTM,
  DEPARTURE_STATUS,
  SCH_DROPOFF_DTM,
  TZ_OFFSET_SCH_DROPOFF_DTM,
  UTC_SCH_DROPOFF_DTM,
  ACT_DROPOFF_DTM,
  TZ_OFFSET_ACT_DROPOFF_DTM,
  UTC_ACT_DROPOFF_DTM,
  ARRIVAL_STATUS,
  VENDOR_SERVICE_NM,
  PICKUP_TIMEZONE_NM,
  DROPOFF_TIMEZONE_NM,
  PICKUP_LOCATION_ID,
  DROPOFF_LOCATION_ID,
  TRANSPORTATION_MODE,
  ORIGIN,
  DESTINATION,
  CARRIER,
  FLIGHTVOYAGENUMBER,
  PICKUP_CITY,
  PICKUP_PROVINCE,
  PICKUP_POSTAL,
  PICKUP_COUNTRY,
  TZ_OFFSET_Origin,
  TZ_OFFSET_Destination,
  userId
from
  (
    SELECT
      FTO.GLD_ACCOUNT_MAPPED_KEY,
      FTO.GLD_WAREHOUSE_MAPPED_KEY,
      FTO.CLIENT_SDUK,
      FTO.SOURCE_SYSTEM_KEY,
      FTO.SOURCE_SYSTEM_NAME,
      FTO.TransactionTypeId,
      MA.MilestoneName,
      MA.ActivityCode,
      MA.ActivityName,
      FA.ACTIVITY_STATUS,
      MA.Milestone_Completion_Flag,
      FTO.UPS_ORDER_NUMBER AS UPSOrderNumber,
      CASE
        WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER
        ELSE NULL
      END UPSASNNumber,
      FA.ACTIVITY_DATE,
      FA.TZ_OFFSET_ACTIVITY_DATE,
      FA.UTC_ACTIVITY_DATE,
      FA.ACTIVITY_COMPLETION_FLAG,
      FA.PLANNED_MILESTONE_DATE,
      FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,
      FA.UTC_PLANNED_MILESTONE_DATE,
      FA.TRACKING_NUMBER,
      FA.SEGMENT_ID,
      FA.ACTIVITY_NOTES,
      FA.VENDOR_NAME,
      FA.PROOF_OF_DELIVERY_NAME,
      FA.CARRIER_TYPE,
      FA.LOAD_TRACK_SDUK,
      FA.FTZ_STATUS,
      FA.TIME_ZONE,
      FA.LOGI_NEXT_FLAG,
      FA.PROOF_OF_DELIVERY_LOCATION,
      FA.PROOF_OF_DELIVERY_DATE_TIME,
      FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,
      FA.UTC_PROOF_OF_DELIVERY_DATE_TIME,
      CASE
        WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE
        ELSE cast(null as string)
      END LATITUDE,
      CASE
        WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE
        ELSE cast(null as string)
      END LONGITUDE,
      CASE
        WHEN FA.SOURCE_SYSTEM_KEY IN ('1011', '1022')
        and UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (
          PARTITION BY FA.UPS_WMS_ORDER_NUMBER
          ORDER BY
            FA.SOURCE_SYSTEM_KEY DESC
        )
        ELSE 0
      END AS R,
      greatest(fto.is_deleted, FA.is_deleted) is_deleted,
      FA.CREATION_DATE_KEY,
      FA.CREATION_MONTH_KEY,
      FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER,
      FA.SCH_PICKUP_DTM,
      FA.TZ_OFFSET_SCH_PICKUP_DTM,
      FA.UTC_SCH_PICKUP_DTM,
      FA.ACT_PICKUP_DTM,
      FA.TZ_OFFSET_ACT_PICKUP_DTM,
      FA.UTC_ACT_PICKUP_DTM,
      FA.DEPARTURE_STATUS,
      FA.SCH_DROPOFF_DTM,
      FA.TZ_OFFSET_SCH_DROPOFF_DTM,
      FA.UTC_SCH_DROPOFF_DTM,
      FA.ACT_DROPOFF_DTM,
      FA.TZ_OFFSET_ACT_DROPOFF_DTM,
      FA.UTC_ACT_DROPOFF_DTM,
      FA.ARRIVAL_STATUS,
      FA.VENDOR_SERVICE_NM,
      FA.PICKUP_TIMEZONE_NM,
      FA.DROPOFF_TIMEZONE_NM,
      FA.PICKUP_LOCATION_ID,
      FA.DROPOFF_LOCATION_ID,CASE
        WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK'
        WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT'
      END TRANSPORTATION_MODE,
      NVL(
        FA.PICKUP_LOCATION_NM,
        concat_ws(
          ' ',
          FA.PICKUP_STREET,
          FA.PICKUP_SUITE,
          FA.PICKUP_CITY,
          FA.PICKUP_PROVINCE,
          FA.PICKUP_POSTAL,
          FA.PICKUP_COUNTRY
        )
      ) ORIGIN,
      NVL(
        FA.DROPOFF_LOCATION_NM,
        concat_ws(
          ' ',
          FA.DROPOFF_STREET,
          FA.DROPOFF_SUITE,
          FA.DROPOFF_CITY,
          FA.DROPOFF_PROVINCE,
          FA.DROPOFF_POSTAL,
          FA.DROPOFF_COUNTRY
        )
      ) DESTINATION,
      CONCAT_WS(
        ' ',
        FA.VENDOR_NAME,
        FA.VENDOR_SERVICE_NM,
        FA.VENDOR_CD,
        FA.VENDOR_REFERENCE
      ) CARRIER,
      CONCAT_WS(' ', FA.VENDOR_CD, FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER,
      FA.PICKUP_CITY,
      FA.PICKUP_PROVINCE,
      FA.PICKUP_POSTAL,
      FA.PICKUP_COUNTRY,
      FTO.TZ_OFFSET_Origin,
      FTO.TZ_OFFSET_Destination,
      FA.userId
    FROM
      fact_order FTO
      inner join sc360_uat.sc360_silver.fact_milestone_activity FA on (
        FTO.UPS_TRANSPORT_ORDER_NUMBER = FA.UPS_ORDER_NUMBER
        and FA.SOURCE_SYSTEM_KEY = 1011 
      )
      left join sc360_uat.sc360_silver.dim_customer c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK
      and c.SOURCE_SYSTEM_KEY = 1011
      LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MA on lower(FA.ACTIVITY_CODE) = lower(MA.ActivityCode)
      AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
    where
      FA.SOURCE_SYSTEM_KEY = 1011
      AND FTO.SOURCE_SYSTEM_KEY <> 1011
      AND (
        FA.ACTIVITY_DATE between case
          when date('2024-01-01') = '1900-01-01' then current_date
          else date('2024-01-01')
        end - 90 --{days_back}
        and case
          when date('2024-01-01') = '1900-01-01' then current_date
          else date('2024-01-01')
        end + 90 --{days_back}
        or FA.ACTIVITY_DATE = case
          when date('2024-01-01') = '1900-01-01' then '1900-01-01 00:00:00'
          else null
        end
      )
  ) temp
where
  temp.R in ('1', '0')

	) TBL
LEFT JOIN sc360_uat.sc360_metadata.map_transactiontype_milestone TM ON TBL.SOURCE_SYSTEM_KEY = TM.SOURCE_SYSTEM_KEY
	AND lower(TBL.MilestoneName) = lower(TM.MilestoneName)
GROUP BY TBL.SOURCE_SYSTEM_KEY
	,TBL.SOURCE_SYSTEM_NAME
	,TBL.GLD_ACCOUNT_MAPPED_KEY
	,TBL.GLD_WAREHOUSE_MAPPED_KEY
  ,TBL.CLIENT_SDUK -- T2.2                                                     
	,TBL.UPSOrderNumber
	,TBL.UPSASNNumber
	,TBL.TRACKING_NUMBER
	,TBL.TransactionTypeId
	,TM.MilestoneName
  ,TM.TransactionTypeName
	,TBL.ActivityName
	,TBL.ACTIVITY_DATE
	,TBL.TZ_OFFSET_ACTIVITY_DATE -- T3.3
	,TBL.UTC_ACTIVITY_DATE -- T3.3
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END
	,TBL.PLANNED_MILESTONE_DATE
	,TBL.TZ_OFFSET_PLANNED_MILESTONE_DATE -- T3.3
	,TBL.UTC_PLANNED_MILESTONE_DATE  -- T3.3
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN ACTIVITY_DATE
		END
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN UTC_ACTIVITY_DATE
		END
	,CASE 
		WHEN TBL.Milestone_Completion_Flag <> 'Y'
			THEN 'N'
		ELSE TBL.Milestone_Completion_Flag
		END
	,TM.MilestoneOrder
	,TBL.SEGMENT_ID
	,TBL.ACTIVITY_NOTES
	,TBL.VENDOR_NAME
	,TBL.PROOF_OF_DELIVERY_NAME
	,TBL.CARRIER_TYPE
	,TBL.LOAD_TRACK_SDUK
	,TBL.ActivityCode
	,TBL.FTZ_STATUS
	,TBL.TIME_ZONE
	,TBL.LOGI_NEXT_FLAG
	,TBL.PROOF_OF_DELIVERY_LOCATION
	,TBL.PROOF_OF_DELIVERY_DATE_TIME
	,TBL.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
	,TBL.UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,tbl.CREATION_MONTH_KEY
    ,TBL.DOM_ORDER_NUMBER --T1.0
    ,TBL.SCH_PICKUP_DTM           --v3.1
    ,TBL.TZ_OFFSET_SCH_PICKUP_DTM  -- T3.3
    ,TBL.UTC_SCH_PICKUP_DTM  -- T3.3
	,TBL.ACT_PICKUP_DTM           --v3.1
	,TBL.TZ_OFFSET_ACT_PICKUP_DTM   -- T3.3
	,TBL.UTC_ACT_PICKUP_DTM   -- T3.3
	,TBL.DEPARTURE_STATUS         --v3.1
	,TBL.SCH_DROPOFF_DTM          --v3.1
	,TBL.TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
	,TBL.UTC_SCH_DROPOFF_DTM -- T3.3
	,TBL.ACT_DROPOFF_DTM          --v3.1
	,TBL.TZ_OFFSET_ACT_DROPOFF_DTM  -- T3.3
	,TBL.UTC_ACT_DROPOFF_DTM   -- T3.3
	,TBL.ARRIVAL_STATUS           --v3.1
	,TBL.VENDOR_SERVICE_NM        --v3.1
	,TBL.PICKUP_TIMEZONE_NM       --v3.1
	,TBL.DROPOFF_TIMEZONE_NM      --v3.1
	,TBL.PICKUP_LOCATION_ID       --v3.1
	,TBL.DROPOFF_LOCATION_ID      --v3.1
	,TBL.TRANSPORTATION_MODE      --v3.1
	,TBL.ORIGIN                   --v3.1
	,TBL.DESTINATION              --v3.1
	,TBL.CARRIER                  --v3.1
	,TBL.FLIGHTVOYAGENUMBER       --v3.1
	,TBL.PICKUP_CITY		--T3.2
	,TBL.PICKUP_PROVINCE	--T3.2
	,TBL.PICKUP_POSTAL		--T3.2
	,TBL.PICKUP_COUNTRY		--T3.2
	,TBL.TZ_OFFSET_Origin 		--T3.4
    ,TBL.TZ_OFFSET_Destination 	--T3.4
    ,TBL.userId  --CH2.0---
)

,MAX_Milestone_tv
AS
(
SELECT  UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MilestoneOrder          
FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG   
where ActivityDate is not null and ActivityDate >=current_date - 90
GROUP BY UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK
)

,Current_MAX_Milestone as
(
SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,

MIN(UTC_ActivityDate) AS UTC_ActivityDate  -- T3.3
,MAX(MilestoneOrder) AS MilestoneOrder      
FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG         
WHERE MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90

GROUP BY UPSOrderNumber, SourceSystemKey, AccountId,CLIENT_SDUK
),
Current_Milestone as
(    
SELECT    
NVL(CMA.UPSOrderNumber,MM.UPSOrderNumber) UPSOrderNumber, MM.SourceSystemKey,MM.AccountId,MM.CLIENT_SDUK,  
ActivityDate,UTC_ActivityDate,-- Timezone  
CASE WHEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder) = MM.MilestoneOrder   
	 THEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder)   
	 ELSE CMA.MilestoneOrder+1 END MilestoneOrder        
FROM MAX_Milestone_tv MM       
LEFT JOIN Current_MAX_Milestone CMA      
ON MM.UPSOrderNumber = CMA.UPSOrderNumber AND MM.SourceSystemKey = CMA.SourceSystemKey AND MM.AccountId = CMA.AccountId 

)
,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1
AS 
(
select SO.SourceSystemKey
        ,SO.SourceSystemName
        ,SO.AccountId
        ,SO.CLIENT_SDUK                                         
        ,SO.FacilityId
        ,SO.UPSOrderNumber
        ,SO.UPSASNNumber
        ,SO.TrackingNumber
        ,SO.TransactionTypeId
        ,SO.MilestoneId
        ,SO.TransactionTypeName
        ,SO.MilestoneName
        ,SO.ActivityId
        ,SO.ActivityName
        --,SO.ACTIVITY_STATUS
        ,SO.ActivityDate
        ,SO.TZ_OFFSET_ActivityDate  -- T3.3
        ,SO.UTC_ActivityDate  -- -- T3.3
        ,SO.ActivityCompletionFlag
        ,SO.PlannedMilestoneDate
        ,SO.TZ_OFFSET_PlannedMilestoneDate  -- T3.3
        ,SO.UTC_PlannedMilestoneDate -- T3.3
        ,SO.MilestoneDate
        ,SO.TZ_OFFSET_MilestoneDate  -- T3.3
        ,SO.UTC_MilestoneDate  -- T3.3
        ,SO.MilestoneCompletionFlag
        ,SO.MilestoneOrder
        ,case WHEN CM.UPSOrderNumber is not null THEN 'Y' END as CurrentMilestoneFlag
        ,SO.SEGMENT_ID
        ,SO.ACTIVITY_NOTES
        ,SO.VENDOR_NAME
        ,SO.PROOF_OF_DELIVERY_NAME
        ,SO.CARRIER_TYPE
        ,SO.P_Flag
        ,SO.LOAD_TRACK_SDUK
        ,SO.ActivityCode
        ,SO.FTZ_STATUS
        ,SO.TimeZone
        ,SO.LOGI_NEXT_FLAG
        ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
        ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
        ,SO.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
        ,SO.UTC_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
        ,SO.LATITUDE --UPSGLD-14945
        ,SO.LONGITUDE --UPSGLD-14945
        ,SO.is_deleted
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.DOM_ORDER_NUMBER --T1.0
        ,SO.SCH_PICKUP_DTM            --v3.1
        ,SO.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
        ,SO.UTC_SCH_PICKUP_DTM 		--T3.3
		,SO.ACT_PICKUP_DTM            --v3.1
		,SO.TZ_OFFSET_ACT_PICKUP_DTM   --T3.3
		,SO.UTC_ACT_PICKUP_DTM --T3.3
		,SO.DEPARTURE_STATUS          --v3.1
		,SO.SCH_DROPOFF_DTM           --v3.1
		,SO.TZ_OFFSET_SCH_DROPOFF_DTM -- T3.3
		,SO.UTC_SCH_DROPOFF_DTM  -- T3.3
		,SO.ACT_DROPOFF_DTM           --v3.1
		,SO.TZ_OFFSET_ACT_DROPOFF_DTM   -- T3.3
		,SO.UTC_ACT_DROPOFF_DTM  -- T3.3
		,SO.ARRIVAL_STATUS            --v3.1
		,SO.VENDOR_SERVICE_NM         --v3.1
		,SO.PICKUP_TIMEZONE_NM        --v3.1
		,SO.DROPOFF_TIMEZONE_NM       --v3.1
		,SO.PICKUP_LOCATION_ID        --v3.1
		,SO.DROPOFF_LOCATION_ID       --v3.1
		,SO.TRANSPORTATION_MODE       --v3.1
		,SO.ORIGIN                    --v3.1
		,SO.DESTINATION               --v3.1
		,SO.CARRIER                   --v3.1
		,SO.FLIGHTVOYAGENUMBER        --v3.1
		,SO.PICKUP_CITY			--T3.2
		,SO.PICKUP_PROVINCE		--T3.2
		,SO.PICKUP_POSTAL		--T3.2
		,SO.PICKUP_COUNTRY		--T3.2
		,SO.TZ_OFFSET_Origin 		--T3.4
    	,SO.TZ_OFFSET_Destination 	--T3.4
        ,SO.userId  --CH2.0---
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG SO        
        LEFT JOIN Current_Milestone CM      
            ON SO.UPSOrderNumber = CM.UPSOrderNumber    
            AND SO.MilestoneOrder = CM.MilestoneOrder
            AND SO.SourceSystemKey = CM.SourceSystemKey
            AND SO.AccountId = CM.AccountId
            AND CASE WHEN SO.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  THEN SO.CLIENT_SDUK = CM.CLIENT_SDUK ELSE TRUE END ) --T2.2 --c2.0
,exclude_temp 
as
( 
SELECT distinct UPSOrderNumber,SourceSystemKey, AccountId,CLIENT_SDUK
  FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 
  WHERE  CurrentMilestoneFlag = 'Y' and ActivityDate is null
)
, carrier
as
(
select
  fto.Ups_Order_Number UPSOrderNumber,
  fto.Source_System_Key SourceSystemKey,
  fto.is_inbound,
  FTO.CLIENT_SDUK, -- T2.2  
  max(fto.DP_SERVICELINE_KEY) as DP_SERVICELINE_KEY,
  array_sort(collect_set(
    named_struct(
      'carrierCode',
      CASE WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.CARRIER_CODE,'') <> '' THEN FTO.CARRIER_CODE
      ELSE fto.CARRIER_CARRIER_CODE END,
      'CarrierName',
      CASE
        WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.CARRIER_CODE,'') <> '' THEN FTO.CARRIER_CODE
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN FTO.local_CARRIERNAME
        ELSE FTO.CARRIER_CARRIER_NAME
      END,
      'shipmentServiceLevel',
      FTO.CARRIER_LEVEL_OF_SERVICE_CODE,
      -- CASE
      --   WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.LEVEL_OF_SERVICE_CODE,'') <> '' THEN FTO.LEVEL_OF_SERVICE_CODE
      --   WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
      --   WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
      --     '-',
      --     RIGHT(FTO.local_SERVICELEVELNAME, 7),
      --     FTO.service_SERVICE_NAME
      --   )
      --   ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
      -- END,
      'shipmentServiceLevelCode',
      CASE
        WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.LEVEL_OF_SERVICE_CODE,'') <> '' THEN FTO.LEVEL_OF_SERVICE_CODE
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
          '-',
          FTO.local_SERVICELEVELNAME,
          FTO.service_SERVICE_NAME
        )
        ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
      END,
      'Account_number',
      fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER
    )
  )) AS CarrierServiceDetails
from
  fact_order fto
group by
  fto.UPS_Order_Number,
  fto.Source_System_Key,
  fto.is_inbound,
  fto.CLIENT_SDUK -- T2.2
),
----T1.0 start
FINAL AS (
 select 
     --md5(concat_ws(',',SO.SourceSystemKey,SO.AccountId,SO.UPSOrderNumber,SO.ActivityCode,SO.TransactionTypeId,SO.ActivityDate))  AS id
     md5(concat_ws(',',SO.SourceSystemKey,SO.AccountId,SO.UPSOrderNumber,SO.ActivityCode,SO.TransactionTypeId,SO.ActivityDate,SO.LOAD_TRACK_SDUK))  AS id
         ,SO.UPSOrderNumber as UpsOrderNumber
         ,SO.SourceSystemKey
         ,SO.SourceSystemName
        ,ca.is_inbound
        ,ca.DP_SERVICELINE_KEY
        ,SO.AccountId
        ,SO.CLIENT_SDUK   --T2.2            
        ,SO.FacilityId
        ,SO.MilestoneOrder
        ,SO.MilestoneName
        ,case when (SO.ActivityDate is null and SO.ActivityCode='VT0' and SO.SourceSystemKey =1013) then 'N' else SO.MilestoneCompletionFlag end as MilestoneCompletionFlag  --c3.1
        ,date_format(SO.MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') MilestoneDate
        ,SO.TZ_OFFSET_MilestoneDate  -- T3.3
        ,date_format(SO.UTC_MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_MilestoneDate -- T3.3
        ,SO.ActivityCode
        ,SO.ActivityName
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') ActivityDate
        ,SO.TZ_OFFSET_ActivityDate AS TZ_OFFSET_ActivityDate  -- T3.3
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_ActivityDate  -- T3.3
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd') ActivityDateShort
        ,SO.TZ_OFFSET_ActivityDate AS TZ_OFFSET_ActivityDateShort  -- T3.3
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd') UTC_ActivityDateShort   -- T3.3
        ,SO.ACTIVITY_NOTES
        ,SO.ActivityCompletionFlag
        ,SO.CARRIER_TYPE
        ,SO.FTZ_STATUS as FTZStatus
        ,SO.LOGI_NEXT_FLAG
        ,SO.PROOF_OF_DELIVERY_NAME
        ,date_format(SO.PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') PlannedMilestoneDate
        ,SO.TZ_OFFSET_PlannedMilestoneDate  -- T3.3
        ,date_format(SO.UTC_PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_PlannedMilestoneDate -- T3.3
        ,SO.SEGMENT_ID
        ,SO.TimeZone
        ,SO.TrackingNumber
        ,SO.UPSASNNumber
        ,SO.VENDOR_NAME
        ,SO.TransactionTypeId
        ,SO.TransactionTypeName
        ,SO.LOAD_TRACK_SDUK
        ,ca.CarrierServiceDetails
        ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
        ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
        ,SO.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
        ,SO.UTC_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
        ,SO.LATITUDE --UPSGLD-14945
        ,SO.LONGITUDE --UPSGLD-14945
        ,SO.userId  --CH2.0---
        -----cosmos columns ends here---------------------
        ,cast(null as string) Source_Activity_Code
        ,cast(null as string) Source_Activity_Name
        ,SO.MilestoneId
        ,SO.ActivityId
        ,case WHEN (EX.UPSOrderNumber is null and MM.UPSOrderNumber is not null) THEN 'Y' 
              ELSE SO.CurrentMilestoneFlag 
         END as CurrentMilestoneFlag
        ,SO.P_Flag
        ,case when (SO.ActivityCode not like 'VT%' and SO.ActivityDate is null) then 1 else so.is_deleted end as is_deleted  --c3.1
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.DOM_ORDER_NUMBER as DOM_ORDER_NO
        ,SO.SCH_PICKUP_DTM estimatedDeparture                              --v3.1
        ,SO.TZ_OFFSET_SCH_PICKUP_DTM TZ_OFFSET_estimatedDeparture   -- T3.3
        ,SO.UTC_SCH_PICKUP_DTM UTC_estimatedDeparture   -- T3.3
		,SO.ACT_PICKUP_DTM actualDeparture                                 --v3.1
		,SO.TZ_OFFSET_ACT_PICKUP_DTM TZ_OFFSET_actualDeparture   -- T3.3
		,SO.UTC_ACT_PICKUP_DTM UTC_actualDeparture 	-- T3.3
		,SO.DEPARTURE_STATUS departureStatus                               --v3.1
		,SO.SCH_DROPOFF_DTM estimatedArrival                               --v3.1
		,SO.TZ_OFFSET_SCH_DROPOFF_DTM TZ_OFFSET_estimatedArrival --T3.3
		,SO.UTC_SCH_DROPOFF_DTM UTC_estimatedArrival  -- T3.3
		,SO.ACT_DROPOFF_DTM actualArrival                                  --v3.1
		,SO.TZ_OFFSET_ACT_DROPOFF_DTM TZ_OFFSET_actualArrival  --T3.3
		,SO.UTC_ACT_DROPOFF_DTM UTC_actualArrival  -- T3.3
		,SO.ARRIVAL_STATUS arrivalStatus                                   --v3.1
		,SO.VENDOR_SERVICE_NM                                              --v3.1
		,SO.PICKUP_TIMEZONE_NM                                             --v3.1
		,SO.DROPOFF_TIMEZONE_NM                                            --v3.1
		,SO.PICKUP_LOCATION_ID                                             --v3.1
		,SO.DROPOFF_LOCATION_ID                                            --v3.1
		,SO.TRANSPORTATION_MODE transportationMode                         --v3.1
		,SO.ORIGIN                                                         --v3.1
		,SO.DESTINATION                                                    --v3.1
		,SO.CARRIER                                                        --v3.1
		,SO.FLIGHTVOYAGENUMBER                                             --v3.1
		,CASE WHEN SO.SourceSystemKey = 1013 THEN 1 ELSE 0 END IS_EC_FLAG  --v3.1
		,SO.PICKUP_CITY			--T3.2
		,SO.PICKUP_PROVINCE		--T3.2
		,SO.PICKUP_POSTAL		--T3.2
		,SO.PICKUP_COUNTRY		--T3.2
		,SO.TZ_OFFSET_Origin 		--T3.4
    	,SO.TZ_OFFSET_Destination 	--T3.4
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 SO
        LEFT JOIN exclude_temp EX
            ON (  SO.UPSOrderNumber = EX.UPSOrderNumber    
                 AND SO.SourceSystemKey = EX.SourceSystemKey
                 AND SO.AccountId = EX.AccountId )
        LEFT JOIN MAX_Milestone_tv MM      
            ON
          ( SO.UPSOrderNumber = MM.UPSOrderNumber    
            AND SO.MilestoneOrder = MM.MilestoneOrder
            AND SO.SourceSystemKey = MM.SourceSystemKey
            AND SO.AccountId = MM.AccountId
           ) 
         left join carrier ca
         ON so.UPSOrderNumber = ca.UPSOrderNumber 
	AND so.SourceSystemKey = ca.SourceSystemKey
                                 
  ),
  final_parameterized(
  SELECT * FROM FINAL                 
	    )
      select * from  final_parameterized  where sourcesystemkey in {source_system_key}
""".format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key)) #T2.2
    logger.info("query : " + query)
    return(query)    

# COMMAND ----------

gold_db='sc360_uat.sc360_gold_partner'

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'digital_summary_milestone_activity'
    target_table = f'{schema}.{table_name}'
    source=  f'{hwm_reference}' 
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_milestone_activity' ####Notebook name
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
        spark.sql(get_delta_silver(hwm,days_back,source_system_key))
        spark.sql(get_delta(hwm,days_back,source_system_key))
        spark.sql(get_fto(hwm,days_back,source_system_key))

        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        # if hwm!='1900-01-01 00:00:00':

        #     delta.cache() #PS1.1
        #     delta.createOrReplaceTempView("delta") #PS1.1

        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key)) #T2.2
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
        #         return
        #     unique_partitions = partition_key_string(part_df,'["Source_system_key","CREATION_DATE_KEY"]')
        #     unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey","CREATION_DATE_KEY"]')
        #     unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        #     part_key = unique_partitions.replace('t.','')
        # else:
        #     delta.createOrReplaceTempView("delta") #PS1.1
        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key)) #T2.2
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
        #         return
        #     unique_partitions=partition_key_string(part_df,'["Source_system_key"]')
        #     unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
        #     part_key = unique_partitions.replace('t.','')
        # logger.info(f'part_key: {part_key}')   #v3.0
        ##################################################################################################
        part_key = ''

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)#T2.2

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
        primary_keys = ['id']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = ''
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')  #v3.0
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')
        # src_df.display()

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        # Audit success
        audit_result['status'] = 'success'
        purge_clause = f"sourcesystemkey in {source_system_key} and ActivityDate < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)  
                      
        logger.info('Process finished successfully.')
        
        #optimize
        # optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}") #c3.0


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
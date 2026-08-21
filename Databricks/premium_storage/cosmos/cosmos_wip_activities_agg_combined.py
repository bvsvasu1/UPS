# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC </br> v0.2  added softeon specific changes for apac,eu,swaroski and birkstone  Murugesha M CW000003359 
# MAGIC </br> v0.3 Sanjiv CW000003530 - removed dl_update_timestamp criteria from get_delta_query to avoid is_deleted = 1 records
# MAGIC </br> v0.4  added softeon specific changes to get LTL   CW000003359
# MAGIC </br> vT1.0  Fix for defect-UPSGLD-30102 to handle blank values  Sanjiv CW000003359
# MAGIC </br> vT1.1  Avoiding the 1027 records in WIP Activities Agg  Sanjiv CW000003359
# MAGIC </br> vT1.2  Removing slowlane dependency for transportation data in WIP Activities Agg Murugesha M CW000003329
# MAGIC </br> vT1.3  Added source system key as partition Ruby CW000003698
# MAGIC </br> vT1.4  Softeon Postsales - Ruby
# MAGIC </br> vT1.5 Parameterizing source system key - Ruby
# MAGIC <br> PS1.2 Adding ttl logic - Shweta Suman - CW000005747
# MAGIC <br> c1.2 is_deleted logic change - Nandhini S
# MAGIC <br> c1.1 Added UpsOrderNumber_list column - Nilesh
# MAGIC <br> vT1.6 Timezone Changes  -- Sourav
# MAGIC </br> c1.3  logic change for 99166 defect - Nandhini S
# MAGIC </br> c1.4 Added AccountRegion,AccountType,AccountNumber &AccountName for customer onboarding -Saikumar
# MAGIC

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../includes/common_udfs"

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

# DBTITLE 1,Cosmos connection
#Cosmos connection
cosmosContainerName = "wip_activities_agg"

cfg = {
  "spark.cosmos.accountEndpoint" : cosmosEndpoint,
  "spark.cosmos.accountKey" : cosmosMasterKey,
  "spark.cosmos.database" : cosmosDatabaseName,
  "spark.cosmos.container" : cosmosContainerName
}



# COMMAND ----------

# DBTITLE 1,Parameters
"""
Global Parameters
"""

dbutils.widgets.text("cosmos_wip_activities_agg_override_hwm", "","")
dbutils.widgets.get("cosmos_wip_activities_agg_override_hwm")
override_hwm = getArgument("cosmos_wip_activities_agg_override_hwm").strip()
logger.debug("cosmos_wip_activities_agg_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

#T1.5 start 
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("hwm_reference", "","")
dbutils.widgets.get("hwm_reference")
hwm_reference = getArgument("hwm_reference").strip()
logger.debug("hwm_reference: " + hwm_reference)
#T1.5 end

# COMMAND ----------

def get_delta_query(hwm):
    logger.debug("hwm: " + str(hwm))
    query ="""
        create or replace temp view temp_fact_orders 
        as
          select * from {fact_order} o where  
              -- o.dl_update_timestamp>='{hwm}'  AND  --v0.3
              o.ORDER_PLACED_DATE >= case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back}
            AND  o.onboarded_customer_flag = 1
            AND NOT (
            NVL(o.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
            AND o.SOURCE_SYSTEM_KEY = 1002
            )
            AND o.SOURCE_SYSTEM_KEY not in ( 1027 )---T1.1
        """.format(**source_tables,hwm=hwm,days_back=days_back)
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""select distinct o.Source_system_key as SourceSystemKey
                FROM {fact_order} o
                join temp_fact_orders d on o.source_system_key = d.source_system_key and o.ups_order_Number = d.ups_order_Number
                where (o.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  o.ORDER_PLACED_DATE is null end
         ) and o.Source_system_key in {source_system_key}
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)
     # T1.3

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,source_system_key,part_key=None):
    query ="""
    WITH
fact_Transportation_tv
as 
(
  select * from (select *,CASE WHEN SOURCE_SYSTEM_KEY IN ('1011','1022') AND UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (PARTITION BY UPS_WMS_ORDER_NUMBER ORDER BY SOURCE_SYSTEM_KEY DESC) ELSE 0  END AS R from {fact_transportation}) A where
A.R IN ('1','0')
), Milestone_Activity  
  as
  (
  SELECT SourceSystemKey
	,AccountId
	,UPSOrderNumber
    ,client_sduk --vT1.4
	,MIN(case when CurrentMilestoneFlag = 'Y' then MilestoneOrder else null end) AS MilestoneOrder
	,MAX(case when ActivityName = 'Booking Created' then ActivityDate else null end) AS ShipmentBookedDate 
	,MAX(case when ActivityCode IN ('AG','AB','AA','071') then ActivityDate else null end) AS ShipmentEstimatedDeliveryDate --changelog,  --change log sprint 56
	,MAX(case when ActivityCode in ('D','D1','D9','DELIVER','155')  then ActivityDate else null end) AS ShipmentActualDeliveryDate --changelog, --change log sprint 56
    ,MAX(case when ActivityCode IN ('AF') then ActivityDate else null end) AS ShipmentActualpickupDatetime    --change log sprint 56 
FROM {digital_summary_milestone_activity}
WHERE SOURCESYSTEMKEY != 1027  ---T1.1
GROUP BY SourceSystemKey
	,AccountId
	,UPSOrderNumber
    ,client_sduk --vT1.4 
 )
,
Milestone  
  as
(
SELECT SMA.SourceSystemKey,SMA.AccountId,SMA.UPSOrderNumber
,SMA.client_sduk --T1.4
, MAX(SMA.MilestoneName) CurrentMilestoneName, MAX(SMA.MilestoneDate) CurrentMilestoneDate       
     
FROM Milestone_Activity MA      
INNER JOIN {digital_summary_milestone_activity}  SMA       
ON MA.SourceSystemKey = SMA.SourceSystemKey AND MA.AccountId = SMA.AccountId     
   AND MA.UPSOrderNumber = SMA.UPSOrderNumber  AND MA.MilestoneOrder = SMA.MilestoneOrder
   AND CASE when MA.SourceSystemKey = 1028 then MA.client_sduk = SMA.client_sduk else true end --vT1.4                                 
GROUP BY SMA.SourceSystemKey,SMA.AccountId,SMA.UPSOrderNumber
,SMA.client_sduk                
)
,
 DetailActivity
as 
(
      SELECT
        MA.ActivityDate,
        O.UPS_ORDER_NUMBER UPSOrderNumber,
        O.SOURCE_SYSTEM_KEY SourceSystemKey,
        O.client_sduk, --vT1.4
        MA.ActivityName,
        RANK() OVER (
          PARTITION BY O.UPS_Order_Number,
          O.Source_System_Key
          ORDER BY            
             --MA.MilestoneOrder DESC, --c1.3
             MA.ActivityDate DESC
        ) AS Activity_Rank

      FROM
        temp_fact_orders O
        INNER JOIN {digital_summary_milestone_activity} MA ON O.UPS_Order_Number = MA.UPSOrderNumber
        AND O.Source_System_Key = MA.SourceSystemKey
        AND CASE when O.Source_System_Key = 1028 then O.client_sduk = MA.client_sduk else true end --vT1.4
      WHERE
        O.IS_INBOUND = 0
        AND MA.CurrentMilestoneFlag = 'Y'
        AND NVL(O.ORDER_CANCELLED_FLAG, 'N') = 'N'
),
DigitalSummaryOrders as 
(
  SELECT
    O.UPS_ORDER_NUMBER UPSOrderNumber,
    O.SOURCE_SYSTEM_KEY SourceSystemKey,
    
    O.client_sduk, --vT1.4
    CASE WHEN O.SOURCE_SYSTEM_KEY = 1002 THEN O.service_SERVICE_NAME ELSE nvl(FTTR.CARRIER_MODE,FTTRS.CARRIER_MODE) END AS ServiceMode,
    CASE WHEN O.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' THEN O.warehosue_BUILDING_CODE ELSE O.warehosue_WAREHOUSE_CODE END AS OrderWarehouse,
    O.IS_ASN,
    MA.ActivityName AS ActivityName,
    
    CASE WHEN WA.Type = 'OUT' THEN WA.WIP_ActivityName ELSE 'Shipped' END AS wipActivityName, --V0.2
     WA.Type as Type, --V0.2
    
    nvl(date_format(try_cast(O.ORDER_SHIPPED_DATE AS DATE), 'yyyy-MM-dd'),'') AS DateShipped,
    date_format(try_cast(O.UTC_ORDER_SHIPPED_DATE AS DATE), 'yyyy-MM-dd') AS UTC_DateShipped, -- vT1.6
    try_cast(O.TZ_OFFSET_ORDER_SHIPPED_DATE as decimal(4,2)) AS TZ_OFFSET_DateShipped, -- vT1.6
    nvl(date_format(try_cast(O.ORDER_PLACED_DATE AS DATE), 'yyyy-MM-dd'),'') AS DateReceived,
    date_format(try_cast(O.UTC_ORDER_PLACED_DATE AS DATE), 'yyyy-MM-dd') AS UTC_DateReceived, -- vT1.6
    try_cast(O.TZ_OFFSET_ORDER_PLACED_DATE as decimal(4,2)) AS TZ_OFFSET_DateReceived, -- vT1.6
    O.cust_GLD_ACCOUNT_MAPPED_KEY AccountId,
    O.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY,
    O.warehosue_GLD_WAREHOUSE_MAPPED_KEY FacilityId,
    CASE WHEN O.SOURCE_SYSTEM_KEY IN (1000,1001,1011) THEN O.SOURCE_ORDER_TYPE ELSE nvl(upper(O.SOURCE_ORDER_SUB_TYPE),'') END as OrderType,   --vT1.0 Added nvl logic
    NVL(FTTR.COLD_CHAIN_INDICATOR,'N') as COLD_CHAIN_INDICATOR,
    nvl(date_format(try_cast(CASE WHEN O.IS_INBOUND =1 THEN FTTR.SCHEDULED_SHIPMENT_DATE
    ELSE O.DONOT_SHIP_BEFORE_DATE     
  END AS DATE), 'yyyy-MM-dd'),'') AS ScheduleShipmentDate,
  date_format(try_cast(CASE WHEN O.IS_INBOUND =1 THEN FTTR.UTC_SCHEDULED_SHIPMENT_DATE
    ELSE O.UTC_DONOT_SHIP_BEFORE_DATE     
  END AS DATE), 'yyyy-MM-dd') AS UTC_ScheduleShipmentDate,  -- vT1.6
  try_cast(CASE WHEN O.IS_INBOUND =1 THEN FTTR.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE
    ELSE O.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE END as decimal(4,2)) AS TZ_OFFSET_ScheduleShipmentDate,  -- vT1.6
   
    nvl(date_format(try_cast(O.DONOT_SHIP_AFTER_DATE AS DATE), 'yyyy-MM-dd'),'') AS MustShipByDate,
    ML.CurrentMilestoneName CurrentMilestone,
    CASE WHEN O.SOURCE_SYSTEM_KEY = 1011 THEN FTTR.LEVEL_OF_SERVICE_CODE         
       WHEN O.ttm_Is_Inbound = 0 AND O.ttm_is_Managed = 1 AND FTTR.SOURCE_SYSTEM_KEY IN (1021,1022) THEN FTTR.LEVEL_OF_SERVICE_CODE
       WHEN O.service_SERVICE_NAME = 'Customer Pickup' THEN O.service_SERVICE_NAME
       WHEN O.service_SERVICE_NAME = O.local_SERVICE_NAME THEN concat_ws('',RIGHT(O.local_SERVICELEVELNAME,7),O.service_SERVICE_NAME) 
    ELSE  O.CARRIER_LEVEL_OF_SERVICE_DESC end as shipmentServiceLevel,
    O.cust_COUNTRY as AccountRegion, --c1.4
    O.cust_ACCOUNT_TYPE as AccountType, --c1.4
    O.cust_CUSTOMER_ACCOUNT_NAME as AccountName, --c1.4
    O.cust_EXT_CUSTOMER_ACCOUNT_NUMBER as AccountNumber ----c1.4
  FROM
     temp_fact_orders O
    LEFT JOIN fact_Transportation_tv FTTR  ON (CASE WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS' THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,O.SOURCE_SYSTEM_KEY) ELSE FTTR.SOURCE_SYSTEM_KEY END = O.SOURCE_SYSTEM_KEY AND CASE WHEN FTTR.TRANS_ONLY_FLAG 
 = 'NON_TRANS' THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = O.UPS_ORDER_NUMBER)
   LEFT JOIN Milestone ML ON (O.Source_System_Key = ML.SourceSystemKey AND  O.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId AND O.UPS_ORDER_NUMBER = ML.UPSOrderNumber 
   AND CASE when O.Source_System_Key = 1028 then O.client_sduk = ML.client_sduk else true end )--vT1.4
    INNER JOIN DetailActivity MA ON O.UPS_Order_Number = MA.UPSOrderNumber
    AND O.Source_System_Key = MA.SourceSystemKey
    AND CASE when O.Source_System_Key = 1028 then O.client_sduk = MA.client_sduk else true end --vT1.4
    and Activity_Rank = 1
    
    
    -----start-----v0.4
    LEFT JOIN {fact_transportation} FTTRS ON (        --vT1.2
				CASE 
					WHEN FTTRS.TRANS_ONLY_FLAG = 'NON_TRANS'
						THEN NVL(FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY, O.SOURCE_SYSTEM_KEY)
					ELSE FTTRS.SOURCE_SYSTEM_KEY
					END = O.SOURCE_SYSTEM_KEY
				AND CASE 
					WHEN FTTRS.TRANS_ONLY_FLAG -- has 1 to many relation ship hence bringing its key in the result
						= 'NON_TRANS'
						THEN FTTRS.UPS_WMS_ORDER_NUMBER
					ELSE FTTRS.UPS_ORDER_NUMBER
					END = O.UPS_ORDER_NUMBER
				)
			and FTTRS.SOURCE_SYSTEM_KEY  = 1011 and FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY in (1009, 1012, 1016,1017, 1023,1028)
    ------END-------v0.4
    
     LEFT JOIN {wh_wip_mapping_activity} WA 
     ON MA.ActivityName=WA.ActivityName AND MA.SourceSystemKey=WA.SOURCE_SYSTEM_KEY ---V0.2
    
  WHERE
    O.IS_INBOUND = 0
    AND NVL(O.ORDER_CANCELLED_FLAG, 'N') = 'N'
    AND O.is_deleted = 0  --c1.2
    
)
,SMRYORDER as (
SELECT
  D.UPSOrderNumber,
  D.SourceSystemKey,
  D.client_sduk, --vT1.4
  D.ServiceMode,
  D.IS_ASN,
  WA.WIP_ActivityName AS ActivityName,
  WA.WIP_ActivityName AS wipActivityName,
  WA.WIPActivityOrderId AS ActivityOrderId,
  D.OrderWareHouse AS warehouseCode,
  D.DateShipped,
  D.UTC_DateShipped,  -- vT1.6
  D.TZ_OFFSET_DateShipped,  -- vT1.6
  D.DateReceived,
  D.UTC_DateReceived, -- vT1.6
  D.TZ_OFFSET_DateReceived, -- vT1.6
  0 as is_shipped,
  D.AccountId,
  D.DP_SERVICELINE_KEY,
  D.FacilityId,
  D.OrderType,
  D.COLD_CHAIN_INDICATOR, 
  D.ScheduleShipmentDate,
  D.UTC_ScheduleShipmentDate,  --vT1.6
  D.TZ_OFFSET_ScheduleShipmentDate, --vT1.6
  D.MustShipByDate,
  D.CurrentMilestone,
  D.shipmentServiceLevel,
  D.AccountRegion, --c1.4
  D.AccountType, --c1.4
  D.AccountName, --c1.4
  D.AccountNumber ----c1.4
FROM
  DigitalSummaryOrders D
  INNER JOIN {wh_wip_mapping_activity} WA ON D.ActivityName = WA.ActivityName
  AND D.SourceSystemKey = WA.SOURCE_SYSTEM_KEY
WHERE
  WA.Type = 'OUT' and D.SourceSystemKey in (1009,1023,1014, 1032,1017,1016,1012,1028, 1029) --v0.2
GROUP BY
  D.UPSOrderNumber,
  D.SourceSystemKey,
  D.client_sduk, --vT1.4
  D.ServiceMode,
  D.IS_ASN,
  WA.WIP_ActivityName,
  WA.WIPActivityOrderId,
  D.OrderWareHouse,
  D.DateShipped,
  D.UTC_DateShipped,  -- vT1.6
  D.TZ_OFFSET_DateShipped,  -- vT1.6
  D.DateReceived,
  D.UTC_DateReceived, -- vT1.6
  D.TZ_OFFSET_DateReceived, -- vT1.6
  D.AccountId,
  D.DP_SERVICELINE_KEY,
  D.FacilityId,
  D.OrderType,
  D.COLD_CHAIN_INDICATOR,
  D.ScheduleShipmentDate,
  D.UTC_ScheduleShipmentDate,  -- vT1.6
  D.TZ_OFFSET_ScheduleShipmentDate,  -- vT1.6
  D.MustShipByDate,
  D.CurrentMilestone,
  D.shipmentServiceLevel,
  D.AccountRegion, --c1.4
  D.AccountType, --c1.4
  D.AccountName, --c1.4
  D.AccountNumber ----c1.4
UNION   --------- v0.2
SELECT
  DS.UPSOrderNumber,
  DS.SourceSystemKey,
  DS.client_sduk, --vT1.4
  DS.ServiceMode,
  DS.IS_ASN,
  'Shipped' AS ActivityName,
  wipActivityName,                       -----V0.2
  DS.SourceSystemKey + 07 AS ActivityOrderId,
  DS.OrderWareHouse as warehouseCode,
  DS.DateShipped,
  DS.UTC_DateShipped,  -- vT1.6
  DS.TZ_OFFSET_DateShipped,  --vT1.6
  DS.DateReceived,
  DS.UTC_DateReceived, -- vT1.6
  DS.TZ_OFFSET_DateReceived, -- vT1.6
  1 as is_shipped,
  DS.AccountId,
  DS.DP_SERVICELINE_KEY,
  DS.FacilityId,
  DS.OrderType,
  DS.COLD_CHAIN_INDICATOR,  
  DS.ScheduleShipmentDate,
  DS.UTC_ScheduleShipmentDate,  -- vT1.6
  DS.TZ_OFFSET_ScheduleShipmentDate,  -- vT1.6
  DS.MustShipByDate,
  DS.CurrentMilestone,
  DS.shipmentServiceLevel,
  DS.AccountRegion, --c1.4
  DS.AccountType, --c1.4
  DS.AccountName, --c1.4
  DS.AccountNumber ----c1.4
FROM
  DigitalSummaryOrders DS
Where
  DS.DateShipped <> ''
GROUP BY
  DS.UPSOrderNumber,
  DS.SourceSystemKey,
  DS.client_sduk, --vT1.4
  DS.ServiceMode,
  DS.IS_ASN,
  ActivityName,
  wipActivityName, -----V0.2
  ActivityOrderId,
  DS.OrderWareHouse,
  DS.DateShipped,
  DS.UTC_DateShipped,  --vT1.6
  DS.TZ_OFFSET_DateShipped,  -- vT1.6
  DS.DateReceived,
  DS.UTC_DateReceived,  -- vT1.6
  DS.TZ_OFFSET_DateReceived, -- vT1.6
  DS.AccountId,
  DS.DP_SERVICELINE_KEY,
  DS.FacilityId,
  DS.OrderType,
  DS.COLD_CHAIN_INDICATOR,
  DS.ScheduleShipmentDate,
  DS.UTC_ScheduleShipmentDate,  -- vT1.6
  DS.TZ_OFFSET_ScheduleShipmentDate,  -- vT1.6
  DS.MustShipByDate,
  DS.CurrentMilestone,
  DS.shipmentServiceLevel,
  DS.AccountRegion, --c1.4
  DS.AccountType, --c1.4
  DS.AccountName, --c1.4
  DS.AccountNumber ----c1.4
  )


SELECT
  O.SourceSystemKey,
  O.client_sduk, --vT1.4
  O.ActivityOrderId,
  O.ActivityName,
  O.wipActivityName, ----------------V0.2
  NVL(O.ServiceMode, 'UNASSIGNED') as ShipmentMode,
  COUNT(OL.UPS_ORDER_NUMBER) AS LinesCount,
  try_cast(SUM(OL.ORDER_LINE_QUANTITY) AS INT) AS UnitsCount,
  count(
    distinct case
      when O.IS_ASN is null  then try_cast(O.SourceSystemKey as string) || '|' || O.UPSOrderNumber  || '|' ||  O.ActivityName
    end
  ) as count,
  array_sort(collect_set(O.UPSOrderNumber)) as UPSOrderNumber_list, --c1.1
  count(
    distinct try_cast(O.SourceSystemKey as string) || '|' || O.UPSOrderNumber  || '|' ||  O.ActivityName 
  ) as count_listing,
  O.warehouseCode,
  O.DateShipped,
  O.UTC_DateShipped,  -- vT1.6
  O.TZ_OFFSET_DateShipped,  -- vT1.6
  O.DateReceived,
  O.UTC_DateReceived, -- vT1.6
  O.TZ_OFFSET_DateReceived, -- vT1.6
  O.is_shipped,
  O.AccountId,
  O.DP_SERVICELINE_KEY,
  O.FacilityId,
  O.OrderType,
  O.COLD_CHAIN_INDICATOR,
  O.ScheduleShipmentDate,
  O.UTC_ScheduleShipmentDate, -- vT1.6
  O.TZ_OFFSET_ScheduleShipmentDate,  -- vT1.6
  O.MustShipByDate,
  O.CurrentMilestone,
  trim(O.shipmentServiceLevel) as shipmentServiceLevel,
  0 as is_deleted,
  O.AccountRegion, --c1.4
  O.AccountType, --c1.4
  O.AccountName, --c1.4
  O.AccountNumber ----c1.4
FROM
  SMRYORDER O
  LEFT JOIN {fact_order_line} OL ON O.UPSOrderNumber = OL.UPS_ORDER_NUMBER
  AND O.SourceSystemKey = OL.SOURCE_SYSTEM_KEY
GROUP BY
  O.SourceSystemKey,
  O.client_sduk, --vT1.4
  O.ActivityOrderId,
  O.ActivityName,
  O.wipActivityName, --------V0.2
  O.ServiceMode,
  O.warehouseCode,
  O.DateShipped,
  O.UTC_DateShipped,  -- vT1.6
  O.TZ_OFFSET_DateShipped,  -- vT1.6
  O.DateReceived,
  O.UTC_DateReceived,   -- vT1.6
  O.TZ_OFFSET_DateReceived,  --vT1.6
  O.is_shipped,
  O.AccountId,
  O.DP_SERVICELINE_KEY,
  O.FacilityId,
  O.OrderType,
  O.COLD_CHAIN_INDICATOR,
  O.ScheduleShipmentDate,
  O.UTC_ScheduleShipmentDate,  -- vT1.6
  O.TZ_OFFSET_ScheduleShipmentDate,  -- vT1.6
  O.MustShipByDate,
  O.CurrentMilestone,
  O.shipmentServiceLevel,
  O.AccountRegion, --c1.4
  O.AccountType, --c1.4
  O.AccountName, --c1.4
  O.AccountNumber ----c1.4
        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key, part_key=part_key)
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

q7 = """ 

select
src.SourceSystemKey,
src.ActivityOrderId ,
src.ActivityName ,
src.wipActivityName, --V0.2
src.ShipmentMode  ,
src.LinesCount ,
src.UnitsCount,
src.count ,
src.UPSOrderNumber_list, --c1.1
src.count_listing ,
src.warehouseCode  ,
src.DateShipped  ,
src.UTC_DateShipped  ,  --vT1.6
src.TZ_OFFSET_DateShipped  ,  -- vT1.6
src.DateReceived  ,
src.UTC_DateReceived  ,  -- vT1.6
src.TZ_OFFSET_DateReceived  ,  --vT1.6
src.is_shipped ,
src.AccountId  ,
src.DP_SERVICELINE_KEY  ,
src.FacilityId  ,
src.OrderType  ,
src.COLD_CHAIN_INDICATOR  ,
src.ScheduleShipmentDate  ,
src.UTC_ScheduleShipmentDate  ,   -- vT1.6
src.TZ_OFFSET_ScheduleShipmentDate  ,  -- vT1.6
src.MustShipByDate  ,
src.CurrentMilestone  ,
src.shipmentServiceLevel  ,
src.is_deleted ,
src.hash_key,
src.AccountRegion, --c1.4
src.AccountType, --c1.4
src.AccountName, --c1.4
src.AccountNumber ----c1.4

from src_data src where src.SourceSystemKey in {source_system_key}



union

select
tgt.SourceSystemKey, 
tgt.ActivityOrderId ,
tgt.ActivityName ,
tgt.wipActivityName, ---V0.2
tgt.ShipmentMode  ,
tgt.LinesCount ,
tgt.UnitsCount,
tgt.count ,
tgt.UPSOrderNumber_list, --c1.1
tgt.count_listing ,
tgt.warehouseCode  ,
tgt.DateShipped  ,
tgt.UTC_DateShipped  ,  -- vT1.6
tgt.TZ_OFFSET_DateShipped  ,  -- vT1.6
tgt.DateReceived  ,
tgt.UTC_DateReceived  ,  --   vT1.6
tgt.TZ_OFFSET_DateReceived  , -- vT1.6
tgt.is_shipped ,
tgt.AccountId  ,
tgt.DP_SERVICELINE_KEY  ,
tgt.FacilityId  ,
tgt.OrderType  ,
tgt.COLD_CHAIN_INDICATOR  ,
tgt.ScheduleShipmentDate  ,
tgt.UTC_ScheduleShipmentDate  ,  -- vT1.6
tgt.TZ_OFFSET_ScheduleShipmentDate  ,  -- vT1.6
tgt.MustShipByDate  ,
tgt.CurrentMilestone  ,
tgt.shipmentServiceLevel  ,
1 is_deleted ,
tgt.hash_key,
tgt.AccountRegion, --c1.4
tgt.AccountType, --c1.4
tgt.AccountName, --c1.4
tgt.AccountNumber ----c1.4
from {wip_activity_agg} tgt 
       left join src_data src
       on ( tgt.hash_key =src.hash_key)
       where src.hash_key is null and tgt.SourceSystemKey in {source_system_key}
  
""".format(**source_tables,source_system_key = source_system_key)

# COMMAND ----------

def get_wip_activities_agg(hwm, source_system_key = source_system_key):
    logger.debug("hwm: " + str(hwm))
    q9 =  """
             select hash_key as id,
              AccountId,
              0 as IS_INBOUND,
              DP_SERVICELINE_KEY,
              FacilityId,
              warehouseCode,
              trim(shipmentservicelevel) as shipmentservicelevel,
              is_deleted,
              CASE WHEN is_deleted = 0 THEN
              GREATEST(({days_back}+1 - DATEDIFF(CURRENT_DATE, DateReceived))*24*60*60,86400)
              ELSE 86400 END AS ttl, --PS1.2
              ActivityOrderId,
              ActivityName,
              LinesCount,
              UnitsCount,
              Count,
              count_listing,
              is_shipped,
              OrderType,
              COLD_CHAIN_INDICATOR,
              upper(ActivityName) as upper_ActivityName,   
              upper(wipActivityName) as wipActivityName ,
              CurrentMilestone,
              DateShipped,            
              DateReceived,              
              ScheduleShipmentDate,             
              MustShipByDate,
              ShipmentMode,
              trim(upper(ShipmentMode)) as upper_ShipmentMode,
              
date_format(UTC_DateShipped, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_DateShipped, -- vT1.6
	          TZ_OFFSET_DateShipped, -- vT1.6
	          date_format(UTC_DateReceived, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_DateReceived, -- vT1.6
	          TZ_OFFSET_DateReceived, -- vT1.6
	          date_format(UTC_ScheduleShipmentDate, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ScheduleShipmentDate, -- vT1.6
	          TZ_OFFSET_ScheduleShipmentDate, -- vT1.6
            AccountRegion, --c1.4
            AccountType, --c1.4
            AccountName, --c1.4
            AccountNumber ----c1.4
              from
              {wip_activity_agg}
              WHERE dl_update_timestamp >= '{hwm}' and SourceSystemKey in {source_system_key}
 
""".format(**source_tables,hwm=hwm, source_system_key = source_system_key,days_back = days_back)
    return(q9)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'wip_activity_agg'
    target_table = f'{schema}.{table_name}'
    source= f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'cosmos_wip_activities_agg' ####Notebook name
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
        

        logger.info('Getting source query')
        q0 = get_delta_query(hwm)
        source_query=spark.sql(q0)
        
        stg_df = spark.sql(get_query(hwm,days_back,source_system_key))
        logger.info('Getting source query')
        ###################### generating hash key  #############################
        columns = stg_df.schema.fieldNames()
        logger.debug("columns: {columns}".format(columns=columns))
        hash_exclude_col = ["is_deleted","LinesCount","UnitsCount","count","count_listing"]
        logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        hash_key_columns = subtract_list(columns,hash_exclude_col)
        logger.debug(f"hash_key_columns: {hash_key_columns}")
        stg_df = stg_df.withColumn("hash_key", sha1_concat(hash_key_columns))

        stg_df.createOrReplaceTempView("src_data")

        src_df = spark.sql(q7)    

        ##################### DL hash  ######################################
        logger.debug("Generating dl_hash")
        columns = src_df.schema.fieldNames()
        logger.debug("columns: {columns}".format(columns=columns))
        hash_exclude_col = []
        logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        hash_col = subtract_list(columns,hash_exclude_col)
        logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))
        logger.debug("Adding hash")
        src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        ############################ GET source partitions ###############################################
        part_df =spark.sql(get_query_part(hwm,days_back,source_system_key)) # T1.3
        part_df.cache()
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions = partition_key_string(part_df,'["SourceSystemKey"]')
        logger.info(f'part_key: {unique_partitions}')
        ##################################################################################################

        ##################### audit columns  ######################################
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())

        primary_keys = ['hash_key']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
        ## Partition information
        source_system_key_part = ''
        partition_keys_value_string = unique_partitions
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')

        logger.info(f'Merging to delta path: wip_activity_agg')

        #mergeToDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        
        logger.info(f'merging to delta path finished:')

        logger.info('Reading source data...')
        
        logger.info("Counting delta records...")
        cosmos_df = spark.sql(get_wip_activities_agg(hwm,source_system_key))
        cnt=cosmos_df.count()
        
        logger.info('count is {cnt}'.format(cnt=cnt))
                

        ############################ Cosmos Write #####################################################
        logger.info('Writing to Cosmos: {container_name}'.format(container_name=cosmosContainerName))
        cosmos_df.write.format("cosmos.oltp").options(**cfg).mode("APPEND").save()
        audit_result['numTargetRowsInserted'] = cnt
        logger.info(f'Write Finished')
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

main()
# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  TCS <br>
# MAGIC v0.2  TCS - Added SYSTEM_NAME to fetch correct record from account_system_serviceline <br>
# MAGIC v0.3  TCS - Adding two new field for AI search story
# MAGIC <br>T1.0 added logic for UTC_ActualpickupDatetime and TZ_OFFSET_ActualpickupDatetime ---cw000009092</br>
# MAGIC <br>T2.0 : Bug 233482: Order Activity Date Not Populating GLD - CW000004444@ups.com - Chaitanya Jirge</br>
# MAGIC <br>T10.0 : Updated logic for columns OrderLineCount and SKUQuantity_sum --- Siddhi Sharma (cw000005575)</br>
# MAGIC T4.0 : L1L2 count mismatch fix - Sourav Chakraborty - CW000004068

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

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))    
    query =("""

with UpsDelta as (
               SELECT CASE 
                        WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                            THEN FTTR.UPS_WMS_SOURCE_SYSTEM_KEY
                        ELSE FTTR.SOURCE_SYSTEM_KEY
                        END AS SOURCE_SYSTEM_KEY
                    ,CASE 
                        WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                            THEN FTTR.UPS_WMS_ORDER_NUMBER
                        ELSE FTTR.UPS_ORDER_NUMBER
                        END AS UPS_ORDER_NUMBER
                    ,'UPSData_fact_transportation' as DataType
                FROM sc360_uat.sc360_silver.fact_transportation FTTR
                WHERE FTTR.dl_update_timestamp >= '{hwm}'                AND FTTR.SOURCE_SYSTEM_KEY in (1011)


                UNION
                SELECT C.SourceSystemKey source_system_key
                    ,C.upsorderNumber ups_order_Number
                    ,'UPSData_digital_summary_milestone_activity' as DataType
                FROM sc360_uat.sc360_gold.digital_summary_milestone_activity C
                WHERE C.dl_update_timestamp >= '{hwm}' AND C.SourceSystemKey in (1011)
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,'UPSData_fact_transportation_exception' as DataType
                FROM sc360_uat.sc360_silver.fact_transportation_exception C
                WHERE C.dl_update_timestamp >= '{hwm}' AND C.SOURCE_SYSTEM_KEY in (1011)
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,'UPSData_fact_order_reference' as DataType
                FROM sc360_uat.sc360_silver.fact_order_reference C
                WHERE C.dl_update_timestamp >= '{hwm}' AND C.SOURCE_SYSTEM_KEY in (1011)
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,'UPSData_fact_shipment' as DataType
                FROM sc360_uat.sc360_silver.fact_shipment C
                WHERE C.dl_update_timestamp >= '{hwm}' AND C.SOURCE_SYSTEM_KEY in (1011)

                UNION
                SELECT C.SOURCE_SYSTEM_KEY, C.UPS_ORDER_NUMBER,'UPSData_fact_transportation_callcheck' as DataType
                FROM sc360_uat.sc360_silver.fact_transportation_callcheck C
                WHERE dl_update_timestamp >= '{hwm}' AND C.SOURCE_SYSTEM_KEY in (1011)
                
                UNION
                SELECT C.SOURCE_SYSTEM_KEY, C.UPS_ORDER_NUMBER,'UPSData_fact_transportation_rates_charges' as DataType
                FROM sc360_uat.sc360_silver.fact_transportation_rates_charges C
                WHERE dl_update_timestamp >= '{hwm}' AND C.SOURCE_SYSTEM_KEY in (1011)
                
                UNION
                SELECT C.SOURCE_SYSTEM_KEY, C.UPS_ORDER_NUMBER,'UPSData_fact_transportation_references' as DataType
                FROM sc360_uat.sc360_silver.fact_transportation_references C
                WHERE dl_update_timestamp >= '{hwm}' AND C.SOURCE_SYSTEM_KEY in (1011)
                )
,PartnerDelta as (
                SELECT try_cast(C.partnerId AS INT) AS source_system_key
                    ,C.shipmentNumber as ups_order_Number
                    ,'PartnerData' as DataType
                FROM sc360_uat.bronze_partner.partner_orders C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND try_cast(C.partnerId AS INT) in {source_system_key}

                union

                SELECT try_cast(C.partnerId AS INT) AS source_system_key
                    ,C.shipmentNumber as ups_order_Number
                    ,'PartnerData' as DataType
                FROM sc360_uat.bronze_partner.partner_orders C
                join sc360_uat.sc360_silver.fact_transportation FTTR on (
                              CASE 
                                WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
                                  THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, try_cast(C.partnerId AS INT))
                                ELSE FTTR.SOURCE_SYSTEM_KEY
                                END in (try_cast(C.partnerId AS INT),1009)
                              AND CASE 
                                WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
                                  THEN FTTR.UPS_WMS_ORDER_NUMBER
                                ELSE FTTR.UPS_ORDER_NUMBER
                                END = C.shipmentNumber
                              )
                join UpsDelta ud on FTTR.SOURCE_SYSTEM_KEY = ud.SOURCE_SYSTEM_KEY AND FTTR.UPS_ORDER_NUMBER = ud.UPS_ORDER_NUMBER
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND try_cast(C.partnerId AS INT) in {source_system_key}
)

,fact_order_cte AS (
		SELECT
						FTO.carrier_carrierType as CARRIER_MODE
            ,FTO.isManaged AS is_managed
						--FTTR.CARRIER_MODE 							AS CARRIER_MODE 
            ,FTTR.UPS_ORDER_NUMBER 						AS UPS_TRANSPORT_ORDER_NUMBER
            ,FTTR.SOURCE_SYSTEM_KEY 					AS UPS_TRANSPORT_SOURCE_SYSTEM_KEY
            ,FTTR.SOURCE_ORDER_TYPE 					AS TRANS_SOURCE_ORDER_TYPE
            ,FTTR.SOURCE_ORDER_STATE 					AS SOURCE_ORDER_STATE
            ,FTTR.ACTUAL_SHIPMENT_DATE 					AS ACTUAL_SHIPMENT_DATE
            ,FTTR.ACTUAL_DELIVERY_DATE 					AS ACTUAL_DELIVERY_DATE
            ,FTTR.SCHEDULED_DELIVERY_DATE 				AS SCHEDULED_DELIVERY_DATE
		    		,FTTR.ORIGINAL_SCHEDULED_DELIVERY_DATE As  ORIGINAL_SCHEDULED_DELIVERY_DATE
						,FTTR.LEVEL_OF_SERVICE_CODE                 AS 	LEVEL_OF_SERVICE_CODE
            --,FTTR.ORIGIN_COMPANY 						AS ORIGIN_COMPANY
            ,FTTR.LOAD_ID 								AS LOAD_ID
            ,FTTR.SOURCE_ORDER_STATUS 					AS trans_SOURCE_ORDER_STATUS 
            ,FTTR.SHIPMENT_NOTES 						AS SHIPMENT_NOTES
            ,FTTR.GFF_SHIPMENT_NUMBER 					AS GFF_SHIPMENT_NUMBER
            ,FTTR.GFF_SHIPMENT_INSTANCE_NUMBER 			AS GFF_SHIPMENT_INSTANCE_NUMBER
            ,FTTR.PROOF_OF_DELIVERY_NAME 				AS PROOF_OF_DELIVERY_NAME
            ,FTTR.EQUIPMENT_TYPE 						AS EQUIPMENT_TYPE
            ,FTTR.AUTHORIZER_NAME 						AS AUTHORIZER_NAME
            ,FTTR.DELIVERY_INSTRUCTIONS 				AS DELIVERY_INSTRUCTIONS
            --,FTTR.DESTINATION_CONTACT 					AS DESTINATION_CONTACT
            --,FTTR.LOAD_EARLIEST_PICKUP_DATE 			AS LOAD_EARLIEST_PICKUP_DATE
						,FTO.ScheduledPickUpDateTime
            ,FTTR.LOAD_LATEST_PICKUP_DATE 				AS LOAD_LATEST_PICKUP_DATE
						,FTTR.UTC_LOAD_EARLIEST_PICKUP_DATE 		AS UTC_LOAD_EARLIEST_PICKUP_DATE    --c10
            ,FTTR.UTC_LOAD_LATEST_PICKUP_DATE 			AS UTC_LOAD_LATEST_PICKUP_DATE 
            ,FTTR.COLD_CHAIN_INDICATOR 					AS COLD_CHAIN_INDICATOR
            ,FTTR.SHIPMENT_ORDER_NUMBER 				AS SHIPMENT_ORDER_NUMBER_FTO --c7.0
						,nvl(FTTR.LOAD_LATEST_DELIVERY_DATE, date_format(try_cast(FTO.shipmentDetails_scheduledDeliveryDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss')) as LoadLatestDeliveryDate            
						,try_cast(FTO.partnerId AS INT) as SOURCE_SYSTEM_KEY
            ,FTO.shipmentNumber as UPS_ORDER_NUMBER
            ,a.ACCOUNT_ID as cust_GLD_ACCOUNT_MAPPED_KEY
            ,0 as is_deleted
            ,Case WHEN lower(FTO.docflow) == 'inbound' then row_number() over(partition by FTO.shipmentNumber order by FTO.ShipmentPlacedDate desc) else 0 end rn                   
            ,FTO.shipmentNumber as CUSTOMER_ORDER_NUMBER                    	
            ,FTO.orderCancelledDateTime
            ,try_cast(FTO.partnerId AS INT) as SOURCE_SYSTEM_NAME
            ,FTO.warehouseInformation_warehouseCode as warehosue_WAREHOUSE_CODE
            ,Case WHEN lower(FTO.docflow) == 'inbound' THEN 1 ELSE 0 END as IS_ASN
            ,Case WHEN lower(FTO.docflow) == 'inbound' THEN 1 ELSE 0 END as IS_INBOUND
            ,CASE WHEN FTO.orderCancelledDateTime IS NULL AND FTO.orderCancelledReason IS NULL THEN 'N' ELSE 'Y' END as ORDER_CANCELLED_FLAG
            ,FTO.customerPONumber
            ,FTO.ShipmentPlacedDate
						,FTO.shipmentNumber
						,FTO.carrier_carrierName as carrierName
						,FTO.carrier_carrierType as CarrierType
            ,FTO.carrier_carrierCode as carrierCode
						,FTO.shipmentDescription
						,FTO.OrderNumber
						,FTO.ServiceMode
            ,FTO.customerAccountNumber
            ,FTO.DocFlow
            ,FTO.ActualDeliveryDateTime
            ,FTO.partydetails
            ,FTO.orderType
            ,FTO.shipmentBookedDate
            ,FTO.orderCancelledReason
            ,FTO.shipmentDetails_scheduledDeliveryDateTime as scheduledDeliveryDateTime
            ,FTO.exceptionType
            ,FTO.gps_city
            ,FTO.gps_country
            ,FTO.carrierShipmentNumber
            ,FTO.warehouseInformation_warehouseCode
            ,FTO.reasonCode
            ,FTO.reasonDescription
            ,FTO.shipUnits
            ,a.serviceline_key cust_DP_SERVICELINE_KEY
            ,FTO.inboundcasessum as inbound_cases_sum
            ,FTO.serviceDescription
            ,FTO.serviceCode
            ,FTO.CarrierServiceCode
            ,FTO.shipmentReferences
            ,FTO.ServiceLevel
            ,FTO.ShipmentShippedDate
            ,FTO.ShipmentMode
            ,FTO.InventoryShipmentStatus
            ,FTO.ActualShipmentDateTime
            ,FTO.ShippedDateTimeZone
            ,FTO.TotalCustomerCharge
            ,FTO.TotalCustomerChargeCurrency
            ,element_at(filter(FTO.partydetails, x -> LOWER(x.type) = 'consignee'), 1).Name as PodDetails
            ,FTO.OrderCompletionDateTime
            ,FTO.IsReturnsFlag
            ,FTO.OriginScanLocation
            ,FTO.OriginTimeZoneName as OriginTimeZone
            ,element_at(filter(FTO.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'authorize'), 1).Name AS AuthorizorName
            ,FTO.OriginLocationCode
            ,FTO.DestinationLocationCode
            ,FTO.shipmentDetails__scheduledPickupDateTime
            ,element_at(FTO.ShipUnits,1).DeliveryInstructions as DeliveryInstructions
            ,FTO.ShipmentPlacedDateTimeZone
            ,FTO.MustShipByDate
            ,FTO.InboundType
            ,FTO.LocationCode
            ,FTO.warehouseInformation_warehouseTimeZone
            ,FTO.address_city as WarehouseCity
            ,FTO.address_stateProvince as WarehouseStateProvince
            ,FTO.postalCode as warehouseInformation_warehousePostalCode
            ,FTO.address_country as warehouseCountry
            ,FTO.OriginalScheduledDeliveryDateTimeZone
            ,FTO.shipmentDetails_scheduledDeliveryDateTime as originalScheduledDeliveryDateTime
            ,FTO.EarliestShipDateTime
            ,FTO.exceptionCategory
            ,FTO.exceptionCreatedDate
            ,concat(left(right(FTO.exceptionCreatedDate,6),1),  try_cast(left(right(FTO.exceptionCreatedDate,5),2) as int) + try_cast(right(FTO.exceptionCreatedDate,2)/60 as decimal(4,2))) as exceptionCreatedDateOffset
            ,FTO.exceptionPrimaryIndicator
            ,FTO.exceptionReasonType
            ,FTO.exceptionType
            ,try_cast(left(FTO.podSignedOn,len(FTO.podSignedOn)-6) as timestamp) as ProofOfDeliveryDateTime
            ,FTO.originalPickupDateTime
            ,FTO.podSignedOn
            ,CASE WHEN FTO.isManaged = 0 THEN 0 else
                    case WHEN UPPER(element_at(filter(fto.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).Country) <> UPPER(element_at(filter(fto.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).Country) THEN 1 
                    ELSE 0 END end IS_INTERNATIONAL  --v0.3
		FROM sc360_uat.bronze_partner.partner_orders FTO
		join PartnerDelta d on try_cast(FTO.partnerId AS INT) = d.source_system_key and FTO.shipmentNumber = d.ups_order_Number
		    and (FTO.ShipmentPlacedDate between case when date('{hwm}') = '1900-01-01' 				then current_date 
				else  date('{hwm}') end - 90 and case when date('{hwm}') = '1900-01-01' then current_date 
				else  date('{hwm}') end + 90
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FTO.ShipmentPlacedDate is null end
         )
    --inner join sc360_uat.sc360_metadata.account_system a on a.ACCOUNT_NUMBER =FTO.customerAccountNumber
    --inner join sc360_uat.sc360_metadata.map_dp_serviceline_key d on d.account_id=a.ACCOUNT_ID
    inner join sc360_uat.sc360_metadata.account_system_serviceline a on UPPER(a.ACCOUNT_NUMBER)=UPPER(FTO.customerAccountNumber)
           and UPPER(a.SYSTEM_NAME) = 'PARTNER'
    LEFT JOIN sc360_uat.sc360_silver.fact_transportation FTTR ON (
				CASE 
					WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
						THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, try_cast(FTO.partnerId AS INT))
					ELSE FTTR.SOURCE_SYSTEM_KEY
					END in (try_cast(FTO.partnerId AS INT), 1009)
				AND CASE 
					WHEN FTTR.TRANS_ONLY_FLAG	= 'NON_TRANS'
						THEN FTTR.UPS_WMS_ORDER_NUMBER
					ELSE FTTR.UPS_ORDER_NUMBER
					END = FTO.shipmentNumber
				)
			QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.shipmentNumber,try_cast(FTO.partnerId AS INT) ORDER BY FTO.ShipmentPlacedDate DESC)=1
		)
--select * from fact_order_cte
,MilestoneUnion AS (
  select * from (
    select prtma.sourcesystemkey
           ,prtma.upsorderNumber
           ,0 as UpsTransportSourceSystemKey
           ,prtma.PlannedMilestoneDate
           ,prtma.UTC_PlannedMilestoneDate
           ,prtma.TZ_OFFSET_PlannedMilestoneDate
           ,prtma.MilestoneCompletionFlag
           ,prtma.MilestoneDate
           ,prtma.ActivityDate
           ,prtma.UTC_ActivityDate
           ,prtma.TZ_OFFSET_ActivityDate
           ,prtma.MilestoneName
           ,prtma.is_deleted
           ,prtma.AccountId
          ,prtma.CurrentMilestoneFlag
          ,prtma.MilestoneOrder
          ,prtma.ActivityCode
          ,prtma.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME
          ,prtma.UTC_PROOF_OF_DELIVERY_DATE_TIME
          ,prtma.PROOF_OF_DELIVERY_DATE_TIME
          ,prtma.PROOF_OF_DELIVERY_NAME
          ,prtma.ACTIVITY_NOTES
          ,prtma.ActivityName
          ,d.IS_INBOUND
      from sc360_uat.sc360_gold_partner.digital_summary_milestone_activity prtma
     join fact_order_cte d on prtma.sourcesystemkey = d.source_system_key and prtma.upsorderNumber = d.ups_order_Number
     where prtma.is_deleted = 0
     union
     select d.SOURCE_SYSTEM_KEY as SourceSystemKey
           ,d.UPS_ORDER_NUMBER as UPSOrderNumber
           ,d.UPS_TRANSPORT_SOURCE_SYSTEM_KEY as UpsTransportSourceSystemKey
           ,upsma.PlannedMilestoneDate
           ,upsma.UTC_PlannedMilestoneDate
           ,upsma.TZ_OFFSET_PlannedMilestoneDate
           ,upsma.MilestoneCompletionFlag
           ,upsma.MilestoneDate
           ,upsma.ActivityDate
           ,upsma.UTC_ActivityDate
           ,upsma.TZ_OFFSET_ActivityDate
           ,upsma.MilestoneName
           ,upsma.is_deleted
          ,upsma.AccountId
          ,upsma.CurrentMilestoneFlag
          ,upsma.MilestoneOrder
          ,upsma.ActivityCode

          ,upsma.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME
          ,upsma.UTC_PROOF_OF_DELIVERY_DATE_TIME
          ,upsma.PROOF_OF_DELIVERY_DATE_TIME
          ,upsma.PROOF_OF_DELIVERY_NAME
          ,upsma.ACTIVITY_NOTES
          ,upsma.ActivityName
          ,upsma.IS_INBOUND
      from sc360_uat.sc360_gold.digital_summary_milestone_activity upsma
     join fact_order_cte d on upsma.sourcesystemkey = d.UPS_TRANSPORT_SOURCE_SYSTEM_KEY and upsma.upsorderNumber = d.UPS_TRANSPORT_ORDER_NUMBER
     where upsma.is_deleted = 0
  )
  order by ActivityDate desc
)
,Milestone_Activity AS (
		SELECT ma.SourceSystemKey
			,ma.AccountId
			,ma.UPSOrderNumber
			,(CASE 
					WHEN ma.CurrentMilestoneFlag = 'Y'
						THEN ma.MilestoneOrder
					ELSE NULL
					END) AS MilestoneOrder -- c15.0
			,(ma.ActivityDate) AS ActivityDate
			,(ma.UTC_ActivityDate) AS UTC_ActivityDate  --c19.0
			,(ma.TZ_OFFSET_ActivityDate) AS TZ_OFFSET_ActivityDate  --c19.0
			,(CASE 
					WHEN MA.CurrentMilestoneFlag = 'Y'
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ActivityDate_CurrMile
			,(CASE 
					WHEN MA.CurrentMilestoneFlag = 'Y'
						THEN ma.MilestoneOrder
					ELSE NULL
					END) AS MilestoneOrder_CurrMile
			,(
				case when MA.MilestoneName <> 'PUTAWAY' AND  MA.CurrentMilestoneFlag = 'Y' then ma.ActivityDate else null end)
				 AS ma_ActivityDate_1
			,(
				case when MA.MilestoneName <> 'PUTAWAY' AND  MA.CurrentMilestoneFlag = 'Y' then ma.UTC_ActivityDate else null end)
				 AS UTC_ma_ActivityDate_1
			,(
				case when MA.MilestoneName <> 'PUTAWAY' AND  MA.CurrentMilestoneFlag = 'Y' then ma.TZ_OFFSET_ActivityDate else null end)
				 AS TZ_OFFSET_ma_ActivityDate_1
			,(
				ma.ActivityDate
				) AS ma_ActivityDate_3
			,(
				ma.UTC_ActivityDate
				) AS UTC_ma_ActivityDate_3
			,(
				ma.TZ_OFFSET_ActivityDate
				) AS TZ_OFFSET_ma_ActivityDate_3
      ,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ShipmentActualpickupDatetime---T1.0 newly added sprint 120---
     ,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END)  AS UTC_ShipmentActualpickupDatetime---T1.0 newly added sprint 120---
      ,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END)  AS TZ_OFFSET_ShipmentActualpickupDatetime---T1.0 newly added sprint 120---
		FROM (select * from MilestoneUnion QUALIFY ROW_NUMBER() OVER( PARTITION BY SourceSystemKey,UPSOrderNumber ORDER BY ActivityDate DESC ) = 1) ma 
		)
,delivery_activity AS (
		SELECT ma.SourceSystemKey
			,ma.AccountId
			,ma.UPSOrderNumber
      ,(ma.ActivityDate) AS ActivityDate
			,(CASE 
					WHEN ma.CurrentMilestoneFlag = 'Y'
						THEN ma.MilestoneOrder
					ELSE NULL
					END) AS MilestoneOrder -- c15.0
			,(case when UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
              ,'DERIVED DESTINATION SCAN'
              ,'REGULAR DELIVERY SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN'
              ,'DEPART CONSIGNEE' -- c2.9
              ,'FR' --v2.9
							)OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
              then ma.ActivityDate else null end) AS ShipmentActualDeliveryDate
			---c19.0 starts----
			,(case when UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
              ,'DERIVED DESTINATION SCAN'
              ,'REGULAR DELIVERY SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN'
              ,'DEPART CONSIGNEE' -- c2.9
              ,'FR' --v2.9
							)OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
              then ma.UTC_ActivityDate else null end) AS UTC_ShipmentActualDeliveryDate
			,(case when UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
              ,'DERIVED DESTINATION SCAN'
              ,'REGULAR DELIVERY SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN'
              ,'DEPART CONSIGNEE' -- c2.9
              ,'FR' --v2.9
							)OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
              then ma.TZ_OFFSET_ActivityDate else null end
					) AS TZ_OFFSET_ShipmentActualDeliveryDate
			,(CASE 
					WHEN MA.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							) OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') 
						THEN 1
					ELSE 0
					END) AS activity_flag
			,(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
              ,'DELIVER' --v2.3
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
              ,'DERIVED DESTINATION SCAN'
              ,'REGULAR DELIVERY SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN'
              ,'ARRIVE CONSIGNEE'
              ,'DEPART CONSIGNEE' -- c2.9
							) OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
							THEN ma.ActivityDate
					ELSE NULL
					END) AS actualDeliveryDateTime_Movement
			,(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
              ,'DELIVER' --v2.3
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
              ,'DERIVED DESTINATION SCAN'
              ,'REGULAR DELIVERY SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN'
              ,'ARRIVE CONSIGNEE'
              ,'DEPART CONSIGNEE' -- c2.9
							) OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_actualDeliveryDateTime_Movement
			,(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
              ,'DELIVER' --v2.3
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
              ,'DERIVED DESTINATION SCAN'
              ,'REGULAR DELIVERY SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN'
              ,'ARRIVE CONSIGNEE'
              ,'DEPART CONSIGNEE' -- c2.9
							) OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_actualDeliveryDateTime_Movement
			--c19.0 ends---
			,(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							) OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN 1
					ELSE 0
					END) AS activity_Movement_flag
			,(CASE 
					WHEN upper(ma.ActivityCode) = 'DELIVER'
						AND ma.ActivityDate IS NOT NULL
						THEN 1
					ELSE 0
					END) AS ActivityCodeDelivery_status
			,(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
							)OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.ActivityDate
					ELSE NULL
					END) AS m1_ActualDeliveryDateTime
			--c19.0 starts---
			,(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
							)OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_m1_ActualDeliveryDateTime
			,(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
							)OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_m1_ActualDeliveryDateTime
			,(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							) OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN 1
					ELSE 0
					END) AS ma_ShipmentDeliveryDate_flag
			,(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
              ,'REGULAR DELIVERY SCAN'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN' 
							) OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.PROOF_OF_DELIVERY_NAME
					ELSE NULL
					END) AS proof_of_delivery_name -- change log
			,(CASE 
					WHEN UPPER(ma.ActivityCode) IN ( ----CH1.0----
							'D'
							,'D1'
							,'D9'
              ,'REGULAR DELIVERY SCAN'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN' 
							) OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS proof_of_delivery_date_time
			,(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
              ,'REGULAR DELIVERY SCAN'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN' 
							----CH1.0----
							) OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.UTC_PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS UTC_proof_of_delivery_date_time
			,(CASE 
					WHEN UPPER(ma.ActivityCode) IN ( ----CH1.0----
							'D'
							,'D1'
							,'D9'
							----CH1.0----
              ,'REGULAR DELIVERY SCAN'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN' 
							----CH1.0----
							) OR (ma.UpsTransportSourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS TZ_OFFSET_proof_of_delivery_date_time
		FROM (select * from MilestoneUnion
        where UPPER(ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
              ,'DELIVER' --v2.3
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
              ,'DERIVED DESTINATION SCAN'
              ,'REGULAR DELIVERY SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN'
              ,'ARRIVE CONSIGNEE'
              ,'DEPART CONSIGNEE' -- c2.9
							,'10')
     QUALIFY ROW_NUMBER() OVER( PARTITION BY SourceSystemKey,UPSOrderNumber ORDER BY ActivityDate DESC ) = 1) ma 
)
/*
,current_milestone AS (
    select *,(MilestoneName) CurrentMilestoneName
			  ,(try_cast(MilestoneDate AS TIMESTAMP)) CurrentMilestoneDate 
    from MilestoneUnion 
    where MilestoneCompletionFlag = 'Y' and NVL(MilestoneName,'') <> ''
    QUALIFY ROW_NUMBER() OVER( PARTITION BY SourceSystemKey,UPSOrderNumber ORDER BY MilestoneOrder desc, ActivityDate DESC ) = 1)
    */
--T4.0 start
,CurrentMilestone AS (
		SELECT ma.*,(MilestoneName) CurrentMilestoneName
				,(try_cast(ActivityDate AS TIMESTAMP)) CurrentMilestoneDate
		FROM MilestoneUnion ma
		JOIN fact_order_cte fto on ma.sourcesystemkey = fto.source_system_key 
  				and ma.upsorderNumber = fto.ups_order_Number
				and ma.AccountId = fto.cust_GLD_ACCOUNT_MAPPED_KEY
				--and FTO.TRANSACTION_TYPE_ID = ma.TransactionTypeId		--handling international to domestic conversion
				
		WHERE ma.CurrentMilestoneFlag = 'Y' and NVL(ma.MilestoneName,'') <> ''
			and ma.is_deleted = 0 AND ma.SOURCESYSTEMKEY in {source_system_key}
		QUALIFY ROW_NUMBER() OVER ( 
  			PARTITION BY ma.SourceSystemKey,ma.UPSOrderNumber,ma.AccountId 
     		ORDER BY ma.MilestoneOrder desc, ma.ActivityDate DESC ) = 1
		)
--T4.0 end  	
	    
,detail_milestone AS (
		SELECT AccountId
			,UPSOrderNumber
			,DP_SERVICELINE_KEY
      ,SourceSystemKey                                 -----v1.6 
			,sort_array(collect_list(named_struct('MilestoneOrder', MilestoneOrder, 
                                        'ShipmentMileStone', ShipmentMileStones, 
                                        'templateType', templateType, 
                                        'MilesStoneEstimatedDateTime', MilesStoneEstimatedDateTime, 
                                        'MilesStoneCompletionDateTime', MilesStoneCompletionDateTime,
                                        'activityCount', activityCount,
                                        'UTC_MilesStoneEstimatedDateTime', UTC_MilesStoneEstimatedDateTime,
                                        'UTC_MilesStoneCompletionDateTime', UTC_MilesStoneCompletionDateTime,
                                        'TZ_OFFSET_MilesStoneEstimatedDateTime', TZ_OFFSET_MilesStoneEstimatedDateTime,
                                        'TZ_OFFSET_MilesStoneCompletionDateTime', TZ_OFFSET_MilesStoneCompletionDateTime 
                                        ))) AS DetailMilestone  --c19.0
		FROM (
			SELECT TBL.MilestoneOrder
				,TBL.MilestoneName ShipmentMileStones
				,TBL.templateType AS templateType
				,MAX(date_format(TBL.MilesStoneEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) MilesStoneEstimatedDateTime
				,MAX(date_format(TBL.UTC_MilesStoneEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) UTC_MilesStoneEstimatedDateTime --c19.0
				,MAX(try_cast(TBL.TZ_OFFSET_MilesStoneEstimatedDateTime as decimal(4,2))) TZ_OFFSET_MilesStoneEstimatedDateTime  --c19.0
				,MAX(date_format(TBL.MilesStoneCompletionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) AS MilesStoneCompletionDateTime
				,MAX(date_format(TBL.UTC_MilesStoneCompletionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) AS UTC_MilesStoneCompletionDateTime --c19.0
				,MAX(try_cast(TBL.TZ_OFFSET_MilesStoneCompletionDateTime as decimal(4,2))) AS TZ_OFFSET_MilesStoneCompletionDateTime --c19.0
				,MAX(TBL.activityCount) AS activityCount
				,TBL.AccountId
				,TBL.UPSOrderNumber
				,TBL.DP_SERVICELINE_KEY
        ,TBL.SourceSystemKey                                 -----v1.6   
			FROM (
				SELECT FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
					,FTO.SOURCE_SYSTEM_KEY AS SourceSystemKey
					,FTO.SOURCE_SYSTEM_NAME AS SourceSystemName
					,FTO.cust_GLD_ACCOUNT_MAPPED_KEY AS AccountId
					,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY
					,FTO.warehosue_WAREHOUSE_CODE AS WarehouseCode
					,TM.TransactionTypeName
					,TM.MilestoneName
					,TM.MilestoneOrder
					,TM.TransactionTypeName AS templateType
					,MA.PlannedMilestoneDate MilesStoneEstimatedDateTime
					,MA.UTC_PlannedMilestoneDate UTC_MilesStoneEstimatedDateTime  --c19.0
					,MA.TZ_OFFSET_PlannedMilestoneDate TZ_OFFSET_MilesStoneEstimatedDateTime--c19.0
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN NVL(MA.MilestoneDate, MA.ActivityDate)
						END MilesStoneCompletionDateTime
					--c19.0 starts---
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN MA.UTC_ActivityDate
						END UTC_MilesStoneCompletionDateTime
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN MA.TZ_OFFSET_ActivityDate
						END TZ_OFFSET_MilesStoneCompletionDateTime
					--c19.0 ends----
					,sum(CASE WHEN MA.MilestoneName IS NULL	THEN 0
							ELSE 1	END) OVER (PARTITION BY FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY,MA.MilestoneName) activityCount
				FROM fact_order_cte FTO
				INNER JOIN MilestoneUnion MA ON FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber and FTO.Source_system_key = MA.SourceSystemKey
        INNER JOIN sc360_uat.sc360_metadata.map_transactiontype_milestone TM --ON FTO.TRANSACTION_TYPE_ID = TM.TransactionTypeId
        ON UPPER(TM.MilestoneName) = UPPER(MA.MilestoneName)--ON FTO.TRANSACTION_TYPE_ID = TM.TransactionTypeId
					AND TM.MilestoneOrder = MA.MilestoneOrder
					AND MA.is_deleted = 0
					AND FTO.SOURCE_SYSTEM_KEY = TM.SOURCE_SYSTEM_KEY
				WHERE TM.MilestoneName <> 'ALERT'
				) TBL
			GROUP BY ShipmentMileStones
				,templateType
				,MilestoneOrder
				,AccountId
				,UPSOrderNumber
				,DP_SERVICELINE_KEY
        ,SourceSystemKey                                 -----v1.6   
			)
		GROUP BY AccountId
			,UPSOrderNumber
			,DP_SERVICELINE_KEY
      ,SourceSystemKey                                 -----v1.6   
		)
  --v0.3 start
 	,last_activity AS (
    SELECT MA.UPSOrderNumber
			,MA.SourceSystemKey
			,MA.ACTIVITY_NOTES
			,MA.ActivityDate
			,MA.ActivityName
			,MA.ActivityCode
			,ROW_NUMBER() OVER (
				PARTITION BY MA.UPSOrderNumber,MA.SourceSystemKey ORDER BY MA.ActivityDate DESC
				) ROWNUM
		FROM MilestoneUnion MA
		WHERE MA.is_deleted = 0
			AND MA.SOURCESYSTEMKEY in {source_system_key}
	)
	--v0.3 end
,last_location AS (
		SELECT MA.UPSOrderNumber
			,MA.SourceSystemKey
			,MA.ACTIVITY_NOTES
      ,CASE WHEN MA.ActivityCode IN ('D1','DELIVER','10') THEN MA.ACTIVITY_NOTES ELSE NULL END AS DELIVERY_ACTIVITY_NOTES
			,MA.ActivityDate
      ,MA.ActivityCode
			,ROW_NUMBER() OVER (
				PARTITION BY UPSOrderNumber ORDER BY ActivityDate DESC
				) ROWNUM
		FROM MilestoneUnion MA
		WHERE MA.is_deleted = 0
			AND MA.ACTIVITY_NOTES IS NOT NULL	AND MA.ACTIVITY_NOTES <> '' --v2.9
			AND MA.ActivityCode NOT IN ('AB','E')
		)
,order_tracking as ( --copy all unions

        SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
            ,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
            ,FTO.UPS_ORDER_NUMBER UPSOrderNumber
            ,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
            ,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
            ,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
            ,FTO.CarrierCode as CarrierCode
            ,FTO.carrierName AS Carrier
            ,FS.TRACKING_NUMBER
            ,NVL(FTO.CARRIER_MODE, FS.CARRIER_TYPE) CarrierType
            ,FS.Dimension_UOM ShipmentDimensions_UOM
            ,FS.Actual_Weight_UOM ShipmentWeight_UOM
            ,FS.TemperatureRange_Min
            ,FS.TemperatureRange_Max
            ,FS.TemperatureRange_UOM
            ,FS.TemperatureRange_Code
            ,FS.SHIPMENT_QUANTITY
            ,FS.SHIPMENT_DESCRIPTION
            ,FS.LOAD_AREA
            ,FS.UOM
            ,NULL ATTRIBUTE4 --version c10.0 Dechra changes
        FROM fact_order_cte FTO
        INNER JOIN sc360_uat.sc360_silver.fact_shipment FS ON (
                FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
                AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				        and FS.is_deleted = 0
                AND FS.SOURCE_SYSTEM_KEY in (1011)
                ) 
)
,in_max_act_name AS (
		SELECT array_sort(collect_set(named_struct('ActivityName', nvl(MMA.ActivityName, ''), 'MilestoneName', nvl(MA.MilestoneName, '')))) AS in_Activity_name_LIST
        ,tmpActivity.UPSOrderNumber
			,tmpActivity.SourceSystemKey
		FROM Milestone_Activity tmpActivity
		INNER JOIN MilestoneUnion MA ON MA.is_deleted = 0
			AND tmpActivity.UPSOrderNumber = MA.UPSOrderNumber
			AND tmpActivity.SourceSystemKey = MA.SourceSystemKey
			AND tmpActivity.ActivityDate_CurrMile = MA.ActivityDate
		INNER JOIN sc360_uat.sc360_metadata.map_milestone_activity MMA ON MMA.ActivityName = MA.ActivityName
			AND MMA.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
    WHERE MA.IS_INBOUND = 1
		GROUP BY tmpActivity.UPSOrderNumber
			,tmpActivity.SourceSystemKey
		)
   /* 
    ,max_activity_name AS (
        SELECT array_sort(collect_set(named_struct('WIP_ActivityName', nvl(WA.WIP_ActivityName,''),
                                  'upper_WIP_ActivityName',upper(WA.WIP_ActivityName),
                                  'Type',nvl(WA.Type, ''),
                                  'WIPActivityOrderId', nvl(WA.WIPActivityOrderId, ''),
                                  'ActivityCode' , nvl(MA.ActivityCode,''),   
                                  'ActivityDate' , nvl(MA.ActivityDate,''),
                                  'MilestoneName', nvl(WA.MilestoneName, '')))) AS Activity_name_LIST --T2.0
            ,tmpActivity.UPSOrderNumber
            ,tmpActivity.SourceSystemKey
        FROM Milestone_Activity tmpActivity
        INNER JOIN MilestoneUnion MA ON MA.is_deleted = 0
            AND tmpActivity.UPSOrderNumber = MA.UPSOrderNumber
            AND tmpActivity.SourceSystemKey = MA.SourceSystemKey
            AND tmpActivity.ActivityDate_CurrMile = MA.ActivityDate
			AND MA.CurrentMilestoneFlag = 'Y'   -- c20.0 --99166
			INNER JOIN sc360_uat.sc360_metadata.wh_wip_mapping_activity WA ON MA.ActivityName = WA.ActivityName
                AND MA.SourceSystemKey = WA.SOURCE_SYSTEM_KEY       
        GROUP BY tmpActivity.UPSOrderNumber
            ,tmpActivity.SourceSystemKey
        )
        */

        -- T4.0 start here
,max_activity_name AS (   ------------------v1.3 start
        SELECT array_sort(collect_set(named_struct('WIP_ActivityName', nvl(WA.WIP_ActivityName,''),
                                  'upper_WIP_ActivityName',upper(WA.WIP_ActivityName),
                                  'Type',nvl(WA.Type, ''),
                         'WIPActivityOrderId', nvl(WA.WIPActivityOrderId, ''),
                         'ActivityCode' , nvl(tmpActivity.ActivityCode, ''), 
                         'ActivityDate' , nvl(tmpActivity.ActivityDate, ''),
                         --'UTC_ActivityDate' , nvl(tmpActivity.UTC_ActivityDate, ''),
                         --'TZ_OFFSET_ActivityDate' , nvl(tmpActivity.TZ_OFFSET_ActivityDate, ''),
                         'MilestoneName', nvl(WA.MilestoneName, '')))) AS Activity_name_LIST ----CH1.3 --T16.0
            ,tmpActivity.UPSOrderNumber
            ,tmpActivity.SourceSystemKey
            
			,upper(WA.WIP_ActivityName) as CurrentWIPActivityName	--T4.0
			,upper(WA.Type) as CurrentWIPActivityType				--T4.0
        FROM CurrentMilestone tmpActivity							--T4.0
        INNER JOIN sc360_uat.sc360_metadata.wh_wip_mapping_activity WA ON tmpActivity.ActivityName = WA.ActivityName
                AND tmpActivity.SourceSystemKey = WA.SOURCE_SYSTEM_KEY       
        GROUP BY tmpActivity.UPSOrderNumber
            ,tmpActivity.SourceSystemKey
			
			,upper(WA.WIP_ActivityName)								--T4.0
			,upper(WA.Type)											--T4.0
        )
,detailwipactivity as 
            (select AccountId, UPSOrderNumber,DP_SERVICELINE_KEY,SourceSystemKey
            ,sort_array(collect_list(named_struct('MilestoneName',MilestoneName,
            									'wip_activityName', wip_activityName,
                     							'ActivityCode',ActivityCode,
            									'ActivityName',ActivityName,
                     							'ActivityDate',ActivityDate,
                            					'UTCActivityDate',UTC_ActivityDate))) 
            	AS DetailWipActivity
            ,MAX(CASE WHEN lower(wip_activityName) = 'shipped' THEN ActivityDate ELSE NULL END) AS ShippedDate						--T4.0
            ,MAX(CASE WHEN lower(wip_activityName) = 'shipped' THEN UTC_ActivityDate ELSE NULL END) AS UTC_ShippedDate			  --T4.0
            ,MAX(CASE WHEN lower(wip_activityName) = 'shipped' THEN TZ_OFFSET_ActivityDate ELSE NULL END) AS TZ_OFFSET_ShippedDate			  --T4.0
            From 
            (select FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId, FTO.UPS_Order_Number UPSOrderNumber, FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY, FTO.Source_System_Key sourcesystemkey,WA.MilestoneName, WA.wip_activityName, mA.ActivityCode,MA.ActivityName, MA.ActivityDate, MA.UTC_ActivityDate, MA.TZ_OFFSET_ActivityDate			--T4.0
            FROM fact_order_cte FTO 
            inner join MilestoneUnion MA on FTO.UPS_ORDER_NUMBER = MA.UPSORDERNUMBER and FTO.SOURCE_SYSTEM_KEY=MA.SOURCESYSTEMKEY 
            inner join sc360_uat.sc360_metadata.wh_wip_mapping_activity WA ON MA.ActivityName = WA.ActivityName         
            where 
                 FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber AND FTO.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
                AND  ma.ActivityName = wa.ActivityName AND  WA.ActivityCode = MA.ActivityCode          
                AND WA.SOURCE_SYSTEM_KEY = MA.SourceSystemKey         
                AND WA.MilestoneName = MA.MilestoneName  AND MA.is_deleted = 0 AND FTO.IS_INBOUND = 0 AND MA.IS_INBOUND = 0 AND FTO.is_deleted = 0
                )  
            Group by AccountId, UPSOrderNumber, DP_SERVICELINE_KEY, SourceSystemKey
			)
   -- T4.0 ends here
,tracking AS (
		SELECT SOT.UPSOrderNumber as UPSOrderNumber
			,SOT.sourcesystemkey as sourcesystemkey
            ,MIN(SOT.TemperatureRange_Min) as TemperatureRange_Min  --T2.0 change
			,MAX(SOT.TemperatureRange_Max) as TemperatureRange_Max  --T2.0 change
			,COUNT(CASE 
					WHEN SOT.TRACKING_NUMBER IS NOT NULL
						THEN SOT.TRACKING_NUMBER
					ELSE NULL
					END) CarrierShipmentCount ---version 1.5
			,array_sort(collect_set(nvl(SOT.TRACKING_NUMBER, ""))) AS TRACKING_NUMBER_LIST
      ,Sum(nvl(try_cast(SOT.SHIPMENT_QUANTITY AS INT), 0)) as Sumshipmenquantity
			,array_sort(collect_set(named_struct('ShipmentDimensions', nvl(SOT.ShipmentDimensions, ''), 
                'ShipmentWeight', nvl(SOT.ShipmentWeight, ''), 
                'Tracking_Number', CASE WHEN SOT.TRACKING_NUMBER IS NOT NULL THEN SOT.TRACKING_NUMBER ELSE NULL END, 
                'CarrierCode', nvl(SOT.CarrierCode, ''), 
                'CarrierType', nvl(SOT.CarrierType, ''), 
                'carrierName', CASE WHEN SOT.sourcesystemkey = '1011' THEN nvl(SOT.CarrierCode, '') ELSE nvl(SOT.Carrier, '') END, --T2.3
                'ShipmentDimensions_UOM', nvl(SOT.ShipmentDimensions_UOM, ''), 
                'ShipmentWeight_UOM', nvl(SOT.ShipmentWeight_UOM, ''), 
                'LOAD_AREA', nvl(SOT.LOAD_AREA, ''), 
                'ShipmentDescription', nvl(SOT.SHIPMENT_DESCRIPTION, ''), 
                'ShipmentQuantity', nvl(try_cast(SOT.SHIPMENT_QUANTITY AS INT), 0), 
                'UnitOfMeasurement', nvl(SOT.UOM, ''), 
                'TempRangeMin', nvl(SOT.TemperatureRange_Min, ''), 
                'TempRangeMax', nvl(SOT.TemperatureRange_Max, '')))) tracking
		FROM (SELECT * FROM order_tracking QUALIFY DENSE_RANK() OVER(PARTITION BY UPSOrderNumber,sourcesystemkey ORDER BY ATTRIBUTE4 NULLS LAST)=1) SOT
		GROUP BY sot.UPSOrderNumber
			,sot.sourcesystemkey
		)
,fact_order_line AS (
		SELECT FTOL.PartnerId as SourceSystemKey
          ,FTOL.orderNumber as UpsOrderNumber
          ,d.IS_INBOUND as IS_INBOUND
          ,array_sort(collect_set(FTOL.DispositionCode)) as DISPOSITIONCODELIST		--T4.0
          ,CASE WHEN d.IS_INBOUND = 1 
              THEN named_struct('ReceiptNumber',array_sort(collect_set(distinct FTOL.itemDetails.receiptNumber ))) 
              ELSE null END AS ReceiptNumber
          ,MAX(FTOL.clientAsnNumber) as clientAsnNumber
          ,SUM(FTOL.orderNumber) ORDER_LINE_COUNT
          ,SUM(FTOL.shippedQuantity) SHIPPED_QUANTITY
          ,max(CASE 
              WHEN nvl(FTOL.orderCancelledReason, '') <> ''
                THEN 'Y'
              ELSE NULL
              END) AS ShipmentLineCanceledFlag
          ,max(CASE 
              WHEN nvl(FTOL.orderCancelledReason, '') <> ''
                THEN FTOL.orderCancelledDateTime
              ELSE NULL
              END) AS ShipmentLineCanceledDate
          --c19.0 starts--
          --,max(CASE 
          --    WHEN nvl(FTOL.ORDER_LINE_CANCELLED_FLAG, 'Y') = 'Y'
          --      THEN FTOL.UTC_OL_CANCELLED_DATE
          --    ELSE NULL
          --    END) AS UTC_ShipmentLineCanceledDate
          --,max(CASE 
          --    WHEN nvl(FTOL.ORDER_LINE_CANCELLED_FLAG, 'Y') = 'Y'
          --      THEN FTOL.TZ_OFFSET_OL_CANCELLED_DATE
          --    ELSE NULL
          --    END) AS TZ_OFFSET_ShipmentLineCanceledDate
          --c19.0 ends--
          ,SUM(nvl(FTOL.receivedQuantity,0)) SKUQuantity_sum   --T3.0
          ,named_struct('VSN',array_sort(collect_set(FTOL.itemDetails.vendorSerialNumber)),
                        'VCL',array_sort(collect_set(FTOL.itemDetails.vendorLotNumber)),
                        'LPN',array_sort(collect_set(FTOL.itemDetails.lpn)),
                        'Designator',array_sort(collect_set(FTOL.dispositionCode)))  as OrderLineDetail
      FROM sc360_uat.bronze_partner.partner_order_line FTOL
      join fact_order_cte d 
        on FTOL.PartnerId = d.SOURCE_SYSTEM_KEY and FTOL.orderNumber = d.UPS_ORDER_NUMBER
      GROUP BY FTOL.PartnerId
        ,FTOL.orderNumber
        ,d.IS_INBOUND
		)
,exception AS (
		SELECT UPSOrderNumber
			,SourceSystemKey
			--,me.client_sduk --T2.6
			,array_sort(collect_set(CASE 
					WHEN max_exception_rn = 1
						THEN named_struct('exceptionReason', nvl(me.ExceptionReason, ''), 'exceptionType', nvl(me.exceptionType, ''), 'ExceptionCreatedDate',nvl(me.ExceptionCreatedDate, ''),'ExceptionDescription',nvl(me.ExceptionDescription,''), 'ExceptionPrimaryIndicator', nvl(ExceptionPrimaryIndicator, ''),'UTC_ExceptionCreatedDate',nvl(me.UTC_ExceptionCreatedDate,''),'TZ_OFFSET_ExceptionCreatedDate',try_cast(me.TZ_OFFSET_ExceptionCreatedDate as decimal(4,2)) )--version c3.20  --c19.0
					ELSE NULL
					END)) AS exception_list1
			,array_sort(collect_set(CASE 
					WHEN max_exception2_rn = 1
						THEN named_struct('exceptionReason', nvl(me.ExceptionReason, ''), 'exceptionType', nvl(me.exceptionType, ''), 'ExceptionCreatedDate',nvl(me.ExceptionCreatedDate, ''),'ExceptionDescription',nvl(me.ExceptionDescription,''),'ExceptionPrimaryIndicator', nvl(ExceptionPrimaryIndicator, ''),'UTCExceptionCreatedDate',nvl(me.UTCExceptionCreatedDate, ''),'OTZExceptionCreatedDate',nvl(me.OTZExceptionCreatedDate,''),'UTC_OTZ_ExceptionCreatedDate',nvl(me.UTC_OTZ_ExceptionCreatedDate,''),'TZ_OFFSET_OTZ_ExceptionCreatedDate',try_cast(me.TZ_OFFSET_OTZ_ExceptionCreatedDate as decimal(4,2)),'TZ_OFFSET_ExceptionCreatedDate',try_cast(me.TZ_OFFSET_ExceptionCreatedDate as decimal(4,2)) )--version c3.20 --version c3.23
					ELSE NULL
					END)) AS exception_list2  --c19.0
			,array_sort(collect_set(named_struct('exceptionType', nvl(ExceptionType, ''), 'ExceptionReasonType', nvl(ExceptionReasonType, ''), 'exceptionReason', nvl(exceptionReason, ''),'ExceptionPrimaryIndicator', nvl(ExceptionPrimaryIndicator, ''), 'ExceptionCategory', nvl(ExceptionCategory, ''), 'OTZ_ExceptionCreatedDate', nvl(OTZ_ExceptionCreatedDate, ''),'UTC_ExceptionCreatedDate', nvl(UTC_ExceptionCreatedDate, ''),'ExceptionCreatedDate',nvl(ExceptionCreatedDate,''),'UTC_OTZ_ExceptionCreatedDate',nvl(UTC_OTZ_ExceptionCreatedDate, ''),'TZ_OFFSET_OTZ_ExceptionCreatedDate',try_cast(TZ_OFFSET_OTZ_ExceptionCreatedDate as decimal(4,2)),'TZ_OFFSET_ExceptionCreatedDate',try_cast(TZ_OFFSET_ExceptionCreatedDate as decimal(4,2))))) AS exception_list3--c19.0--CH1.6
        ,lower(array_join(collect_set(trim(SUBSTRING_INDEX(nvl(exceptionReason, ''),'*',3))) ,'|')) as exceptionReason_cleansed -- version c4.0
        ,count(me.ExceptionCreatedDate) as total_exception --T5.0
        ,me.ExceptionReason ExceptionReason
		FROM (
			SELECT o.UPS_ORDER_NUMBER as UPSOrderNumber
			,o.SOURCE_SYSTEM_KEY SourceSystemKey
      ,EX.EXCEPTION_CREATED_DATE_OTZ AS ExceptionCreatedDate ----version c3.20
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_ExceptionCreatedDate
			,cast (EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ as decimal(4,2)) as TZ_OFFSET_ExceptionCreatedDate  --c19.0
      ,CASE WHEN EX.SOURCE_SYSTEM_KEY = 1011 THEN EX.UTC_EXCEPTION_CREATED_DATE_OTZ ELSE EX.UTC_EXCEPTION_CREATED_DATE_OTZ END AS UTCExceptionCreatedDate
			,EX.EXCEPTION_CREATED_DATE_OTZ OTZ_ExceptionCreatedDate
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_OTZ_ExceptionCreatedDate --c19.0
			,try_cast(EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ as decimal(4,2)) as TZ_OFFSET_OTZ_ExceptionCreatedDate --c19.0
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS OTZExceptionCreatedDate -- version c3.23
			,EX.LOFST_EXCEPTION_CREATED_DATE_OTZ LOFST_ExceptionCreatedDate_OTZ
			,EX.EXCEPTION_CREATED_DATE_DTZ ExceptionCreatedDate_DTZ
			,EX.LOFST_EXCEPTION_CREATED_DATE_DTZ LOFST_ExceptionCreatedDate_DTZ
			,EX.EXCEPTION_DESCRIPTION ExceptionDescription
			,EX.EXCEPTION_EVENT ExceptionEvent
			,EX.EXCEPTION_REASON ExceptionReason
			,EX.EXCEPTION_REASON_TYPE ExceptionReasonType
			,EX.EXCEPTION_CATEGORY ExceptionCategory
			,EX.RESPONSIBLE_PARTY ResponsibleParty
			,EX.EXCEPTION_PRIMARY_INDICATOR ExceptionPrimaryIndicator
			,EX.EXCEPTION_COUNT ExceptionCount
			,EX.TRANSPORTATION_EXCEPTION_SDUK TRANSPORTATION_EXCEPTION_SDUK
			,MMA.ActivityName AS ExceptionType
			,rank() OVER (
							PARTITION BY EX.UPS_ORDER_NUMBER
							,EX.SOURCE_SYSTEM_KEY ORDER BY EX.EXCEPTION_CREATED_DATE_OTZ DESC
							) max_exception_rn
			,rank() OVER (
				PARTITION BY EX.UPS_ORDER_NUMBER
				,EX.SOURCE_SYSTEM_KEY ORDER BY EX.EXCEPTION_CREATED_DATE_OTZ DESC
				) max_exception2_rn
			,EX.EXCEPTION_TYPE, --CH1.4
  				EX.EXCEPTION_CAUSE, --CH1.4
  				EX.EXCEPTION_ERROR --CH1.4
			,row_number() over (partition by EX.SOURCE_SYSTEM_KEY,EX.UPS_ORDER_NUMBER order by EX.EXCEPTION_CREATED_DATE_OTZ desc) exception_rn --CH1.4
		FROM fact_order_cte o
		JOIN sc360_uat.sc360_silver.fact_transportation_exception EX ON O.UPS_TRANSPORT_ORDER_NUMBER = EX.UPS_ORDER_NUMBER
		AND EX.SOURCE_SYSTEM_KEY = o.SOURCE_SYSTEM_KEY and Ex.is_deleted = 0
		LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MMA ON MMA.ActivityCode = EX.EXCEPTION_EVENT
			AND MMA.SOURCE_SYSTEM_KEY = EX.SOURCE_SYSTEM_KEY
    Union
      SELECT o.UPS_ORDER_NUMBER as UPSOrderNumber
			,o.SOURCE_SYSTEM_KEY SourceSystemKey
      ,o.exceptionCreatedDate AS ExceptionCreatedDate
			,o.exceptionCreatedDate UTC_ExceptionCreatedDate
			,cast (o.exceptionCreatedDateOffset as decimal(4,2)) as TZ_OFFSET_ExceptionCreatedDate
      ,null AS UTCExceptionCreatedDate
			,null OTZ_ExceptionCreatedDate
			,null UTC_OTZ_ExceptionCreatedDate
			,null as TZ_OFFSET_OTZ_ExceptionCreatedDate
      ,null AS OTZExceptionCreatedDate
			,null LOFST_ExceptionCreatedDate_OTZ
			,null ExceptionCreatedDate_DTZ
			,null LOFST_ExceptionCreatedDate_DTZ
			,o.reasonDescription ExceptionDescription
			,o.reasonCode ExceptionEvent
			,o.reasonDescription ExceptionReason
			,o.exceptionReasonType ExceptionReasonType
			,o.exceptionCategory ExceptionCategory
			,null ResponsibleParty
			,o.exceptionPrimaryIndicator ExceptionPrimaryIndicator
			,1 as ExceptionCount
			,null TRANSPORTATION_EXCEPTION_SDUK
			,o.exceptionType AS ExceptionType
			,1 max_exception_rn
			,1 max_exception2_rn
			,o.exceptionType as EXCEPTION_TYPE
  		,o.exceptionReasonType
  		,o.reasonDescription
			,1 as exception_rn
		FROM fact_order_cte o
    where o.exceptionCategory is not null or o.exceptionType is not null or o.reasonCode is not null
		) me
LEFT JOIN sc360_uat.sc360_silver.fact_transportation FTTR ON (
				CASE 
					WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
						THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, me.SourceSystemKey)
					ELSE FTTR.SOURCE_SYSTEM_KEY
					END in (me.SourceSystemKey,1009)
				AND CASE 
					WHEN FTTR.TRANS_ONLY_FLAG -- has 1 to many relation ship hence bringing its key in the result
						= 'NON_TRANS'
						THEN FTTR.UPS_WMS_ORDER_NUMBER
					ELSE FTTR.UPS_ORDER_NUMBER
					END = me.UPSOrderNumber
				)
   
		GROUP BY UPSOrderNumber
			,SourceSystemKey
      ,ExceptionReason
)
,total_charge AS (
                SELECT  RC.UPS_ORDER_NUMBER,
                        RC.SOURCE_SYSTEM_KEY,
                        SUM(try_cast(RC.CHARGE AS DECIMAL(10, 2))) AS totalCharge,
                        RC.CURRENCY_CODE,
                        RC.CHARGE_LEVEL
                FROM sc360_uat.sc360_silver.fact_transportation_rates_charges RC
                INNER JOIN fact_order_cte FTO ON RC.is_deleted = 0 
                --AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = RC.UPS_ORDER_NUMBER				 
               -- AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = RC.SOURCE_SYSTEM_KEY
                AND FTO.UPS_TRANSPORT_ORDER_NUMBER=RC.UPS_ORDER_NUMBER
                AND FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY=RC.SOURCE_SYSTEM_KEY
                AND RC.SOURCE_SYSTEM_KEY in (1011)--PS1.1
                LEFT JOIN sc360_uat.sc360_silver.fact_transportation FTTR ON (
				CASE 
					WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
						THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, RC.SOURCE_SYSTEM_KEY)
					ELSE FTTR.SOURCE_SYSTEM_KEY
					END in (RC.SOURCE_SYSTEM_KEY,1009)
				AND CASE 
					WHEN FTTR.TRANS_ONLY_FLAG	= 'NON_TRANS'
						THEN FTTR.UPS_WMS_ORDER_NUMBER
					ELSE FTTR.UPS_ORDER_NUMBER
					END = RC.UPS_ORDER_NUMBER
				)
                group by RC.UPS_ORDER_NUMBER,
                        RC.SOURCE_SYSTEM_KEY,
                        RC.CURRENCY_CODE,
                        RC.CHARGE_LEVEL
            )
  ,financial_total_charge AS (
			SELECT O.UPS_ORDER_NUMBER
				,O.SOURCE_SYSTEM_KEY
				--,O.client_sduk --T2.6
				,SUM(try_cast(P.CHARGE AS DECIMAL(10, 2))) as TotalCustomerCharge
        ,SUM(try_cast(T.SHIPMENT_QUANTITY AS DECIMAL(10,2))) ShipmentQnty 
				,max(P.CURRENCY_CODE) AS totalcurrency
			FROM fact_order_cte O
            JOIN sc360_uat.sc360_silver.fact_transportation ST ON ST.is_deleted = 0
               -- AND CASE WHEN o.IS_INBOUND in (2,1) THEN O.UPS_ORDER_NUMBER ELSE O.UPS_TRANSPORT_ORDER_NUMBER END = ST.UPS_ORDER_NUMBER   
               -- AND CASE WHEN IS_INBOUND IN (2,1) THEN ST.SOURCE_SYSTEM_KEY ELSE ST.UPS_WMS_SOURCE_SYSTEM_KEY END = O.SOURCE_SYSTEM_KEY
               AND O.UPS_TRANSPORT_ORDER_NUMBER=ST.UPS_ORDER_NUMBER
                AND O.UPS_TRANSPORT_SOURCE_SYSTEM_KEY=ST.SOURCE_SYSTEM_KEY
				--and case when O.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then O.client_sduk = ST.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
				AND ST.SOURCE_SYSTEM_KEY in (1011)--PS1.1
        JOIN order_tracking T ON O.UPS_ORDER_NUMBER=T.UPSORDERNUMBER and O.SOURCE_SYSTEM_KEY=T.SourceSystemKey  --and T.is_deleted = 0
            JOIN sc360_uat.sc360_silver.fact_transportation_rates_charges P on 
                    P.UPS_ORDER_NUMBER = ST.UPS_ORDER_NUMBER and P.SOURCE_SYSTEM_KEY=ST.SOURCE_SYSTEM_KEY AND P.CHARGE_LEVEL = 'CUSTOMER_RATES'  
					and case when P.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then P.client_sduk = ST.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
				AND P.SOURCE_SYSTEM_KEY in (1011)--PS1.1
    LEFT JOIN sc360_uat.sc360_silver.fact_transportation FTTR ON (
				CASE 
					WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
						THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, P.SOURCE_SYSTEM_KEY)
					ELSE FTTR.SOURCE_SYSTEM_KEY
					END in (P.SOURCE_SYSTEM_KEY,1009)
				AND CASE 
					WHEN FTTR.TRANS_ONLY_FLAG	= 'NON_TRANS'
						THEN FTTR.UPS_WMS_ORDER_NUMBER
					ELSE FTTR.UPS_ORDER_NUMBER
					END = P.UPS_ORDER_NUMBER
				)
			WHERE O.ORDER_CANCELLED_FLAG = 'N' and p.is_deleted = 0
			GROUP BY O.UPS_ORDER_NUMBER
              ,O.SOURCE_SYSTEM_KEY
			)
,trans_missed_delivery AS (
            select o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY, 
            (CASE WHEN ML.CurrentMilestoneNAME in ('TRANSPORTATION PLANNING','IN TRANSIT','CUSTOMS','PICKUP READY','LOADING BEGIN','PICKED UP','BOOKED')
                  THEN 1 ELSE 0 END) as MissedDeliveredCount
            ,(CASE WHEN ML.CurrentMilestoneNAME in ('TRANSPORTATION PLANNING','IN TRANSIT','CUSTOMS','PICKUP READY') 
                  THEN 1 ELSE 0 END) as MissedDeliveredCount_managed
            from fact_order_cte  o
            LEFT JOIN current_milestone ML ON (o.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
                                  AND o.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
                                  AND o.UPS_ORDER_NUMBER = ML.UPSOrderNumber  )
            where o.ORDER_CANCELLED_FLAG = 'N'
            )
,ship_references	 AS (
			SELECT FO.UPS_ORDER_NUMBER
					,FO.SOURCE_SYSTEM_KEY
          ,Max(CASE WHEN TR.ReferenceType = 'PACKAGE REFERENCE' and ReferenceLevel in ('SHIPMENT_REFERENCE','shipunit_reference') 
                    THEN  TR.ReferenceValue ELSE NULL END ) AS packageReference -- version 3.21
					,array_sort(collect_set(named_struct('referenceType', 
                      CASE WHEN ReferenceLevel in ('SHIPMENT_REFERENCE','shipunit_reference') THEN nvl(TR.ReferenceType, '') ELSE '' END, 
                                              'referenceValue', 
                      CASE WHEN ReferenceLevel in ('SHIPMENT_REFERENCE','shipunit_reference') THEN nvl(TR.ReferenceValue, '') ELSE '' END))) AS shipunit_reference 
          ,array_sort(collect_set(named_struct('referenceType', 
                      CASE WHEN ReferenceLevel = 'shipitem_reference' THEN nvl(TR.ReferenceType, '') ELSE '' END,
                                                'referenceValue', 
                      CASE WHEN ReferenceLevel = 'shipitem_reference' THEN nvl(TR.ReferenceValue, '') ELSE '' END))) AS shipitem_reference
			FROM sc360_uat.sc360_gold.digital_summary_transportation_references TR --TODO:invlude json references
      JOIN fact_order_cte FO ON FO.UPS_TRANSPORT_ORDER_NUMBER = TR.UPSOrderNumber AND FO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = TR.SOURCESYSTEMKEY
			WHERE  TR.is_deleted = 0 AND TR.SOURCESYSTEMKEY in (1011)
			GROUP BY FO.UPS_ORDER_NUMBER,FO.SOURCE_SYSTEM_KEY
			)
,inbound_line2 as (select 
    FTO.SOURCE_SYSTEM_KEY,
    FTO.UPS_ORDER_NUMBER,
    array_sort(collect_set(nvl(TD.UPS_ORDER_NUMBER,""))) AS TransportOrderNumber
    from fact_order_cte FTO
    inner join sc360_uat.sc360_silver.fact_transport_details TD on  TD.CLIENT_ASN = FTO.CUSTOMER_ORDER_NUMBER --recheck join condition
    where FTO.IS_INBOUND = 1 and FTO.IS_ASN = 1  and NVL(FTO.CUSTOMER_ORDER_NUMBER,'') <> '' and TD.source_system_key = 1011
    GROUP BY
      FTO.Source_System_key,
      FTO.UPS_ORDER_NUMBER
    )
    ,loadReference_Claim AS (
        select d.UPS_Order_Number	,
              d.Source_System_Key 
              ,REFERENCE_TYPE 
              ,REFERENCE_VALUE
        from sc360_uat.sc360_silver.fact_transportation_references TR
        join fact_order_cte d ON TR.source_system_key = d.UPS_TRANSPORT_SOURCE_SYSTEM_KEY and TR.ups_order_Number = d.UPS_TRANSPORT_ORDER_NUMBER
        where TR.REFERENCE_LEVEL = 'LoadReference_Claim' and TR.is_deleted = 0
        AND TR.SOURCE_SYSTEM_KEY in (1011)
        --UNION
        --select
        --    UPS_ORDER_NUMBER,
        --    SOURCE_SYSTEM_KEY,
        --    ref.referenceType as REFERENCE_TYPE,
        --    ref.referenceValue as REFERENCE_VALUE
        --from (select  
        --      UPS_ORDER_NUMBER,
        --      SOURCE_SYSTEM_KEY,
        --      ShipmentReferences,
        --      explode(ShipmentReferences) ref
        --    from fact_order_cte)
    )
,temperature_log_At_Risk AS (
			SELECT  
          CC.UPSOrderNumber as UPS_Order_Number
				,CC.SourceSystemKey as Source_System_Key
				,max(CC.TemperatureInCelsius) as maxtemplog
         ,min(CC.TemperatureInCelsius) as mintemplog  
        ,MAX(CC.COMPLETE_DATE) AS COMPLETE_DATE
			FROM fact_order_cte O
			LEFT JOIN sc360_uat.sc360_gold.digital_summary_transportation_callcheck CC ON O.UPS_TRANSPORT_ORDER_NUMBER = CC.UPSOrderNumber
		AND CC.STATUSDETAILTYPE = 'TemperatureTracking' AND CC.SOURCESYSTEMKEY =  o.SOURCE_SYSTEM_KEY--PS1.1
    LEFT JOIN sc360_uat.sc360_silver.fact_transportation FTTR ON (
				CASE 
					WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
						THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, CC.SourceSystemKey)
					ELSE FTTR.SOURCE_SYSTEM_KEY
					END in (CC.SourceSystemKey,1009)
				AND CASE 
					WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
						THEN FTTR.UPS_WMS_ORDER_NUMBER
					ELSE FTTR.UPS_ORDER_NUMBER
					END = CC.UPSOrderNumber
				)
        group by CC.UPSOrderNumber,CC.SourceSystemKey
			)
SELECT distinct
    md5(CONCAT(o.source_system_key, o.cust_GLD_ACCOUNT_MAPPED_KEY, o.shipmentNumber)) AS ID,
    o.cust_GLD_ACCOUNT_MAPPED_KEY as AccountId,
    o.cust_DP_SERVICELINE_KEY as DP_SERVICELINE_KEY,
    o.ServiceLevel AS ServiceLevel,
    CASE WHEN o.SOURCE_SYSTEM_KEY = 1052 THEN 'Partner A'
        WHEN o.SOURCE_SYSTEM_KEY = 1073 THEN 'Partner B'
        ELSE 'Partner System' END AS SourceSystemName,
    o.warehouseInformation_warehouseCode AS FacilityId,
    CASE WHEN LOWER(DocFlow) = 'inbound' THEN 1 ELSE 0 END AS IS_ASN,
    --CASE WHEN o.UPS_TRANSPORT_ORDER_NUMBER IS NOT NULL THEN 1 ELSE 0 END AS is_managed,
    o.is_managed,  -- [GG]
    o.ORDER_CANCELLED_FLAG AS OrderCancelledFlag,
    CASE WHEN LOWER(DocFlow) = 'inbound' THEN 1 ELSE 0 END AS IS_INBOUND,
    o.shipmentNumber AS UPSOrderNumber,
    date_format(try_cast(left(o.ShipmentPlacedDate,len(o.ShipmentPlacedDate)-6) as timestamp),'yyyy-MM-dd HH:mm') as DateTimeReceived,
    date_format(try_cast(left(o.ShipmentPlacedDate,len(o.ShipmentPlacedDate)-6) as timestamp),'yyyy-MM-dd') as ShipmentCreationDate
    --date_format(try_cast(left(o.ShipmentShippedDate,len(o.ShipmentShippedDate)-6) as timestamp), 'yyyy-MM-dd') AS ShipmentShippedDate,
    ,date_format(dwa.ShippedDate, 'yyyy-MM-dd') AS ShipmentShippedDate --T4.0
    --date_format(try_cast(left(o.ShipmentShippedDate,len(o.ShipmentShippedDate)-6) as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS DateTimeShipped,        
    ,date_format(dwa.ShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') DateTimeShipped,	--T4.0        
    date_format(MLD.ShipmentActualDeliveryDate,'yyyy-MM-dd') AS ActualDeliveryDateTime_date, 
    try_cast(left(o.LOAD_LATEST_PICKUP_DATE,len(o.LOAD_LATEST_PICKUP_DATE)-6) as timestamp) as ScheduledPickUpDateTime,
    o.shipmentNumber AS shipmentNumber,
    try_cast(date_format(left(o.orderCancelledDateTime,len(o.orderCancelledDateTime)-6), 'yyyy-MM-dd HH:mm:ss.SSS') as timestamp) AS CancelledDate, --Kajol --[GG]
    date_format(try_cast(o.OrderCancelledDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_CancelledDate, --Kajol
    try_cast(concat(left(right(o.OrderCancelledDateTime,6),1), try_cast(left(right(o.OrderCancelledDateTime,5),2) as int) + try_cast(right(o.OrderCancelledDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_CancelledDate,--Kajol

    o.source_system_key AS SourceSystemKey,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).country AS OriginCountry,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).country AS DestinationCountry,
    o.ShipmentMode AS ShipmentMode,
    o.ServiceMode as ServiceMode,
    o.orderType as orderType,
    o.orderNumber as referenceNumber,
    o.orderNumber as orderNumber,
    o.customerPONumber as customerPONumber,
    o.UPS_TRANSPORT_ORDER_NUMBER as upsTransportShipmentNumber,
    o.GFF_SHIPMENT_INSTANCE_NUMBER as gffShipmentInstanceId,
    o.GFF_SHIPMENT_NUMBER as gffShipmentNumber,
    
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).Name AS shipmentOrigin_contactName,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).AddressLine1 AS shipmentOrigin_addressLine1,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).AddressLine2 AS shipmentOrigin_addressLine2,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).City AS shipmentOrigin_city,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).City AS OriginCity,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).County AS shipmentOrigin_stateProvince,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).PostalCode AS shipmentOrigin_postalCode,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).Country AS shipmentOrigin_country,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).Name AS shipmentDestination_contactName,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).AddressLine1 AS shipmentDestination_addressLine1,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).AddressLine2 AS shipmentDestination_addressLine2,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).City AS shipmentDestination_city,
    UPPER(element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).City) AS Upper_OriginCity,
    UPPER(element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).Country) AS Upper_OriginCountry,
    concat(Upper_OriginCity, ',', Upper_OriginCountry) as Concat_origin_City_Country,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).City AS DestinationCity,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).County AS shipmentDestination_stateProvince,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).PostalCode AS shipmentDestination_postalCode,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).Country AS shipmentDestination_country,
    o.shipmentDescription AS shipmentDescription,
		o.ServiceLevel as shipmentService, 
    o.ServiceLevel as shipmentServiceLevel,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'shipper'), 1).Name AS shipperName,
    element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).Name AS consignee,
    UPPER(element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).City) AS Upper_DestinationCity,
    UPPER(element_at(filter(o.partydetails, x -> x.type IS NOT NULL AND LOWER(x.type) = 'consignee'), 1).Country) AS Upper_DestinationCountry,
    concat(Upper_DestinationCity, ',', Upper_DestinationCountry) as Concat_destination_City_Country,
    0 as is_deleted,
    --8640000 as ttl,
    o.carrierCode as shipmentCarrierCode,
    o.carrierName as shipmentCarrier,
    o.carrierName as Carrier,
    o.InventoryShipmentStatus as inventoryShipmentStatus
    ,'lookup' as OrderStatusName
    ,NULL AS transportationMileStone
    ,ex.ExceptionReason AS shipmentPrimaryException
    ,ex.ExceptionReason AS primaryException
    ,date_format(try_cast(left(o.shipmentBookedDate,len(o.shipmentBookedDate)-6) as timestamp), 'yyyy-MM-dd HH:mm') AS shipmentBookedOnDateTime
    ,date_format(try_cast(left(o.orderCancelledDateTime,len(o.orderCancelledDateTime)-6) as timestamp), 'yyyy-MM-dd HH:mm') AS shipmentCanceledDateTime
    ,o.orderCancelledReason as shipmentCanceledReason
    ,date_format(try_cast(left(o.ActualShipmentDateTime,len(o.ActualShipmentDateTime)-6) as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS actualShipmentDateTime
    ,date_format(try_cast(left(o.ActualShipmentDateTime,len(o.ActualShipmentDateTime)-6) as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS actualShipmentDateTime_main
    ,date_format(try_cast(left(o.shipmentPlacedDate,len(o.shipmentPlacedDate)-6) as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentCreateOnDateTime
    ,date_format(try_cast( o.ShipmentPlacedDate as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ShipmentCreateOnDateTime
    ,try_cast(concat(left(right(o.ShipmentPlacedDate,6),1), try_cast(left(right(o.ShipmentPlacedDate,5),2) as int) + try_cast(right(o.ShipmentPlacedDate,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_ShipmentCreateOnDateTime
    ,date_format(MLD.ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS ShipmentDeliveryDate_movement
    ,MLD.actualDeliveryDateTime_Movement AS actualDeliveryDateTime_Movement	
    ,o.warehouseInformation_warehouseCode AS warehouseId
    ,o.warehouseInformation_warehouseCode AS warehouseCode
    ,MLC.CurrentMilestoneName as milestoneStatus
    ,date_format(try_cast(left(o.scheduledDeliveryDateTime,len(o.scheduledDeliveryDateTime)-6) as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS estimatedDeliveryDateTime --[GG Changes]
    ,o.exceptionType as exceptionType
    ,o.ShipmentPlacedDateTimeZone as shipmentCreateOnDateTimeZone 
    ,o.OriginalScheduledDeliveryDateTimeZone as originalScheduledDeliveryDateTimeZone
    ,date_format(try_cast(left(o.originalScheduledDeliveryDateTime,len(o.originalScheduledDeliveryDateTime)-6) as timestamp),'yyyy-MM-dd HH:mm:ss.SSS') as originalScheduledDeliveryDateTime       --[GG]                    --Sanket
    --,date_format(try_cast(left(o.ShipmentShippedDate,len(o.ShipmentShippedDate)-6) as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') as shippedDateTime           --[GG]   --Sanket
    ,date_format(dwa.ShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shippedDateTime	--T4.0
    ,NVL(man.CurrentWIPActivityName, '') as CurrentWIPActivityName			--T4.0
    ,NVL(man.CurrentWIPActivityType, '') as CurrentWIPActivityType			--T4.0
	  ,to_date(dwa.ShippedDate) as ActualShippedDate								--T4.0
	  ,dwa.ShippedDate as ActualShippedDateTime									--T4.0
    --,o.ShipmentPlacedDate as ShipmentPlaceDateTime -- Add to api
    ,date_format(try_cast(left(o.ShipmentPlacedDate,len(o.ShipmentPlacedDate)-6) as timestamp),'yyyy-MM-dd HH:mm:ss.SSS') as ShipmentPlaceDateTime --[GG]
    ,date_format(try_cast(o.ShipmentPlacedDate as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ShipmentPlaceDateTime
    ,try_cast(concat(left(right(o.ShipmentPlacedDate,6),1), try_cast(left(right(o.ShipmentPlacedDate,5),2) as int) + try_cast(right(o.ShipmentPlacedDate,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_ShipmentPlaceDateTime
    ,o.ShippedDateTimeZone as shippedDateTimeZone -- Add to api 
    ,o.OrderNumber as LoadID
    ,date_format(try_cast(left(MustShipByDate,len(MustShipByDate)-6) as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS MustShipByDate  ---Amit
    ,CASE WHEN o.IS_INBOUND =1 THEN 'Inbound' ELSE 'Outbound' END   as shipmentType -- [GG]
    ,TTM.TransactionTypeName as TemplateType  --FIX 29-Feb-2024
    ,'N' as coldchainindicator
    ,null as shipmentDestination_locationCode -- Add to api 
    ,null as dpProductLineKey -- lookup 
    ,o.CustomerAccountNumber  as Accountnumber
    ,o.CarrierServiceCode as ShipmentServiceLevelCode
    ,o.serviceLevel as isShipmentServiceLevelResultSet -- check MG logic 
    ,CASE WHEN MLC.CurrentMilestoneNAME in ('UNLOADING BEGIN','DELIVERED') THEN 
						CASE WHEN try_cast(MLD.ShipmentActualDeliveryDate AS DATE) > try_cast(o.scheduledDeliveryDateTime AS DATE)
							    THEN 'LATE'
							WHEN try_cast(MLD.ShipmentActualDeliveryDate AS DATE) <= try_cast(o.scheduledDeliveryDateTime AS DATE)
						OR ( try_cast(MLD.ShipmentActualDeliveryDate AS DATE) IS NULL OR try_cast(o.scheduledDeliveryDateTime AS DATE) IS NULL )
							THEN 'ONTIME'
						END
					END as deliveryStatus
    ,case when try_cast(MLD.ShipmentActualDeliveryDate as date)>try_cast(o.scheduledDeliveryDateTime as date) then 'LATE' else 'ONTIME' end as deliveryStatus_movement
    ,CASE WHEN try_cast(MLD.ShipmentActualDeliveryDate AS DATE) > try_cast(o.scheduledDeliveryDateTime AS DATE) THEN 'LATE' WHEN try_cast(MLD.ShipmentActualDeliveryDate AS DATE) <= try_cast(o.scheduledDeliveryDateTime AS DATE) THEN 'ONTIME' END as deliveryStatus_inbound -- check for partner ID
    , case when try_cast(MLD.ShipmentActualDeliveryDate as date)>try_cast(o.scheduledDeliveryDateTime as date) then 'LATE' else 'ONTIME' end as deliveryStatus_managed
    ,NULL as isTemperatureTracked  -- stitching logic to be finalised 
    , NULL as IS_TEMPERATURE-- stitching logic to be finalised 
    , NULL as STATUSDETAILTYPE-- stitching logic to be finalised 
    , NULL as latestTemperature-- stitching logic to be finalised 
    , NULL as temperatureDateTime-- stitching logic to be finalised 
    ,try_cast(NULL as timestamp) as UTC_temperatureDateTime ---- Amit
    ,try_cast(NULL as decimal(4,2)) as TZ_OFFSET_temperatureDateTime -----Amit
    , NULL as temperatureCity-- stitching logic to be finalised 
    , NULL as temperatureState-- stitching logic to be finalised 
    , NULL as temperatureCountry-- stitching logic to be finalised 
    , NULL as latestTemperatureInCelsius-- stitching logic to be finalised 
    , NULL as latestTemperatureInFahrenheit-- stitching logic to be finalised 
    , CASE WHEN claim.REFERENCE_TYPE in ('Claim Type','Claim Amount') THEN 'Y' ELSE 'N' END AS ISCLAIM-- stitching logic to be finalised 
    ,null as ShipmentLineCanceledFlag -- Add to api
    ,null as ShipmentLineCanceledDate -- Add to api
    --,concat_ws(',', array_remove(carrierShipmentNumber,''))  as carrierShipmentNumber
    ,concat_ws(',', array_remove(o.carrierShipmentNumber,'')) AS Track_num -- double check the values 
    ,case when o.docFlow = 'Inbound' then o.shipmentNumber end as ClientASNNumber
    --,case when docFlow = 'Inbound' then 1 else 0 end as IsAsn -- check this column is required or not 
    ,o.warehouseInformation_warehouseCode as ActualDc
    ,null as BillTo -- DOM Specific 
    ,null as BillToName-- DOM Specific 
    ,null as boFlag
    ,try_cast(NULL as timestamp) as EntryDate
    ,try_cast(NULL as timestamp) as UTC_EntryDate -----Amit
    ,try_cast(NULL as decimal(4,2)) as TZ_OFFSET_EntryDate -----Amit
    ,null as hdrHoldFlag
    --,o.ReasonCode as hdrHoldReasonDescription
    ,null as DOM_ORDER_NO
    ,null as OrderSubType -- Add to api
    ,null as PickTicketNo -- Add to api
    ,o.customerAccountNumber as ShipTo
    ,null as SuggLocation
    ,try_cast(NULL as timestamp) as boFlagDate
    ,try_cast(NULL as timestamp) as UTC_boFlagDate
    ,try_cast(NULL as decimal(4,2)) as TZ_OFFSET_boFlagDate
    ,null as boFlagReasonCode
    ,null as boFlagReasonDescription
    ,try_cast(NULL as timestamp) as hdrHoldFlagDate
    ,try_cast(NULL as timestamp) as UTC_HdrHoldFlagDate
    ,try_cast(NULL as decimal(4,2)) as TZ_OFFSET_HdrHoldFlagDate
    ,o.ReasonDescription as HdrHoldReasonDescription
    ,o.orderNumber as distributionOrderNumber
    ,o.CustomerAccountNumber as shipToName -- Mapping pending 
    ,date_format(try_cast(left(o.EarliestShipDateTime,len(o.EarliestShipDateTime)-6) as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS')
     AS  firstShipDate  ---Amit
     ,date_format(try_cast(o.EarliestShipDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_FirstShipDate --Amit
     ,try_cast(concat(left(right(o.EarliestShipDateTime,6),1), try_cast(left(right(o.EarliestShipDateTime,5),2) as int) + try_cast(right(o.EarliestShipDateTime,2)/60 as decimal(4,2))) as decimal(4,2))  as TZ_OFFSET_FirstShipDate ---Amit
    ,try_cast(null as timestamp) as lastShipDate
    ,null as suggLocationDescription
    ,null as actualDCDescription
    ,o.orderNumber as originalOrderNumber
    ,o.orderNumber as fullOrderNumber
    ,o.orderNumber as parentOrderNumber
    ,null as upsPremierCategory
    ,null as Nvl_upsPremierCategory
    ,concat_ws(o.reasonCode,o.reasonDescription) as exceptionReason_cleansed
    ,CASE WHEN exceptionReason_cleansed not rlike '\\\\blate\\\\b' and ex.exceptionReason_cleansed not rlike '\\\\blate\\\\b' Then 1 else 0 end as onTimeDeliveryFlag
    ,CASE When exceptionReason_cleansed is not null or ex.exception_list3 is not null then 1 else 0 end as errorShipmentFlag
    ,NVL(try_cast(element_at(o.shipUnits, 1).shipmentQuantity as int), t.Sumshipmenquantity)  as Sum_shipmenquantity -- explode shipUnits and map column : shipmentQuantity 
    ,case WHEN exceptionReason_cleansed  like '%warehouse%' THEN 'Warehouse' ELSE 'Other' END as exceptionCause -- explode the column and map the reasonDescription column 
    ,case WHEN exceptionReason_cleansed rlike '\\\\bcontrollable\\\\b'  THEN 'Controllable' ELSE 'Uncontrollable' END  as exceptionStatus -- explode the column and map the reasonDescription column 
    --,null as exceptionStatus
    ,CASE  WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) 
                and o.ORDER_CANCELLED_FLAG !='Y' and MLC.CurrentMilestoneName !='DELIVERED'
           THEN 'Weather'
       WHEN templog_atrisk.maxtemplog > t.TemperatureRange_Max  and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'TemperatureExcursionMax'
       WHEN templog_atrisk.mintemplog < t.TemperatureRange_Min and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'TemperatureExcursionMin'
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) and o.ORDER_CANCELLED_FLAG !='Y' 
                   and MLC.CurrentMilestoneName !='DELIVERED'
           THEN 'Delayed'
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Short'
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Damage'
              ELSE NULL END as atRiskRuleName
    ,CASE  WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) 
            and o.ORDER_CANCELLED_FLAG !='Y' and MLC.CurrentMilestoneName !='DELIVERED'
           THEN 'High'
       WHEN templog_atrisk.maxtemplog > t.TemperatureRange_Max  and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Medium'
       WHEN templog_atrisk.mintemplog < t.TemperatureRange_Min and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Medium'
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) 
               and o.ORDER_CANCELLED_FLAG !='Y' and MLC.CurrentMilestoneName !='DELIVERED'
           THEN 'Medium'
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Medium'
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Medium'
                ELSE NULL END as atRiskSeverityFlag
    ,CASE  WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) 
            and o.ORDER_CANCELLED_FLAG !='Y' and MLC.CurrentMilestoneName !='DELIVERED'
            THEN True
       WHEN templog_atrisk.maxtemplog > t.TemperatureRange_Max  and o.ORDER_CANCELLED_FLAG !='Y'
           THEN True
       WHEN templog_atrisk.mintemplog < t.TemperatureRange_Min and o.ORDER_CANCELLED_FLAG !='Y'
           THEN True
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) 
               and o.ORDER_CANCELLED_FLAG !='Y' and MLC.CurrentMilestoneName !='DELIVERED'
            THEN True
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and o.ORDER_CANCELLED_FLAG !='Y'
            THEN True
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and o.ORDER_CANCELLED_FLAG !='Y'
            THEN True
               ELSE False END as atRiskFlag
    ,CASE  WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) and o.ORDER_CANCELLED_FLAG !='Y' 
                and MLC.CurrentMilestoneName !='DELIVERED'
           THEN 'Weather'
       WHEN templog_atrisk.maxtemplog > t.TemperatureRange_Max  and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'TemperatureExcursionMax'
       WHEN templog_atrisk.mintemplog < t.TemperatureRange_Min and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'TemperatureExcursionMin'
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) 
                and o.ORDER_CANCELLED_FLAG !='Y' and MLC.CurrentMilestoneName !='DELIVERED'
           THEN 'Delayed'
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Short'
       WHEN array_contains(transform(ex.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and o.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Damage'
              ELSE 'None' END as Nvl_atRiskRuleName
    ,null as is_coldChainGround
    ,0 as IS_EC_FLAG
    ,null as serviceType -- Add to APi 
    ,null as proofDeliveryDept
    ,o.podDetails as podDetails
    ,date_format(try_cast(left(o.OrderCompletionDateTime,len(o.OrderCompletionDateTime)-6) as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') as orderCompletionTime -----Amit
    ,date_format(try_cast(o.OrderCompletionDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_OrderCompletionTime --Amit
    ,try_cast(concat(left(right(o.OrderCompletionDateTime,6),1), try_cast(left(right(o.OrderCompletionDateTime,5),2) as int) + try_cast(right(o.OrderCompletionDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_OrderCompletionTime ----Amit
    ,case when lower(o.CarrierCode) like 'mi%' then 1 else 0 end AS IS_MAILINNOVATIONS_FLAG
    ,o.IsReturnsFlag as IS_RETURNS_FLAG
    ,CASE WHEN claim.REFERENCE_TYPE in ('Claim Type','Claim Amount') THEN 1 ELSE 0 END AS ISCLAIM_financial -- DOUBLE CHECK THE LOGIC for order number
    ,upper(ShipmentType)  upper_shipmentType
    --,date_format(try_cast(left(o.ShipmentShippedDate,len(o.ShipmentShippedDate)-6) as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') as nvl_ShipmentShippedDate           
    --,date_format(try_cast(o.ShipmentShippedDate as timestamp),'yyyy-MM-dd') as UTC_Nvl_ShipmentShippedDate 
    --,try_cast(concat(left(right(o.ShipmentShippedDate,6),1), try_cast(left(right(o.ShipmentShippedDate,5),2) as int) + try_cast(right(o.ShipmentShippedDate,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_Nvl_ShipmentShippedDate
    ,nvl(date_format(dwa.ShippedDate, 'yyyy-MM-dd'), '') AS nvl_ShipmentShippedDate	--T4.0
	  ,date_format(dwa.UTC_ShippedDate, 'yyyy-MM-dd') AS UTC_nvl_ShipmentShippedDate  --c19.0	--T4.0
	  ,try_cast(dwa.TZ_OFFSET_ShippedDate as decimal(4,2)) AS TZ_OFFSET_nvl_ShipmentShippedDate  --c19.0 -- T4.0
    ,o.shipmentNumber as shipmentOrderNumber
    ,o.OriginScanLocation as originScanLocation
    ,NULL as shipmentCanceledBy
    ,o.shipmentNumber as upsShipmentNumber
    ,o.shipmentNumber as clientShipmentNumber
    ,o.OriginTimeZone as OriginTimeZone  
    ,NULL as LineNumber  
    ,NULL as shipmentLineCanceledDateTime  
    ,NULL as shipmentLineCanceledReason  
    ,date_format(try_cast(left(o.OrderCancelledDateTime,len(o.OrderCancelledDateTime)-6) as timestamp),'yyyy-MM-dd HH:mm:ss.SSS') as DateTimeCancelled  ----Amit
    ,date_format(try_cast(left(o.scheduledDeliveryDateTime,len(o.scheduledDeliveryDateTime)-6) as timestamp) ,"yyyy-MM-dd HH:mm:ss.SSS") as ActualScheduledDeliveryDateTime ---Amit
    ,o.OriginLocationCode as originLocationCode  
    ,o.DestinationLocationCode as ShipmentDestination_d  
    ,o.AuthorizorName as authorizorName  
    ,o.DeliveryInstructions as deliveryInstructions  
    ,try_cast(left(o.ShipmentPlacedDateTimeZone,len(o.ShipmentPlacedDateTimeZone)-6) as timestamp) as shipmentPlaceDateTimeZone
    ,NULL as shipmentCanceledDateTimeZone  
    ,try_cast(left(o.ShipmentPlacedDateTimeZone,len(o.ShipmentPlacedDateTimeZone)-6) as timestamp)  as shipmentCreateDateTimeZone 
    ,date_format(try_cast(left(o.ShipmentPlacedDate,len(o.ShipmentPlacedDate)-6) as timestamp) , 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentCreateDateTime 
    ,date_format(try_cast( o.ShipmentPlacedDate as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ShipmentCreateDateTime 
    ,try_cast(concat(left(right(o.ShipmentPlacedDate,6),1), try_cast(left(right(o.ShipmentPlacedDate,5),2) as int) + try_cast(right(o.ShipmentPlacedDate,2)/60 as decimal(4,2))) as decimal(4,2))   as TZ_OFFSET_ShipmentCreateDateTime 
    ,date_format(try_cast(left(o.shipmentDetails__scheduledPickupDateTime,len(o.shipmentDetails__scheduledPickupDateTime)-6) as timestamp) ,'yyyy-MM-dd HH:mm:ss.SSS') AS expectedShipByDateTime
     ,date_format(try_cast(left(o.shipmentDetails__scheduledPickupDateTime,len(o.shipmentDetails__scheduledPickupDateTime)-6) as timestamp) ,'yyyy-MM-dd') as expectedShipByDate 
    ,NULL as ShipmentDestination_destinationLocationCode  
    ,CASE WHEN MLD.activity_flag = 1
			THEN date_format(MLD.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS')
		  ELSE NULL	END AS actualDeliveryDateTime_inbound
    ,o.InboundType as inboundType  
    ,date_format(maest.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS estimatedDeliveryDateTime_inbound
    ,date_format(MACC.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') as claimClosureDateTime
    ,o.LoadLatestDeliveryDate as LoadLatestDeliveryDate
    ,NULL as Freight_Carriercode  
    ,NULL as WAYBILL_AIRBILL_NUM  
    ,o.ShipmentNumber as FTZShipmentNumber  
    ,NULL as ActualScheduledDeliveryDateTimeZone  
    ,o.LocationCode as LocationCode  
    ,o.warehouseInformation_warehouseCode as wse_warehouseId  
    ,o.warehouseInformation_warehouseCode as wse_warehouseCode  
    ,o.warehouseInformation_warehouseTimeZone as wse_warehouseTimeZone  
    ,NULL as wse_addressLine1  
    ,NULL as wse_addressLine2  
    ,o.WarehouseCity as wse_city  
    ,o.WarehouseStateProvince as wse_stateProvince  
    ,o.warehouseInformation_warehousePostalCode as wse_postalCode  
    ,o.warehouseCountry as wse_country  
    ,MACC.ACTIVITY_NOTES as claimStatus  
    ,date_format(try_cast(left(o.originalPickupDateTime,len(o.originalPickupDateTime)-6) as timestamp),'yyyy-MM-dd HH:mm:ss.SSS') as originalPickupDateTime --[GG]
    ,NULL as ActualDeliveryDate
    ,o.ORDER_CANCELLED_FLAG AS Nvl_OrderCancelledFlag
    , 'shipmentCanceledBy' as ShipmentLineCanceledBy
    ,MLD.ActivityCodeDelivery_status as ActivityCodeDelivery_status  
    ,date_format(MLD.m1_ActualDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')  as m1_ActualDeliveryDateTime  
    ,date_format(maest.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_shipmentEstimatedDateTime  
    ,0 as SKUQuantity_sum  --T3.0
    ,nvl(OL.ORDER_LINE_COUNT,0) as OrderLineCount  --T3.0
    ,CASE WHEN MLD.ma_ShipmentDeliveryDate_flag = 1
			THEN date_format(MLD.ShipmentActualDeliveryDate, 'yyyy-MM-dd')
		  ELSE NULL	END AS ShipmentDeliveryDate  
    ,date_format(MARCV.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentReceivedDate  
    ,case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then date_format(ML.ma_ActivityDate_1, 'yyyy-MM-dd HH:mm:ss.SSS') else null end as ma_ActivityDate_1  
    ,case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then date_format(MARCV1.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') else null end as ma_ActivityDate_2  
    ,case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then date_format(ML.ma_ActivityDate_3, 'yyyy-MM-dd HH:mm:ss.SSS') else null end as ma_ActivityDate_3  
    ,case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then date_format(MARCV.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') else null end as ma_ActivityDate_4  
    ,case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then date_format(ML.ma_ActivityDate_1, 'yyyy-MM-dd HH:mm:ss.SSS') else null end as ma_ActivityDate_part_1  
    ,case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then date_format(MARCV1.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') else null end as ma_ActivityDate_part_2  
    ,case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then date_format(ML.ma_ActivityDate_3, 'yyyy-MM-dd HH:mm:ss.SSS') else null end as ma_ActivityDate_part_3  
    ,case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then date_format(MARCV.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') else null end as ma_ActivityDate_part_4  
    ,array(nvl(date_format(case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then ML.ma_ActivityDate_1 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then MARCV1.ActivityDate else null end, 'yyyy-MM-dd'), '')) as ma_ActivityDate_list  
    
    ,CASE 
		WHEN nvl(date_format(case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then ML.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then MARCV1.ActivityDate else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then ML.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then ML.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then MARCV1.ActivityDate else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))	END as ma_ActivityDate_list_distinct  
    
    ,array(nvl(date_format(case when  o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then ML.ma_ActivityDate_3 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then MARCV.ActivityDate else null end, 'yyyy-MM-dd'), '')) AS in_ma_ActivityDate_list  
    
    ,CASE WHEN nvl(date_format(case when  o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then ML.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then MARCV.ActivityDate else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when  o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then ML.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when  o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then ML.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  o.IS_INBOUND = 1 AND o.IS_ASN = 1 AND nvl(o.ORDER_CANCELLED_FLAG,'N') = 'N' then MARCV.ActivityDate    else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))	END as in_ma_ActivityDate_list_distinct  
    ,NULL as ProofofDelivery_Name  
    ,try_cast(left(o.ProofOfDeliveryDateTime,len(o.ProofOfDeliveryDateTime)-6) as timestamp) as proof_of_delivery_date_time  ---Amit
    ,NULL as temperatureThresholdMin  
    ,NULL as temperatureThresholdMax  
    ,NULL as temperatureThresholdUOM  
    ,NULL as TemperatureThreshold  
    ,MLD.activity_Movement_flag as activity_Movement_flag  
    ,NULL as equipmentType  
    ,try_cast(NULL AS string) as claimStatus_movement  
    ,NULL as MissedDeliveredCount_movement  
    ,NULL as financial_flag  
    ,'LOOKUP' as Nvl_OrderStatusName
    ,o.IS_ASN as nvl_IS_ASN  
    ,NULL as Nvl_Is_Temperature  
    ,upper(MLC.CurrentMilestoneName) AS upper_milestoneStatus  
    ,NULL as Upper_TemperatureThreshold  
    ,UPPER(o.ServiceLevel) as Nvl_Servicelevel  
    ,UPPER(o.carrierName) as Nvl_Carrier  
    ,UPPER(o.ServiceMode) as Nvl_ServiceMode  
    ,UPPER(o.carrierName) as Nvl_shipmentCarrier  
    --,NULL as NvlShipmentDescription  
    ,CASE WHEN claim.REFERENCE_TYPE = 'Claim Type' THEN claim.REFERENCE_VALUE ELSE NULL END as claimType  
    ,NULL as claimAmountCurrency  
    ,CASE WHEN claim.REFERENCE_TYPE = 'Claim Amount' THEN claim.REFERENCE_VALUE ELSE NULL END as claimAmount  
    ,CASE WHEN claim.REFERENCE_TYPE = 'Claim Date' THEN claim.REFERENCE_VALUE ELSE NULL END as claimFilingDateTime  
    ,CASE WHEN claim.REFERENCE_TYPE = 'Claim Amount Paid' THEN claim.REFERENCE_VALUE ELSE NULL END as claimAmountPaid  
    ,NULL as claimAmountPaidCurrency  
    ,NULL as CarrierCode  
    ,dm.DetailMilestone as Detailmilestone  
    ,NULL as Nvl_WIP_Activityname  
    ,NULL as Itemnumber  
    ,ex.exception_list1 AS exception
    ,ex.exception_list2 AS exception2
    ,ex.exception_list3 AS exception_list
    ,(array_size(ex.exception_list1)) AS Exception_count
    ,MLC.CurrentMilestoneName CurrentMilestone
    ,try_cast(MLC.CurrentMilestoneDate as timestamp) as CurrentMilestoneDate
    ,MAAPK.ActivityDate Actualpickupdatetime
    ,t.tracking AS TrackingNumber
    ,t.TRACKING_NUMBER_LIST AS carrierShipmentNumber
    ,o.inbound_cases_sum
    ,'N' as COLD_CHAIN_INDICATOR
    ,OL.DISPOSITIONCODELIST as DISPOSITION_CODE_LIST
    ,OL.ReceiptNumber
    ,array(named_struct('UPSASNNumber' , CASE WHEN o.IS_INBOUND = 1 THEN NVL(OL.clientAsnNumber, o.UPS_ORDER_NUMBER) ELSE '' END, 
        'inbound_line_count' , CASE WHEN o.IS_INBOUND = 1 THEN nvl(OL.ORDER_LINE_COUNT, '') ELSE '' END,
        'inbound_ShippedQuantity_sum' , CASE WHEN o.IS_INBOUND = 1 THEN nvl(OL.SHIPPED_QUANTITY, '') ELSE '' END,
        'inbound_cases_sum' , CASE WHEN o.IS_INBOUND = 1 THEN nvl(o.inbound_cases_sum, '') ELSE '' END )) as  inbound_shipment_listing 
    ,CASE WHEN o.IS_INBOUND = 1 THEN OL.ORDER_LINE_COUNT ELSE 0 END as inbound_line_count
    ,CASE WHEN o.IS_INBOUND = 1 THEN OL.SHIPPED_QUANTITY ELSE 0 END as inbound_ShippedQuantity_sum
    ,OL.OrderLineDetail as OrderLineVendorDetail
    ,try_cast(nvl(ftc.TotalCustomerCharge,0) as decimal(18,2)) as TotalCustomerCharge_financial
    ,nvl(ftc.totalcurrency,'') as totalcurency_financial
    ,nvl(ftc.ShipmentQnty,0) as ShipmentQnty
    ,try_cast(CASE WHEN o.UPS_TRANSPORT_ORDER_NUMBER IS NULL THEN o.TotalCustomerCharge
          WHEN o.IS_INBOUND = 0 and (cg.totalCharge is null or cg.totalCharge = 0) THEN nvl(ftc.TotalCustomerCharge,0) 
          ELSE nvl(cg.totalCharge,0) END as decimal(18,2)) as totalCharge
    ,try_cast(CASE WHEN o.IS_INBOUND = 0 and (cg.totalCharge is null or cg.totalCharge = 0) THEN nvl(ftc.TotalCustomerCharge,0) ELSE nvl(cg.totalCharge,0) END 
          * nvl(t.CarrierShipmentCount,1) as decimal(18,2)) as totalChargeMovement
    ,CASE WHEN o.UPS_TRANSPORT_ORDER_NUMBER IS NULL THEN o.TotalCustomerChargeCurrency
          WHEN o.IS_INBOUND = 0 and (cg.totalCharge is null or cg.totalCharge = 0) THEN nvl(ftc.totalcurrency,'') 
          ELSE cg.CURRENCY_CODE END as totalChargeCurrency
    ,CASE WHEN o.UPS_TRANSPORT_ORDER_NUMBER IS NULL THEN o.TotalCustomerCharge
          ELSE tic.totalCharge END as totalInvoiceCharge
    ,CASE WHEN o.UPS_TRANSPORT_ORDER_NUMBER IS NULL THEN o.TotalCustomerChargeCurrency
          ELSE tic.CURRENCY_CODE END as totalInvoiceChargeCurrency
    ,nvl(tmd.MissedDeliveredCount_managed,0) as	MissedDeliveredCount_managed
    ,nvl(tmd.MissedDeliveredCount,0) AS MissedDeliveredCount
    ,NVL(concat_ws(o.gps_city,o.gps_country), LL.ACTIVITY_NOTES) AS lastKnownLocation
    ,LLD.ACTIVITY_NOTES AS lastKnownLocationMovement
    --,CASE WHEN o.UPS_TRANSPORT_ORDER_NUMBER IS NULL THEN o.shipmentReferences ELSE SR.shipunit_reference END AS shipment_referenceType 
    ,SR.shipunit_reference AS shipment_referenceType
    ,SR.packageReference AS packageReference -- version c3.21
	  ,SR.shipitem_reference AS transportation_referenceType
    ,date_format(MAPCK.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS PickUpDate
    ,date_format(MAPCK.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_PickUpDate --c19.0
    ,try_cast(MAPCK.TZ_OFFSET_ActivityDate as decimal(4,2)) AS TZ_OFFSET_PickUpDate --c19.0
    ,man.Activity_name_LIST AS WIP_ActivityName
    ,in_man.in_Activity_name_LIST AS in_WIP_ActivityName
    ,inb_line.TransportOrderNumber as TransportOrderNumber
    ,CASE WHEN (concat_ws(',',t.TRACKING_NUMBER_LIST) like '%1Z%'  AND o.is_managed = 1 )
        THEN 1 ELSE 0 END AS IS_SMALLPACK_FLAG
    ,CASE WHEN o.serviceCode IN ('CLLQ', 'CLNL') OR o.carrierCode IN ('CLLQ', 'CLNL')
        THEN 1 ELSE 0 END AS IS_COYOTE_FLAG
    ,o.UPS_TRANSPORT_ORDER_NUMBER as FMSShipmentNumber
    
    ,date_format(MLD.ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualDeliveryDateTime
    ,date_format(MLD.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualDeliveryDateTime
    ,try_cast(MLD.TZ_OFFSET_ShipmentActualDeliveryDate as decimal(4,2)) AS TZ_OFFSET_actualDeliveryDateTime
    
    ,try_cast(MLD.UTC_ShipmentActualDeliveryDate as timestamp) AS UTC_ActualDeliveryDate
    ,try_cast(MLD.TZ_OFFSET_ShipmentActualDeliveryDate  as decimal(4,2)) AS TZ_OFFSET_ActualDeliveryDate

    ,date_format(try_cast(o.ScheduledDeliveryDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ActualScheduledDeliveryDateTime
    ,try_cast(concat(left(right(o.ScheduledDeliveryDateTime,6),1), try_cast(left(right(o.ScheduledDeliveryDateTime,5),2) as int) + try_cast(right(o.ScheduledDeliveryDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_actualScheduledDeliveryDateTime

    ,date_format(try_cast(o.ScheduledDeliveryDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_OriginalScheduledDeliveryDateTime
    ,try_cast(concat(left(right(o.ScheduledDeliveryDateTime,6),1), try_cast(left(right(o.ScheduledDeliveryDateTime,5),2) as int) + try_cast(right(o.ScheduledDeliveryDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_originalScheduledDeliveryDateTime

    ,date_format(try_cast( o.ShipmentShippedDate as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ShippedDateTime
    ,try_cast(concat(left(right(o.ShipmentPlacedDate,6),1), try_cast(left(right(o.ShipmentPlacedDate,5),2) as int) + try_cast(right(o.ShipmentPlacedDate,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_ShippedDateTime
    ,date_format(try_cast(o.ScheduledPickupDateTime as timestamp ),'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ScheduledPickUpDateTime
    ,try_cast(concat(left(right(o.ScheduledPickupDateTime,6),1), try_cast(left(right(o.ScheduledPickupDateTime,5),2) as int) + try_cast(right(o.ScheduledPickupDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_ScheduledPickUpDateTime       
    ,date_format(try_cast( ShipmentPlacedDate as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ShipmentCreationDate
    ,try_cast(concat(left(right(ShipmentPlacedDate,6),1), try_cast(left(right(ShipmentPlacedDate,5),2) as int) + try_cast(right(ShipmentPlacedDate,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_ShipmentCreationDate
    ,date_format(try_cast(o.OrderCancelledDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_DateTimeCancelled
    ,try_cast(concat(left(right(o.OrderCancelledDateTime,6),1), try_cast(left(right(o.OrderCancelledDateTime,5),2) as int) + try_cast(right(o.OrderCancelledDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_DateTimeCancelled

    ,date_format(try_cast(o.ShipmentPlacedDate as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_DateTimeReceived
    ,try_cast(concat(left(right(o.ShipmentPlacedDate,6),1), try_cast(left(right(o.ShipmentPlacedDate,5),2) as int) + try_cast(right(o.ShipmentPlacedDate,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_DateTimeReceived

  ,date_format(try_cast(o.ShipmentShippedDate as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ShipmentShippedDate
    ,try_cast(concat(left(right(o.ShipmentShippedDate,6),1), try_cast(left(right(o.ShipmentShippedDate,5),2) as int) + try_cast(right(o.ShipmentShippedDate,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_ShipmentShippedDate

    ,date_format(try_cast(o.ShipmentBookedDate as timestamp),'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ShipmentBookedOnDateTime
    ,try_cast(concat(left(right(o.ShipmentBookedDate,6),1), try_cast(left(right(o.ShipmentBookedDate,5),2) as int) + try_cast(right(o.ShipmentBookedDate,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_ShipmentBookedOnDateTime             ----Sanket
    
    ,date_format(try_cast(o.ShipmentShippedDate as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_DateTimeShipped
    ,try_cast(concat(left(right(o.ShipmentShippedDate,6),1), try_cast(left(right(o.ShipmentShippedDate,5),2) as int) + try_cast(right(o.ShipmentShippedDate,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_DateTimeShipped

    ,try_cast(CASE WHEN actualDeliveryDateTime_inbound IS NOT NULL THEN
        date_format(o.ActualDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') ELSE NULL END AS timestamp) AS UTC_actualDeliveryDateTime_inbound
    ,try_cast(CASE WHEN actualDeliveryDateTime_inbound IS NOT NULL THEN TZ_OFFSET_ShipmentActualDeliveryDate ELSE NULL END  as decimal(4,2)) AS TZ_OFFSET_actualDeliveryDateTime_inbound

    ,date_format(try_cast(o.ActualShipmentDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS Utc_ActualShipmentDateTime
    ,try_cast(concat(left(right(o.ActualShipmentDateTime,6),1), try_cast(left(right(o.ActualShipmentDateTime,5),2) as int) + try_cast(right(o.ActualShipmentDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_actualShipmentDateTime

    ,date_format(try_cast(o.scheduledDeliveryDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS Utc_EstimatedDeliveryDateTime
    ,try_cast(concat(left(right(o.scheduledDeliveryDateTime,6),1), try_cast(left(right(o.scheduledDeliveryDateTime,5),2) as int) + try_cast(right(o.scheduledDeliveryDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_EstimatedDeliveryDateTime

    ,date_format(try_cast(maest.UTC_ActivityDate as timestamp),'yyyy-MM-dd HH:mm:ss.SSS') as Utc_EstimatedDeliveryDateTime_Inbound
    ,try_cast(maest.TZ_OFFSET_ActivityDate as decimal(4,2)) as TZ_OFFSET_estimatedDeliveryDateTime_inbound

    ,date_format(try_cast(o.shipmentDetails__scheduledPickupDateTime as timestamp), 'yyyy-MM-dd') AS UTC_expectedShipByDate
    ,try_cast(concat(left(right(o.shipmentDetails__scheduledPickupDateTime,6),1), try_cast(left(right(o.shipmentDetails__scheduledPickupDateTime,5),2) as int) + try_cast(right(o.shipmentDetails__scheduledPickupDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_expectedShipByDate

    ,date_format(try_cast(o.shipmentDetails__scheduledPickupDateTime as timestamp), 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_expectedShipByDateTime
    ,try_cast(concat(left(right(o.shipmentDetails__scheduledPickupDateTime,6),1), try_cast(left(right(o.shipmentDetails__scheduledPickupDateTime,5),2) as int) + try_cast(right(o.shipmentDetails__scheduledPickupDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as TZ_OFFSET_expectedShipByDateTime

    ,date_format(try_cast(o.LoadLatestDeliveryDate as timestamp),'yyyy-MM-dd HH:mm:ss.SSS') as Utc_LoadLatestDeliveryDate
    ,try_cast(concat(left(right(o.LoadLatestDeliveryDate,6),1), try_cast(left(right(o.LoadLatestDeliveryDate,5),2) as int) + try_cast(right(o.LoadLatestDeliveryDate,2)/60 as decimal(4,2))) as decimal(4,2)) as Tz_Offset_LoadLatestDeliveryDate

    ,date_format(try_cast(o.OriginalPickupDateTime as timestamp ),'yyyy-MM-dd HH:mm:ss.SSS') as Utc_OriginalPickupDateTime
    ,try_cast(concat(left(right(o.OriginalPickupDateTime,6),1), try_cast(left(right(o.OriginalPickupDateTime,5),2) as int) + try_cast(right(o.OriginalPickupDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as Tz_Offset_OriginalPickupDateTime

    ,date_format(try_cast(o.LoadLatestDeliveryDate as timestamp),'yyyy-MM-dd HH:mm:ss.SSS') as Utc_LoadLatestDeliveryDate
    ,try_cast(concat(left(right(o.LoadLatestDeliveryDate,6),1), try_cast(left(right(o.LoadLatestDeliveryDate,5),2) as int) + try_cast(right(o.LoadLatestDeliveryDate,2)/60 as decimal(4,2))) as decimal(4,2)) as Tz_Offset_LoadLatestDeliveryDate

    ,date_format(try_cast(o.OriginalPickupDateTime as timestamp ),'yyyy-MM-dd HH:mm:ss.SSS') as Utc_OriginalPickupDateTime
    ,try_cast(concat(left(right(o.OriginalPickupDateTime,6),1), try_cast(left(right(o.OriginalPickupDateTime,5),2) as int) + try_cast(right(o.OriginalPickupDateTime,2)/60 as decimal(4,2))) as decimal(4,2)) as Tz_Offset_OriginalPickupDateTime

    ,date_format(try_cast(o.podSignedOn as timestamp ),'yyyy-MM-dd HH:mm:ss.SSS') as UTC_proof_of_delivery_date_time
    ,'N' as IS_STANDALONE_COYOTE_FLAG
    ,'N' as IS_STANDALONE_SMALLPACK_FLAG
    ,la.ActivityName as Current_Activity			--v0.3
	  ,nvl(O.IS_INTERNATIONAL,0) as IS_INTERNATIONAL		--v0.3
    ,ML.ShipmentActualpickupDatetime Actualpickupdatetime---T1.0 newly added sprint 120
    ,date_format(ML.UTC_ShipmentActualpickupDatetime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ActualpickupDatetime ---T1.0 newly added sprint 120
    ,try_cast(ML.TZ_OFFSET_ShipmentActualpickupDatetime as decimal(4,2)) AS TZ_OFFSET_ActualpickupDatetime---T1.0 newly added sprint 120
FROM
    fact_order_cte o
    LEFT JOIN Milestone_Activity ML ON  o.SOURCE_SYSTEM_KEY = ML.SourceSystemKey  AND o.UPS_ORDER_NUMBER = ML.UPSOrderNumber
    LEFT JOIN detail_milestone dm ON o.UPS_ORDER_NUMBER = dm.UPSOrderNumber and o.SOURCE_SYSTEM_KEY = dm.SourceSystemKey
    LEFT JOIN tracking t ON o.UPS_ORDER_NUMBER = t.UPSOrderNumber  AND o.SOURCE_SYSTEM_KEY = t.SourceSystemKey
    LEFT JOIN exception ex ON o.SOURCE_SYSTEM_KEY = ex.SourceSystemKey AND o.UPS_ORDER_NUMBER = ex.UPSOrderNumber
    LEFT JOIN fact_order_line OL ON OL.SourceSystemKey = o.SOURCE_SYSTEM_KEY AND OL.UpsOrderNumber = o.shipmentNumber
    LEFT JOIN total_charge tic ON o.Source_System_Key = tic.Source_System_Key 
              and o.UPS_TRANSPORT_ORDER_NUMBER = tic.UPS_ORDER_NUMBER 
              and tic.Charge_Level = 'CUSTOMER_INVOICE'
		LEFT JOIN total_charge cg ON o.Source_System_Key = cg.Source_System_Key 
              and o.UPS_TRANSPORT_ORDER_NUMBER = cg.UPS_ORDER_NUMBER 
              and cg.Charge_Level = 'CUSTOMER_RATES'
		LEFT JOIN financial_total_charge ftc   on ftc.UPS_ORDER_NUMBER = o.UPS_ORDER_NUMBER     AND ftc.Source_System_Key = o.Source_System_Key
    LEFT JOIN trans_missed_delivery tmd ON tmd.UPS_ORDER_NUMBER = o.UPS_ORDER_NUMBER  AND tmd.Source_System_Key = o.Source_System_Key
    LEFT JOIN last_location LL ON o.UPS_ORDER_NUMBER = LL.UPSOrderNumber	AND LL.ROWNUM = 1
    LEFT JOIN (select * from last_location where ActivityCode in ('D1','DELIVER','10') order by ActivityDate desc limit 1) LLD ON o.UPS_ORDER_NUMBER = LLD.UPSOrderNumber
    LEFT JOIN ship_references SR on SR.UPS_Order_Number = o.UPS_Order_Number AND SR.Source_System_Key = o.Source_System_Key
    LEFT JOIN in_max_act_name in_man ON o.UPS_ORDER_NUMBER = in_man.UPSOrderNumber
                                      AND o.SOURCE_SYSTEM_KEY = in_man.SourceSystemKey
                                      AND o.IS_ASN = 1
    LEFT JOIN max_activity_name man ON o.UPS_Order_Number = man.UPSOrderNumber  AND o.Source_System_Key = man.SourceSystemKey
    LEFT JOIN inbound_line2 inb_line on inb_line.UPS_ORDER_NUMBER = o.UPS_ORDER_NUMBER  AND inb_line.SOURCE_SYSTEM_KEY = o.SOURCE_SYSTEM_KEY
    LEFT JOIN temperature_log_At_Risk templog_atrisk 
            ON o.UPS_TRANSPORT_ORDER_NUMBER  = templog_atrisk.UPS_ORDER_NUMBER
            AND o.Source_System_Key=templog_atrisk.Source_System_Key
    LEFT JOIN loadReference_Claim claim ON o.UPS_ORDER_NUMBER = claim.UPS_Order_Number  and o.Source_System_Key = claim.Source_System_Key
    LEFT JOIN (select * from MilestoneUnion where ActivityCode IN ('AG','AB','AA','AC','071')
              QUALIFY ROW_NUMBER() OVER( PARTITION BY SourceSystemKey,UPSOrderNumber ORDER BY ActivityDate DESC ) = 1) maest
            ON o.SOURCE_SYSTEM_KEY = maest.SourceSystemKey  AND o.UPS_ORDER_NUMBER = maest.UPSOrderNumber
    LEFT JOIN (select * from MilestoneUnion where ActivityCode IN ('CC')
              QUALIFY ROW_NUMBER() OVER( PARTITION BY SourceSystemKey,UPSOrderNumber ORDER BY ActivityDate DESC ) = 1) MACC
            ON o.SOURCE_SYSTEM_KEY = MACC.SourceSystemKey  AND o.UPS_ORDER_NUMBER = MACC.UPSOrderNumber
    LEFT JOIN (select * from MilestoneUnion where ActivityCode IN ('COSD')
              QUALIFY ROW_NUMBER() OVER( PARTITION BY SourceSystemKey,UPSOrderNumber ORDER BY ActivityDate DESC ) = 1) MACOSD
            ON o.SOURCE_SYSTEM_KEY = MACOSD.SourceSystemKey  AND o.UPS_ORDER_NUMBER = MACOSD.UPSOrderNumber
    LEFT JOIN (select * from MilestoneUnion where ActivityCode IN ('RECS' , 'REC30' , 'REC90')
              QUALIFY ROW_NUMBER() OVER( PARTITION BY SourceSystemKey,UPSOrderNumber ORDER BY ActivityDate DESC ) = 1) MARCV
            ON o.SOURCE_SYSTEM_KEY = MARCV.SourceSystemKey  AND o.UPS_ORDER_NUMBER = MARCV.UPSOrderNumber
    LEFT JOIN (select * from MilestoneUnion where ActivityCode IN ('RECS' , 'REC30' , 'REC90') and MilestoneName <> 'PUTAWAY' AND CurrentMilestoneFlag = 'Y'
              QUALIFY ROW_NUMBER() OVER( PARTITION BY SourceSystemKey,UPSOrderNumber ORDER BY ActivityDate DESC ) = 1) MARCV1
            ON o.SOURCE_SYSTEM_KEY = MARCV1.SourceSystemKey  AND o.UPS_ORDER_NUMBER = MARCV1.UPSOrderNumber
    LEFT JOIN (select * from MilestoneUnion where ActivityCode IN ('AF') 
              QUALIFY ROW_NUMBER() OVER( PARTITION BY SourceSystemKey,UPSOrderNumber ORDER BY ActivityDate DESC ) = 1) MAAPK
            ON o.SOURCE_SYSTEM_KEY = MAAPK.SourceSystemKey  AND o.UPS_ORDER_NUMBER = MAAPK.UPSOrderNumber
    LEFT JOIN (select * from MilestoneUnion where ActivityCode IN ('AM','AF','CP','Pickup Scan','Arrive Shipper','Depart Shipper') 
              QUALIFY ROW_NUMBER() OVER( PARTITION BY SourceSystemKey,UPSOrderNumber ORDER BY ActivityDate DESC ) = 1) MAPCK
            ON o.SOURCE_SYSTEM_KEY = MAPCK.SourceSystemKey  AND o.UPS_ORDER_NUMBER = MAPCK.UPSOrderNumber
    --LEFT JOIN current_milestone MLC
            --ON o.SOURCE_SYSTEM_KEY = MLC.SourceSystemKey  AND o.UPS_ORDER_NUMBER = MLC.UPSOrderNumber
      LEFT JOIN CurrentMilestone MLC -- T4.0
            ON o.SOURCE_SYSTEM_KEY = MLC.SourceSystemKey  AND o.UPS_ORDER_NUMBER = MLC.UPSOrderNumber
    LEFT JOIN delivery_activity MLD
            ON o.SOURCE_SYSTEM_KEY = MLD.SourceSystemKey  AND o.UPS_ORDER_NUMBER = MLD.UPSOrderNumber
    LEFT JOIN sc360_uat.sc360_metadata.map_transactiontype_milestone TTM ON 
                        o.IS_INBOUND = TTM.IS_INBOUND
                        AND o.IS_MANAGED=TTM.IS_MANAGED
                        AND TTM.IS_INTERNATIONAL = 0
                        and TTM.SOURCE_SYSTEM_KEY is null
                        and TTM.IS_FTZ = 0
    -------T4.0 start--------------
    LEFT JOIN detailwipactivity dwa ON o.UPS_ORDER_NUMBER = dwa.UPSOrderNumber
   and o.SOURCE_SYSTEM_KEY = dwa.SourceSystemKey                          
   
---------T4.0 end ----------------                    
    --v0.3 start--
    LEFT JOIN last_activity la ON O.UPS_ORDER_NUMBER = la.UPSOrderNumber	and O.SOURCE_SYSTEM_KEY = la.SourceSystemKey AND la.ROWNUM = 1   
    --v0.3 end--
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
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
    table_name = 'digital_summary_orders'
    target_table = f'{schema}.{table_name}'
    source = f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_orders' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        override_hwm = overall_override_hwm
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
        #delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        # if hwm!='1900-01-01 00:00:00':
        #     delta.cache() #PS1.1
        #     delta.createOrReplaceTempView("delta") #PS1.1

        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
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

        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
        #         return
        #     unique_partitions=partition_key_string(part_df,'["Source_system_key"]')
        #     unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
        #     part_key = unique_partitions.replace('t.','')
        # logger.info(f'part_key: {part_key}')
        ##################################################################################################
        part_key = ''

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)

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
                
        # Partition information
        source_system_key_part = ''
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}') #v9.0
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
       
        # Audit success
        purge_clause = f"sourcesystemkey in {source_system_key} and DateTimeReceived < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        
        #optimize
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")  #v9.0

    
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
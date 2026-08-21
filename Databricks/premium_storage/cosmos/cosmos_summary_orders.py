# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC <br> v0.2 Added ItemNumber in select
# MAGIC <br> v0.3 Ruby Added chnages for Softeon cw000003698
# MAGIC <br> v0.4 SmallPack and Coyote Flag
# MAGIC <br> v0.5 Updated data type for MissedDeliveredCount field
# MAGIC <br> c1.0 Advanced Search. Bringing two cols ClientASNNumber, ReceiptNumber -- CTS
# MAGIC <br> T1.0 Updated data type for MissedDeliveredCount_managed field  -- TCS
# MAGIC <br> version c2.0    : Removing Special character from Consignee | UPSGLD-23650 -- CTS
# MAGIC <br> T1.1 DOM changes -- Dipen Shah (GD0000004439)
# MAGIC <br>c1.1 : UPSGLD-27086 & UPSGLD-32520 Added ASN_RNK column.
# MAGIC <br>c3.16 : Added new columns UPS_PREMIER_CATEGORY AS upsPremierCategory, Nvl_upsPremierCategory
# MAGIC <br>c3.17    : Added new column atRiskRuleName,atRiskSeverityFlag,atRiskFlag 
# MAGIC <br>c3.21 : Added packageReference column in shipunit_references cte
# MAGIC <br>c3.22    : Added Nvl_atRiskRuleName column 
# MAGIC <br>c3.23 : Added UTCExceptionCreatedDate,OTZExceptionCreatedDate column in exception2 
# MAGIC <br>c4.0  : Added exceptionReason_cleansed,exceptionType , exceptionCause, exceptionStatus column
# MAGIC <br>c4.1  : Added onTimeDeliveryFLag , errorShipmentFlag, Sum_shipmenquantity column
# MAGIC <br> T1.2 : Parameterizing source system key - Ruby
# MAGIC <br> T1.3 : Added deliveryStatus_inbound - Sanjiv
# MAGIC <br> version CH1.0 : Added new column is_coldChainGround to identify Cold chain Ground service level shipments.true: 'Y'; false:'N',null
# MAGIC <br> PS1.1 : Updated columns for EC - Vybhav Uttarkar - cw000002133
# MAGIC <br> c4.2 : Logic change for Track_num column for defect 61404
# MAGIC  <br> PS1.2 Adding ttl logic - Shweta Suman - CW000005747
# MAGIC <br> c4.3: Nihanth Added Timezone Localization changes
# MAGIC  <br> c4.5: Nihanth Added TZ_OFFSET_ORIGIN, TZ_OFFSET_DESTINATION columns for Localization changes
# MAGIC  <br> c4.6: Saikumar Added AccountRegion,AccountType & AccountName columns for customer onboarding
# MAGIC <br> c4.7: Nandhini Added rtrim to remove additional spaces for consignee column
# MAGIC <br> c4.8: Added new columns normalized_exceptionReason ,normalized_exceptionType ,normalized_exceptionCreatedDate
# MAGIC </br> T1.4 : Added new columns IS_INTERNATIONAL, Current_Activity for AI search - Kiran
# MAGIC <br>  T1.5 Added logic for UTC_ActualpickupDatetime and TZ_OFFSET_ActualpickupDatetime ---cw000009092
# MAGIC <br>  T1.6  updated logic for WIP_ActivityName -- Kiran C cw000003846
# MAGIC <br>  T1.7 : small pack stitching new fields changes - Dipen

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
cosmosContainerName = "digital_summary_orders"

cfg = {
  "spark.cosmos.accountEndpoint" : cosmosEndpoint,
  "spark.cosmos.accountKey" : cosmosMasterKey,
  "spark.cosmos.database" : cosmosDatabaseName,
  "spark.cosmos.container" : cosmosContainerName,
  "WritingBatchSize" : 10000,
  "spark.cosmos.write.point.maxConcurrency" : 16,
  "spark.cosmos.write.bulk.enabled" : "true"
}



# COMMAND ----------

# DBTITLE 1,Parameters
"""
Global Parameters
"""

dbutils.widgets.text("cosmos_summary_orders_override_hwm", "","")
dbutils.widgets.get("cosmos_summary_orders_override_hwm")
override_hwm = getArgument("cosmos_summary_orders_override_hwm").strip()
logger.debug("cosmos_summary_orders_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

#T1.2 start 
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("hwm_reference_cosmos", "","")
dbutils.widgets.get("hwm_reference_cosmos")
hwm_reference_cosmos = getArgument("hwm_reference_cosmos").strip()
logger.debug("hwm_reference_cosmos: " + hwm_reference_cosmos)
#T1.2 end


# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,source_system_key,part_key=None):
    logger.debug("hwm: " + str(hwm))
    query =("""
    select 
    id
,AccountId
,DP_SERVICELINE_KEY
,ServiceLevel
,FacilityId
,OrderCancelledFlag
,IS_INBOUND
,UPSOrderNumber
,DateTimeReceived
,ShipmentCreationDate
,MustShipByDate
,ShipmentShippedDate
,ActualDeliveryDateTime_date
,DateTimeShipped
,ScheduledPickUpDateTime
,shipmentNumber
,SourceSystemKey
,OriginCountry
,DestinationCountry
,ShipmentMode
,ServiceMode
,referenceNumber
,customerPONumber
,upsTransportShipmentNumber
,gffShipmentInstanceId
,gffShipmentNumber
,shipmentOrigin_contactName
,shipmentOrigin_addressLine1
,shipmentOrigin_addressLine2
,shipmentOrigin_city
,OriginCity
,shipmentOrigin_stateProvince
,shipmentOrigin_postalCode
,shipmentOrigin_country
,shipmentDestination_contactName
,shipmentDestination_addressLine1
,shipmentDestination_addressLine2
,shipmentDestination_city
,DestinationCity
,shipmentDestination_stateProvince
,shipmentDestination_postalCode
,shipmentDestination_country
,shipmentDescription
,shipmentService
,shipmentServiceLevel
,shipmentServiceLevelCode
,shipmentCarrierCode
,shipmentCarrier
,Carrier
,inventoryShipmentStatus
,OrderStatusName
,transportationMileStone
,shipmentPrimaryException
,primaryException
,shipmentBookedOnDateTime
,shipmentCanceledDateTime
,shipmentCanceledReason
,actualShipmentDateTime
,actualShipmentDateTime_main
,shipmentCreateOnDateTime
,originalScheduledDeliveryDateTime
,actualDeliveryDateTime
,ShipmentDeliveryDate_movement
,actualDeliveryDateTime_Movement
,warehouseId
,warehouseCode
,milestoneStatus
,estimatedDeliveryDateTime
,referenceNumber1
,referenceNumber2
,referenceNumber3
,referenceNumber4
,referenceNumber5
,referenceNumber6
,referenceNumber7
,referenceNumber8
,referenceNumber9
,referenceNumber10
,referenceNumber11
,referenceNumber12
,referenceNumber13
,referenceNumber14
,referenceNumber15
,shipmentCreateOnDateTimeZone
,originalScheduledDeliveryDateTimeZone
,shippedDateTime
,shippedDateTimeZone
,LoadID
,shipmentDestination_locationCode
,dpProductLineKey
,Accountnumber
,AccountRegion ----c4.6
,AccountType   ----c4.6
,shipToName as AccountName ----c4.6
,isShipmentServiceLevelResultSet
,deliveryStatus
,deliveryStatus_movement
,deliveryStatus_inbound
,deliveryStatus_managed 
,isTemperatureTracked
,IS_TEMPERATURE
,STATUSDETAILTYPE
,latestTemperature
,temperatureDateTime
,temperatureCity
,temperatureState
,temperatureCountry
,latestTemperatureInCelsius
,latestTemperatureInFahrenheit
,totalCharge
,totalChargeMovement
,totalChargeCurrency
,totalInvoiceCharge
,totalInvoiceChargeCurrency
,ISCLAIM
,lastKnownLocation
,lastKnownLocationMovement
,ShipmentLineCanceledFlag
,ShipmentLineCanceledDate
,carrierShipmentNumber
,case when (size(split(Track_num,','))-1 = 1 and (left(Track_num,1) = ','  or right(Track_num,1)=',' )) 
then replace(track_num,',','') 
when (size(split(Track_num,','))-1 > 1 and left(Track_num,1)=',') then substring(Track_num,2)
when (size(split(Track_num,','))-1 > 1 and right(Track_num,1)=',') then substring(Track_num,1,length(Track_num)-1) 
else Track_num end as Track_num --c4.2
,TrackingNumber
,exception
,exception2
,Exception_count
,exception_list
,claimType
,claimAmountCurrency
,claimAmount
,claimFilingDateTime
,claimAmountPaid
,claimAmountPaidCurrency
--,WIP_ActivityName  -- T1.6
,CASE WHEN o.WIP_ActivityName is null 
      THEN array(named_struct('WIP_ActivityName',NULL,'upper_WIP_ActivityName', NULL,'Type',NULL,'WIPActivityOrderId',NULL,'ActivityCode',NULL,'ActivityDate',NULL,'MilestoneName',NULL)) 
      ELSE o.WIP_ActivityName END AS WIP_ActivityName  -- T1.6
,in_WIP_ActivityName
,DetailMilestone
,shipmentCanceledBy
,upsShipmentNumber
,clientShipmentNumber
,orderNumber
,OriginTimeZone
,LineNumber
,shipmentLineCanceledDateTime
,shipmentLineCanceledBy
,shipmentLineCanceledReason
,shipmentType
,DateTimeCancelled
,shipmentPlaceDateTime
,actualScheduledDeliveryDateTime
,rtrim(regexp_replace(consignee, '[^A-Za-z0-9]+', ' ')) as consignee -- version v2.0  --c4.7
,originLocationCode
,ShipmentDestination_d
,authorizorName
,deliveryInstructions
,shipmentPlaceDateTimeZone
,shipmentCanceledDateTimeZone
,shipmentCreateDateTimeZone
,shipmentCreateDateTime
,expectedShipByDateTime
,expectedShipByDate
,templateType
,ShipmentDestination_destinationLocationCode
,PickUpDate
,actualDeliveryDateTime_inbound
,inboundType
,IS_ASN
,estimatedDeliveryDateTime_inbound
,claimClosureDateTime
,LoadLatestDeliveryDate
,Freight_Carriercode
,WAYBILL_AIRBILL_NUM
,FTZShipmentNumber
,shipment_referenceType
,transportation_referenceType
,ActualScheduledDeliveryDateTimeZone
,LocationCode
,SourceSystemName
,wse_warehouseId
,wse_warehouseCode
,wse_warehouseTimeZone
,wse_addressLine1
,wse_addressLine2
,wse_city
,wse_stateProvince
,wse_postalCode
,wse_country
,claimStatus
,originalPickupDateTime
,ActualDeliveryDate
,ActivityCodeDelivery_status
,m1_ActualDeliveryDateTime
,ma_shipmentEstimatedDateTime
,SKUQuantity_sum
,OrderLineCount
,ShipmentDeliveryDate
,shipmentReceivedDate
,ma_ActivityDate_1
,ma_ActivityDate_2
,ma_ActivityDate_3
,ma_ActivityDate_4
,ma_ActivityDate_part_2
,ma_ActivityDate_part_1
,ma_ActivityDate_part_3
,ma_ActivityDate_part_4
,ma_ActivityDate_list
,ma_ActivityDate_list_distinct
,in_ma_ActivityDate_list
,in_ma_ActivityDate_list_distinct
,inbound_line_count
,inbound_ShippedQuantity_sum
,inbound_cases_sum
,is_managed
,ProofofDelivery_Name
,proof_of_delivery_date_time
,orderType
,temperatureThresholdMin
,temperatureThresholdMax
,temperatureThresholdUOM
,TemperatureThreshold
,activity_Movement_flag
,equipmentType
,TransportOrderNumber
,claimStatus_movement
,inbound_shipment_listing
--MissedDeliveredCount_movement
,CAST(MissedDeliveredCount_movement AS INT) --- T2.5
,CAST(MissedDeliveredCount AS INT) --- v0.5
,CAST(MissedDeliveredCount_managed AS INT) -- T1.0
,TotalCustomerCharge_financial
,totalcurency_financial
,ShipmentQnty
,financial_flag
,Nvl_OrderCancelledFlag
,Nvl_OrderStatusName
,Upper_OriginCity
,Upper_DestinationCity
,Upper_OriginCountry
,Upper_DestinationCountry
,nvl_IS_ASN
,Nvl_Is_Temperature
,upper_milestoneStatus
,Upper_TemperatureThreshold
,Concat_origin_City_Country
,Concat_destination_City_Country
,Nvl_Servicelevel
,Nvl_Carrier
,Nvl_ServiceMode
,Nvl_shipmentCarrier
,Nvl_shipmentDescription
,Nvl_WIP_ActivityName
,ISCLAIM_financial
,upper_shipmentType
,nvl_ShipmentShippedDate
,coldchainindicator
,shipmentOrderNumber
,shipperName
,OrderLineVendorDetail
--v0.4 SmallPack and Coyote Flag
,IS_SMALLPACK_FLAG
,IS_COYOTE_FLAG
,IS_STANDALONE_SMALLPACK_FLAG
,IS_STANDALONE_COYOTE_FLAG
,ItemNumber  ---v0.2
,ClientASNNumber ---c1.0
,ReceiptNumber ---c1.0
,is_deleted
,CASE WHEN o.is_deleted = 0 THEN
    GREATEST(({days_back}+1 - DATEDIFF(CURRENT_DATE, o.DateTimeReceived))*24*60*60,86400)
  ELSE 86400 END AS ttl     --PS1.2
,ActualDc				    --T1.1
,BillTo					    --T1.1
,BillToName				    --T1.1
,BoFlag	as boFlag								    --T1.1
,date_format(EntryDate,'yyyy-MM-dd HH:mm:ss.SSS') as EntryDate			    --T1.1
,HdrHoldFlag as hdrHoldFlag			    --T1.1
,HoldReasonCode as hdrHoldReasonCode			    --T1.1
,DOM_ORDER_NO			    --T1.1
,OrderSubType			    --T1.1
,PickTicketNo			    --T1.1
,ShipTo					    --T1.1
,SuggLocation			    --T1.1
,date_format(boFlagDate,'yyyy-MM-dd HH:mm:ss.SSS') as boFlagDate                 --T1.1
,boFlagReasonCode           --T1.1
,boFlagReasonDescription    --T1.1
,date_format(hdrHoldFlagDate,'yyyy-MM-dd HH:mm:ss.SSS') as hdrHoldFlagDate            --T1.1
,hdrHoldReasonDescription   --T1.1
,distributionOrderNumber    --T1.1
,shipToName					 	--T1.1
,firstShipDate					--T1.1
,date_format(CancelledDate,'yyyy-MM-dd HH:mm:ss.SSS') as CancelledDate					--T1.1
,date_format(lastShipDate,'yyyy-MM-dd HH:mm:ss.SSS') as lastShipDate					--T1.1
,suggLocationDescription		--T1.1
,actualDCDescription			--T1.1
,originalOrderNumber			--T1.1
,fullOrderNumber				--T1.1
,parentOrderNumber				--T1.1
,upsPremierCategory --c3.16
,nvl(upsPremierCategory,'SmallPackOnly') as Nvl_upsPremierCategory --c3.16
,packageReference --c3.21 
,exceptionReason_cleansed --c4.0
,onTimeDeliveryFLag --c4.1
,errorShipmentFlag --c4.1
,Sum_shipmenquantity --c4.1
,exceptionType --c4.0
,exceptionCause --c4.0
,exceptionStatus --c4.0
,atRiskRuleName --c3.17
,atRiskSeverityFlag --c3.17
,cast(atRiskFlag as boolean) --c3.17
,Nvl_atRiskRuleName --c3.22
,is_coldChainGround --version CH1.0
,IS_EC_FLAG --PS1.1
,serviceType --PS1.1
,proofDeliveryDept --PS1.1
,podDetails --PS1.1
,orderCompletionTime --PS1.1
-- UPSIT_MIv1.0 START
,IS_MAILINNOVATIONS_FLAG
,IS_RETURNS_FLAG
,originScanLocation
-- UPSIT_MIv1.0 END
---c4.3 localization starts--
,date_format(UTC_actualDeliveryDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_actualDeliveryDateTime
,date_format(UTC_ActualDeliveryDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ActualDeliveryDate
,date_format(UTC_ActualScheduledDeliveryDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ActualScheduledDeliveryDateTime
,date_format(UTC_OriginalScheduledDeliveryDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_OriginalScheduledDeliveryDateTime
,date_format(UTC_DateTimeCancelled,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_DateTimeCancelled
,date_format(UTC_DateTimeReceived,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_DateTimeReceived
,date_format(UTC_DateTimeShipped,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_DateTimeShipped
,date_format(UTC_ActualDeliveryDateTime_date,'yyyy-MM-dd') as UTC_ActualDeliveryDateTime_date
,date_format(UTC_actualDeliveryDateTime_inbound,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_actualDeliveryDateTime_inbound
,date_format(UTC_actualDeliveryDateTime_Movement,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_actualDeliveryDateTime_Movement
,date_format(UTC_ActualShipmentDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ActualShipmentDateTime
,date_format(UTC_actualShipmentDateTime_main,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_actualShipmentDateTime_main
,date_format(UTC_claimClosureDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_claimClosureDateTime
,date_format(UTC_claimFilingDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_claimFilingDateTime
,date_format(UTC_estimatedDeliveryDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_estimatedDeliveryDateTime
,date_format(UTC_estimatedDeliveryDateTime_inbound,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_estimatedDeliveryDateTime_inbound
,date_format(UTC_expectedShipByDate,'yyyy-MM-dd') as UTC_expectedShipByDate
,date_format(UTC_expectedShipByDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_expectedShipByDateTime
,UTC_in_ma_ActivityDate_list
,UTC_in_ma_ActivityDate_list_distinct
,date_format(UTC_LoadLatestDeliveryDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_LoadLatestDeliveryDate
,date_format(UTC_m1_ActualDeliveryDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_m1_ActualDeliveryDateTime
,date_format(UTC_ma_ActivityDate_1,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ma_ActivityDate_1
,date_format(UTC_ma_ActivityDate_2,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ma_ActivityDate_2
,date_format(UTC_ma_ActivityDate_3,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ma_ActivityDate_3
,date_format(UTC_ma_ActivityDate_4,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ma_ActivityDate_4
,UTC_ma_ActivityDate_list
,UTC_ma_ActivityDate_list_distinct
,date_format(UTC_ma_ActivityDate_part_1,'yyyy-MM-dd') as UTC_ma_ActivityDate_part_1
,date_format(UTC_ma_ActivityDate_part_2,'yyyy-MM-dd') as UTC_ma_ActivityDate_part_2
,date_format(UTC_ma_ActivityDate_part_3,'yyyy-MM-dd') as UTC_ma_ActivityDate_part_3
,date_format(UTC_ma_ActivityDate_part_4,'yyyy-MM-dd') as UTC_ma_ActivityDate_part_4
,date_format(UTC_ma_shipmentEstimatedDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ma_shipmentEstimatedDateTime
,date_format(UTC_nvl_ShipmentShippedDate,'yyyy-MM-dd') as UTC_nvl_ShipmentShippedDate
,date_format(UTC_originalPickupDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_originalPickupDateTime
,date_format(UTC_PickUpDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_PickUpDate
,date_format(UTC_proof_of_delivery_date_time,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_proof_of_delivery_date_time
,date_format(UTC_ScheduledPickUpDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ScheduledPickUpDateTime
,date_format(UTC_shipmentBookedOnDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_shipmentBookedOnDateTime
,date_format(UTC_shipmentCanceledDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_shipmentCanceledDateTime
,date_format(UTC_shipmentCreateDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_shipmentCreateDateTime
,date_format(UTC_shipmentCreateOnDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_shipmentCreateOnDateTime
,date_format(UTC_ShipmentCreationDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ShipmentCreationDate
,date_format(UTC_ShipmentDeliveryDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ShipmentDeliveryDate
,date_format(UTC_ShipmentDeliveryDate_movement,'yyyy-MM-dd') as UTC_ShipmentDeliveryDate_movement
,date_format(UTC_ShipmentLineCanceledDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ShipmentLineCanceledDate
,date_format(UTC_shipmentLineCanceledDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_shipmentLineCanceledDateTime
,date_format(UTC_shipmentPlaceDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_shipmentPlaceDateTime
,date_format(UTC_shipmentReceivedDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_shipmentReceivedDate
,date_format(UTC_ShipmentShippedDate,'yyyy-MM-dd') as UTC_ShipmentShippedDate
,date_format(UTC_shippedDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_shippedDateTime
,date_format(UTC_temperatureDateTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_temperatureDateTime
,date_format(UTC_boFlagDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_boFlagDate
,date_format(UTC_CancelledDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_CancelledDate
,date_format(UTC_EntryDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_EntryDate
,date_format(UTC_firstShipDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_firstShipDate
,date_format(UTC_hdrHoldFlagDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_hdrHoldFlagDate
,date_format(UTC_lastShipDate,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_lastShipDate
,date_format(UTC_orderCompletionTime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_orderCompletionTime
,TZ_OFFSET_ActualDeliveryDate
,TZ_OFFSET_actualDeliveryDateTime
,TZ_OFFSET_ActualDeliveryDateTime_date
,TZ_OFFSET_actualDeliveryDateTime_inbound
,TZ_OFFSET_actualDeliveryDateTime_Movement
,TZ_OFFSET_actualScheduledDeliveryDateTime
,TZ_OFFSET_actualShipmentDateTime
,TZ_OFFSET_actualShipmentDateTime_main
,TZ_OFFSET_claimClosureDateTime
,TZ_OFFSET_claimFilingDateTime
,TZ_OFFSET_DateTimeCancelled
,TZ_OFFSET_DateTimeReceived
,TZ_OFFSET_DateTimeShipped
,TZ_OFFSET_estimatedDeliveryDateTime
,TZ_OFFSET_estimatedDeliveryDateTime_inbound
,TZ_OFFSET_expectedShipByDate
,TZ_OFFSET_expectedShipByDateTime
,TZ_OFFSET_in_ma_ActivityDate_list
,TZ_OFFSET_in_ma_ActivityDate_list_distinct
,TZ_OFFSET_LoadLatestDeliveryDate
,TZ_OFFSET_m1_ActualDeliveryDateTime
,TZ_OFFSET_ma_ActivityDate_1
,TZ_OFFSET_ma_ActivityDate_2
,TZ_OFFSET_ma_ActivityDate_3
,TZ_OFFSET_ma_ActivityDate_4
,TZ_OFFSET_ma_ActivityDate_list
,TZ_OFFSET_ma_ActivityDate_list_distinct
,TZ_OFFSET_ma_ActivityDate_part_1
,TZ_OFFSET_ma_ActivityDate_part_2
,TZ_OFFSET_ma_ActivityDate_part_3
,TZ_OFFSET_ma_ActivityDate_part_4
,TZ_OFFSET_ma_shipmentEstimatedDateTime
,TZ_OFFSET_nvl_ShipmentShippedDate
,TZ_OFFSET_originalPickupDateTime
,TZ_OFFSET_originalScheduledDeliveryDateTime
,TZ_OFFSET_PickUpDate
,TZ_OFFSET_proof_of_delivery_date_time
,TZ_OFFSET_ScheduledPickUpDateTime
,TZ_OFFSET_shipmentBookedOnDateTime
,TZ_OFFSET_shipmentCanceledDateTime
,TZ_OFFSET_shipmentCreateDateTime
,TZ_OFFSET_shipmentCreateOnDateTime
,TZ_OFFSET_ShipmentCreationDate
,TZ_OFFSET_ShipmentDeliveryDate
,TZ_OFFSET_ShipmentDeliveryDate_movement
,TZ_OFFSET_ShipmentLineCanceledDate
,TZ_OFFSET_shipmentLineCanceledDateTime
,TZ_OFFSET_shipmentPlaceDateTime
,TZ_OFFSET_shipmentReceivedDate
,TZ_OFFSET_ShipmentShippedDate
,TZ_OFFSET_shippedDateTime
,TZ_OFFSET_temperatureDateTime
,TZ_OFFSET_boFlagDate
,TZ_OFFSET_CancelledDate
,TZ_OFFSET_EntryDate
,TZ_OFFSET_firstShipDate
,TZ_OFFSET_hdrHoldFlagDate
,TZ_OFFSET_lastShipDate
,TZ_OFFSET_orderCompletionTime
,TZ_OFFSET_ORIGIN --c4.5
,TZ_OFFSET_DESTINATION --c4.5
--c4.3 localization ends--
,normalized_exceptionReason --c4.8 
,normalized_exceptionType  --c4.8    
,normalized_exceptionDateTime --c4.8
,IS_INTERNATIONAL  -- T1.4
,Current_Activity  -- T1.4
,Actualpickupdatetime as ActualpickupDatetime--T1.5 sprint 120
,date_format(UTC_ActualpickupDatetime,'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ActualpickupDatetime---T1.5 sprint 120
,TZ_OFFSET_ActualpickupDatetime---T1.5 sprint 120
,Is_Semi_Orchestrated as is_semi_orchestrated       --T1.7
from {digital_summary_orders} o
where  o.dl_update_timestamp>='{hwm}' 
         and (o.DateTimeReceived between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         o.is_deleted =  case when date('{hwm}') = '1900-01-01' then -1 else  1 end 
         )
         and o.SourceSystemKey in {source_system_key}
        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=f'{hwm_reference_cosmos}'
    table_name = 'cosmos_digital_summary_orders'
    target_table = f'{schema}.{table_name}'
    source=schema
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'cosmos_summary_orders' ####Notebook name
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
        source_query = get_query(hwm,days_back,source_system_key)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        
        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
        
        logger.info("Counting delta records...")
        cnt=src_df.count()
        logger.info('count is {cnt}'.format(cnt=cnt))
                
       
        ############################ Cosmos Write #####################################################
        logger.info('Writing to Cosmos: {container_name}'.format(container_name=cosmosContainerName))
        src_df.write.format("cosmos.oltp").options(**cfg).mode("APPEND").save()
        audit_result['numTargetRowsInserted'] = cnt
        logger.info(f'Write Finished')
        ##################################################################################################
                

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid,30)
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
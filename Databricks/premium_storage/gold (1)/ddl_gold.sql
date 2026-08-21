-- Databricks notebook source
CREATE WIDGET text gold_db DEFAULT "sc360_uat.sc360_gold"

-- COMMAND ----------

SELECT "${gold_db}"

-- COMMAND ----------

drop table if exists $gold_db.digital_summary_milestone_activity

-- COMMAND ----------

-- MAGIC %sql create external table $gold_db.digital_summary_milestone_activity (
-- MAGIC   id string,
-- MAGIC     dl_update_timestamp timestamp,
-- MAGIC   UpsOrderNumber string,
-- MAGIC   SourceSystemKey int,
-- MAGIC   SourceSystemName string,
-- MAGIC   is_inbound int,
-- MAGIC   DP_SERVICELINE_KEY string,
-- MAGIC   AccountId string,
-- MAGIC   FacilityId string,
-- MAGIC   MilestoneOrder int,
-- MAGIC   MilestoneName string,
-- MAGIC   MilestoneCompletionFlag string,
-- MAGIC   MilestoneDate string,
-- MAGIC   ActivityCode string,
-- MAGIC   ActivityName string,
-- MAGIC   ActivityDate string,
-- MAGIC   ActivityDateShort string,
-- MAGIC   ACTIVITY_NOTES string,
-- MAGIC   ActivityCompletionFlag string,
-- MAGIC   CARRIER_TYPE string,
-- MAGIC   FTZStatus string,
-- MAGIC   LOGI_NEXT_FLAG string,
-- MAGIC   PROOF_OF_DELIVERY_NAME string,
-- MAGIC   PlannedMilestoneDate string,
-- MAGIC   SEGMENT_ID int,
-- MAGIC   TimeZone string,
-- MAGIC   TrackingNumber string,
-- MAGIC   UPSASNNumber string,
-- MAGIC   VENDOR_NAME string,
-- MAGIC   TransactionTypeId int,
-- MAGIC   TransactionTypeName string,
-- MAGIC   LOAD_TRACK_SDUK string,
-- MAGIC   CarrierServiceDetails array<struct<carrierCode:string,CarrierName:string,shipmentServiceLevel:string,shipmentServiceLevelCode:string,Account_number:string>>, 
-- MAGIC   PROOF_OF_DELIVERY_LOCATION string,
-- MAGIC   PROOF_OF_DELIVERY_DATE_TIME string,
-- MAGIC   LATITUDE string,
-- MAGIC   LONGITUDE string,
-- MAGIC   Source_Activity_Code string,
-- MAGIC   Source_Activity_Name string,
-- MAGIC   MilestoneId string,
-- MAGIC   ActivityId string,
-- MAGIC   CurrentMilestoneFlag string,
-- MAGIC   P_Flag int,
-- MAGIC   CREATION_DATE_KEY date,
-- MAGIC   CREATION_MONTH_KEY string,
-- MAGIC   dl_hash string,
-- MAGIC   is_deleted int,
-- MAGIC   dl_insert_pipeline_id string,
-- MAGIC   dl_insert_timestamp timestamp,
-- MAGIC   dl_update_pipeline_id string
-- MAGIC
-- MAGIC ) 
-- MAGIC USING DELTA 
-- MAGIC  PARTITIONED BY (SourceSystemKey) 
-- MAGIC location "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_milestone_activity"

-- COMMAND ----------

--Added for Softeon DOM
alter table $gold_db.digital_summary_milestone_activity add columns 
(
DOM_ORDER_NO STRING AFTER P_Flag
);

-- COMMAND ----------

--Added for Softeon Postsales
alter table $gold_db.digital_summary_milestone_activity add columns 
(
CLIENT_SDUK STRING AFTER DOM_ORDER_NO
);

-- COMMAND ----------

ALTER TABLE $gold_db.digital_summary_milestone_activity
ADD COLUMNS
(
estimatedDeparture timestamp,
actualDeparture timestamp,
departureStatus string,
estimatedArrival timestamp,
actualArrival timestamp,
arrivalStatus string,
VENDOR_SERVICE_NM string,
PICKUP_TIMEZONE_NM string,
DROPOFF_TIMEZONE_NM string,
PICKUP_LOCATION_ID int,
DROPOFF_LOCATION_ID int,
origin string,
destination string,
masterBill string,
transportationMode string,
flightVoyageNumber string,
CARRIER STRING,
IS_EC_FLAG INT
);

-- COMMAND ----------

ALTER TABLE $gold_db.digital_summary_milestone_activity
ADD COLUMNS
(
  PICKUP_CITY STRING
  ,PICKUP_PROVINCE STRING
  ,PICKUP_POSTAL STRING
  ,PICKUP_COUNTRY STRING
);

-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE $gold_db.digital_summary_milestone_activity
ADD COLUMNS
(
	UTC_PlannedMilestoneDate timestamp,
	TZ_OFFSET_PlannedMilestoneDate decimal(4,2),
	UTC_MilestoneDate timestamp,
	TZ_OFFSET_MilestoneDate decimal(4,2),
	UTC_PROOF_OF_DELIVERY_DATE_TIME timestamp,
	TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME decimal(4,2),
	UTC_ActivityDate timestamp,
	TZ_OFFSET_ActivityDate decimal(4,2),
	UTC_ActivityDateShort timestamp,
	TZ_OFFSET_ActivityDateShort decimal(4,2),
	UTC_estimatedDeparture timestamp,
	TZ_OFFSET_estimatedDeparture decimal(4,2),
	UTC_actualDeparture timestamp,
	TZ_OFFSET_actualDeparture decimal(4,2),
	UTC_estimatedArrival timestamp,
	TZ_OFFSET_estimatedArrival decimal(4,2),
	UTC_actualArrival timestamp,
	TZ_OFFSET_actualArrival decimal(4,2)
)

-- COMMAND ----------

--Added new columns for localization (Origin and Destination offset)
ALTER TABLE $gold_db.digital_summary_milestone_activity ADD COLUMNS (
  TZ_OFFSET_ORIGIN decimal(4,2),
  TZ_OFFSET_DESTINATION decimal(4,2)
);

-- COMMAND ----------

--Added new column for chain of custody table
ALTER TABLE $gold_db.digital_summary_milestone_activity ADD COLUMNS (
  userId string
);

-- COMMAND ----------

--Added new columns for POD expansion
ALTER TABLE $gold_db.digital_summary_milestone_activity
ADD COLUMNS
(
        LEFT_AT   STRING         
        ,SIGNATURE_REQUIRED_IND STRING     
	      ,PHOTO_CAPTURE_IR  STRING        
	      ,PHOTO_DISPOSITION_CD STRING     
        ,POD_SIGNATURE_IMAGE STRING   
);

-- COMMAND ----------

drop table if exists $gold_db.digital_summary_orders

-- COMMAND ----------

-- MAGIC %sql create external table $gold_db.digital_summary_orders (
-- MAGIC   id	string
-- MAGIC   ,SourceSystemKey	int
-- MAGIC   ,UPSOrderNumber	string
-- MAGIC   ,dl_update_timestamp timestamp
-- MAGIC ,AccountId	string
-- MAGIC ,DP_SERVICELINE_KEY	string
-- MAGIC ,DP_ORGENTITY_KEY	string
-- MAGIC ,FacilityId	string
-- MAGIC ,shipmentNumber	string
-- MAGIC ,OrderNumber_old	string
-- MAGIC ,referenceNumber	string
-- MAGIC ,ReferenceOrder	string
-- MAGIC ,CustomerPO	string
-- MAGIC ,customerPONumber	string
-- MAGIC ,DateTimeReceived	string
-- MAGIC ,ShipmentCreationDate	string
-- MAGIC ,UTC_DateTimeReceived	timestamp
-- MAGIC ,LatestStatusDate	timestamp
-- MAGIC ,UTC_LatestStatusDate	timestamp
-- MAGIC ,OrderCancelledFlag	string
-- MAGIC ,DateTimeCancelled_old	timestamp
-- MAGIC ,shipmentCanceledDateTime	string
-- MAGIC ,UTC_DateTimeCancelled	timestamp
-- MAGIC ,DateTimeShipped	string
-- MAGIC ,ShipmentShippedDate	string
-- MAGIC ,UTC_DateTimeShipped	timestamp
-- MAGIC ,RouteCode	string
-- MAGIC ,ClientOrderType	string
-- MAGIC ,CancelledReasonCode	string
-- MAGIC ,shipmentCanceledReason	string
-- MAGIC ,LogiNext_OrderFlag	string
-- MAGIC ,LogiNext_OrderCurrentSegment	string
-- MAGIC ,OrderStatusName	string
-- MAGIC ,inventoryShipmentStatus	string
-- MAGIC ,ServiceLevel	string
-- MAGIC ,shipmentServiceLevel	string
-- MAGIC ,Carrier	string
-- MAGIC ,shipmentCarrier	string
-- MAGIC ,ServiceLevelCode	string
-- MAGIC ,shipmentServiceLevelCode	string
-- MAGIC ,CarrierCode	string
-- MAGIC ,shipmentCarrierCode	string
-- MAGIC ,ConsigneeName	string
-- MAGIC ,OriginAddress1	string
-- MAGIC ,shipmentOrigin_addressLine1	string
-- MAGIC ,OriginAddress2	string
-- MAGIC ,shipmentOrigin_addressLine2	string
-- MAGIC ,OriginCity	string
-- MAGIC ,shipmentOrigin_city	string
-- MAGIC ,OriginProvince	string
-- MAGIC ,shipmentOrigin_stateProvince	string
-- MAGIC ,OriginPostalCode	string
-- MAGIC ,shipmentOrigin_postalCode	string
-- MAGIC ,OriginCountry	string
-- MAGIC ,shipmentOrigin_country	string
-- MAGIC ,DestinationAddress1	string
-- MAGIC ,shipmentDestination_addressLine1	string
-- MAGIC ,DestinationAddress2	string
-- MAGIC ,shipmentDestination_addressLine2	string
-- MAGIC ,DestinationCity	string
-- MAGIC ,shipmentDestination_city	string
-- MAGIC ,DestinationProvince	string
-- MAGIC ,shipmentDestination_stateProvince	string
-- MAGIC ,DestinationPostalcode	string
-- MAGIC ,shipmentDestination_postalCode	string
-- MAGIC ,DestinationCountry	string
-- MAGIC ,shipmentDestination_country	string
-- MAGIC ,OrderType_old	string
-- MAGIC ,shipmentDescription	string
-- MAGIC ,SourceSystemName	string
-- MAGIC ,ShipmentCount	bigint
-- MAGIC ,IsSTO	int
-- MAGIC ,TrackingNo	string
-- MAGIC ,ORDER_REF_1_LABEL	string
-- MAGIC ,ORDER_REF_1_VALUE	string
-- MAGIC ,ORDER_REF_2_LABEL	string
-- MAGIC ,ORDER_REF_2_VALUE	string
-- MAGIC ,ORDER_REF_3_LABEL	string
-- MAGIC ,ORDER_REF_3_VALUE	string
-- MAGIC ,ORDER_REF_4_LABEL	string
-- MAGIC ,ORDER_REF_4_VALUE	string
-- MAGIC ,ORDER_REF_5_LABEL	string
-- MAGIC ,ORDER_REF_5_VALUE	string
-- MAGIC ,ORDER_REF_6_LABEL	string
-- MAGIC ,ORDER_REF_6_VALUE	string
-- MAGIC ,ORDER_REF_7_LABEL	string
-- MAGIC ,ORDER_REF_7_VALUE	string
-- MAGIC ,ORDER_REF_8_LABEL	string
-- MAGIC ,ORDER_REF_8_VALUE	string
-- MAGIC ,ORDER_REF_9_LABEL	string
-- MAGIC ,ORDER_REF_9_VALUE	string
-- MAGIC ,ORDER_REF_10_LABEL	string
-- MAGIC ,ORDER_REF_10_VALUE	string
-- MAGIC ,ORDER_REF_11_LABEL	string
-- MAGIC ,ORDER_REF_11_VALUE	string
-- MAGIC ,ORDER_REF_12_LABEL	string
-- MAGIC ,ORDER_REF_12_VALUE	string
-- MAGIC ,ORDER_REF_13_LABEL	string
-- MAGIC ,ORDER_REF_13_VALUE	string
-- MAGIC ,ORDER_REF_14_LABEL	string
-- MAGIC ,ORDER_REF_14_VALUE	string
-- MAGIC ,ORDER_REF_15_LABEL	string
-- MAGIC ,ORDER_REF_15_VALUE	string
-- MAGIC ,referenceNumber1	string
-- MAGIC ,referenceNumber2	string
-- MAGIC ,referenceNumber3	string
-- MAGIC ,referenceNumber4	string
-- MAGIC ,referenceNumber5	string
-- MAGIC ,referenceNumber6	string
-- MAGIC ,referenceNumber7	string
-- MAGIC ,referenceNumber8	string
-- MAGIC ,referenceNumber9	string
-- MAGIC ,referenceNumber10	string
-- MAGIC ,referenceNumber11	string
-- MAGIC ,referenceNumber12	string
-- MAGIC ,referenceNumber13	string
-- MAGIC ,referenceNumber14	string
-- MAGIC ,referenceNumber15	string
-- MAGIC ,TransOnly	int
-- MAGIC ,TransMilestone	string
-- MAGIC ,ExceptionCode	string
-- MAGIC ,shipmentPrimaryException	string
-- MAGIC ,primaryException	string
-- MAGIC ,OriginalScheduledDeliveryDateTime_old	timestamp
-- MAGIC ,UTC_OriginalScheduledDeliveryDateTime	timestamp
-- MAGIC ,ActualScheduledDeliveryDateTime_old	timestamp
-- MAGIC ,UTC_ActualScheduledDeliveryDateTime	timestamp
-- MAGIC ,ActualDeliveryDate_old	timestamp
-- MAGIC ,UTC_ActualDeliveryDate	timestamp
-- MAGIC ,ScheduleShipmentDate	string
-- MAGIC ,UTC_ScheduleShipmentDate	timestamp
-- MAGIC ,ActualShipmentDateTime_orders	timestamp
-- MAGIC ,UTC_ActualShipmentDateTime	timestamp
-- MAGIC ,OrderWarehouse	string
-- MAGIC ,OriginContactName	string
-- MAGIC ,shipmentOrigin_contactName	string
-- MAGIC ,LOAD_ID	string
-- MAGIC ,SOURCE_ORDER_STATUS	string
-- MAGIC ,TRANS_MILESTONE	string
-- MAGIC ,transportationMileStone	string
-- MAGIC ,ServiceMode	string
-- MAGIC ,ShipmentMode	string
-- MAGIC ,shipmentService	string
-- MAGIC ,upsTransportShipmentNumber	string
-- MAGIC ,IS_INBOUND	int
-- MAGIC ,SHIPMENT_NOTES	string
-- MAGIC ,IS_ASN	int
-- MAGIC ,TransactionTypeName	string
-- MAGIC ,GFF_ShipmentNumber	string
-- MAGIC ,gffShipmentNumber	string
-- MAGIC ,GFF_SHIPMENT_INSTANCE_NUMBER	string
-- MAGIC ,GFF_ShipmentInstanceId	string
-- MAGIC ,gffShipmentInstanceId	string
-- MAGIC ,Freight_Carriercode	string
-- MAGIC ,WAYBILL_AIRBILL_NUM	string
-- MAGIC ,EquipmentType_old	string
-- MAGIC ,OriginTimeZone	string
-- MAGIC ,DestinationTimeZone	string
-- MAGIC ,DestinationLocationCode	string
-- MAGIC ,ShippedDateTimeZone	string
-- MAGIC ,ActualScheduledDeliveryDateTimeZone	string
-- MAGIC ,OriginLocationCode_old	string
-- MAGIC ,AuthorizerName	string
-- MAGIC ,DeliveryInstructions_old	string
-- MAGIC ,DestinationContactName	string
-- MAGIC ,shipmentDestination_contactName	string
-- MAGIC ,PickUPDateTime	string
-- MAGIC ,ScheduledPickUpDateTime	string
-- MAGIC ,Account_number	string
-- MAGIC ,IS_MANAGED	int
-- MAGIC ,COLD_CHAIN_INDICATOR	string
-- MAGIC ,SHIPMENT_ORDER_NUMBER	string
-- MAGIC ,OrderLineCount	bigint
-- MAGIC ,SHIPPED_QUANTITY	bigint
-- MAGIC ,ShipmentLineCanceledFlag	string
-- MAGIC ,ShipmentLineCanceledDate	string
-- MAGIC ,SKUQuantity_sum	bigint
-- MAGIC ,CurrentMilestone	string
-- MAGIC ,CurrentMilestoneDate	timestamp
-- MAGIC ,EstimatedDeliveryDateTime_old	string
-- MAGIC ,ShipmentBookedDate	string
-- MAGIC ,shipmentBookedOnDateTime	string
-- MAGIC ,ActualDeliveryDateTime_old	string
-- MAGIC ,ActualDeliveryDateTime_date	string
-- MAGIC ,Actualpickupdatetime	string
-- MAGIC ,actualDeliveryDateTime_Movement	string
-- MAGIC ,actualDeliveryDateTime_inbound	string
-- MAGIC ,estimatedDeliveryDateTime_inbound	string
-- MAGIC ,claimClosureDateTime	string
-- MAGIC ,claimStatus	string
-- MAGIC ,ActivityCodeDelivery_status	int
-- MAGIC ,m1_ActualDeliveryDateTime	string
-- MAGIC ,ma_shipmentEstimatedDateTime	string
-- MAGIC ,ShipmentDeliveryDate	string
-- MAGIC ,shipmentReceivedDate	string
-- MAGIC ,ma_ActivityDate_1	string
-- MAGIC ,ma_ActivityDate_2	string
-- MAGIC ,ma_ActivityDate_3	string
-- MAGIC ,ma_ActivityDate_4	string
-- MAGIC ,ma_ActivityDate_part_2	string
-- MAGIC ,ma_ActivityDate_part_1	string
-- MAGIC ,ma_ActivityDate_part_3	string
-- MAGIC ,ma_ActivityDate_part_4	string
-- MAGIC ,ma_ActivityDate_list	array<string>
-- MAGIC ,ma_ActivityDate_list_distinct	array<string>
-- MAGIC ,in_ma_ActivityDate_list	array<string>
-- MAGIC ,in_ma_ActivityDate_list_distinct	array<string>
-- MAGIC ,proof_of_delivery_date_time	string
-- MAGIC ,activity_Movement_flag	int
-- MAGIC ,claimStatus_movement	string
-- MAGIC ,deliveryStatus	string
-- MAGIC ,deliveryStatus_movement	string
-- MAGIC ,deliveryStatus_inbound	string
-- MAGIC ,deliveryStatus_managed	string
-- MAGIC ,lastKnownLocation	string
-- MAGIC ,lastKnownLocationMovement	string
-- MAGIC ,shipment_referenceType	array<struct<referenceType:string,referenceValue:string>>   --T2.4 data type change
-- MAGIC ,transportation_referenceType	array<struct<referenceType:string,referenceValue:string>>    --T2.4 data type change
-- MAGIC ,PickUpDate	string
-- MAGIC ,totalInvoiceCharge	string
-- MAGIC ,totalInvoiceChargeCurrency	string
-- MAGIC ,totalCharge	decimal(18,2)
-- MAGIC ,totalChargeMovement	decimal(18,2)
-- MAGIC ,totalChargeCurrency	string
-- MAGIC ,TotalCustomerCharge_financial	decimal(18,2)
-- MAGIC ,totalcurency_financial	string
-- MAGIC ,ShipmentQnty	int
-- MAGIC ,financial_flag	int
-- MAGIC ,TransportOrderNumber	array<string>  --string
-- MAGIC ,inbound_shipment_listing array<struct<UPSASNNumber:string,inbound_line_count:string,inbound_ShippedQuantity_sum:string,inbound_cases_sum:string>>
-- MAGIC ,inbound_line_count	int
-- MAGIC ,inbound_ShippedQuantity_sum	int
-- MAGIC ,inbound_cases_sum	int
-- MAGIC ,carrierShipmentNumber	array<string>
-- MAGIC ,Track_num	string
-- MAGIC ,TrackingNumber	array<struct<ShipmentDimensions:string,ShipmentWeight:string,Tracking_Number:string,CarrierCode:string,CarrierType:string,carrierName:string,ShipmentDimensions_UOM:string,ShipmentWeight_UOM:string,LOAD_AREA:string,ShipmentDescription:string,ShipmentQuantity:int,UnitOfMeasurement:string,TempRangeMin:string,TempRangeMax:string>>
-- MAGIC ,exception array<struct<exceptionReason:string,exceptionType:string,ExceptionCreatedDate:string,ExceptionDescription:string,ExceptionPrimaryIndicator:string>>
-- MAGIC ,exception2	array<struct<exceptionReason:string,exceptionType:string,ExceptionCreatedDate:string,ExceptionDescription:string,ExceptionPrimaryIndicator:string>>
-- MAGIC ,exception_list	array<struct<exceptionType:string,ExceptionReasonType:string,exceptionReason:string,ExceptionPrimaryIndicator:string,ExceptionCategory:string,OTZ_ExceptionCreatedDate:string,UTC_ExceptionCreatedDate:string>>
-- MAGIC ,Exception_count	string
-- MAGIC ,DetailMilestone	array<struct<MilestoneOrder:int,ShipmentMileStone:string,templateType:string,MilesStoneEstimatedDateTime:string,MilesStoneCompletionDateTime:string,activityCount:bigint>>
-- MAGIC ,actualShipmentDateTime	string
-- MAGIC ,actualShipmentDateTime_main	string
-- MAGIC ,shipmentCreateOnDateTime	string
-- MAGIC ,originalScheduledDeliveryDateTime	string
-- MAGIC ,actualDeliveryDateTime	string
-- MAGIC ,ShipmentDeliveryDate_movement	string
-- MAGIC ,warehouseId	string
-- MAGIC ,warehouseCode	string
-- MAGIC ,milestoneStatus	string
-- MAGIC ,estimatedDeliveryDateTime	string
-- MAGIC ,shipmentCreateOnDateTimeZone	string
-- MAGIC ,originalScheduledDeliveryDateTimeZone	string
-- MAGIC ,shippedDateTime	string
-- MAGIC ,LoadID	string
-- MAGIC ,shipmentDestination_locationCode	string
-- MAGIC ,dpProductLineKey	string
-- MAGIC ,Accountnumber	string
-- MAGIC ,isShipmentServiceLevelResultSet	string
-- MAGIC ,isTemperatureTracked	string
-- MAGIC ,IS_TEMPERATURE	string
-- MAGIC ,STATUSDETAILTYPE	string
-- MAGIC ,latestTemperature	string
-- MAGIC ,temperatureDateTime	string
-- MAGIC ,temperatureCity	string
-- MAGIC ,temperatureState	string
-- MAGIC ,temperatureCountry	string
-- MAGIC ,latestTemperatureInCelsius	string
-- MAGIC ,latestTemperatureInFahrenheit	string
-- MAGIC ,claimType	string
-- MAGIC ,claimAmountCurrency	string
-- MAGIC ,claimAmount	string
-- MAGIC ,claimFilingDateTime	string
-- MAGIC ,claimAmountPaid	string
-- MAGIC ,claimAmountPaidCurrency	string
-- MAGIC ,WIP_ActivityName	array<struct<WIP_ActivityName:string,upper_WIP_ActivityName:string,Type:string,WIPActivityOrderId:string,MilestoneName:string>>
-- MAGIC ,in_WIP_ActivityName	array<struct<ActivityName:string,MilestoneName:string>>
-- MAGIC ,shipmentCanceledBy	string
-- MAGIC ,upsShipmentNumber	string
-- MAGIC ,clientShipmentNumber	string
-- MAGIC ,orderNumber	string
-- MAGIC ,LineNumber	string
-- MAGIC ,shipmentLineCanceledDateTime	string
-- MAGIC ,shipmentLineCanceledBy	string
-- MAGIC ,shipmentLineCanceledReason	string
-- MAGIC ,shipmentType	string
-- MAGIC ,DateTimeCancelled	string
-- MAGIC ,shipmentPlaceDateTime	string
-- MAGIC ,actualScheduledDeliveryDateTime	string
-- MAGIC ,consignee	string
-- MAGIC ,originLocationCode	string
-- MAGIC ,ShipmentDestination_d	string
-- MAGIC ,authorizorName	string
-- MAGIC ,deliveryInstructions	string
-- MAGIC ,shipmentPlaceDateTimeZone	string
-- MAGIC ,shipmentCanceledDateTimeZone	string
-- MAGIC ,shipmentCreateDateTimeZone	string
-- MAGIC ,shipmentCreateDateTime	string
-- MAGIC ,expectedShipByDateTime	string
-- MAGIC ,expectedShipByDate	string
-- MAGIC ,templateType	string
-- MAGIC ,ShipmentDestination_destinationLocationCode	string
-- MAGIC ,inboundType	string
-- MAGIC ,LoadLatestDeliveryDate	string
-- MAGIC ,FTZShipmentNumber	string
-- MAGIC ,LocationCode	string
-- MAGIC ,wse_warehouseId	string
-- MAGIC ,wse_warehouseCode	string
-- MAGIC ,wse_warehouseTimeZone	string
-- MAGIC ,wse_addressLine1	string
-- MAGIC ,wse_addressLine2	string
-- MAGIC ,wse_city	string
-- MAGIC ,wse_stateProvince	string
-- MAGIC ,wse_postalCode	string
-- MAGIC ,wse_country	string
-- MAGIC ,originalPickupDateTime	string
-- MAGIC ,ActualDeliveryDate	string
-- MAGIC ,orderType	string
-- MAGIC ,temperatureThresholdMin	string
-- MAGIC ,temperatureThresholdMax	string
-- MAGIC ,temperatureThresholdUOM	string
-- MAGIC ,TemperatureThreshold	string
-- MAGIC ,equipmentType	string
-- MAGIC ,MissedDeliveredCount_movement	string
-- MAGIC ,MissedDeliveredCount	string
-- MAGIC ,MissedDeliveredCount_managed	string
-- MAGIC ,Nvl_OrderCancelledFlag	string
-- MAGIC ,Nvl_OrderStatusName	string
-- MAGIC ,Upper_OriginCity	string
-- MAGIC ,Upper_DestinationCity	string
-- MAGIC ,Upper_OriginCountry	string
-- MAGIC ,Upper_DestinationCountry	string
-- MAGIC ,nvl_IS_ASN	int
-- MAGIC ,Nvl_Is_Temperature	string
-- MAGIC ,upper_milestoneStatus	string
-- MAGIC ,Upper_TemperatureThreshold	string
-- MAGIC ,Concat_origin_City_Country	string
-- MAGIC ,Concat_destination_City_Country	string
-- MAGIC ,Nvl_Servicelevel	string
-- MAGIC ,Nvl_Carrier	string
-- MAGIC ,Nvl_ServiceMode	string
-- MAGIC ,Nvl_shipmentCarrier	string
-- MAGIC ,Nvl_shipmentDescription	string
-- MAGIC ,Nvl_WIP_ActivityName	array<struct<WIP_ActivityName:string,upper_WIP_ActivityName:string,Type:string,WIPActivityOrderId:string,MilestoneName:string>>
-- MAGIC ,ISCLAIM_financial	int
-- MAGIC ,upper_shipmentType	string
-- MAGIC ,nvl_ShipmentShippedDate	string
-- MAGIC ,coldchainindicator	string
-- MAGIC ,shipmentOrderNumber	string
-- MAGIC ,shipperName	string
-- MAGIC ,ISCLAIM	string
-- MAGIC ,ProofofDelivery_Name	string
-- MAGIC ,OrderLineVendorDetail struct<VSN:array<string>,VCL:array<string>,LPN:array<string>,Designator:array<string>>
-- MAGIC ,CREATION_DATE_KEY date
-- MAGIC ,CREATION_MONTH_KEY string
-- MAGIC ,ItemNumber struct<SKU:array<string>> -- Version 1.1
-- MAGIC ,dl_hash string
-- MAGIC ,is_deleted int
-- MAGIC ,dl_insert_pipeline_id string
-- MAGIC ,dl_insert_timestamp timestamp
-- MAGIC ,dl_update_pipeline_id string
-- MAGIC
-- MAGIC ) 
-- MAGIC USING DELTA 
-- MAGIC PARTITIONED BY (SourceSystemKey) 
-- MAGIC location "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_orders"

-- COMMAND ----------

---SmallPack and Coyote Flag
-- %sql
alter table $gold_db.digital_summary_orders add columns 
(
IS_SMALLPACK_FLAG int AFTER ItemNumber
);
alter table $gold_db.digital_summary_orders add columns 
(
IS_COYOTE_FLAG int AFTER IS_SMALLPACK_FLAG
);
alter table $gold_db.digital_summary_orders add columns 
(
IS_STANDALONE_SMALLPACK_FLAG string AFTER IS_COYOTE_FLAG
);
alter table $gold_db.digital_summary_orders add columns 
(
IS_STANDALONE_COYOTE_FLAG string AFTER IS_STANDALONE_SMALLPACK_FLAG
)


-- COMMAND ----------

-- %sql
alter table $gold_db.digital_summary_orders add columns 
(
 ClientASNNumber string AFTER ProofofDelivery_Name
);
alter table $gold_db.digital_summary_orders add columns 
(
  ReceiptNumber struct<ReceiptNumber:array<string>> AFTER ClientASNNumber 
)

-- COMMAND ----------

----Added for Softeon DOM
alter table $gold_db.digital_summary_orders add columns 
(
ActualDc string AFTER ReceiptNumber
);
alter table $gold_db.digital_summary_orders add columns 
(
BillTo string AFTER ActualDc
);
alter table $gold_db.digital_summary_orders add columns 
(
BillToName string AFTER BillTo
);
alter table $gold_db.digital_summary_orders add columns 
(
BoFlag string AFTER BillToName
);
alter table $gold_db.digital_summary_orders add columns 
(
EntryDate timestamp AFTER BoFlag
);
alter table $gold_db.digital_summary_orders add columns 
(
HdrHoldFlag string AFTER EntryDate
);
alter table $gold_db.digital_summary_orders add columns 
(
HoldReasonCode string AFTER HdrHoldFlag
);
alter table $gold_db.digital_summary_orders add columns 
(
DOM_ORDER_NO string AFTER HoldReasonCode
);
alter table $gold_db.digital_summary_orders add columns 
(
OrderSubType string AFTER DOM_ORDER_NO
);
alter table $gold_db.digital_summary_orders add columns 
(
PickTicketNo string AFTER OrderSubType
);
alter table $gold_db.digital_summary_orders add columns 
(
ShipTo string AFTER PickTicketNo
);
alter table $gold_db.digital_summary_orders add columns 
(
SuggLocation string AFTER ShipTo
);
alter table $gold_db.digital_summary_orders add columns 
(
boFlagDate timestamp AFTER SuggLocation
);
alter table $gold_db.digital_summary_orders add columns 
(
boFlagReasonCode string AFTER boFlagDate
);
alter table $gold_db.digital_summary_orders add columns 
(
boFlagReasonDescription string AFTER boFlagReasonCode
);
alter table $gold_db.digital_summary_orders add columns 
(
hdrHoldFlagDate timestamp AFTER boFlagReasonDescription
);
alter table $gold_db.digital_summary_orders add columns 
(
hdrHoldReasonDescription string AFTER hdrHoldFlagDate
);
alter table $gold_db.digital_summary_orders add columns 
(
distributionOrderNumber string AFTER hdrHoldReasonDescription
);


-- COMMAND ----------

----Added for Softeon DOM
alter table $gold_db.digital_summary_orders add columns 
(
shipToName string AFTER distributionOrderNumber
);
alter table $gold_db.digital_summary_orders add columns 
(
firstShipDate string AFTER shipToName
);
alter table $gold_db.digital_summary_orders add columns 
(
CancelledDate timestamp AFTER firstShipDate
);
alter table $gold_db.digital_summary_orders add columns 
(
lastShipDate timestamp AFTER CancelledDate
);
alter table $gold_db.digital_summary_orders add columns 
(
suggLocationDescription string AFTER lastShipDate
);
alter table $gold_db.digital_summary_orders add columns 
(
actualDCDescription string AFTER suggLocationDescription
);
alter table $gold_db.digital_summary_orders add columns 
(
originalOrderNumber string AFTER actualDCDescription
);
alter table $gold_db.digital_summary_orders add columns 
(
fullOrderNumber string AFTER originalOrderNumber
);
alter table $gold_db.digital_summary_orders add columns 
(
parentOrderNumber string AFTER fullOrderNumber
);


-- COMMAND ----------

--UPSGLD-27086 & UPSGLD-32520 Added ASN_RNK column
alter table $gold_db.digital_summary_orders add columns 
(
ASN_RNK int AFTER is_deleted
);

-- COMMAND ----------

--Smallpack development
-- %sql
alter table $gold_db.digital_summary_orders add columns 
(
upsPremierCategory string AFTER dl_update_pipeline_id
);
alter table $gold_db.digital_summary_orders add columns 
(
Nvl_upsPremierCategory string AFTER upsPremierCategory
);
alter table $gold_db.digital_summary_orders add columns 
(
packageReference string AFTER Nvl_upsPremierCategory
);
alter table $gold_db.digital_summary_orders add columns 
(
exceptionReason_cleansed string AFTER packageReference
);
alter table $gold_db.digital_summary_orders add columns 
(
onTimeDeliveryFLag INT AFTER exceptionReason_cleansed
);
alter table $gold_db.digital_summary_orders add columns 
(
errorShipmentFlag INT AFTER onTimeDeliveryFLag
);
alter table $gold_db.digital_summary_orders add columns 
(
Sum_shipmenquantity INT AFTER errorShipmentFlag
);
alter table $gold_db.digital_summary_orders add columns 
(
exceptionType string AFTER Sum_shipmenquantity
);
alter table $gold_db.digital_summary_orders add columns 
(
exceptionCause string AFTER exceptionType
);
alter table $gold_db.digital_summary_orders add columns 
(
exceptionStatus string AFTER exceptionCause
);
alter table $gold_db.digital_summary_orders add columns 
(
atRiskRuleName string AFTER exceptionStatus
);
alter table $gold_db.digital_summary_orders add columns 
(
atRiskSeverityFlag string AFTER atRiskRuleName
);
alter table $gold_db.digital_summary_orders add columns 
(
atRiskFlag string AFTER atRiskSeverityFlag
);
alter table $gold_db.digital_summary_orders add columns 
(
Nvl_atRiskRuleName string AFTER atRiskFlag
);

-- COMMAND ----------

--smallpack UTC,OTZ column
-- %sql
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS 
(
exception2.element.UTCExceptionCreatedDate string AFTER ExceptionPrimaryIndicator
);
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS 
(
exception2.element.OTZExceptionCreatedDate string AFTER UTCExceptionCreatedDate
);

-- COMMAND ----------

ALTER TABLE $gold_db.digital_summary_orders
ADD COLUMNS (
IS_EC_FLAG INT
,serviceType STRING
,proofDeliveryDept string
,podDetails string
,orderCompletionTime STRING
);

-- COMMAND ----------

--added for optoro
alter table $gold_db.digital_summary_orders add columns(
Optoro_InitialQty int,
Optoro_Qty int,
OptoroSKU string,
OptoroSKU_DESC string,
UPC string,
ASIN string,
Serial_Number string,
Program_Identifier string,
Shipment_Identifier string,
Initial_Tracking_Number string,
Initial_Condition_Desc string,
Initial_Channel string,
Return_Reason string,
Initial_ASN_Number string,
Outbound_ASN_Number string,
Outbound_Shipment_Identifier string,
BOL_Number string,
Optoro_Tracking_number string,
Outbound_Channel string,
optoro_referenceType string,
outbound_condition_Desc string,
to_disposition string,
to_condition_Desc  string,
disposition_datetime timestamp,
Optoro_Company string,
Optoro_contact_Name string,
Optoro_warehouseidArray array<string>,
Optoro_eligibility_flags string
);

-- COMMAND ----------

--added for outbound hourly chart
alter table $gold_db.digital_summary_orders add columns
(DetailWipActivity array<struct<MilestoneName:string,wip_activityName:string,ActivityCode:string,ActivityName:string,ActivityDate:timestamp,UTCActivityDate:timestamp>>);

-- COMMAND ----------

--added below exception columns for AI search

alter table $gold_db.digital_summary_orders add columns 
(
 normalized_exceptionReason string AFTER Exception_count
);
alter table $gold_db.digital_summary_orders add columns 
(
 normalized_exceptionType string AFTER normalized_exceptionReason
);
alter table $gold_db.digital_summary_orders add columns 
(
 normalized_exceptionDateTime string AFTER normalized_exceptionType
);

-- COMMAND ----------

--added below 2 columns for AI search

alter table $gold_db.digital_summary_orders add columns 
(
 IS_INTERNATIONAL int AFTER DetailWipActivity
);
alter table $gold_db.digital_summary_orders add columns 
(
 Current_Activity string AFTER IS_INTERNATIONAL
);

-- COMMAND ----------

---Added Columns for UTC_ActualpickupDatetime and TZ_OFFSET_ActualpickupDatetime
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS 
(
  UTC_ActualpickupDatetime	timestamp,
); 

ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS 
(
  TZ_OFFSET_ActualpickupDatetime decimal(4,2)
); 

-- COMMAND ----------

--Added Columns for POD Expansion
ALTER TABLE sc360_uat.sc360_gold.digital_summary_orders
ADD COLUMNS
(
        leftAT   STRING        
        ,additionalInformation STRING     
		    ,LATITUDE  STRING       
		    ,LONGITUDE STRING    
        ,L2_INDICATOR_FLAG STRING
        ,additionalInformation_Desc STRING
)    

-- COMMAND ----------

--added below 1 columns for AI search SellerNumber
alter table $gold_db.digital_summary_orders add columns 
(
 SellerNumber STRING
);

-- COMMAND ----------

drop table if exists $gold_db.digital_summary_inventory

-- COMMAND ----------

create external table $gold_db.digital_summary_inventory
(SourceSystemKey	int
,SourceSystemName	string
,AccountId	string
,FacilityId	string
,itemNumber	string
,itemDescription	string
,hazardClass	string
,itemDimensions_length	decimal(22,4)
,itemDimensions_width	decimal(22,4)
,itemDimensions_height	decimal(22,4)
,itemDimensions_unitOfMeasurement_code	string
,itemWeight_weight	decimal(22,4)
,itemWeight_unitOfMeasurement_Code	string
,warehouseCode	string
,availableQuantity	decimal(32,4)
,nonAvailableQuantity	decimal(32,4)
,DP_SERVICELINE_KEY	string
,DP_ORGENTITY_KEY	string
,InvRef1	string
,InvRef2	string
,InvRef3	string
,InvRef4	string
,InvRef5	string
,LPNNumber	string
,HazmatClass	string
,StrategicGoodsFlag	string
,UNNumber	string
,Designator	string
,VendorSerialNumber	string
,VendorLotNumber	string
,BatchStatus	string
,ExpirationDate	timestamp
,Account_number	string
,BatchHoldReason	string
,HoldDescription	string
,is_deleted	int
,hash_key string
,dl_hash	string
,dl_insert_pipeline_id	string
,dl_insert_timestamp	string
,dl_update_pipeline_id	string
,dl_update_timestamp	string
,INTRANSIT_QUANTITY decimal(22, 4)
,CATEGORY STRING
,CLIENT_SDUK STRING
) using delta
location 'abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_inventory'

-- COMMAND ----------

Alter table $gold_db.digital_summary_inventory add columns 
(
QC_HOLD_QTY decimal(22, 4) AFTER CLIENT_SDUK
);

-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE $gold_db.digital_summary_inventory
ADD COLUMNS
(
	UTC_ExpirationDate timestamp,
	TZ_OFFSET_ExpirationDate decimal(4,2)

)

-- COMMAND ----------

drop table if exists $gold_db.wip_activity_agg

-- COMMAND ----------

create external table $gold_db.wip_activity_agg(
SourceSystemKey	int,
ActivityOrderId integer,
ActivityName string,
wipActivityName string,
ShipmentMode string,
LinesCount long,
UnitsCount integer,
count long,
count_listing long,
warehouseCode string,
DateShipped string,
DateReceived string,
is_shipped integer,
AccountId string,
DP_SERVICELINE_KEY string,
FacilityId string,
OrderType string,
COLD_CHAIN_INDICATOR string,
ScheduleShipmentDate string,
CurrentMilestone string,
shipmentServiceLevel string,
is_deleted int,
dl_hash string,
hash_key string,
dl_insert_pipeline_id	string,
dl_insert_timestamp	string,
dl_update_pipeline_id	string,
dl_update_timestamp	string
)
USING DELTA
 PARTITIONED BY (SourceSystemKey)
LOCATION 'abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/wip_activity_agg'

-- COMMAND ----------

--added for optoro
alter table $gold_db.wip_activity_agg add columns(
  optoro_units_count long,
  optoro_SKU_count long,
  Outbound_Shipment_Identifier string,
  Optoro_Company string,
  Outbound_ASN_Number string,
  Optoro_Tracking_number string,
  to_disposition string,
  Outbound_Channel string
);

-- COMMAND ----------

alter table $gold_db.wip_activity_agg add columns(
  UPSOrderNumber_list array<string> AFTER count
);

-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE $gold_db.wip_activity_agg
ADD COLUMNS
(
	UTC_DateShipped timestamp,
	TZ_OFFSET_DateShipped decimal(4,2),
	UTC_DateReceived timestamp,
	TZ_OFFSET_DateReceived decimal(4,2),
	UTC_ScheduleShipmentDate timestamp,
	TZ_OFFSET_ScheduleShipmentDate decimal(4,2)
)

-- COMMAND ----------


drop table if exists $gold_db.digital_summary_order_lines

-- COMMAND ----------

create external table $gold_db.digital_summary_order_lines (
id	string
,UpsOrderNumber	string
,SourceSystemKey	int
,AccountId	string
,DP_SERVICELINE_KEY	string
,SERVICELINE_KEY	string
,DP_ORGENTITY_KEY	string
,is_inbound	int
,LineNumber	string
,SKU	string
,SKUDescription	string
,SKUQuantity	int
,SKUShippedQuantity	int
,SKUWeight	decimal(22,4)
,SKUDimensions	string
,SKUWeight_UOM	string
,SKUDimensions_UOM	string
,lineReferenceNumber1	string
,lineReferenceNumber2	string
,lineReferenceNumber3	string
,lineReferenceNumber4	string
,lineReferenceNumber5	string
,lineReferenceNumber6	string
,lineReferenceNumber7	string
,lineReferenceNumber8	string
,lineReferenceNumber9	string
,lineReferenceNumber10	string
,lineReferenceNumber11	string
,lineReferenceNumber12	string
,lineReferenceNumber13	string
,lineReferenceNumber14	string
,lineReferenceNumber15	string
,OrderLineDetail	array<struct<itemNumber:string,vendorLotNumber:string,vendorSerialNumber:string,expirationDate:timestamp,VSN:array<string>,VCL:array<string>,LPN:array<string>,Designator:array<string>>>
,OrderLineVendorDetail	struct<VSN:array<string>,VCL:array<string>,LPN:array<string>,Designator:array<string>>
,OrderLineVendorDetail_search	struct<VSN:array<string>,VCL:array<string>,LPN:array<string>,Designator:array<string>>
,CarrierCode	string
,lineCancelledReason	string
,lineCancelledDateTime	string
,lineCancelledDateTimeZone	string
,order_sduk	string
,order_line_sduk	string
,FacilityId	string
,FacilityCode	string
,city	string
,country	string
,CustomerPONumber	string
,asnNumber	string
,ClientASNNumber	string
,ReceiptNumber	string
,CreationDateTime_rcpt	string
,CreationDateTime	string
,CreationDateTime_ms	string
,SummaryDateTimeReceived	string
,SummaryDateTimeShipped	string
,IS_ASN	int
,OrderNumber	array<string>
,is_deleted	int
,shipmentOrderNumber	string
,LoadID	string
,CREATION_DATE_KEY date
,CREATION_MONTH_KEY string
,Nvl_OrderLineCancelledFlag string --26667
,Nvl_OrderCancelledFlag string--26667
,dl_hash	string
,dl_insert_pipeline_id	string
,dl_insert_timestamp	timestamp
,dl_update_pipeline_id	string
,dl_update_timestamp	timestamp
) 
USING DELTA 
 PARTITIONED BY (SourceSystemKey) 
location "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_order_lines";

-- COMMAND ----------

--Added for Softeon DOM
alter table $gold_db.digital_summary_order_lines add columns 
(
allocationQuantity DECIMAL(22, 4) AFTER Nvl_OrderCancelledFlag
);
alter table $gold_db.digital_summary_order_lines add columns 
(
cancelQuantity DECIMAL(22, 4) AFTER allocationQuantity
);
alter table $gold_db.digital_summary_order_lines add columns 
(
backOrderQuantity DECIMAL(22, 4) AFTER cancelQuantity
);
alter table $gold_db.digital_summary_order_lines add columns 
(
DOM_ORDER_NO string AFTER backOrderQuantity
);

-- COMMAND ----------

--Added for softeon Postsales
alter table $gold_db.digital_summary_order_lines add columns 
(
CLIENT_SDUK STRING AFTER DOM_ORDER_NO
);

-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE $gold_db.digital_summary_order_lines
ADD COLUMNS
(
	UTC_lineCancelledDateTime timestamp,
	TZ_OFFSET_lineCancelledDateTime decimal(4,2),
	UTC_CreationDateTime_rcpt timestamp,
	TZ_OFFSET_CreationDateTime_rcpt decimal(4,2),
	UTC_CreationDateTime timestamp,
	TZ_OFFSET_CreationDateTime decimal(4,2),
	UTC_CreationDateTime_ms timestamp,
	TZ_OFFSET_CreationDateTime_ms decimal(4,2),
	UTC_SummaryDateTimeReceived timestamp,
	TZ_OFFSET_SummaryDateTimeReceived decimal(4,2),
	UTC_SummaryDateTimeShipped timestamp,
	TZ_OFFSET_SummaryDateTimeShipped decimal(4,2)
)

-- COMMAND ----------

--Softeon Timezone Localization Changes
alter table $gold_db.digital_summary_order_lines add columns
( 
OrderLineDetail.element.UTC_expirationDate timestamp after Designator
);
alter table $gold_db.digital_summary_order_lines add columns
( 
OrderLineDetail.element.TZ_OFFSET_expirationDate decimal(4,2) after UTC_expirationDate
);

-- COMMAND ----------

--Added for GWS-NHC changes
Alter table $gold_db.digital_summary_order_lines add columns 
(
  CASES int
)

-- COMMAND ----------

drop table if exists $gold_db.wip_activity_agg_in  -- v2.0 added for Softeon

-- COMMAND ----------

create external table $gold_db.wip_activity_agg_in (  -- v2.0 added for Softeon
SourceSystemKey   int
 ,ServiceMode     string
 ,ActivityName    string
 ,ActivityOrderId int  
 ,warehouseCode   string
 ,ActivityDate_creation string
 ,ActivityDate_received string
 ,DateReceived string
 ,AccountId string
 ,DP_SERVICELINE_KEY string
 ,FacilityId string
 ,is_deleted int
 ,IS_INBOUND int
 ,ASNCount   int
 ,LinesCount int
 ,UnitsCount int
 ,CasesCount int
 ,dl_hash       string
 ,hash_key string
 ,dl_insert_pipeline_id string
 ,dl_insert_timestamp	string
 ,dl_update_pipeline_id  string
 ,dl_update_timestamp   string
 )
 USING DELTA
  PARTITIONED BY (SourceSystemKey)
LOCATION "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/wip_activity_agg_in"

-- COMMAND ----------

alter table $gold_db.wip_activity_agg_in add columns(
  UPSOrderNumber_list array<string> AFTER ASNCount
);

-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE $gold_db.wip_activity_agg_in
ADD COLUMNS
(
	UTC_ActivityDate_creation timestamp,
	TZ_OFFSET_ActivityDate_creation decimal(4,2),
	UTC_ActivityDate_received timestamp,
	TZ_OFFSET_ActivityDate_received decimal(4,2),
	UTC_DateReceived timestamp,
	TZ_OFFSET_DateReceived decimal(4,2)
)

-- COMMAND ----------

-- MGate Changes
drop table if exists $gold_db.digital_shipment_document_details

-- COMMAND ----------

-- MAGIC %fs
-- MAGIC rm -r "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_shipment_document_details"

-- COMMAND ----------

create external table $gold_db.digital_shipment_document_details (
id	string
,FileName	string
,DisplayType	string
,CreationDate	string
,LoadID	string
,DocType	string
,Comments	string
,ShipmentID	string
,DocID	string
,UniqueFileName	string
,SourceSystemKey	int
 )
 USING DELTA
 --PARTITIONED BY (SourceSystemKey) 
LOCATION "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_shipment_document_details"

-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE $gold_db.digital_shipment_document_details
ADD COLUMNS
(
	UTC_CreationDate timestamp,
	TZ_OFFSET_CreationDate decimal(4,2)
)

-- COMMAND ----------

drop table if exists $gold_db.digital_summary_transport_details

-- COMMAND ----------

create external table $gold_db.digital_summary_transport_details (
id	string
,UpsOrderNumber	string
,SourceSystemKey	int
,Account_ID	string
,DP_SERVICELINE_KEY	string
,DP_ORGENTITY_KEY	string
,ITEM_DESCRIPTION	string
,ACTUAL_QTY	decimal(18,0)
,ACTUAL_UOM	string
,ACTUAL_WGT	string
,ITEM_DIMENSION	string
,TempRangeMin	string
,TempRangeMax	string
,TempRangeUOM	string
,TempRangeCode	string
,PlannedWeightUOM	string
,ActualWeightUOM	string
,DimensionUOM	string
,transportation_referenceType	array<struct<referenceType:string,referenceValue:string>>
,is_deleted	int
,dl_hash	string
,dl_insert_pipeline_id	string
,dl_insert_timestamp	timestamp
,dl_update_timestamp	timestamp
,dl_update_pipeline_id	string
 )
 USING DELTA
PARTITIONED BY (SourceSystemKey) 
LOCATION "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_transport_details"

-- COMMAND ----------

drop table if exists $gold_db.digital_summary_transportation_callcheck

-- COMMAND ----------

-- MAGIC %fs
-- MAGIC rm -r "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_transportation_callcheck"

-- COMMAND ----------

create external table $gold_db.digital_summary_transportation_callcheck (
id	string
,UPSOrderNumber	string
,UPSTransportShipmentNumber	string
,is_inbound	int
,AccountId	string
,DP_SERVICELINE_KEY	string
,SourceSystemKey	int
,TemperatureValue	string
,TemperatureDateTime	string
,TemperatureCity	string
,TemperatureState	string
,TemperatureCountry	string
,TemperatureInCelsius	decimal(18,2)
,TemperatureInFahrenheit	decimal(18,2)
,battery	int
,shock	boolean
,Is_Latest_Temperature	string
,TemperatureC	decimal(18,2)
,TemperatureF	decimal(18,2)
,BatteryPercent	int
,Humidity	int
,Light	decimal(18,2)
,IsShockExceeded	boolean
,Latitude	decimal(18,2)
,Longitude	decimal(18,2)
,DeviceTagId	string
,LocationMethod	string
,IsMotionDetected	boolean
,Pressure	decimal(18,2)
,IsButtonPushed	boolean
,STATUSDETAILTYPE string
,IS_TEMPERATURE string
,COMPLETE_DATE timestamp
,is_deleted	int
,dl_hash	string
,dl_insert_pipeline_id	string
,dl_insert_timestamp	timestamp
,dl_update_timestamp	timestamp
,dl_update_pipeline_id	string
 )
 USING DELTA
 --PARTITIONED BY (SourceSystemKey) 
LOCATION "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_transportation_callcheck"

-- COMMAND ----------

--Added for softeon Postsales
alter table $gold_db.digital_summary_transportation_callcheck add columns 
(
CLIENT_SDUK STRING AFTER COMPLETE_DATE
);

-- COMMAND ----------

--Added for coyote
alter table $gold_db.digital_summary_transportation_callcheck add columns 
(
 ACTIVITYTYPE STRING AFTER CLIENT_SDUK
);

-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE $gold_db.digital_summary_transportation_callcheck
ADD COLUMNS
(
	UTC_TemperatureDateTime timestamp,
	TZ_OFFSET_TemperatureDateTime decimal(4,2),
	UTC_COMPLETE_DATE timestamp,
	TZ_OFFSET_COMPLETE_DATE decimal(4,2)
)

-- COMMAND ----------

---Added SourceName columns for Temperature excursion
alter table $gold_db.digital_summary_transportation_callcheck add columns 
(
 SourceName STRING AFTER ACTIVITYTYPE
);

-- COMMAND ----------

drop table if exists $gold_db.digital_summary_transportation_rates_charges

-- COMMAND ----------

-- MAGIC %fs
-- MAGIC rm -r "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_transportation_rates_charges"

-- COMMAND ----------

create external table $gold_db.digital_summary_transportation_rates_charges (
id	string
,UpsOrderNumber	string
,UPSTransportShipmentNumber	string
,SourceSystemKey	int
,is_inbound	int
,AccountId	string
,DP_SERVICELINE_KEY	string
,invoiceDateTime	string
,is_deleted	int
,totalCustomerCharge	decimal(30,2)
,totalCustomerChargeCurrency	string
,CostBreakdown	array<struct<CostBreakdownType:string,CurrencyCode:string,CostBreakdownValue:decimal(20,2)>>
,dl_hash	string
,dl_insert_pipeline_id	string
,dl_insert_timestamp	timestamp
,dl_update_timestamp	timestamp
,dl_update_pipeline_id	string
 )
 USING DELTA
 --PARTITIONED BY (SourceSystemKey) 
LOCATION "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_transportation_rates_charges"

-- COMMAND ----------

-- added as part of TF project -Please contact TF project team before running this
alter table $gold_db.digital_summary_transportation_rates_charges 
add columns 
(
   IS_MANAGED	int
);

-- COMMAND ----------

-- added as part of TF project -Please contact TF project team before running this
alter table $gold_db.digital_summary_transportation_rates_charges 
add columns 
(
    AccessorialsName string
    ,CHARGE_TYPE	string
    ,EDI_CODE	string
    ,Rate DECIMAL(22, 4)
    ,Charge DECIMAL(22, 4)
    ,CHARGE_DESCRIPTION	string
);

-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE $gold_db.digital_summary_transportation_rates_charges
ADD COLUMNS
(
	UTC_invoiceDateTime timestamp,
	TZ_OFFSET_invoiceDateTime decimal(4,2)
)

-- COMMAND ----------

drop table if exists $gold_db.digital_summary_transportation_references

-- COMMAND ----------

create external table $gold_db.digital_summary_transportation_references (
id	string
,SourceSystemKey	int
,UPSOrderNumber	string
,ORDER_SDUK	string
,REFERENCE_SDUK	string
,TRANSPORTATION_SDUK	string
,hash_key	string
,dl_update_timestamp	timestamp
,LOAD_ID	string
,ShipUnitId	string
,ReferenceType	string
,ReferenceValue	string
,ReferenceLevel	string
,is_deleted	int
,dl_hash	string
,dl_insert_pipeline_id	string
,dl_insert_timestamp	timestamp
,dl_update_pipeline_id	string
 )
 USING DELTA
 PARTITIONED BY (SourceSystemKey) 
LOCATION "abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_transportation_references"

-- COMMAND ----------

alter table $gold_db.digital_summary_orders 
add columns 
(
is_coldChainGround string AFTER Nvl_atRiskRuleName
);

-- COMMAND ----------

-- UPSIT_MIv1.0 START
alter table $gold_db.digital_summary_orders add columns 
(
	IS_MAILINNOVATIONS_FLAG int AFTER IS_EC_FLAG
);


-- COMMAND ----------

alter table $gold_db.digital_summary_orders add columns 
(
	IS_RETURNS_FLAG int AFTER IS_MAILINNOVATIONS_FLAG
);

-- COMMAND ----------

alter table $gold_db.digital_summary_orders add columns 
(
	originScanLocation string AFTER IS_RETURNS_FLAG
);
-- UPSIT_MIv1.0 END

-- COMMAND ----------

--Added for GWSHC
alter table $gold_db.digital_summary_order_lines add columns
( 
OrderLineDetail.element.ShippedQuantity decimal(9,2) after expirationDate
)

-- COMMAND ----------

--UPSIT_GLDv1.0
alter table $gold_db.wip_activity_agg add columns 
(
  MustShipByDate string after ScheduleShipmentDate
);

-- COMMAND ----------

--UPSIT_GLDv1.0
alter table $gold_db.digital_summary_orders add columns 
(
  MustShipByDate string after ScheduleShipmentDate
);

-- COMMAND ----------

--Added for Timezone Localization
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS(
  UTC_actualDeliveryDateTime timestamp,
  UTC_ActualDeliveryDateTime_date timestamp,
  UTC_actualDeliveryDateTime_inbound timestamp,
  UTC_actualDeliveryDateTime_Movement timestamp,
  UTC_actualShipmentDateTime_main timestamp,
  UTC_claimClosureDateTime timestamp,
  UTC_claimFilingDateTime timestamp,
  DetailMilestone.element.UTC_MilesStoneEstimatedDateTime string,
  DetailMilestone.element.UTC_MilesStoneCompletionDateTime string,
  UTC_estimatedDeliveryDateTime timestamp,
  UTC_estimatedDeliveryDateTime_inbound timestamp,
  exception.element.UTC_ExceptionCreatedDate string,
  exception_list.element.ExceptionCreatedDate string,
  exception_list.element.UTC_OTZ_ExceptionCreatedDate string,
  exception2.element.UTC_OTZ_ExceptionCreatedDate string,
  UTC_expectedShipByDate timestamp,
  UTC_expectedShipByDateTime timestamp,
  UTC_in_ma_ActivityDate_list array<string>,
  UTC_in_ma_ActivityDate_list_distinct array<string>,
  UTC_LoadLatestDeliveryDate timestamp,
  UTC_m1_ActualDeliveryDateTime timestamp,
  UTC_ma_ActivityDate_1 timestamp,
  UTC_ma_ActivityDate_2 timestamp,
  UTC_ma_ActivityDate_3 timestamp,
  UTC_ma_ActivityDate_4 timestamp,
  UTC_ma_ActivityDate_list array<string>,
  UTC_ma_ActivityDate_list_distinct array<string>,
  UTC_ma_ActivityDate_part_1 timestamp,
  UTC_ma_ActivityDate_part_2 timestamp,
  UTC_ma_ActivityDate_part_3 timestamp,
  UTC_ma_ActivityDate_part_4 timestamp,
  UTC_ma_shipmentEstimatedDateTime timestamp,
  UTC_nvl_ShipmentShippedDate timestamp,
  UTC_originalPickupDateTime timestamp,
  UTC_PickUpDate timestamp,
  UTC_proof_of_delivery_date_time timestamp,
  UTC_ScheduledPickUpDateTime timestamp,
  UTC_shipmentBookedOnDateTime timestamp,
  UTC_shipmentCanceledDateTime timestamp,
  UTC_shipmentCreateDateTime timestamp,
  UTC_shipmentCreateOnDateTime timestamp,
  UTC_ShipmentCreationDate timestamp,
  UTC_ShipmentDeliveryDate timestamp,
  UTC_ShipmentDeliveryDate_movement timestamp,
  UTC_ShipmentLineCanceledDate timestamp,
  UTC_shipmentLineCanceledDateTime timestamp,
  UTC_shipmentPlaceDateTime timestamp,
  UTC_shipmentReceivedDate timestamp,
  UTC_ShipmentShippedDate timestamp,
  UTC_shippedDateTime timestamp,
  UTC_temperatureDateTime timestamp,
  UTC_boFlagDate timestamp,
  UTC_CancelledDate timestamp,
  UTC_EntryDate timestamp,
  UTC_firstShipDate timestamp,
  UTC_hdrHoldFlagDate timestamp,
  UTC_lastShipDate timestamp,
  UTC_orderCompletionTime timestamp,
  TZ_OFFSET_ActualDeliveryDate decimal(4,2),
  TZ_OFFSET_actualDeliveryDateTime decimal(4,2),
  TZ_OFFSET_ActualDeliveryDateTime_date decimal(4,2),
  TZ_OFFSET_actualDeliveryDateTime_inbound decimal(4,2),
  TZ_OFFSET_actualDeliveryDateTime_Movement decimal(4,2),
  TZ_OFFSET_actualScheduledDeliveryDateTime decimal(4,2),
  TZ_OFFSET_actualShipmentDateTime decimal(4,2),
  TZ_OFFSET_actualShipmentDateTime_main decimal(4,2),
  TZ_OFFSET_claimClosureDateTime decimal(4,2),
  TZ_OFFSET_claimFilingDateTime decimal(4,2),
  TZ_OFFSET_DateTimeCancelled decimal(4,2),
  TZ_OFFSET_DateTimeReceived decimal(4,2),
  TZ_OFFSET_DateTimeShipped decimal(4,2),
  DetailMilestone.element.TZ_OFFSET_MilesStoneEstimatedDateTime decimal(4,2),
  DetailMilestone.element.TZ_OFFSET_MilesStoneCompletionDateTime decimal(4,2),
  TZ_OFFSET_estimatedDeliveryDateTime decimal(4,2),
  TZ_OFFSET_estimatedDeliveryDateTime_inbound decimal(4,2),
  exception.element.TZ_OFFSET_ExceptionCreatedDate decimal(4,2),
  exception_list.element.TZ_OFFSET_OTZ_ExceptionCreatedDate decimal(4,2),
  exception_list.element.TZ_OFFSET_ExceptionCreatedDate decimal(4,2),
  exception2.element.TZ_OFFSET_OTZ_ExceptionCreatedDate decimal(4,2),
  exception2.element.TZ_OFFSET_ExceptionCreatedDate decimal(4,2),
  TZ_OFFSET_expectedShipByDate decimal(4,2),
  TZ_OFFSET_expectedShipByDateTime decimal(4,2),
  TZ_OFFSET_in_ma_ActivityDate_list array<decimal(4,2)>,
  TZ_OFFSET_in_ma_ActivityDate_list_distinct array<decimal(4,2)>,
  TZ_OFFSET_LoadLatestDeliveryDate decimal(4,2),
  TZ_OFFSET_m1_ActualDeliveryDateTime decimal(4,2),
  TZ_OFFSET_ma_ActivityDate_1 decimal(4,2),
  TZ_OFFSET_ma_ActivityDate_2 decimal(4,2),
  TZ_OFFSET_ma_ActivityDate_3 decimal(4,2),
  TZ_OFFSET_ma_ActivityDate_4 decimal(4,2),
  TZ_OFFSET_ma_ActivityDate_list array<decimal(4,2)>,
  TZ_OFFSET_ma_ActivityDate_list_distinct array<decimal(4,2)>,
  TZ_OFFSET_ma_ActivityDate_part_1 decimal(4,2),
  TZ_OFFSET_ma_ActivityDate_part_2 decimal(4,2),
  TZ_OFFSET_ma_ActivityDate_part_3 decimal(4,2),
  TZ_OFFSET_ma_ActivityDate_part_4 decimal(4,2),
  TZ_OFFSET_ma_shipmentEstimatedDateTime decimal(4,2),
  TZ_OFFSET_nvl_ShipmentShippedDate decimal(4,2),
  TZ_OFFSET_originalPickupDateTime decimal(4,2),
  TZ_OFFSET_originalScheduledDeliveryDateTime decimal(4,2),
  TZ_OFFSET_PickUpDate decimal(4,2),
  TZ_OFFSET_proof_of_delivery_date_time decimal(4,2),
  TZ_OFFSET_ScheduledPickUpDateTime decimal(4,2),
  TZ_OFFSET_shipmentBookedOnDateTime decimal(4,2),
  TZ_OFFSET_shipmentCanceledDateTime decimal(4,2),
  TZ_OFFSET_shipmentCreateDateTime decimal(4,2),
  TZ_OFFSET_shipmentCreateOnDateTime decimal(4,2),
  TZ_OFFSET_ShipmentCreationDate decimal(4,2),
  TZ_OFFSET_ShipmentDeliveryDate decimal(4,2),
  TZ_OFFSET_ShipmentDeliveryDate_movement decimal(4,2),
  TZ_OFFSET_ShipmentLineCanceledDate decimal(4,2),
  TZ_OFFSET_shipmentLineCanceledDateTime decimal(4,2),
  TZ_OFFSET_shipmentPlaceDateTime decimal(4,2),
  TZ_OFFSET_shipmentReceivedDate decimal(4,2),
  TZ_OFFSET_ShipmentShippedDate decimal(4,2),
  TZ_OFFSET_shippedDateTime decimal(4,2),
  TZ_OFFSET_temperatureDateTime decimal(4,2),
  TZ_OFFSET_boFlagDate decimal(4,2),
  TZ_OFFSET_CancelledDate decimal(4,2),
  TZ_OFFSET_EntryDate decimal(4,2),
  TZ_OFFSET_firstShipDate decimal(4,2),
  TZ_OFFSET_hdrHoldFlagDate decimal(4,2),
  TZ_OFFSET_lastShipDate decimal(4,2),
  TZ_OFFSET_orderCompletionTime decimal(4,2),
  TZ_OFFSET_LatestStatusDate decimal(4,2)
);

-- COMMAND ----------

alter table $gold_db.digital_summary_orders add columns
(
  UTC_MustShipByDate timestamp,
  TZ_OFFSET_MustShipByDate decimal(4,2)
);


-- COMMAND ----------

--Added new columns for localization (Origin and Destination offset)
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS (
  TZ_OFFSET_ORIGIN decimal(4,2),
  TZ_OFFSET_DESTINATION decimal(4,2)
);

-- COMMAND ----------

-- ALTER command to add HoldCode column for HLD Change Log
alter table $gold_db.digital_summary_inventory
add columns
(
HoldCode string
);

-- COMMAND ----------

-- ALTER command to add WMSCurrentMilestoneFlag column
alter table $gold_db.digital_summary_milestone_activity
add columns
(
WMSCurrentMilestoneFlag STRING AFTER CurrentMilestoneFlag
);

-- COMMAND ----------

-- ALTER command to add ActivityCode and ActivityDate fields in WIP_ActivityName
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS 
(
WIP_ActivityName.element.ActivityCode string AFTER WIPActivityOrderId
);
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS 
(
WIP_ActivityName.element.ActivityDate string AFTER ActivityCode
);

-- COMMAND ----------

-- ALTER command to add ActivityCode and ActivityDate fields in Nvl_WIP_ActivityName
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS 
(
Nvl_WIP_ActivityName.element.ActivityCode string AFTER WIPActivityOrderId
);
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS 
(
Nvl_WIP_ActivityName.element.ActivityDate string AFTER ActivityCode
);

-- COMMAND ----------

--new Column add for softeon DISPOSITION_CODE changes
ALTER TABLE $gold_db.digital_summary_order_lines ADD COLUMNS
(
  DISPOSITION_CODE STRING
);

-- COMMAND ----------

--new Column add for softeon DISPOSITION_CODE changes
ALTER TABLE $gold_db.digital_summary_inventory
ADD COLUMNS
(
DISPOSITION_CODE_LIST array<struct<DispositionCode:string,PalletID:string>>
);

-- COMMAND ----------

--new Column add for softeon DISPOSITION_CODE changes
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS 
(
DISPOSITION_CODE_LIST array<string>
);

-- COMMAND ----------

--Added for FMS
ALTER TABLE $gold_db.digital_summary_orders 
ADD columns 
(
IsSourceColdChainGround string,
FMSShipmentNumber string,
packageType string,
exception3	array<struct<exceptionReason:string,exceptionType:string,exceptionCreatedDate:string,carrierShipmentNumber:string,isAttentionRequired:string>>,
isExcpAttnRequired string,
lastKnownLocationDateTime string after lastKnownLocation
)

-- COMMAND ----------

--Added for FMS
ALTER TABLE $gold_db.digital_summary_milestone_activity 
ADD columns 
(
LatestScanDateTime STRING
)

-- COMMAND ----------

--Added for TemperatureExcursion (Alerts and Notifications)
ALTER TABLE $gold_db.digital_summary_orders 
ADD columns 
(
temperatureExcursion STRING
)



--addition of ExceptionDescription field in exception_list
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS
(
exception_list.element.ExceptionDescription STRING AFTER exceptionReason
);

-- COMMAND ----------

-- Added for Enterprise SP + DO Changes
alter table $gold_db.digital_summary_orders add columns 
(
  StoreNumber string
);
alter table $gold_db.digital_summary_orders add columns
(
DetailMilestone.element.IsSmallpackFlag string
);
alter table $gold_db.digital_summary_orders add columns
(
TrackingNumber.element.CurrentMilestone string,
TrackingNumber.element.isPODFlag string,
TrackingNumber.element.ProofofDeliveryName string after isPODFlag,
TrackingNumber.element.ProofofDeliveryDateTime string after ProofofDeliveryName
)

-- COMMAND ----------

alter table $gold_db.wip_activity_agg add columns 
(
  ActivityDate STRING,
  UTC_ActivityDate timestamp,
  TZ_OFFSET_ActivityDate decimal(4,2)
);

alter table $gold_db.digital_summary_orders add columns (
POD_FLAG string
);

create external table $gold_db.digital_summary_agg(
	AccountId string,
	DP_SERVICELINE_KEY string,
	SourceSystemKey	int,
  RecordType string,
  IS_INBOUND int,
  DISPOSITION_CODE string,
  DateReceived string,
  ShipmentCount int,
  hash_key string,
	is_deleted int,
	dl_hash string,
	dl_insert_pipeline_id	string,
	dl_insert_timestamp	string,
	dl_update_pipeline_id	string,
	dl_update_timestamp	string
)
USING DELTA
 PARTITIONED BY (SourceSystemKey)
LOCATION 'abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_agg'

-- COMMAND ----------

--Added new DDL as part of FG107839 April Release

alter table $gold_db.wip_activity_agg add columns 
(
  shiptocustomer STRING AFTER ActivityDate,
  consignee STRING AFTER shiptocustomer
);

alter table $gold_db.wip_activity_agg_in add columns 
(
  shiptocustomer STRING AFTER ActivityDate,
  consignee STRING AFTER shiptocustomer
);


alter table $gold_db.digital_summary_orders add columns (
Channel STRING AFTER temperatureExcursion
);

-- COMMAND ----------

--Adding quantities to Disposition code list

ALTER TABLE $gold_db.digital_summary_inventory ADD COLUMNS 
(
  DISPOSITION_CODE_LIST.element.availableQuantity DECIMAL(32,4), BEFORE DispositionCode,
  DISPOSITION_CODE_LIST.element.Intransit_Quantity DECIMAL(22,4) AFTER DispositionCode,
  DISPOSITION_CODE_LIST.element.nonAvailableQuantity DECIMAL(32,4) AFTER Intransit_Quantity,
  DISPOSITION_CODE_LIST.element.QC_HOLD_QTY DECIMAL(22,4) AFTER PalletID
);

-- COMMAND ----------

--Adding two columns for FG Changes

ALTER TABLE $gold_db.digital_summary_inventory ADD COLUMNS 
(
  location string,
  receipt_close_date string
);

-- COMMAND ----------

--Added as part of Softeon EU Consolidation

alter table $gold_db.digital_summary_orders ADD COLUMNS (
truckNo STRING AFTER DetailWipActivity
);

-- COMMAND ----------

alter table $gold_db.digital_summary_orders add columns 
(
 Division string AFTER test
);
alter table $gold_db.digital_summary_orders add columns 
(
 soldTo string AFTER Division
);
alter table $gold_db.digital_summary_orders add columns 
(
 salesDocumentNumber string AFTER Division
);
alter table $gold_db.digital_summary_orders add columns 
(
 shipToCustomerNumber string AFTER Division
);

-- COMMAND ----------

Alter table $gold_db.digital_summary_inventory add columns 
(
putwyType string AFTER CLIENT_SDUK
);

-- COMMAND ----------

alter table $gold_db.digital_summary_order_lines add columns 
(
storageType string AFTER Nvl_OrderCancelledFlag
);
alter table $gold_db.digital_summary_order_lines add columns 
(
salesUOM string AFTER allocationQuantity
);
alter table $gold_db.digital_summary_order_lines add columns 
(
orderQuantity decimal(9,2) AFTER salesUOM
);

-- COMMAND ----------

alter table $gold_db.digital_summary_orders add columns
(
 warehouseName string AFTER salesDocumentNumber
);

-- COMMAND ----------

ALTER TABLE $gold_db.digital_summary_transport_details 
ADD COLUMNS 
(
CLIENT_SDUK STRING 
);

-- COMMAND ----------

ALTER TABLE $gold_db.digital_summary_transportation_rates_charges
ADD COLUMNS
(
	CLIENT_SDUK STRING 
);

-- COMMAND ----------

alter table $gold_db.digital_summary_orders ADD COLUMNS (
  CurrentWIPActivityName STRING AFTER WIP_ActivityName,
  CurrentWIPActivityType STRING AFTER CurrentWIPActivityName,
  ActualShippedDate TIMESTAMP AFTER CurrentWIPActivityType
);

-- COMMAND ----------


ALTER TABLE $gold_db..digital_summary_inventory ADD COLUMNS 
(
  VendorLotNumber2 string
);

alter table $gold_db.digital_summary_orders ADD COLUMNS (
  Is_Semi_Orchestrated INT AFTER TrackingNumber
);

ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS
(
exception.element.carrierShipmentNumber string
);
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS
(
exception2.element.carrierShipmentNumber string
);
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS
(
exception_list.element.carrierShipmentNumber string
);
ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS
(
DetailMilestone.element.carrierShipmentNumber string
);

-- COMMAND ----------

--Added for DBT changes

ALTER TABLE $gold_db.digital_summary_transportation_rates_charges ADD COLUMNS 

( 

LedUpsOrderNumber string after UpsOrderNumber, 
IS_MULTI_PART_SHIPMENT string after LedUpsOrderNumber, 
ZONE_NUMBER STRING after totalCustomerChargeCurrency, 
PAYMENT_MODE STRING after ZONE_NUMBER, 
BILLED_WEIGHT_UOM STRING after PAYMENT_MODE, 
BILLED_WEIGHT_KG DECIMAL(20,2) after BILLED_WEIGHT_UOM, 
BILLED_WEIGHT_LB DECIMAL(20,2) after BILLED_WEIGHT_KG, 
BILLED_WEIGHT_TYPE STRING after BILLED_WEIGHT_LB, 
BILLING_FLAG STRING AFTER CLIENT_SDUK, 
CostBreakdown.element.GROSSCHARGE Decimal(20,2) after CurrencyCode, 
CostBreakdown.element.DISCOUNT Decimal(20,2) after GROSSCHARGE, 
CostBreakdown.element.DISCOUNT_PERCENT Decimal(20,2) after DISCOUNT,
IS_MANAGED_SMALLPACK STRING

) 

ALTER TABLE $gold_db.digital_summary_orders ADD COLUMNS
( 
  LedUpsOrderNumber String,
  IsMultiPartShipment String,
  ZoneNumber String,
  BilledWeightUOM string,
  BilledWeight DECIMAL(10,2),  
  InvoiceDateTime String,  
  UTC_invoiceDateTime String,  
  TZ_OFFSET_InvoiceDateTime decimal(4,2),  
  ChargeDetails ARRAY<STRUCT<ChargeDescription: STRING, NetCharge: DECIMAL(20,2), ChargeCurrency: STRING, InvoiceDateTime: STRING, BilledWeight: DECIMAL(10,2)>>, 
  IS_MANAGED_SMALLPACK STRING 

)

-- COMMAND ----------

--Added new gold table for DBT changes

create table $gold_db.digital_summary_billing_agg(
SourceSystemKey int,
AccountID string,
DP_SERVICELINE_KEY string,
AccountNumber string,
chart_type string,
DateTimeReceived string,
InvoiceDate string,
WeekendingDate string,
TotalCharges decimal(20,2),
TotalShipments bigint,
TotalWeight decimal(20,2),
CurrencyCode string,
ZoneNumber string,
Nvl_Servicelevel string,
ChargeDescription string,
BilledWeightUOM string,
IS_SMALLPACK_FLAG int,
IS_STANDALONE_SMALLPACK_FLAG string,
IS_MANAGED_SMALLPACK string,
is_managed int,
is_deleted int,
UpsOrderNumber_list array<string>,
dl_hash STRING,
hash_key STRING,
dl_insert_pipeline_id STRING,
dl_insert_timestamp STRING,
dl_update_pipeline_id STRING,
dl_update_timestamp STRING
)
using delta
partitioned by (SourceSystemKey)
location 'abfss://svs@sasc360stdglduateastus2.dfs.core.windows.net/sc360_gold/digital_summary_billing_agg/'
 
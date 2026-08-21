-- Databricks notebook source
-- MAGIC %run "../../includes/common_variables"

-- COMMAND ----------

-- MAGIC %python
-- MAGIC dbutils.widgets.dropdown('region', 'primary', ['primary', 'secondary'])
-- MAGIC region = dbutils.widgets.get('region')

-- COMMAND ----------

-- MAGIC %python
-- MAGIC db = silver_db
-- MAGIC tables_path = splus_silver_tables.format(region = region)
-- MAGIC
-- MAGIC print(db)
-- MAGIC print(tables_path)
-- MAGIC
-- MAGIC spark.conf.set("ddl.silver_db", db)
-- MAGIC spark.conf.set("ddl.splus_silver_tables", tables_path)

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.dim_customer

-- COMMAND ----------

create external table ${ddl.silver_db}.dim_customer(
SOURCE_SYSTEM_KEY int                      
,CUSTOMER_ACCOUNT_SDUK	string             
,dl_update_timestamp timestamp             
,INT_CUSTOMER_ACCOUNT_NUMBER string        
,INT_CUSTOMER_NUMBER string                
,DIVISION	string                         
,EXT_CUSTOMER_ACCOUNT_NUMBER string        
,CUSTOMER_ACCOUNT_NAME	string             
,CUSTOMER_NAME	string                     
,ACCOUNT_TYPE	string                     
,ADDRESS_LINE_1	string                     
,ADDRESS_LINE_2	string                     
,CITY	string                             
,PROVINCE	string                         
,POSTAL_CODE	string                     
,COUNTRY	string                         
,GLD_ACCOUNT_MAPPED_KEY	string             
,ENABLE_CARRIER_UPDATE_FLAG	int
,DP_SERVICELINE_KEY	string
,DP_ORGENTITY_KEY	string
,MAPPED_WAREHOUSE_CODE	string
,CARRIER_HUB_FLAG string
,is_deleted int
,dl_hash string 
,dl_insert_pipeline_id string
,dl_insert_timestamp timestamp
,dl_update_pipeline_id string
)
USING DELTA
 PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/dim_customer'

-- COMMAND ----------

-- Added for Mercurygate
ALTER TABLE ${ddl.silver_db}.dim_customer
ADD COLUMNS
(
ACCOUNT_ID STRING AFTER CARRIER_HUB_FLAG
);

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.dim_service;

-- COMMAND ----------

CREATE EXTERNAL TABLE  ${ddl.silver_db}.dim_service (
    SOURCE_SYSTEM_KEY INT
	,SERVICE_SDUK string
    ,dl_update_timestamp TIMESTAMP
	,SERVICE_CODE string
	,SERVICE_NAME string
	,E2K_SERVICE_CODE string
	,E2K_CHARGE_CODE string
	,TRANSPORTATION_NOT_REQUIRED string
	,is_deleted INT
	,dl_hash string
	,dl_insert_pipeline_id string
	,dl_insert_timestamp TIMESTAMP
	,dl_update_pipeline_id string
	)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/dim_service'

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.dim_item;

-- COMMAND ----------

CREATE EXTERNAL TABLE ${ddl.silver_db}.dim_item (
     SOURCE_SYSTEM_KEY INT
	,ITEM_KEY STRING
	,ITEM_SDUK string
    ,dl_update_timestamp TIMESTAMP
	,ITEM_ID string
	,PART_NUMBER string
	,PART_DESCRIPTION string
	,CUSTOMER_ACCOUNT_NUMBER string
	,PRIMARY_CUSTOMER_ACCOUNT_NUMBER string
	,ITEM_DIMENSIONS string
	,ITEM_DIMENSIONS_UOM string
	,ITEM_LENGTH DECIMAL(22, 4)
	,ITEM_WIDTH DECIMAL(22, 4)
	,ITEM_HEIGHT DECIMAL(22, 4)
	,ITEM_WEIGHT DECIMAL(22, 4)
	,ITEM_WEIGHT_UOM string
	,ITEM_PRICE DECIMAL(22, 4)
	,ITEM_PRICE_UOM string
	,HAZMAT_CODE string
	,HAZMAT_FLAG string
	,SERIAL_OR_LOT string
	,HARMONIZED_TARIFF_SCHEDULE_NUMBER string
	,UN_NUMBER string
	,ACTIVE_FLAG string
	,STD_SKU_FLAG string
	,STD_CASE_FLAG string
	,CASE_HEIGHT DECIMAL(22, 4)
	,CASE_WIDTH DECIMAL(22, 4)
	,CASE_DEPTH DECIMAL(22, 4)
	,CASE_WEIGHT DECIMAL(22, 4)
	,STD_PALLET_FLAG string
	,PALLET_HEIGHT DECIMAL(22, 4)
	,PALLET_DEPTH DECIMAL(22, 4)
	,PALLET_WIDTH DECIMAL(22, 4)
	,PALLET_WEIGHT DECIMAL(22, 4)
	,UNIT_PER_CASE DECIMAL(22, 0)
	,SKU_GRP11 string
	,SKU_GRP1 string
	,HAZMAT_CLASS string
	,STRATEGICGOODS_FLAG string
	,is_deleted INT
	,dl_hash string
	,dl_insert_pipeline_id string
	,dl_insert_timestamp TIMESTAMP
	,dl_update_pipeline_id string
	)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/dim_item'

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
--Added for SSIS changelogs
ALTER TABLE sc360_silver_ps.dim_item
ADD COLUMNS
(
  SKU_TYPE STRING AFTER dl_update_pipeline_id 
);

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.dim_carrier_los;

-- COMMAND ----------

CREATE EXTERNAL TABLE ${ddl.silver_db}.dim_carrier_los (
    SOURCE_SYSTEM_KEY INT
    ,dl_update_timestamp TIMESTAMP
	,CARRIER_CODE string
	,CARRIER_NAME string
	,CARRIER_TYPE string
	,LEVEL_OF_SERVICE_CODE string
	,LEVEL_OF_SERVICE_DESC string
	,WAREHOUSE_CODE string
	,CARRIER_NUMERIC_ID INT
	,EXT_CARRIER_CODE string
	,CARRIER_GROUP string
	,CARRIER_LOS_SDUK string
	,GLD_CARRIER_MAPPED_KEY string
	,CARRIER_HUB_FLAG string
	,is_deleted INT
	,dl_hash string
	,dl_insert_pipeline_id string
	,dl_insert_timestamp TIMESTAMP
	,dl_update_pipeline_id string
	)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/dim_carrier_los'

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.dim_geo_location

-- COMMAND ----------

CREATE EXTERNAL TABLE ${ddl.silver_db}.dim_geo_location (
    SOURCE_SYSTEM_KEY INT
    ,GEO_LOCATION_SDUK string
    ,dl_update_timestamp TIMESTAMP
	,LOCATION_ID string
	,LOCATION_CODE string
	,LOCATION_NAME string
	,ADDRESS_LINE_1 string
	,ADDRESS_LINE_2 string
    ,ADDRESS_LINE_3 string
	,CITY string
	,PROVINCE string
	,POSTAL_CODE string
	,COUNTRY string
	,LOCATION_TYPE string
	,LOCATION_TIME_ZONE string
	,is_deleted INT
	,dl_hash string
	,dl_insert_pipeline_id string
	,dl_insert_timestamp TIMESTAMP
	,dl_update_pipeline_id string
	,CREATION_DATE_KEY date
    ,CREATION_MONTH_KEY string
	)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY,CREATION_MONTH_KEY)
LOCATION '${ddl.splus_silver_tables}/dim_geo_location'

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.fact_shipment 

-- COMMAND ----------

CREATE EXTERNAL TABLE ${ddl.silver_db}.fact_shipment (
	SOURCE_SYSTEM_KEY INT
    ,SHIPMENT_SDUK string
    ,dl_update_timestamp TIMESTAMP
	,SHIPMENT_NUMBER string
	,UPS_ORDER_NUMBER string
	,SHIPMENT_SEQUENCE_NUMBER string
	,TRACKING_NUMBER string
	,CARRIER_CODE string
	,LEVEL_OF_SERVICE_CODE string
	,SHIPMENT_CREATION_DATE TIMESTAMP
	,UTC_SHIPMENT_CREATION_DATE TIMESTAMP
	,LOFST_SHIPMENT_CREATION_DATE TIMESTAMP
	,SHIPMENT_CREATION_DATE_KEY INT
	,SHIPMENT_CREATION_TIME_KEY INT
	,SHIPMENT_LENGTH DECIMAL(22, 4)
	,SHIPMENT_WIDTH DECIMAL(22, 4)
	,SHIPMENT_HEIGHT DECIMAL(22, 4)
	,SHIPMENT_WEIGHT DECIMAL(22, 4)
	,SHIPMENT_QUANTITY DECIMAL(22, 4)
	
	,ORDER_SDUK string
	,LOAD_ID string
	,CARRIER_TYPE string
	,TemperatureRange_Min string
	,TemperatureRange_Max string
	,TemperatureRange_UOM string
	,TemperatureRange_Code string
	,Actual_Weight_UOM string
	,Dimension_UOM string
	,SHIPMENT_DESCRIPTION string
	,LOAD_AREA DECIMAL(38, 6)
	,UOM string
    ,UTC_SHIPMENT_CREATION_MONTH_PART_KEY bigint
	,is_deleted INT
	,dl_hash string
	,dl_insert_pipeline_id string
	,dl_insert_timestamp TIMESTAMP
	,dl_update_pipeline_id string
	,CREATION_DATE_KEY date
    ,CREATION_MONTH_KEY string
	)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY,CREATION_MONTH_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_shipment'

-- COMMAND ----------

--Added for Mercuygate - Dechra changes
ALTER TABLE ${ddl.silver_db}.fact_shipment
ADD COLUMNS
(
  ITEM_SCAN_CODE STRING AFTER UOM 
);

-- COMMAND ----------

--Added for Softeon PostSales
ALTER TABLE ${ddl.silver_db}.fact_shipment
ADD COLUMNS
(
  CLIENT_SDUK STRING AFTER UOM 
);

-- COMMAND ----------

--Added for Timezone Localization changes
ALTER TABLE ${ddl.silver_db}.fact_shipment ADD COLUMNS (
  TZ_OFFSET_SHIPMENT_CREATION_DATE decimal(4,2)
);

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.fact_order_line_details

-- COMMAND ----------

CREATE EXTERNAL TABLE  ${ddl.silver_db}.fact_order_line_details (
	SOURCE_SYSTEM_KEY INT
    ,ORDER_LINE_DETAILS_SDUK string
    ,dl_update_timestamp TIMESTAMP
	,UPS_ORDER_NUMBER string
	,UPS_ORDER_LINE_NUMBER string
	,UPS_ORDER_LINE_DETAIL_NUMBER string
	,VENDOR_SERIAL_NUMBER string
	,VENDOR_LOT_NUMBER string
	,LPN_NUMBER string
	,DISPOSITION_VALUE string
-- 	,ItemNumber string   -- Removed it should be there in gold 
	,ORDER_LINE_SDUK string
	,CLIENT_SDUK string
	,WAREHOUSE_SDUK string
	,ITEM_SDUK string
	,IS_INBOUND INT
	,SHELF_LIFE INT
	,EXPIRATION_DATE TIMESTAMP
	,PRODUCT_STATUS string
	,STORAGE_TYPE string
	,UTC_EXPIRATION_DATE TIMESTAMP
	,LOFST_EXPIRATION_DATE TIMESTAMP
	,HOLD_CODE string
    ,RECEIPT_NUMBER  string
	,is_deleted INT
	,dl_hash string
	,dl_insert_pipeline_id string
	,dl_insert_timestamp TIMESTAMP
	,dl_update_pipeline_id string
    ,ROW_NUM INT
	
	)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_order_line_details'

-- COMMAND ----------

-- DBTITLE 1,Dom Development:
ALTER TABLE ${ddl.silver_db}.fact_order_line_details
ADD COLUMNS
(
DOM_ORDER_NUMBER STRING AFTER is_deleted
);

-- COMMAND ----------

--Added for Timezone Localization changes
ALTER TABLE ${ddl.silver_db}.fact_order_line_details ADD COLUMNS (
  TZ_OFFSET_EXPIRATION_DATE decimal(4,2)
);

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.dim_warehouse

-- COMMAND ----------

create external table ${ddl.silver_db}.dim_warehouse(
SOURCE_SYSTEM_KEY	int
,dl_update_timestamp timestamp
,WAREHOUSE_CODE	string
,BUILDING_CODE	string
,ADDRESS_LINE_1	string
,ADDRESS_LINE_2	string
,ADDRESS_LINE_3 string --> extra, not in fastlane
,CITY	string
,PROVINCE	string
,POSTAL_CODE	string
,COUNTRY	string
,WAREHOUSE_TIME_ZONE	string
,WAREHOUSE_SDUK	string
,GLD_WAREHOUSE_MAPPED_KEY string
,is_deleted int
,dl_hash string
,dl_insert_pipeline_id string
,dl_insert_timestamp timestamp
,dl_update_pipeline_id string
)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/dim_warehouse'

-- COMMAND ----------

-- DBTITLE 1,Dom Development:
ALTER TABLE ${ddl.silver_db}.dim_warehouse
ADD COLUMNS
(
BUILDING_NAME STRING AFTER is_deleted
);

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.fact_order_reference;

-- COMMAND ----------

CREATE EXTERNAL TABLE ${ddl.silver_db}.fact_order_reference (
	SOURCE_SYSTEM_KEY INT
    ,ORDER_REFERENCE_SDUK string
    ,QUERY_SEQUENCE INT
    ,dl_update_timestamp TIMESTAMP
	,UPS_ORDER_NUMBER string
	,ORDER_REF_1_LABEL string
	,ORDER_REF_1_VALUE string
	,ORDER_REF_2_LABEL string
	,ORDER_REF_2_VALUE string
	,ORDER_REF_3_LABEL string
	,ORDER_REF_3_VALUE string
	,ORDER_REF_4_LABEL string
	,ORDER_REF_4_VALUE string
	,ORDER_REF_5_LABEL string
	,ORDER_REF_5_VALUE string
	,ORDER_REF_6_LABEL string
	,ORDER_REF_6_VALUE string
	,ORDER_REF_7_LABEL string
	,ORDER_REF_7_VALUE string
	,ORDER_REF_8_LABEL string
	,ORDER_REF_8_VALUE string
	,ORDER_REF_9_LABEL string
	,ORDER_REF_9_VALUE string
	,ORDER_REF_10_LABEL string
	,ORDER_REF_10_VALUE string
	,ORDER_REF_11_LABEL string
	,ORDER_REF_11_VALUE string
	,ORDER_REF_12_LABEL string
	,ORDER_REF_12_VALUE string
	,ORDER_REF_13_LABEL string
	,ORDER_REF_13_VALUE string
	,ORDER_REF_14_LABEL string
	,ORDER_REF_14_VALUE string
	,ORDER_REF_15_LABEL string
	,ORDER_REF_15_VALUE string
    ,CREATION_DATE_KEY date
    ,CREATION_MONTH_KEY string
	,is_deleted INT
	,dl_hash string
	,dl_insert_pipeline_id string
	,dl_insert_timestamp TIMESTAMP
	,dl_update_pipeline_id string
	)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY,CREATION_MONTH_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_order_reference'

-- COMMAND ----------

-- DBTITLE 1,Dom Development:
ALTER TABLE ${ddl.silver_db}.fact_order_reference
ADD COLUMNS
(
DOM_ORDER_NUMBER string	AFTER is_deleted
);

-- COMMAND ----------

--Added for Softeon Postsales
ALTER TABLE ${ddl.silver_db}.fact_order_reference
ADD COLUMNS
(
CLIENT_SDUK string	AFTER DOM_ORDER_NUMBER
);

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.fact_inbound_line;

-- COMMAND ----------

create external table ${ddl.silver_db}.fact_inbound_line(
SOURCE_SYSTEM_KEY INT
,INBOUND_LINE_SDUK string
,dl_update_timestamp timestamp
,CLIENT_KEY STRING      --v1.1 Softeon changes
,WAREHOUSE_KEY STRING      --v1.1 Softeon changes
,ITEM_KEY STRING       --v1.1 Softeon changes
,SOURCE_INBOUND_HEADER_NUMBER string
,SOURCE_INBOUND_LINE_NUMBER string
,ASN_HEADER_NUMBER string
,ASN_LINE_NUMBER string
,PO_HEADER_NUMBER string
,PO_LINE_NUMBER string
,RCPT_HEADER_NUMBER string
,RCPT_LINE_NUMBER string
,SOURCE_INBOUND_HEADER_TYPE string
,SOURCE_INBOUND_HEADER_STATUS string
,SOURCE_INBOUND_LINE_STATUS string
,INBND_CARRIER_NAME string
,INBND_HDR_CREATION_DATE TIMESTAMP
,UTC_INBND_HDR_CREATION_DATE TIMESTAMP
,LOFST_INBND_HDR_CREATION_DATE TIMESTAMP
,INBND_LINE_CREATION_DATE TIMESTAMP
,UTC_INBND_LINE_CREATION_DATE TIMESTAMP
,LOFST_INBND_LINE_CREATION_DATE TIMESTAMP
,INBND_HDR_SHIPPED_DATE TIMESTAMP
,UTC_INBND_HDR_SHIPPED_DATE TIMESTAMP
,LOFST_INBND_HDR_SHIPPED_DATE TIMESTAMP
,IL_FIRST_RCVD_DATE TIMESTAMP
,UTC_IL_FIRST_RCVD_DATE TIMESTAMP
,LOFST_IL_FIRST_RCVD_DATE TIMESTAMP
,IL_LAST_PUTAWAY_DATE TIMESTAMP
,UTC_IL_LAST_PUTAWAY_DATE TIMESTAMP
,LOFST_IL_LAST_PUTAWAY_DATE TIMESTAMP
,INBND_LINE_SHIPPED_QTY DECIMAL(22, 4)
,INBND_LINE_RECEIVED_QTY DECIMAL(22, 4)
,CLIENT_SDUK string
,WAREHOUSE_SDUK string
,ITEM_SDUK string
,SOURCE_PO_STATUS string
,SOURCE_PO_SUB_STATUS string
,INBND_LINE_RECEIVED_CASES DECIMAL(18, 0)
,SOURCE_INBOUND_LINE_REFERENCE_2 string
,SOURCE_INBOUND_LINE_REFERENCE_10 string
,SOURCE_INBOUND_LINE_REFERENCE_11 string
,SOURCE_INBOUND_LINE_REFERENCE_1 string
,SOURCE_INBOUND_LINE_REFERENCE_3 string
,SOURCE_INBOUND_LINE_REFERENCE_4 string
,SOURCE_INBOUND_LINE_REFERENCE_5 string
,SOURCE_INBOUND_LINE_REFERENCE_6 string
,SOURCE_INBOUND_LINE_REFERENCE_7 string
,SOURCE_INBOUND_LINE_REFERENCE_8 string
,SOURCE_INBOUND_LINE_REFERENCE_9 string
,SOURCE_INBOUND_LINE_REFERENCE_12 string
,SOURCE_INBOUND_LINE_REFERENCE_13 string
,SOURCE_INBOUND_LINE_REFERENCE_14 string
,SOURCE_INBOUND_LINE_REFERENCE_15 string
,CREATION_DATE_KEY date
,CREATION_MONTH_KEY string
,is_deleted int
,dl_hash string
,dl_insert_pipeline_id string
,dl_insert_timestamp timestamp
,dl_update_pipeline_id string
)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY,CREATION_MONTH_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_inbound_line'

-- COMMAND ----------

--Added for Timezone Localization changes
ALTER TABLE ${ddl.silver_db}.fact_inbound_line ADD COLUMNS (
  TZ_OFFSET_IL_LAST_PUTAWAY_DATE decimal(4,2),
  TZ_OFFSET_INBND_HDR_CREATION_DATE decimal(4,2),
  TZ_OFFSET_INBND_LINE_CREATION_DATE decimal(4,2),
  TZ_OFFSET_INBND_HDR_SHIPPED_DATE decimal(4,2),
  TZ_OFFSET_IL_FIRST_RCVD_DATE decimal(4,2)
);

-- COMMAND ----------

-- Added for MIGRATING MI_EC
--Added for GWSNHC migration
ALTER TABLE ${ddl.silver_db}.fact_inbound_line
ADD COLUMNS
(
  CASES int
);

-- COMMAND ----------

--Added for SSIS changelogs
ALTER TABLE ${ddl.silver_db}.fact_inbound_line
ADD COLUMNS
(
  RECEIPT_CLOSED_DATE_TIME timestamp,
  DISPOSITION_CODE string,
  EXPECTED_UNITS decimal(22,5)
);

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.fact_transportation_exception;

-- COMMAND ----------

CREATE EXTERNAL TABLE ${ddl.silver_db}.fact_transportation_exception (
	SOURCE_SYSTEM_KEY INT
    ,TRANSPORTATION_EXCEPTION_SDUK string
    ,dl_update_timestamp TIMESTAMP
	,UPS_ORDER_NUMBER string
	,UTC_EXCEPTION_CREATED_DATE TIMESTAMP
	,EXCEPTION_CREATED_DATE_OTZ TIMESTAMP
	,LOFST_EXCEPTION_CREATED_DATE_OTZ TIMESTAMP
	,EXCEPTION_CREATED_DATE_DTZ TIMESTAMP
	,LOFST_EXCEPTION_CREATED_DATE_DTZ TIMESTAMP
	,EXCEPTION_DESCRIPTION string
	,EXCEPTION_EVENT string
	,EXCEPTION_REASON string
	,EXCEPTION_REASON_TYPE string
	,EXCEPTION_CATEGORY string
	,RESPONSIBLE_PARTY string
	,EXCEPTION_PRIMARY_INDICATOR DECIMAL(1, 0)
	,EXCEPTION_COUNT INT
	,UPS_WMS_SOURCE_SYSTEM_KEY INT
	,UPS_WMS_ORDER_NUMBER string
	,CLIENT_SDUK string
	,WAREHOUSE_SDUK string
	,is_deleted INT
	,dl_hash string
	,dl_insert_pipeline_id string
	,dl_insert_timestamp TIMESTAMP
	,dl_update_pipeline_id string
	)
USING DELTA
PARTITIONED BY (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_transportation_exception'

-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE ${ddl.silver_db}.fact_transportation_exception
ADD COLUMNS
(
  UTC_EXCEPTION_CREATED_DATE_OTZ timestamp,
  TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ decimal(4,2),
  UTC_EXCEPTION_CREATED_DATE_DTZ timestamp,
  TZ_OFFSET_EXCEPTION_CREATED_DATE_DTZ decimal(4,2)
)

-- COMMAND ----------

--Added new columns for localization (Postal Code Lookup)
ALTER TABLE ${ddl.silver_db}.fact_transportation_exception
ADD COLUMNS
(
  TZ_COUNTRY_CD string,
  TZ_POSTAL_CD string
  
)

-- COMMAND ----------

--------------  ADDED FOR PS MIGRATION EC+MI--------
--OTP Healthcare changes
ALTER TABLE sc360_silver_ps.fact_transportation_exception ADD COLUMNS (
  EXCEPTION_TYPE string,
  EXCEPTION_CAUSE string,
  EXCEPTION_ERROR string
);

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------

ALTER TABLE sc360_silver_ps.fact_transportation_exception
ADD COLUMNS
(
  LOFST_EXCEPTION_CREATED_DATE timestamp
);


-- COMMAND ----------

drop table if exists ${ddl.silver_db}.fact_order_line;

-- COMMAND ----------

CREATE EXTERNAL TABLE ${ddl.silver_db}.fact_order_line (
	SOURCE_SYSTEM_KEY INT
    ,ORDER_LINE_SDUK string
    ,dl_update_timestamp TIMESTAMP
	,UPS_ORDER_NUMBER string
	,UPS_ORDER_LINE_NUMBER string
	,DC_FSL_FLAG string
	,SOURCE_ORDER_LINE_STATUS string
	,SOURCE_ORDER_LINE_SUB_STATUS string
	,ORDER_CANCELLED_FLAG string
	,ORDER_LINE_CANCELLED_FLAG string
	,ORDER_PLACED_DATE TIMESTAMP
	,UTC_ORDER_PLACED_DATE TIMESTAMP
	,LOFST_ORDER_PLACED_DATE TIMESTAMP
	,ORDER_LINE_CREATED_DATE TIMESTAMP
	,UTC_ORDER_LINE_CREATED_DATE TIMESTAMP
	,LOFST_ORDER_LINE_CREATED_DATE TIMESTAMP
	,OL_PICK_RELEASED_DATE TIMESTAMP
	,UTC_OL_PICK_RELEASED_DATE TIMESTAMP
	,LOFST_OL_PICK_RELEASED_DATE TIMESTAMP
	,OL_PICKED_DATE TIMESTAMP
	,UTC_OL_PICKED_DATE TIMESTAMP
	,LOFST_OL_PICKED_DATE TIMESTAMP
	,OL_SHIPPED_DATE TIMESTAMP
	,UTC_OL_SHIPPED_DATE TIMESTAMP
	,LOFST_OL_SHIPPED_DATE TIMESTAMP
	,OL_CANCELLED_DATE TIMESTAMP
	,UTC_OL_CANCELLED_DATE TIMESTAMP
	,LOFST_OL_CANCELLED_DATE TIMESTAMP
	,ORDER_PLACED_DATE_KEY INT
	,ORDER_PLACED_TIME_KEY INT
	,OL_CREATED_DATE_KEY INT
	,OL_CREATED_TIME_KEY INT
	,OL_PICK_RELEASED_DATE_KEY INT
	,OL_PICK_RELEASED_TIME_KEY INT
	,OL_PICKED_DATE_KEY INT
	,OL_PICKED_TIME_KEY INT
	,OL_SHIPPED_DATE_KEY INT
	,OL_SHIPPED_TIME_KEY INT
	,OL_CANCELLED_DATE_KEY INT
	,OL_CANCELLED_TIME_KEY INT
	,ORDER_LINE_COUNT INT
	,ORDER_LINE_QUANTITY DECIMAL(22, 4)
	,CLIENT_SDUK string
	,WAREHOUSE_SDUK string
	,CARRIER_LOS_SDUK string
	,SERVICE_SDUK string
	,ORIGIN_LOCATION_SDUK string
	,DESTINATION_LOCATION_SDUK string
	,ITEM_SDUK string
	,SHIPPED_QUANTITY DECIMAL(22, 4)
	,CANCEL_REASON string
	,STD_SKU_FLAG string
	,UPS_ORDER_LINE_REF_VALUE_1 string
	,UPS_ORDER_LINE_REF_VALUE_2 string
	,UPS_ORDER_LINE_REF_VALUE_3 string
	,UPS_ORDER_LINE_REF_VALUE_4 string
	,UPS_ORDER_LINE_REF_VALUE_5 string
    ,UTC_ORDER_PLACED_MONTH_PART_KEY bigint
	,is_deleted INT
	,dl_hash string
	,dl_insert_pipeline_id string
	,dl_insert_timestamp TIMESTAMP
	,dl_update_pipeline_id string
	)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_order_line'

-- COMMAND ----------

-- DBTITLE 1,Dom Development:
ALTER TABLE ${ddl.silver_db}.fact_order_line
ADD COLUMNS
(
DOM_ORDER_NUMBER STRING AFTER is_deleted
);
ALTER TABLE ${ddl.silver_db}.fact_order_line
ADD COLUMNS
(
ALLOC_QTY DECIMAL(22, 4) AFTER DOM_ORDER_NUMBER
);
ALTER TABLE ${ddl.silver_db}.fact_order_line
ADD COLUMNS
(
SHIPPED_QTY DECIMAL(22, 4) AFTER ALLOC_QTY
);
ALTER TABLE ${ddl.silver_db}.fact_order_line
ADD COLUMNS
(
CANCEL_QTY DECIMAL(22, 4) AFTER SHIPPED_QTY
);
ALTER TABLE ${ddl.silver_db}.fact_order_line
ADD COLUMNS
(
BACKORD_QTY DECIMAL(22, 4) AFTER CANCEL_QTY
);

-- COMMAND ----------

--Added for Timezone Localization changes
ALTER TABLE ${ddl.silver_db}.fact_order_line ADD COLUMNS (
  TZ_OFFSET_ORDER_PLACED_DATE decimal(4,2),
  TZ_OFFSET_ORDER_LINE_CREATED_DATE decimal(4,2),
  TZ_OFFSET_OL_PICK_RELEASED_DATE decimal(4,2),
  TZ_OFFSET_OL_PICKED_DATE decimal(4,2),
  TZ_OFFSET_OL_SHIPPED_DATE decimal(4,2),
  TZ_OFFSET_OL_CANCELLED_DATE decimal(4,2)
);

-- COMMAND ----------

-------------- MIGRATING EC + MI --------------

--new Column add for softeon DISPOSITION_CODE changes
ALTER TABLE ${ddl.silver_db}.fact_order_line
ADD COLUMNS
(
  DISPOSITION_CODE string
);

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
--Added for SSIS changelogs
ALTER TABLE sc360_silver_ps.fact_order_line
ADD COLUMNS
(
  OrderWeight decimal(22,4),
  TotalWeight decimal(22,4),
  BoxHUCount bigint, 
  UnitsRequested decimal(22,5),
  OrderStartDate	timestamp,
  OrderReceivedDate timestamp,
  PONumber string
);

-- COMMAND ----------

drop table if exists  ${ddl.silver_db}.fact_order;

-- COMMAND ----------

create external table ${ddl.silver_db}.fact_order(
  ROW_NUM int,
  ORDER_SDUK string,
  SOURCE_SYSTEM_KEY int,
  SOURCE_SYSTEM_NAME string,
  DC_FSL_FLAG string,
  CLIENT_SDUK string,
  CARRIER_LOS_SDUK string,
  UPS_ORDER_NUMBER string,
  CUSTOMER_ORDER_NUMBER string,
  REFERENCE_ORDER_NUMBER string,
  UPS_PO_NUMBER string,
  CUSTOMER_PO_NUMBER string,
  SOURCE_ORDER_TYPE string,
  SOURCE_ORDER_SUB_TYPE string,
  ORIGIN_TIME_ZONE string,
  DESTINATION_TIME_ZONE string,
  SOURCE_ORDER_STATUS string,
  SOURCE_ORDER_SUB_STATUS string,
  ORDER_CANCELLED_FLAG string,
  ORDER_PLACED_DATE timestamp,
  UTC_ORDER_PLACED_DATE timestamp,
  LOFST_ORDER_PLACED_DATE timestamp,
  ORDER_CANCELLED_DATE timestamp,
  UTC_ORDER_CANCELLED_DATE timestamp,
  LOFST_ORDER_CANCELLED_DATE timestamp,
  ORDER_PLACED_DATE_KEY string,
  ORDER_PLACED_TIME_KEY int,
  ORDER_CANCELLED_DATE_KEY string,
  ORDER_CANCELLED_TIME_KEY int,
  HAZMAT_ORDER_COUNT int,
  SCRAP_ORDER_COUNT int,
  STO_ORDER_COUNT int,
  MEDICAL_ORDER_COUNT int,
  ORDER_COUNT int,
  CUSTOMER_ACCOUNT_SDUK string,
  WAREHOUSE_SDUK string,
  SERVICE_SDUK string,
  ORIGIN_LOCATION_SDUK string,
  DESTINATION_LOCATION_SDUK string,
  ORDER_REC_CREATED_DATE timestamp,
  UTC_REC_CREATED_DATE timestamp,
  LOFST_REC_CREATED_DATE timestamp,
  IS_INBOUND int,
  IS_MANAGED int,
  IS_INTERNATIONAL int,
  MODIFY_TSTAMP timestamp,
  UTC_DML_DATE timestamp,
  UTC_MODIFY_TSTAMP timestamp,
  ITEM_SDUK string,
  IS_ASN int,
  TIME_ZONE string,
  FREIGHT_CARRIER_CODE string,
  WAYBILL_AIRBILL_NUM string,
  DONOT_SHIP_BEFORE_DATE string,
  TRANSACTION_TYPE_ID int,
  CLIENT_KEY string,
  WAREHOUSE_KEY string,
  SERVICE_KEY string,
  ORIGIN_LOCATION_KEY string,
  DESTINATION_LOCATION_KEY string,
  ttm_TransactionTypeName string,
  ttm_MilestoneId int,
  ttm_MilestoneName string,
  ttm_MilestoneOrder int,
  ttm_Is_Managed int,
  ttm_Is_Inbound int,
  ttm_Is_International int,
  ttm_SOURCE_SYSTEM_KEY int,
  ttm_IS_FTZ int,
  cust_CUSTOMER_ACCOUNT_SDUK string,
  cust_INT_CUSTOMER_ACCOUNT_NUMBER string,
  cust_INT_CUSTOMER_NUMBER string,
  cust_DIVISION string,
  cust_EXT_CUSTOMER_ACCOUNT_NUMBER string,
  cust_CUSTOMER_ACCOUNT_NAME string,
  cust_CUSTOMER_NAME string,
  cust_ACCOUNT_TYPE string,
  cust_ADDRESS_LINE_1 string,
  cust_ADDRESS_LINE_2 string,
  cust_CITY string,
  cust_PROVINCE string,
  cust_POSTAL_CODE string,
  cust_COUNTRY string,
  cust_GLD_ACCOUNT_MAPPED_KEY string,
  cust_ENABLE_CARRIER_UPDATE_FLAG int,
  cust_DP_SERVICELINE_KEY string,
  cust_DP_ORGENTITY_KEY string,
  cust_MAPPED_WAREHOUSE_CODE string,
  cust_CARRIER_HUB_FLAG string,
  warehosue_WAREHOUSE_CODE string,
  warehosue_BUILDING_CODE string,
  warehosue_ADDRESS_LINE_1 string,
  warehosue_ADDRESS_LINE_2 string,
  warehosue_CITY string,
  warehosue_PROVINCE string,
  warehosue_POSTAL_CODE string,
  warehosue_COUNTRY string,
  warehosue_WAREHOUSE_TIME_ZONE string,
  warehosue_WAREHOUSE_SDUK string,
  warehosue_GLD_WAREHOUSE_MAPPED_KEY string,
  service_SERVICE_SDUK string,
  service_SERVICE_CODE string,
  service_SERVICE_NAME string,
  service_E2K_SERVICE_CODE string,
  service_E2K_CHARGE_CODE string,
  service_TRANSPORTATION_NOT_REQUIRED decimal(10, 0),
  origin_GEO_LOCATION_SDUK string,
  origin_LOCATION_ID string,
  origin_LOCATION_CODE string,
  origin_LOCATION_NAME string,
  origin_ADDRESS_LINE_1 string,
  origin_ADDRESS_LINE_2 string,
  origin_CITY string,
  origin_PROVINCE string,
  origin_POSTAL_CODE string,
  origin_COUNTRY string,
  origin_LOCATION_TYPE string,
  origin_LOCATION_TIME_ZONE string,
  DESTINATION_GEO_LOCATION_SDUK string,
  DESTINATION_LOCATION_ID string,
  DESTINATION_LOCATION_CODE string,
  DESTINATION_LOCATION_NAME string,
  DESTINATION_ADDRESS_LINE_1 string,
  DESTINATION_ADDRESS_LINE_2 string,
  DESTINATION_CITY string,
  DESTINATION_PROVINCE string,
  DESTINATION_POSTAL_CODE string,
  DESTINATION_COUNTRY string,
  DESTINATION_LOCATION_TYPE string,
  DESTINATION_LOCATION_TIME_ZONE string,
  CARRIER_LOS_KEY string,
  CARRIER_CARRIER_LOS_SDUK string,
  CARRIER_CARRIER_CODE string,
  CARRIER_CARRIER_NAME string,
  CARRIER_CARRIER_TYPE string,
  CARRIER_LEVEL_OF_SERVICE_CODE string,
  CARRIER_LEVEL_OF_SERVICE_DESC string,
  CARRIER_WAREHOUSE_CODE string,
  CARRIER_CARRIER_NUMERIC_ID int,
  CARRIER_EXT_CARRIER_CODE string,
  CARRIER_CARRIER_GROUP string,
  CARRIER_GLD_CARRIER_MAPPED_KEY string,
  local_ID int,
  local_SOURCE_SYSTEM_KEY int,
  local_SERVICE_NAME string,
  local_CARRIERNAME string,
  local_SERVICELEVELNAME string,
  OrderStatusName string,
  ORDER_SHIPPED_DATE timestamp,
  UTC_ORDER_SHIPPED_DATE timestamp,
  LOFST_ORDER_SHIPPED_DATE timestamp,
  ORDER_SHIPPED_DATE_KEY string,
  ORDER_SHIPPED_TIME_KEY string,
  SHIPMENT_COUNT bigint,
  ORDER_LATEST_ACTIVITY_DATE timestamp,
  UTC_ORDER_LATEST_ACTIVITY_DATE timestamp,
  LOFST_ORDER_LATEST_ACTIVITY_DATE timestamp,
  RANK int,
 CREATION_DATE_KEY date,
 CREATION_MONTH_KEY string,
  onboarded_customer_flag int,
  is_deleted int,
  dl_hash string,
  dl_insert_pipeline_id string,
  dl_insert_timestamp timestamp,
  dl_update_pipeline_id string,
  dl_update_timestamp timestamp
) 
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY,CREATION_MONTH_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_order'

-- COMMAND ----------

-- Added for Mercurygate
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  SHIPMENT_ORDER_NUMBER STRING --AFTER UPS_PREMIER_CATEGORY
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  IS_FTZ INT --AFTER SHIPMENT_ORDER_NUMBER
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  TRANSACTIONTYPEID INT AFTER IS_FTZ 
);

-- COMMAND ----------

-- DBTITLE 1,Dom Development:
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  DOM_ORDER_NUMBER	STRING AFTER is_deleted
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  ORD_DATE TIMESTAMP AFTER DOM_ORDER_NUMBER
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  BILL_TO STRING AFTER ORD_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  BILL_TO_NAME	STRING AFTER BILL_TO
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  ENTRY_DATE	TIMESTAMP AFTER BILL_TO_NAME
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  DROP_DATE TIMESTAMP AFTER ENTRY_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  START_SHIP_DATE TIMESTAMP AFTER DROP_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  EST_SHIP_DATE TIMESTAMP AFTER START_SHIP_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  TRUCK_ROUTE_NO STRING AFTER EST_SHIP_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  TRUCK_STOP_NO STRING AFTER TRUCK_ROUTE_NO
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  END_SHIP_DATE TIMESTAMP AFTER TRUCK_STOP_NO
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  SUGG_LOCATION	STRING AFTER END_SHIP_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  SUGG_DESCRIPTION	STRING AFTER SUGG_LOCATION
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  BULD_COD_DESCRIPTION	STRING AFTER SUGG_DESCRIPTION
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  BOFLAG	STRING AFTER BULD_COD_DESCRIPTION
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  HDR_HOLD_FLAG	STRING AFTER BOFLAG
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  HOLD_REASON_CODE	STRING AFTER HDR_HOLD_FLAG
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  NO_OF_LINE_ITEMS	INT AFTER HOLD_REASON_CODE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  ORIGINAL_ORDER_NO	STRING AFTER NO_OF_LINE_ITEMS
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  FULL_ORDER_NO	STRING AFTER ORIGINAL_ORDER_NO
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  TOTAL_UNITS	INT AFTER FULL_ORDER_NO
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  DELIVERY_END_DATE TIMESTAMP AFTER TOTAL_UNITS
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  BO_CODE STRING AFTER DELIVERY_END_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  ORDER_ACK_DATE TIMESTAMP AFTER BO_CODE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  ALLOCATION_PER STRING AFTER ORDER_ACK_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  ORIG_CARR_DELV_TYPE STRING AFTER ALLOCATION_PER
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  SIGN_REQ STRING AFTER ORIG_CARR_DELV_TYPE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  DONOT_SHIP_AFTER_DATE TIMESTAMP AFTER SIGN_REQ
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  BACK_ORDER_FLAG_DATE TIMESTAMP AFTER DONOT_SHIP_AFTER_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  HOLD_ORDER_FLAG_DATE TIMESTAMP AFTER BACK_ORDER_FLAG_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  SHIP_TO STRING AFTER HOLD_ORDER_FLAG_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  BOFLAG_REASON_CODE STRING AFTER SHIP_TO
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  BOFLAG_REASON_DESCRIPTION STRING AFTER BOFLAG_REASON_CODE
);
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  HOLD_REASON_DESCRIPTION STRING AFTER BOFLAG_REASON_DESCRIPTION
);

-- COMMAND ----------

-- DBTITLE 1,Smallpack development
ALTER TABLE ${ddl.silver_db}.fact_order 
ADD COLUMN UPS_PREMIER_CATEGORY STRING;

-- COMMAND ----------

ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
service_ServiceType    string
,ORDER_COMPLETION_TIME TIMESTAMP
);

-- COMMAND ----------

--Added for Softeon Timezone Localization
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE decimal(4,2),
  UTC_ORD_DATE timestamp,
  TZ_OFFSET_ORD_DATE decimal(4,2),
  TZ_OFFSET_ORDER_PLACED_DATE decimal(4,2),
  TZ_OFFSET_ORDER_CANCELLED_DATE decimal(4,2),
  UTC_ENTRY_DATE timestamp,
  TZ_OFFSET_ENTRY_DATE decimal(4,2),
  UTC_DROP_DATE timestamp,
  TZ_OFFSET_DROP_DATE decimal(4,2),
  UTC_START_SHIP_DATE timestamp,
  TZ_OFFSET_START_SHIP_DATE decimal(4,2),
  UTC_EST_SHIP_DATE timestamp,
  TZ_OFFSET_EST_SHIP_DATE decimal(4,2),
  UTC_END_SHIP_DATE timestamp,
  TZ_OFFSET_END_SHIP_DATE decimal(4,2),
  TZ_OFFSET_ORDER_REC_CREATED_DATE decimal(4,2),
  --UTC_MODIFY_TSTAMP timestamp,
  TZ_OFFSET_MODIFY_TSTAMP decimal(4,2),
  UTC_DONOT_SHIP_BEFORE_DATE timestamp,
  TZ_OFFSET_DONOT_SHIP_BEFORE_DATE decimal(4,2),
  UTC_DELIVERY_END_DATE timestamp,
  TZ_OFFSET_DELIVERY_END_DATE decimal(4,2),
  UTC_ORDER_ACK_DATE timestamp,
  TZ_OFFSET_ORDER_ACK_DATE decimal(4,2),
  UTC_DONOT_SHIP_AFTER_DATE timestamp,
  TZ_OFFSET_DONOT_SHIP_AFTER_DATE decimal(4,2),
  UTC_BACK_ORDER_FLAG_DATE timestamp,
  TZ_OFFSET_BACK_ORDER_FLAG_DATE decimal(4,2),
  UTC_HOLD_ORDER_FLAG_DATE timestamp,
  TZ_OFFSET_HOLD_ORDER_FLAG_DATE decimal(4,2),
  UTC_ORDER_COMPLETION_TIME timestamp,
  TZ_OFFSET_ORDER_COMPLETION_TIME decimal(4,2),
  --UTC_ORDER_SHIPPED_DATE timestamp,
  TZ_OFFSET_ORDER_SHIPPED_DATE decimal(4,2)
);

-- COMMAND ----------

--Added for Softeon Timezone Localization
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  UTC_ORDER_REC_CREATED_DATE timestamp
)

-- COMMAND ----------

--Added new columns for localization (Origin and Destination offset)
ALTER TABLE ${ddl.silver_db}.fact_order ADD COLUMNS (
  TZ_OFFSET_ORIGIN decimal(4,2),
  TZ_OFFSET_DESTINATION decimal(4,2)
);

-- COMMAND ----------

--Added new columns for localization (Postal Code Lookup)
ALTER TABLE ${ddl.silver_db}.fact_order ADD COLUMNS (
TZ_ORDER_PLACED_COUNTRY_CD string,
TZ_ORDER_PLACED_POSTAL_CD string,
TZ_ORDER_SHIPPED_COUNTRY_CD string,
TZ_ORDER_SHIPPED_POSTAL_CD string,
TZ_ORDER_CANCELLED_COUNTRY_CD string,
TZ_ORDER_CANCELLED_POSTAL_CD string
);


-- COMMAND ----------

-------------- PS MIGRATION OF EC + MI------------

-- Added for FMS
ALTER TABLE sc360_silver_ps.fact_order
ADD COLUMNS
(
 IsSourceColdChainGround string, 
 FMS_SHIPMENT_PLACED_DATE timestamp, 
 FMS_SHIPMENT_NUMBER string,
 ORDER_MIN_TEMP int,
 ORDER_MAX_TEMP int,
 ORDER_TEMP_UOM string,
 PACKAGE_TYPE string,
 STORE_NO string	
);


-- COMMAND ----------

------------ MIGRATING EC + MI ------------
--Added for optoro
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  OPTORO_INITIAL_QTY int,
  OPTORO_QTY int,
  OPTORO_SKU string,
  OPTORO_SKU_DESC string,
  UPC string,
  ASIN string,
  INITIAL_SERIAL_NUMBER string,
  INITIAL_PROGRAM_IDENTIFIER string,
  INITIAL_SHIPMENT_IDENTIFIER string,
  OUTBOUND_SHIPMENT_IDENTIFIER string,
  INITIAL_TRACKING_NUMBER string,
  INITIAL_CONDITION string,
  INITIAL_CONDITION_DESC string,
  INITIAL_CHANNEL string,
  RETURN_REASON string,
  INITIAL_ASN string,
  OUTBOUND_ASN string,
  BOL_NUMBER string,
  OPTORO_TRACKING_NUMBER string,
  OUTBOUND_CHANNEL string,
  INITIAL_REFERENCE_TYPE string,
  OUTBOUND_CONDITION string,
  OUTBOUND_CONDITION_DESC string,
  FROM_DISPOSITION string,
  TO_DISPOSITION string,
  FROM_CONDITION string,
  FROM_CONDITION_DESC string,
  TO_CONDITION string,
  TO_CONDITION_DESC string,
  DISPOSTION_TIMESTAMP timestamp,
  OPTORO_COMPANY string,
  OPTORO_CONTACT_NAME string,
  OPTORO_ELIGIBILITY_FLAGS string
);

-- COMMAND ----------

------------ MIGRATING EC + MI ------------
--Added for optoro
ALTER TABLE ${ddl.silver_db}.fact_order
ADD COLUMNS
(
  CUST_ID string
);

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.fact_order 
ADD COLUMNS 
(
  DISPOSITION_CODE string
  ,CANCELLED_BY string
)

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.fact_milestone_activity;

-- COMMAND ----------

create external table ${ddl.silver_db}.fact_milestone_activity(
ACTIVITY_CODE STRING
,ACTIVITY_DATE TIMESTAMP
,ACTIVITY_NOTES STRING
,CARRIER_TYPE STRING
,CLIENT_SDUK STRING
,CUSTOMER_ACCOUNT_SDUK STRING
,DESTINATION_LOCATION_SDUK STRING
,ITEM_SDUK STRING
,LOAD_TRACK_SDUK STRING
,LOGI_NEXT_FLAG STRING
,ORIGIN_LOCATION_SDUK STRING
,PROOF_OF_DELIVERY_LOCATION STRING
,PROOF_OF_DELIVERY_NAME STRING
,RANK INT
,SEGMENT_ID INT
,SERVICE_SDUK STRING
,SOURCE_SYSTEM_KEY INT
,TIME_ZONE STRING
,TRACKING_NUMBER STRING
,UPS_ORDER_NUMBER STRING
,VENDOR_NAME STRING
,WAREHOUSE_SDUK STRING
,CREATION_DATE_KEY date
    ,CREATION_MONTH_KEY string
,is_deleted int
,dl_hash string
,dl_file_name string
,dl_insert_pipeline_id string
,dl_insert_timestamp timestamp
,dl_update_pipeline_id string
,dl_update_timestamp timestamp
) 
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY,CREATION_MONTH_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_milestone_activity'

-- COMMAND ----------

-- Added for Mercurygate
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 LOAD_ID    STRING AFTER	PLANNED_MILESTONE_TIME_KEY
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 ACTIVITY_DESCRIPTION    STRING AFTER	LOAD_ID
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 ACTIVITY_COMPLETION_FLAG    STRING AFTER	ACTIVITY_DESCRIPTION
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 GLD_MILESTONE_ID    STRING AFTER	ACTIVITY_COMPLETION_FLAG
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 GLD_ACTIVITY_ID    STRING AFTER	GLD_MILESTONE_ID
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 MILESTONE_COMPLETION_FLAG    STRING AFTER	GLD_ACTIVITY_ID
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 SHIPMENT_SDUK    STRING AFTER	MILESTONE_COMPLETION_FLAG
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 UPS_WMS_ORDER_NUMBER    STRING AFTER	SHIPMENT_SDUK
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 ACTIVITY_STATUS    STRING AFTER	UPS_WMS_ORDER_NUMBER
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 ACTIVITYSCANLATITUDE    STRING AFTER	ACTIVITY_STATUS
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 ACTIVITYSCANLONGITUDE    STRING AFTER	ACTIVITYSCANLATITUDE
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 FTZ_STATUS    STRING AFTER	ACTIVITYSCANLONGITUDE
);

-- COMMAND ----------

-- DBTITLE 1,Dom Development:
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 DOM_ORDER_NUMBER string AFTER	is_deleted
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 PLANNED_MILESTONE_DATE   timestamp AFTER	DOM_ORDER_NUMBER
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 UTC_PLANNED_MILESTONE_DATE    timestamp AFTER	PLANNED_MILESTONE_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 PLANNED_MILESTONE_DATE_KEY    int AFTER	UTC_PLANNED_MILESTONE_DATE
);
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 PLANNED_MILESTONE_TIME_KEY    int AFTER	PLANNED_MILESTONE_DATE_KEY
);

-- COMMAND ----------

-- DBTITLE 1,Smallpack POD Development
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
 PROOF_OF_DELIVERY_DATE_TIME TIMESTAMP
);

-- COMMAND ----------

ALTER TABLE ${ddl.silver_db}.fact_milestone_activity
ADD COLUMNS
(
SCH_PICKUP_DTM timestamp,
ACT_PICKUP_DTM timestamp,
DEPARTURE_STATUS string,
SCH_DROPOFF_DTM timestamp,
ACT_DROPOFF_DTM timestamp,
ARRIVAL_STATUS string,
VENDOR_SERVICE_NM string,
PICKUP_TIMEZONE_NM string,
DROPOFF_TIMEZONE_NM string,
PICKUP_LOCATION_ID int,
DROPOFF_LOCATION_ID int
,PICKUP_LOCATION_NM string
,DROPOFF_LOCATION_NM string
,VENDOR_TYPE_CD STRING
,PICKUP_STREET STRING
,PICKUP_SUITE STRING
,PICKUP_CITY STRING
,PICKUP_PROVINCE STRING
,PICKUP_POSTAL STRING
,PICKUP_COUNTRY STRING
,DROPOFF_STREET STRING
,DROPOFF_SUITE STRING
,DROPOFF_CITY STRING
,DROPOFF_PROVINCE STRING
,DROPOFF_POSTAL STRING
,DROPOFF_COUNTRY STRING
,VENDOR_CD STRING
,VENDOR_REFERENCE STRING
);

-- COMMAND ----------

--Added for Timezone Localization changes
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity ADD COLUMNS (
  UTC_PROOF_OF_DELIVERY_DATE_TIME timestamp,
  TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME decimal(4,2),
  UTC_ACTIVITY_DATE timestamp,
  TZ_OFFSET_ACTIVITY_DATE decimal(4,2),
  UTC_SCH_PICKUP_DTM timestamp,
  TZ_OFFSET_SCH_PICKUP_DTM decimal(4,2),
  UTC_ACT_PICKUP_DTM timestamp,
  TZ_OFFSET_ACT_PICKUP_DTM decimal(4,2),
  UTC_SCH_DROPOFF_DTM timestamp,
  TZ_OFFSET_SCH_DROPOFF_DTM decimal(4,2),
  UTC_ACT_DROPOFF_DTM timestamp,
  TZ_OFFSET_ACT_DROPOFF_DTM decimal(4,2),
  TZ_OFFSET_PLANNED_MILESTONE_DATE decimal(4,2)
);

-- COMMAND ----------

--Added new columns for localization (Postal Code Lookup)
ALTER TABLE ${ddl.silver_db}.fact_milestone_activity ADD COLUMNS (
  TZ_COUNTRY_CD string,
  TZ_POSTAL_CD string
);

-- COMMAND ----------

--------------------  ADDED WHILE MIGRATING FOR EC AND MI-----------

--Added for FMS
ALTER TABLE sc360_silver_ps.fact_milestone_activity
ADD COLUMNS
(
 LATEST_SCAN_DATE_TIME TIMESTAMP AFTER TZ_POSTAL_CD
);
--Added new column for chain of custody table
ALTER TABLE sc360_silver_ps.fact_milestone_activity ADD COLUMNS (
  userId string AFTER LATEST_SCAN_DATE_TIME
);
ALTER TABLE sc360_silver_ps.fact_milestone_activity
ADD COLUMNS
(
 ZONE_ID string AFTER userId
);
ALTER TABLE sc360_silver_ps.fact_milestone_activity
ADD COLUMNS
(
  LOFST_ACTIVITY_DATE timestamp AFTER ZONE_ID
);

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.fact_transportation;

-- COMMAND ----------

CREATE EXTERNAL TABLE ${ddl.silver_db}.fact_transportation(
SOURCE_SYSTEM_KEY integer
,UPS_ORDER_NUMBER string
,SOURCE_ORDER_TYPE string
,SOURCE_ORDER_SUB_TYPE string
,ORIGIN_COMPANY string
,DESTINATION_COMPANY string
,ORIGIN_TIME_ZONE string
,DESTINATION_TIME_ZONE string
,SOURCE_ORDER_STATE string
,SOURCE_ORDER_STATUS string
,ORDER_CANCELLED_FLAG string
,ORDER_REC_CREATED_DATE timestamp
,UTC_ORDER_REC_CREATED_DATE timestamp
,LOFST_REC_CREATED_DATE timestamp
,ORDER_PLACED_DATE timestamp
,UTC_ORDER_PLACED_DATE timestamp
,UTC_ORDER_PLACED_MONTH_PART_KEY string
,LOFST_ORDER_PLACED_DATE timestamp
,ORDER_CANCELLED_DATE timestamp
,UTC_ORDER_CANCELLED_DATE timestamp
,LOFST_ORDER_CANCELLED_DATE timestamp
,ORDER_REC_CREATED_DATE_KEY string
,ORDER_REC_CREATED_TIME_KEY integer
,ORDER_PLACED_DATE_KEY string
,ORDER_PLACED_TIME_KEY integer
,ORDER_CANCELLED_DATE_KEY string
,ORDER_CANCELLED_TIME_KEY integer
,ORDER_COUNT integer
,TRANSPORTATION_SDUK STRING
,CLIENT_SDUK STRING
,WAREHOUSE_SDUK string
,SERVICE_SDUK STRING
,ORIGIN_LOCATION_SDUK STRING
,DESTINATION_LOCATION_SDUK STRING
,PICKUP_CARRIER_LOS_SDUK STRING
,DROPOFF_CARRIER_LOS_SDUK STRING
,ORDER_SHIPPED_DATE timestamp
,UTC_ORDER_SHIPPED_DATE timestamp
,LOFST_ORDER_SHIPPED_DATE timestamp
,AUTHORIZER_NAME string
,DESTINATION_CONTACT string
,CARRIER_CODE string
,DELIVERY_INSTRUCTIONS string
,PROOF_OF_DELIVERY_NAME string
,SCHEDULED_SHIPMENT_DATE timestamp
,UTC_SCHEDULED_SHIPMENT_DATE timestamp
,LOFST_SCHEDULED_SHIPMENT_DATE timestamp
,SCHEDULED_SHIPMENT_DATE_KEY string
,SCHEDULED_SHIPMENT_TIME_KEY integer
,ACTUAL_SHIPMENT_DATE timestamp
,UTC_ACTUAL_SHIPMENT_DATE timestamp
,LOFST_ACTUAL_SHIPMENT_DATE timestamp
,ACTUAL_SHIPMENT_DATE_KEY string
,ACTUAL_SHIPMENT_TIME_KEY integer
,TRANSPORT_MILESTONE_1 string
,TRANSPORT_MILESTONEDATE_1 timestamp
,UTC_TRANSPORT_MILESTONEDATE_1 timestamp
,LOFST_TRANSPORT_MILESTONEDATE_1 timestamp
,TRANSPORT_MILESTONE_2 string
,TRANSPORT_MILESTONEDATE_2 timestamp
,UTC_TRANSPORT_MILESTONEDATE_2 timestamp
,LOFST_TRANSPORT_MILESTONEDATE_2 timestamp
,SCHEDULED_DELIVERY_DATE timestamp
,UTC_SCHEDULED_DELIVERY_DATE timestamp
,LOFST_SCHEDULED_DELIVERY_DATE timestamp
,ACTUAL_DELIVERY_DATE timestamp
,UTC_ACTUAL_DELIVERY_DATE timestamp
,LOFST_ACTUAL_DELIVERY_DATE timestamp
,TRANSPORT_MILESTONE_3 string
,TRANSPORT_MILESTONEDATE_3 timestamp
,UTC_TRANSPORT_MILESTONEDATE_3 timestamp
,LOFST_TRANSPORT_MILESTONEDATE_3 timestamp
,ORIGINAL_SCHEDULED_DELIVERY_DATE timestamp
,UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE timestamp
,LOFST_ORIGINAL_SCHEDULED_DELIVERY_DATE timestamp
,TRANS_ONLY_FLAG string
,UPS_WMS_SOURCE_SYSTEM_KEY string
,UPS_WMS_ORDER_NUMBER string
,LEVEL_OF_SERVICE_CODE string
,LOAD_ID string
,CARRIER_MODE string
,SHIPMENT_NOTES string
,GFF_SHIPMENT_NUMBER string
,GFF_SHIPMENT_INSTANCE_NUMBER string
,EQUIPMENT_TYPE string
,LOAD_EARLIEST_PICKUP_DATE timestamp -- string to timestamp for Mercurygate
,LOAD_LATEST_PICKUP_DATE timestamp -- string to timestamp for Mercurygate
,COLD_CHAIN_INDICATOR string
,SHIPMENT_ORDER_NUMBER string
,CREATION_DATE_KEY date
,CREATION_MONTH_KEY string
,is_deleted INT
,dl_hash string
,dl_file_name string
,dl_insert_pipeline_id string
,dl_insert_timestamp timestamp
,dl_update_pipeline_id string
,dl_update_timestamp timestamp
)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY,CREATION_MONTH_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_transportation'

-- COMMAND ----------

-- Added for Mercurygate
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  LOAD_EARLIEST_DELIVERY_DATE TIMESTAMP AFTER SHIPMENT_ORDER_NUMBER
);
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  LOAD_LATEST_DELIVERY_DATE TIMESTAMP AFTER LOAD_EARLIEST_DELIVERY_DATE 
);
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  LOAD_CREATION_DATE TIMESTAMP AFTER LOAD_LATEST_DELIVERY_DATE 
);
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  LOAD_UPDATE_DATE TIMESTAMP AFTER LOAD_CREATION_DATE 
);
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  WMS_PO_NUMBER STRING AFTER LOAD_UPDATE_DATE 
);
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  COMMENTS STRING AFTER WMS_PO_NUMBER 
);
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  SCOPE STRING AFTER COMMENTS 
);
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  SECTOR STRING AFTER SCOPE 
);
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  DIRECTION STRING AFTER SECTOR 
);


-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  TZ_OFFSET_ORDER_PLACED_DATE decimal(4,2),
  TZ_OFFSET_ORDER_CANCELLED_DATE decimal(4,2),
  --UTC_ORDER_REC_CREATED_DATE timestamp,
  TZ_OFFSET_ORDER_REC_CREATED_DATE decimal(4,2),
  TZ_OFFSET_ORDER_SHIPPED_DATE decimal(4,2),
  TZ_OFFSET_SCHEDULED_SHIPMENT_DATE decimal(4,2),
  TZ_OFFSET_ACTUAL_SHIPMENT_DATE decimal(4,2),
  TZ_OFFSET_TRANSPORT_MILESTONEDATE_1 decimal(4,2),
  TZ_OFFSET_TRANSPORT_MILESTONEDATE_2 decimal(4,2),
  TZ_OFFSET_SCHEDULED_DELIVERY_DATE decimal(4,2),
  TZ_OFFSET_ACTUAL_DELIVERY_DATE decimal(4,2),
  TZ_OFFSET_TRANSPORT_MILESTONEDATE_3 decimal(4,2),
  TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE decimal(4,2),
  UTC_LOAD_EARLIEST_PICKUP_DATE timestamp,
  TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE decimal(4,2),
  UTC_LOAD_LATEST_PICKUP_DATE timestamp,
  TZ_OFFSET_LOAD_LATEST_PICKUP_DATE decimal(4,2),
  UTC_LOAD_EARLIEST_DELIVERY_DATE timestamp,
  TZ_OFFSET_LOAD_EARLIEST_DELIVERY_DATE decimal(4,2),
  UTC_LOAD_LATEST_DELIVERY_DATE timestamp,
  TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE decimal(4,2),
  UTC_LOAD_CREATION_DATE timestamp,
  TZ_OFFSET_LOAD_CREATION_DATE decimal(4,2),
  UTC_LOAD_UPDATE_DATE timestamp,
  TZ_OFFSET_LOAD_UPDATE_DATE decimal(4,2)
)

-- COMMAND ----------

--Added new columns for localization (Postal Code Lookup)
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  TZ_SHIP_FROM_COUNTRY_CD string,
  TZ_SHIP_FROM_POSTAL_CD string,
  TZ_SHIP_TO_COUNTRY_CD string,
  TZ_SHIP_TO_POSTAL_CD string
)

-- COMMAND ----------

--Added new columns for localization (Postal Code Lookup)
ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
  TZ_EARLIEST_PICKUP_COUNTRY_CD string,
  TZ_EARLIEST_PICKUP_POSTAL_CD string
)

-- COMMAND ----------

--------------  ADDED FOR PS MIGRATION EC+MI--------
ALTER TABLE sc360_silver_ps.fact_transportation
ADD COLUMNS
(
  LOFST_LOAD_EARLIEST_PICKUP_DATE timestamp,
  LOFST_LOAD_LATEST_DELIVERY_DATE timestamp
);

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.fact_inventory 
ADD COLUMNS
(
  HDR_CREATION_DATE_KEY int
  ,HDR_CREATION_TIME_KEY int
  ,RECEIVED_DATE_KEY int
  ,RECEIVED_TIME_KEY int
  ,LP_CREATE_DATE_KEY int
  ,is_deleted int
  ,dl_hash string
)

-- COMMAND ----------

DROP TABLE IF EXISTS ${ddl.silver_db}.fact_inventory_snapshot

-- COMMAND ----------

create external table ${ddl.silver_db}.fact_inventory_snapshot(
    SOURCE_SYSTEM_KEY INT ,
    dl_update_timestamp timestamp,
	CLIENT_KEY STRING ,
	ITEM_KEY STRING ,
	LPN_NUMBER STRING ,
	DISPOSITION_CODE STRING ,
	SERIAL_OR_LOT STRING ,
	LPN_HDR_CREATION_DATE TIMESTAMP ,
	UTC_LPN_HDR_CREATION_DATE TIMESTAMP ,
	LOFST_LPN_HDR_CREATION_DATE TIMESTAMP ,
	RECEIVED_DATE TIMESTAMP ,
	UTC_RECEIVED_DATE TIMESTAMP ,
	LOFST_RECEIVED_DATE TIMESTAMP ,
	EXPIRATION_DATE TIMESTAMP ,
	UTC_EXPIRATION_DATE TIMESTAMP ,
	LOFST_EXPIRATION_DATE TIMESTAMP ,
	RECEIVED_QUANTITY DECIMAL(22, 4) ,
	ON_HAND_QUANTITY DECIMAL(22, 4) ,
	ON_HOLD_QUANTITY DECIMAL(22, 4) ,
	ALLOCATED_QUANTITY DECIMAL(22, 4) ,
	AVAILABLE_QUANTITY DECIMAL(22, 4) ,
	UNALLOCATABLE_QUANTITY DECIMAL(22, 4) ,
	PRN_QUANTITY DECIMAL(22, 4) ,
	QUARANTINE_QUANTITY DECIMAL(22, 4) ,
	POTENTIAL_VARIANCE_QUANTITY DECIMAL(22, 4) ,
	GOOD_QUANTITY DECIMAL(22, 4) ,
	NEW_QUANTITY DECIMAL(22, 4) ,
	INVENTORY_SDUK STRING ,
	CLIENT_SDUK STRING ,
	WAREHOUSE_SDUK STRING ,
	ITEM_SDUK STRING ,
	AVAILABLE_FLAG STRING ,
	ETL_INSERT_DATE TIMESTAMP ,
	ETL_UPDATE_DATE TIMESTAMP ,
	ETL_BATCH_NUMBER DECIMAL(18, 0) ,
	DESIGNATOR STRING ,
	VENDOR_SERIAL_NUMBER STRING ,
	VENDOR_LOT_NUMBER STRING ,
	INV_REF_1 STRING ,
	INV_REF_2 STRING ,
	INV_REF_3 STRING ,
	INV_REF_4 STRING ,
	INV_REF_5 STRING ,
	HOLD_CODE STRING ,
	PRODUCT_STATUS STRING ,
	BATCH_STATUS STRING ,
	SHELF_LIFE INT ,
	STORAGE_TYPE STRING ,
	BATCH_HOLD_REASON STRING ,
	HOLD_DESCRIPTION STRING ,
	NET_AVAILABLE_UNITS INT,
    is_deleted int,
    dl_insert_pipeline_id string,
    dl_insert_timestamp timestamp,
    dl_update_pipeline_id string,
    INTRANSIT_QUANTITY decimal(22, 4),
    CATEGORY STRING
    )
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_inventory_snapshot'

-- COMMAND ----------

-- Added for fact_inventory_snapshot
ALTER TABLE ${ddl.silver_db}.fact_inventory_snapshot
ADD COLUMNS
(
QC_HOLD_QTY DECIMAL(22, 4) AFTER NEW_QUANTITY
);

-- COMMAND ----------

--Added for Timezone Localization changes
ALTER TABLE ${ddl.silver_db}.fact_inventory_snapshot ADD COLUMNS (
    TZ_OFFSET_EXPIRATION_DATE decimal(4,2),
    TZ_OFFSET_LPN_HDR_CREATION_DATE decimal(4,2),
    TZ_OFFSET_RECEIVED_DATE decimal(4,2)
);

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.fact_inventory_snapshot 
ADD COLUMNS 
(
  DUE_IN_QUANTITY decimal(22,4)
)

-- COMMAND ----------

drop table if exists ${ddl.silver_db}.dim_custom_codes_dtl_master

-- COMMAND ----------

create external table ${ddl.silver_db}.dim_custom_codes_dtl_master(
SOURCE_SYSTEM_KEY INT,                    
LOCALE_ID STRING,
CODE_ID STRING ,
CODE_TYPE STRING ,
CODE_KEY3 STRING ,
CODE_KEY2 STRING ,
CODE_KEY1 STRING ,
APP_ID STRING ,
WHSE_ID STRING ,
CODE_DESC STRING ,
VALUE1 DECIMAL(9,0) ,
VALUE2 DECIMAL(9,0) ,
FILTER1 STRING ,
FILTER2 STRING ,
FILTER3 STRING ,
SORT_SEQNO DECIMAL(5,0) ,
REF_FIELD1 STRING ,
REF_FIELD2 STRING ,
REF_FIELD3 STRING ,
REF_FIELD4 STRING ,
REF_FIELD5 STRING ,
ACTIVE_FLAG STRING ,
MODIFY_USER STRING ,
MODIFY_TSTAMP TIMESTAMP ,
CREATE_USER STRING ,
CREATE_TSTAMP TIMESTAMP ,
REF_FIELD6 STRING ,
REF_FIELD7 STRING ,
REF_FIELD8 STRING ,
REF_FIELD9 STRING ,
REF_FIELD10 STRING ,
CREATION_DATE_KEY DATE ,
CREATION_MONTH_KEY STRING ,
dl_update_timestamp timestamp ,            
is_deleted int,
dl_hash string,
dl_insert_pipeline_id string,
dl_insert_timestamp timestamp,
dl_update_pipeline_id string
)
USING DELTA
 PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/dim_custom_codes_dtl_master'

-- COMMAND ----------

DROP TABLE IF EXISTS ${ddl.silver_db}.fact_transportation_callcheck

-- COMMAND ----------

create external table ${ddl.silver_db}.fact_transportation_callcheck(
SOURCE_SYSTEM_KEY INT
,CALLCHECK_SDUK string
,dl_update_timestamp timestamp
,SourceName string
,CLIENT_KEY DECIMAL(18, 0)
,WAREHOUSE_KEY DECIMAL(18, 0)
,CARRIER_LOS_KEY DECIMAL(18, 0)
,ORIGIN_LOCATION_KEY DECIMAL(18, 0)
,DESTINATION_LOCATION_KEY DECIMAL(18, 0)
,UPS_ORDER_NUMBER string
,BatteryPercent INT
,LOAD_ID string
,ACTIVITYTYPE string
,ACTIVITYID string
,SUMMARY string
,CALLCHECK_PRIORITY string
,IS_REQUIRED string
,CALLCHECK_STATUS string
,ASSIGNEDTO string
,PLANNED_DATE TIMESTAMP
,UTC_PLANNED_DATE TIMESTAMP
,PERCENTAGECOMPLETE string
,COMPLETE_DATE TIMESTAMP
,UTC_COMPLETE_DATE TIMESTAMP
,STATUSDETAILTYPE string
,STATUSDETAIL string
,Latitude DECIMAL(18, 2)
,Longitude DECIMAL(18, 2)
,DeviceTagId string
,Humidity INT
,Light DECIMAL(18, 2)
,LocationMethod string
,IsMotionDetected boolean
,Pressure DECIMAL(18, 2)
,ADDRESSTYPE string
,ADDRESSISRESIDENTIAL string
,ADDRESSISPRIMARY string
,ADDRESSLOCATIONCODE string
,ADDRESSNAME string
,ADDRESSLINE1 string
,ADDRESSLINE2 string
,CITY string
,STATEPROVINCE string
,POSTALCODE string
,COUNTRYCODE string
,GEOLATDEGREES string
,GEOLATDIRECTION string
,GEOLONGDEGREES string
,GEOLONGDIRECTION string
,CONTACTNAME string
,TemperatureC DECIMAL(18, 2)
,TemperatureF DECIMAL(18, 2)
,IsButtonPushed boolean
,IsShockExceeded boolean
,CLIENT_SDUK string
,WAREHOUSE_SDUK string
,CARRIER_LOS_SDUK string
,ORIGIN_LOCATION_SDUK string
,DESTINATION_LOCATION_SDUK string
,ETL_INSERT_DATE TIMESTAMP
,ETL_UPDATE_DATE TIMESTAMP
,ETL_BATCH_NUMBER DECIMAL(18, 0)
,IS_TEMPERATURE string
,is_deleted int
,dl_hash string
,dl_file_name string
,dl_insert_pipeline_id string
,dl_insert_timestamp timestamp
,dl_update_pipeline_id string
,CREATION_DATE_KEY date
,CREATION_MONTH_KEY string
)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY,CREATION_MONTH_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_transportation_callcheck'

-- COMMAND ----------

-- Added for Mercurygate
ALTER TABLE ${ddl.silver_db}.fact_transportation_callcheck
ADD COLUMNS
(
  GeoLocation_DetailsType STRING AFTER IS_TEMPERATURE
);
ALTER TABLE ${ddl.silver_db}.fact_transportation_callcheck
ADD COLUMNS
(
  GEOLocation_Details STRING AFTER GeoLocation_DetailsType 
);
ALTER TABLE ${ddl.silver_db}.fact_transportation_callcheck
ADD COLUMNS
(
  CUSTOMER_ACCOUNT_SDUK STRING AFTER GEOLocation_Details 
);

-- COMMAND ----------

--Softeon Timezone Localization Changes
ALTER TABLE ${ddl.silver_db}.fact_transportation_callcheck
ADD COLUMNS
(
  TZ_OFFSET_PLANNED_DATE decimal(4,2),
  TZ_OFFSET_COMPLETE_DATE decimal(4,2)
)

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.fact_transportation_callcheck
ADD COLUMNS
(
  LOFST_PLANNED_DATE string,
  LOFST_COMPLETE_DATE string
);

-- COMMAND ----------

DROP TABLE IF EXISTS ${ddl.silver_db}.fact_transportation_references

-- COMMAND ----------

create external table ${ddl.silver_db}.fact_transportation_references(
 SOURCE_SYSTEM_KEY	int
,REFERENCE_SDUK	string
,CLIENT_KEY	int
,LOAD_ID	string
,UPS_ORDER_NUMBER	string
,CLIENT_SDUK	string
,SHIPUNIT_ID	string
,REFERENCE_TYPE	string
,REFERENCE_VALUE	string
,REFERENCE_LEVEL	string
,is_deleted	int
,dl_hash	string
,dl_file_name	string
,dl_insert_pipeline_id	string
,dl_insert_timestamp	timestamp
,dl_update_pipeline_id	string
,dl_update_timestamp	timestamp
,CREATION_DATE_KEY date
,CREATION_MONTH_KEY string
)
USING DELTA
PARTITIONED BY  (SOURCE_SYSTEM_KEY,CREATION_MONTH_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_transportation_references' 

-- COMMAND ----------

--Added for Mercuygate - Dechra changes
ALTER TABLE ${ddl.silver_db}.fact_transportation_references
ADD COLUMNS
(
  ATTRIBUTE4 STRING AFTER REFERENCE_LEVEL 
);
ALTER TABLE ${ddl.silver_db}.fact_transportation_references
ADD COLUMNS
(
  LEG STRING AFTER ATTRIBUTE4 
);

-- COMMAND ----------

-- Added for Mercurygate
drop table if exists ${ddl.silver_db}.fact_shipment_document_details

-- COMMAND ----------

-- Added for Mercurygate
create external table ${ddl.silver_db}.fact_shipment_document_details(
     SOURCE_SYSTEM_KEY	int
     ,SOURCE_NAME	string
     ,UPS_ORDER_NUMBER	string
     ,DOCUMENT_ID	string
     ,SOURCE_DOCUMENT_ID	string
     ,PACKAGE_ID	string
     ,LOAD_ID	string
     ,DOCUMENT_TYPE	string
     ,DOCUMENT_NAME	string
     ,DISPLAY_TYPE	string
     ,DOCUMENT_COMMENTS	string
     ,DOCUMENT_UNIQUE_NAME	string
     ,CREATEDBY	string
     ,CREATION_DATE	timestamp
     ,ODS_UPDATE_TS	timestamp
     ,DOCUMENT_DETAILS_SDUK	string
     ,CLIENT_SDUK	string
     ,CREATION_DATE_KEY string
     ,CREATION_MONTH_KEY string	
     ,is_deleted	int
     ,dl_hash	string
     ,dl_insert_pipeline_id	string
     ,dl_insert_timestamp	timestamp
     ,dl_update_pipeline_id	string
     ,dl_update_timestamp	timestamp
 )
USING DELTA
 PARTITIONED BY  (SOURCE_SYSTEM_KEY,CREATION_MONTH_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_shipment_document_details'

-- COMMAND ----------

--Added for Timezone Localization changes
ALTER TABLE ${ddl.silver_db}.fact_shipment_document_details ADD COLUMNS (
  UTC_CREATION_DATE timestamp,
  TZ_OFFSET_CREATION_DATE decimal(4,2),
  UTC_ODS_UPDATE_TS timestamp,
  TZ_OFFSET_ODS_UPDATE_TS decimal(4,2)
);

-- COMMAND ----------

-- Added for Mercurygate
drop table if exists ${ddl.silver_db}.fact_transport_details

-- COMMAND ----------

-- Added for Mercurygate
create external table ${ddl.silver_db}.fact_transport_details(
     SOURCE_SYSTEM_KEY	int
    ,UPS_ORDER_NUMBER	string
    ,WAREHOUSE_SDUK	string
    ,CLIENT_SDUK	string
    ,CLIENT_ASN	string
    ,LOAD_ID	string
    ,ITEM_ID	string
    ,ITEM_DESCRIPTION	string
    ,SEQUENCE	bigint
    ,CONTAINED_IN	string
    ,CLASS	string
    ,IS_HAZMAT	string
    ,ORDERED_QTY	bigint
    ,ORDERED_UOM	string
    ,PLANNED_QTY	bigint
    ,PLANNED_UOM	string
    ,ACTUAL_QTY	bigint
    ,ACTUAL_UOM	string
    ,PLANNED_WGT	string
    ,ACTUAL_WGT	string
    ,ITEM_DIMENSION	string
    ,COMMODITY	string
    ,DELIVERY_STATUS	string
    ,SHIPMENT_SDUK	string
    ,ITEM_SDUK	string
    ,ITEM_KEY	string
    ,TemperatureRange_Min	string
    ,TemperatureRange_Max	string
    ,TemperatureRange_UOM	string
    ,TemperatureRange_Code	string
    ,Planned_Weight_UOM	string
    ,Actual_Weight_UOM	string
    ,Dimension_UOM	string
    ,is_deleted	int
    ,dl_hash	string
    ,dl_insert_pipeline_id	string
    ,dl_insert_timestamp	timestamp
    ,dl_update_pipeline_id	string
   ,dl_update_timestamp	timestamp
)
USING DELTA
 PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_transport_details'

-- COMMAND ----------

-- Added for Mercurygate
drop table if exists ${ddl.silver_db}.fact_transportation_rates_charges

-- COMMAND ----------

-- Added for Mercurygate
create external table ${ddl.silver_db}.fact_transportation_rates_charges(
     SOURCE_SYSTEM_KEY	int
    ,LOAD_ID	string
    ,UPS_ORDER_NUMBER	string
    ,CLIENT_SDUK	string
    ,SEQUENCE_NUMBER	string
    ,CHARGE_TYPE	string
    ,RATE	string
    ,RATE_QUALIFER	string
    ,CHARGE	string
    ,CHARGE_DESCRIPTION	string
    ,CHARGE_LEVEL	string
    ,EDI_CODE	string
    ,FREIGHT_CLASS	string
    ,FAK_FREIGHT_CLASS	string
    ,CHARGE_SDUK	string
    ,CONTRACT_NAME	string
    ,CURRENCY_CODE	string
    ,INVOICE_NUMBER	string
    ,is_deleted	int
    ,dl_hash	string
    ,dl_insert_pipeline_id	string
    ,dl_insert_timestamp	timestamp
    ,dl_update_pipeline_id	string
    ,dl_update_timestamp	timestamp
)
USING DELTA
 PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '${ddl.splus_silver_tables}/fact_transportation_rates_charges'

-- COMMAND ----------

ALTER TABLE ${ddl.silver_db}.fact_transportation
ADD COLUMNS
(
 PROOF_DELIVERY_DEPT string,
 POD_DETAILS string
);

-- COMMAND ----------

ALTER TABLE ${ddl.silver_db}.dim_service
ADD COLUMNS
(
 ServiceType string
);

-- COMMAND ----------

--Added for Mercuygate - Dechra changes
ALTER TABLE ${ddl.silver_db}.fact_shipment
ADD COLUMNS
(
  ATTRIBUTE4 STRING AFTER ITEM_SCAN_CODE
);
ALTER TABLE ${ddl.silver_db}.fact_shipment
ADD COLUMNS
(
  LEG STRING AFTER ATTRIBUTE4 
);

-- COMMAND ----------

--Added for GWSHC 
alter table ${ddl.silver_db}.fact_order_line_details add columns
( 
SHIPPED_QUANTITY DECIMAL(9, 2)
)

-- COMMAND ----------

--Added for Timezone Localization changes
-- ALTER TABLE ${ddl.silver_db}.fact_inventory_adjustment ADD COLUMNS (
--   TZ_OFFSET_ADJUSTMENT_DATE decimal(4,2),
--   TZ_OFFSET_CREATE_TSTAMP decimal(4,2)
-- );

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.fact_cycle_count 
ADD COLUMNS 
(
  CYCLE_COUNT_SDUK string
  ,ITEM_KEY decimal(18,0)
  ,WAREHOUSE_KEY decimal(18,0)
  ,CLIENT_KEY decimal(18,0)
  ,CREATE_DATE_KEY int
  ,CREATE_TIME_KEY int
  ,is_deleted int
  ,dl_hash string

)

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
create external table sc360_silver_ps.fact_order_type(
SOURCE_SYSTEM_KEY int
,UPS_ORDER_NUMBER string
,GLD_ORDER_TYPE_CODE string
,ORDER_TYPE_SDUK string
,CUSTOMER_ACCOUNT_SDUK string
,CLIENT_KEY decimal(18,0)
,DML_DATE timestamp
,DML_DATE_KEY int
,is_deleted int
,dl_hash string
,dl_insert_pipeline_id string
,dl_insert_timestamp timestamp
,dl_update_pipeline_id string
,dl_update_timestamp timestamp
)
USING DELTA
 PARTITIONED BY  (SOURCE_SYSTEM_KEY)
LOCATION '/mnt/premium_storage/sc360/primary/sasc360/sc360/silver/fact_order_type'

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.fact_order_type 
ADD COLUMNS 
(
   DOM_ORDER_NUMBER string
)

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.fact_putaway
ADD COLUMNS
(
 ZONE_ID string
 ,DISPOSITION_CD string
 ,dl_hash string
 ,is_deleted int
);


-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.fact_replenishment 
ADD COLUMNS 
(
  dl_hash string
  ,MODIFY_DATE_KEY int
  ,ETL_OPS_DATE timestamp
  ,CREATE_DATE_KEY int
  ,WAREHOUSE_KEY decimal(18,0)
  ,CLIENT_KEY decimal(18,0)
  ,PICK_DATE_KEY int
  ,ITEM_KEY decimal(18,0)
)

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.flf_loc_cycle_count
ADD COLUMNS
(
  CREATE_DATE_KEY int
  ,dl_hash string
)

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.flf_loc_reserve_active 
ADD COLUMNS 
(
  CREATE_DATE_KEY int
  ,ETL_OPS_DATE timestamp
  ,is_deleted int
  ,dl_hash string
  ,CLIENT_SDUK string
  ,CLIENT_KEY decimal(18,0)
  ,WAREHOUSE_KEY decimal(18,0)
  ,MODIFY_DATE_KEY int
  ,COMPANY_NO string
)

-- COMMAND ----------

----------------  APR RELEASE PREMIUM STORAGE MIGRATION ----------------
ALTER TABLE sc360_silver_ps.ops_kpi_load 
ADD COLUMNS 
(
  dl_hash string
)
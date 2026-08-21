-- Databricks notebook source
-- MAGIC %md
-- MAGIC | Version | Date | UPS Id | Employee Name | Description |
-- MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
-- MAGIC | PS-0.1 | 2023-Sept-14 | GD000012780 | Nikhil Dhand | Premium storage master tables|

-- COMMAND ----------

-- MAGIC %run "../../includes/common_variables"

-- COMMAND ----------

-- MAGIC %python
-- MAGIC dbutils.widgets.dropdown('region', 'primary', ['primary', 'secondary'])
-- MAGIC region = dbutils.widgets.get('region')

-- COMMAND ----------

-- MAGIC %python
-- MAGIC print(metadata_db)
-- MAGIC print(static_tables.format(region=region))
-- MAGIC
-- MAGIC spark.conf.set("ddl.metadata_db", metadata_db)
-- MAGIC spark.conf.set("ddl.static_tables", static_tables.format(region=region))

-- COMMAND ----------

select '${ddl.metadata_db}','${ddl.static_tables}'

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.account_contact_map;

-- COMMAND ----------

create external table ${ddl.metadata_db}.account_contact_map(
  CONTACT_ID DOUBLE,
  COMPANY STRING,
  ADDRESS1 STRING,
  ADDRESS2 STRING,
  CITY STRING,
  PROVINCE_CD STRING,
  POSTAL_CD STRING,
  COUNTRY_CD STRING
) 

USING CSV OPTIONS (
  path "${ddl.static_tables}/account_contact_map",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.account_system;

-- COMMAND ----------

create external table ${ddl.metadata_db}.account_system(
  ACCOUNT_SYSTEM_ID STRING,
  ACCOUNT_ID STRING,
  SYSTEM_ID STRING,
  CLIENT_NUMBER STRING,
  ACCOUNT_NUMBER STRING,
  ACCOUNT_TYPE STRING,
  IS_ACTIVE BOOLEAN,
  SYSTEM_NAME STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/account_system",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.account_type_digital;

-- COMMAND ----------

create external table ${ddl.metadata_db}.account_type_digital(
  Account_ID STRING,
  Account_TYPE STRING,
  Account_Name STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/account_type_digital",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.dim_source_system;

-- COMMAND ----------

create external table ${ddl.metadata_db}.dim_source_system(
  SOURCE_SYSTEM_KEY INT,
  SOURCE_SYSTEM_NAME STRING,
  SOURCE_SYSTEM_GROUP STRING,
  DC_FSL_FLAG STRING,
  is_smallpack int
) USING CSV OPTIONS (
  path "${ddl.static_tables}/dim_source_system",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.facility_system;

-- COMMAND ----------

create external table if not exists ${ddl.metadata_db}.facility_system(
  FACILITY_SYSTEM_ID STRING,
  FACILITY_ID STRING,
  SYSTEM_ID STRING,
  FACILITY_CODE STRING,
  IS_ACTIVE BOOLEAN,
  SYSTEM_NAME STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/facility_system",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.local_courier_service;

-- COMMAND ----------

create external table ${ddl.metadata_db}.local_courier_service(
  ID INT,
  SOURCE_SYSTEM_KEY INT,
  SERVICE_NAME STRING,
  CARRIERNAME STRING,
  SERVICELEVELNAME STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/local_courier_service",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.map_carrierlevelofservice;

-- COMMAND ----------

create external table ${ddl.metadata_db}.map_carrierlevelofservice(
  SourceSystemName STRING,
  CarrierCode STRING,
  LevelOfService STRING,
  MasterCarrierCode STRING,
  MasterLevelOfServiceCode STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/map_carrierlevelofservice",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.map_dp_serviceline_key;

-- COMMAND ----------

create external table ${ddl.metadata_db}.map_dp_serviceline_key(
  account_id STRING,
  dp_serviceline_key STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/map_dp_serviceline_key",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.map_milestone_activity;

-- COMMAND ----------

create external table ${ddl.metadata_db}.map_milestone_activity(
  MilestoneId INT,
  MilestoneName STRING,
  ActivityId INT,
  ActivityName STRING,
  ActivityCode STRING,
  Milestone_Completion_Flag STRING,
  SOURCE_SYSTEM_KEY int,
  SourceActivityName STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/map_milestone_activity",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.map_ordersearchstatus;

-- COMMAND ----------

create external table ${ddl.metadata_db}.map_ordersearchstatus(
  SourceSystemName STRING,
  OrderStatusName STRING,
  OrderStatusCode STRING,
  SOURCE_SYSTEM_KEY INT
) USING CSV OPTIONS (
  path "${ddl.static_tables}/map_ordersearchstatus",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.map_temperature_range_details;

-- COMMAND ----------

create external table ${ddl.metadata_db}.map_temperature_range_details(
  CarrierCode STRING,
  LevelOfService STRING,
  TemperatureThreshold STRING,
  TemperatureRange_Min STRING,
  TemperatureRange_Max STRING,
  TemperatureRange_UOM STRING,
  ETL_INSERT_DATE TIMESTAMP,
  ETL_UPDATE_DATE TIMESTAMP
) USING CSV OPTIONS (
  path "${ddl.static_tables}/map_temperature_range_details",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.map_time_zone;

-- COMMAND ----------

create external table ${ddl.metadata_db}.map_time_zone(
  TIME_ZONE_ID STRING,
  MAPPED_TIME_ZONE_NM STRING,
  FORMAT STRING,
  OFFSET STRING,
  MAPPED_TIME_ZONE_NM_SQL STRING,
  DAY_NIGHT_FLAG STRING,
  DAY_NIGHT_ZONE_NM_SQL STRING,
  TIME_ZONE_NM STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/map_time_zone",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.map_transactiontype_milestone;

-- COMMAND ----------

create external table ${ddl.metadata_db}.map_transactiontype_milestone(
  TransactionTypeId INT,
  TransactionTypeName STRING,
  MilestoneId INT,
  MilestoneName STRING,
  MilestoneOrder INT,
  Is_Managed INT,
  Is_Inbound INT,
  Is_International INT,
  SOURCE_SYSTEM_KEY INT,
  IS_FTZ INT
) USING CSV OPTIONS (
  path "${ddl.static_tables}/map_transactiontype_milestone",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.master_carrierlevelofservice;

-- COMMAND ----------

create external table ${ddl.metadata_db}.master_carrierlevelofservice(
  ID INT,
  CarrierType STRING,
  ShipmentOriginCountryCode STRING,
  CarrierName STRING,
  CarrierCode STRING,
  ServiceLevelCode STRING,
  ServiceLevelName STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/master_carrierlevelofservice",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.wh_wip_mapping_activity;

-- COMMAND ----------

create external table ${ddl.metadata_db}.wh_wip_mapping_activity(
  Type STRING,
  MilestoneName STRING,
  ActivityName STRING,
  ActivityCode STRING,
  WIP_ActivityName STRING,
  SOURCE_SYSTEM_KEY INT,
  WIPActivityOrderId INT
) USING CSV OPTIONS (
  path "${ddl.static_tables}/wh_wip_mapping_activity",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.info_schema_splus;

-- COMMAND ----------

create external table ${ddl.metadata_db}.info_schema_splus(
  table_name string,
  col_name string,
  data_type string,
  table_name_striim string,
  extra_col string,
  pk string,
  target_schema_seq int,
  striim_table string
) USING CSV OPTIONS (
  path "${ddl.static_tables}/info_schema_splus",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.reason_master;

-- COMMAND ----------

create external table ${ddl.metadata_db}.reason_master(
  ReasonCode STRING,
  ReasonDescription STRING,
  ETL_UPDATE_DATE TIMESTAMP,
  ETL_INSERT_DATE TIMESTAMP
) USING CSV OPTIONS (
  path "${ddl.static_tables}/reason_master",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.status_master;

-- COMMAND ----------

create external table ${ddl.metadata_db}.status_master(
  SerialNo INT,
  OWNING_ENTERPRISE STRING,
  CODE_TABLE_NAME STRING,
  CODE STRING,
  DESCRIPTION STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/status_master",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.customer_parent_master;

-- COMMAND ----------

create external table ${ddl.metadata_db}.customer_parent_master(
  ID INT,
  Customer_AccountNumber STRING,
  Customer_Description STRING,
  Customer_AccountName STRING,
  Customer_Parent STRING,
  Customer_Type STRING,
  Account_Number STRING,
  ClientID STRING,
  ETL_UPDATE_DATE TIMESTAMP,
  ETL_INSERT_DATE TIMESTAMP
) USING CSV OPTIONS (
  path "${ddl.static_tables}/customer_parent_master",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.ftz_account_mapping;

-- COMMAND ----------

create external table ${ddl.metadata_db}.ftz_account_mapping(
  ID INT,
  FTZ_Account_Name STRING,
  Digital_Account_Name STRING,
  Source_System_Key INT,
  Source_System_Name STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/ftz_account_mapping",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.account_master;

-- COMMAND ----------

create external table ${ddl.metadata_db}.account_master(
  CustomerAccountNumber STRING,
  OnAsset STRING,
  UPS_WMS_SOURCE_SYSTEM_KEY STRING
) USING CSV OPTIONS (
  path "${ddl.static_tables}/account_master",
  header "true"
);

-- COMMAND ----------

drop table if exists ${ddl.metadata_db}.service_type;

-- COMMAND ----------

CREATE TABLE ${ddl.metadata_db}.service_type (
  ServiceName STRING,
  ServiceType STRING,
  CreatedBy STRING,
  ModifiedBy STRING,
  CreatedDate TIMESTAMP,
  ModifiedDate TIMESTAMP,
  IsActive INT)
USING CSV
OPTIONS (
  'header' = 'true')
LOCATION '${ddl.static_tables}/service_type';

-- COMMAND ----------


CREATE TABLE ${ddl.metadata_db}.mailinnovations_event_codes (
Symphony_Milestone string,
ServiceGroup_Name string,
EventDataSource_Name string,
EventType string,
CRD_Event_Code string,
Short_Description string,
Ups_Com_Display string,
Event_Status string,
STC string,
PV string
)
USING CSV
OPTIONS (
  'header' = 'true')
LOCATION '${ddl.static_tables}/mailinnovations_event_codes/mailinnovations_event_codes.csv';

-- COMMAND ----------

CREATE EXTERNAL TABLE ${ddl.metadata_db}.mailinnovations_customer_info (
CustomerID string,
CustomerName string,
PUCity string,
PUState string,
PUZip string,
InvoiceAddress1 string,
InvoiceAddress2 string,
InvoiceCity string,
InvoiceState string,
InvoiceZip string,
ContactEmail string,
PCTitle string,
PCFirstName string,
PCLastName string,
PCPhone string,
PCExt string,
PCAddress1 string,
PCAddress2 string,
PCCity string,
PCState string,
PCZip string,
AcctFirstName string,
AcctLastName string,
AcctPhone string,
AcctExt string,
ShipFirstName string,
ShipLastName string,
ShipPhone string,
SICCode string,
StartDate string
)
USING CSV
OPTIONS (
  'header' = 'true')
LOCATION '${ddl.static_tables}/mailinnovations_customer_info/mailinnovations_customer_info.csv';

-- COMMAND ----------

CREATE EXTERNAL TABLE ${ddl.metadata_db}.map_multileg_customer (
SOURCE_SYSTEM_KEY integer,
CustomerName string,
CustomerAccountNumber string,
is_Multileg string
)
USING CSV
OPTIONS (header "true", encoding "UTF-8")
LOCATION '${ddl.static_tables}/map_multileg_customer/map_multileg_customer.csv'

-- COMMAND ----------

CREATE TABLE ${ddl.metadata_db}.state_timezone
 (
  COUNTRY_CD STRING,   
  STATE_CD   STRING,
  STATE_NM  STRING,   
  STATE_TZ STRING,   
  NORMAL_OFFSET  DECIMAL(3,1), 
  NORMAL_OFFSET_STR STRING, 
  DST_OFFSET DECIMAL(3,1),
  DST_OFFSET_STR STRING,
  dl_insert_timestamp TIMESTAMP, 
  dl_update_timestamp TIMESTAMP, 
  created_by STRING, 
  updated_by STRING  
 )
USING delta
LOCATION '${ddl.static_tables}/state_timezone'
TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.minReaderVersion' = '2',
  'delta.minWriterVersion' = '5')
-- Databricks notebook source
-- MAGIC %md
-- MAGIC

-- COMMAND ----------

create table if not exists
sc360_uat.db_support.map_carrierlevelofservice
using delta
cluster by (
  MasterCarrierCode,
  MasterLevelOfServiceCode,
  SourceSystemName
)
tblproperties(
  'delta.enableRowTracking' = true,
  'delta.enableChangeDataFeed' = true,
  'delta.enableDeletionVectors' = true
)
as select * from sc360_uat.sc360_metadata_ps.map_carrierlevelofservice;

-- COMMAND ----------

create table if not exists
sc360_uat.db_support.master_carrierlevelofservice
using delta
cluster by (
  CarrierCode,
  ServiceLevelCode
)
tblproperties(
  'delta.enableRowTracking' = true,
  'delta.enableChangeDataFeed' = true,
  'delta.enableDeletionVectors' = true
)
as select * from sc360_uat.sc360_metadata_ps.master_carrierlevelofservice;

-- COMMAND ----------

create table if not exists
sc360_uat.db_support.splus_nj_enterprise_contact
using delta
cluster by (
  CONTACT_ID,
  CREATED_DTM
)
tblproperties(
  'delta.enableRowTracking' = true,
  'delta.enableChangeDataFeed' = true,
  'delta.enableDeletionVectors' = true
)
as select * from sc360_uat.sc360_bronze_ps.splus_nj_enterprise_contact;

-- COMMAND ----------

optimize sc360_uat.db_support.splus_nj_enterprise_contact full;

-- COMMAND ----------

create table if not exists
sc360_uat.db_support.splus_nj_enterprise_vendor
using delta
cluster by (
  VENDOR_ID,
  VENDOR_TYPE_CD
)
tblproperties(
  'delta.enableRowTracking' = true,
  'delta.enableChangeDataFeed' = true,
  'delta.enableDeletionVectors' = true
)
as select * from sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor;

-- COMMAND ----------

create table if not exists
sc360_uat.db_support.splus_nj_enterprise_vendor_service
using delta
cluster by (
  VENDOR_ID,
  EXTERNAL_VENDOR_SERVICE_CD,
  SERVICE_ID
)
tblproperties(
  'delta.enableRowTracking' = true,
  'delta.enableChangeDataFeed' = true,
  'delta.enableDeletionVectors' = true
)
as select * from sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor_service;

-- COMMAND ----------

create table if not exists
sc360_uat.db_support.splus_nj_enterprise_vendor_type
using delta
tblproperties(
  'delta.enableRowTracking' = true,
  'delta.enableChangeDataFeed' = true,
  'delta.enableDeletionVectors' = true
)
as select * from sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor_type;

-- COMMAND ----------

create table if not exists
sc360_uat.db_support.splus_nj_route_service_provider_service
using delta
tblproperties(
  'delta.enableRowTracking' = true,
  'delta.enableChangeDataFeed' = true,
  'delta.enableDeletionVectors' = true
)
as select * from sc360_uat.sc360_bronze_ps.splus_nj_route_service_provider_service;

-- COMMAND ----------

create table if not exists
sc360_uat.db_support.splus_nj_enterprise_warehouse
using delta
cluster by (
  warehouse_id,
  contact_id
)
tblproperties(
  'delta.enableRowTracking' = true,
  'delta.enableChangeDataFeed' = true,
  'delta.enableDeletionVectors' = true
)
as select * from sc360_uat.sc360_bronze_ps.splus_nj_enterprise_warehouse;
analyze table sc360_uat.db_support.splus_nj_enterprise_warehouse compute statistics for columns warehouse_id, contact_id;

-- COMMAND ----------

optimize sc360_uat.sc360_bronze_ps.splus_spldat_spl_internal_asn_intrans;

-- COMMAND ----------

drop table sc360_uat.db_support.dim_customer
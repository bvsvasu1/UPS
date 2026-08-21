# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780 </br>
# MAGIC version 1.1 Manimegalai Selvaraj As part of UPSGLD-22357 changelog -- Replaced TD.UTC_INBND_LINE_CREATION_DATE to TD.UTC_IL_FIRST_RCVD_DATE for the Alias "CreationDateTime_rcpt" to populate in Inbound_Line.
# MAGIC <br> v1.2 : Load Splus Transport only data -- CTS-Data
# MAGIC <br> v1.3 : added warehousecode in view as well as in select clause
# MAGIC <br> v1.5 : added softeon specific changes for apac,eu,swaroski and birkstone   - Sanjiv (cw000003530)
# MAGIC <br> c1.0 : Kandregula Sagar As part of CL UPSGLD-26667 added OrderCancelledFlag and OrderLineCancelledFlag </br>
# MAGIC <br> T1.1 : SOFTON DOM Changes -- Dipen Shah (GW000004439)
# MAGIC <br> c2.0 : SOFTEON POSTSALES -- Ruby
# MAGIC <br> c3.0 : Additional Partition key Source system key
# MAGIC <br> T1.2 : Parameterizing data - Ruby
# MAGIC <br> T2.0 : Adding customer sduk to handle missing records when same order# is used with multiple customer in same system
# MAGIC <br> T3.0 : MGate Changes -- Dipen Shah
# MAGIC <br> c4.0 : Added ShippedQuantity in Orderlinedetail Column
# MAGIC <br> c5.0 : Replace FacilityId with SourceSystemKey
# MAGIC <br> c5.1 : Added offset value timezone cw000001913
# MAGIC <br> c5.2 : Changed the mapping for creationdatetime_rcpt field
# MAGIC <br> c5.3 : Added AccountRegion,AccountType,AccountName & AccountNumber for customer onboarding
# MAGIC <br> c5.4 : Added servicetype and carriertype
# MAGIC <br> c5.5 : Added carrier/service (nvl_servicelevel)
# MAGIC <br> c5.6 : logic changes made to populate Non ASN - Bug fix 161114
# MAGIC <br> c5.7 : Added new logic changes for hwm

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

# DBTITLE 1,Parameters
"""
Global Parameters
"""

dbutils.widgets.text("summary_order_lines_override_hwm", "","")
dbutils.widgets.get("summary_order_lines_override_hwm")
override_hwm = getArgument("summary_order_lines_override_hwm").strip()
logger.debug("summary_order_lines_override_hwm: " + override_hwm)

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

##hwm changes added c5.7 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c5.7 --end 

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
--CREATE
--	OR replace TEMP VIEW delta AS
with cte as (
SELECT source_system_key,ups_order_number,CLIENT_SDUK --T2.0
FROM {fact_order}
WHERE source_system_key in {source_system_key} and dl_update_timestamp >= '{hwm}'

UNION

SELECT source_system_key,ups_order_number,CLIENT_SDUK -- T2.0
FROM {fact_order_line}
WHERE source_system_key in {source_system_key} and dl_update_timestamp >= '{hwm}'

UNION

SELECT FTOL.source_system_key,ups_order_number,CLIENT_SDUK -- T2.0
FROM {fact_order_line} FTOL
INNER JOIN {dim_item} IM ON (
		FTOL.ITEM_SDUK = IM.ITEM_SDUK
		AND FTOL.SOURCE_SYSTEM_KEY = IM.SOURCE_SYSTEM_KEY
		)
WHERE IM.source_system_key in {source_system_key} and IM.dl_update_timestamp >= '{hwm}'

UNION

SELECT source_system_key,SOURCE_INBOUND_HEADER_NUMBER AS ups_order_number,CLIENT_SDUK -- T2.0
FROM {fact_inbound_line} FIL
WHERE source_system_key in {source_system_key} and dl_update_timestamp > '{hwm}'

UNION

SELECT source_system_key,ASN_HEADER_NUMBER AS ups_order_number,CLIENT_SDUK -- T2.0
FROM {fact_inbound_line} FIL
WHERE source_system_key in {source_system_key} and dl_update_timestamp > '{hwm}'

UNION

SELECT source_system_key,ups_order_number,CLIENT_SDUK -- T2.0
FROM {fact_order_line_details}
WHERE source_system_key in {source_system_key} and dl_update_timestamp >= '{hwm}'
)
                select d.* from cte d
                inner join {fact_order} fo ON fo.ups_order_number = d.ups_order_number and fo.source_system_key in {source_system_key}
                where fo.onboarded_customer_flag=1 and fo.ORDER_PLACED_DATE > current_date() - {days_back}                
                and d.source_system_key in {source_system_key}
                AND NOT (
                NVL(fo.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
                AND fo.SOURCE_SYSTEM_KEY = 1002
                AND fo.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.0
                )
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key ))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 0,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
                select distinct o.Source_system_key, o.Source_system_key as sourcesystemkey,o.CREATION_MONTH_KEY,O.CREATION_DATE_KEY
                FROM {fact_order} o --c3.0
                join delta d on o.source_system_key = d.source_system_key and o.ups_order_Number = d.ups_order_Number
                where (o.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
                or
                case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  o.ORDER_PLACED_DATE is null end )
                and o.dl_update_timestamp > '{hwm}'      --T1.2   
                and o.Source_system_key in {source_system_key}  --T5.0
                union
                
                select distinct o.Source_system_key, o.Source_system_key as sourcesystemkey,o.CREATION_MONTH_KEY,O.CREATION_DATE_KEY
                FROM {fact_inbound_line} o --c3.0
                WHERE o.SOURCE_SYSTEM_KEY = 1002
                    AND o.ASN_HEADER_NUMBER IS NULL
                    AND o.UTC_INBND_HDR_CREATION_DATE BETWEEN date_sub(current_timestamp, {days_back})
                        AND current_timestamp
                    AND o.dl_update_timestamp > '{hwm}'
                    and o.Source_system_key in {source_system_key} 
                --End of T1.2
 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q1 - fact_order_tv
def get_query_q1(hwm,days_back,part_key, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
CREATE OR REPLACE TEMP VIEW splus_fact_order_tv
--CREATE  TABLE splus_fact_order_tv
AS (
SELECT  FTO.cust_GLD_ACCOUNT_MAPPED_KEY 
        ,FTO.CLIENT_SDUK --T2.0                 
		,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY
		,FTO.cust_DP_SERVICELINE_KEY
		,FTO.UPS_ORDER_NUMBER 
		,FTO.CUSTOMER_ORDER_NUMBER 
		,FTO.CARRIER_CARRIER_CODE 
		,FTO.SOURCE_SYSTEM_KEY 
		,FTO.order_sduk 
		,FTO.warehosue_CITY
		,FTO.warehosue_COUNTRY
		,FTO.warehosue_WAREHOUSE_CODE
		,FTO.IS_MANAGED
		,FTO.dl_update_timestamp
		,FTO.IS_INBOUND
		,FTO.SOURCE_SYSTEM_NAME
		,FTO.ORDER_PLACED_DATE
		,FTO.UTC_ORDER_PLACED_DATE	--C5.1
		,FTO.TZ_OFFSET_ORDER_PLACED_DATE	--C5.1
		,FTO.ORIGIN_TIME_ZONE
		,FTO.ORDER_SHIPPED_DATE
		,FTO.UTC_ORDER_SHIPPED_DATE	--C5.1
		,FTO.TZ_OFFSET_ORDER_SHIPPED_DATE	--C5.1
		,FTO.IS_ASN
		,case when FTO.ORDER_PLACED_DATE is null then 1 else FTO.is_deleted end as is_deleted
        ,FTO.CREATION_DATE_KEY
        ,FTO.CREATION_MONTH_KEY
        ,case when FTO.source_system_key = 1002 and FTO.is_inbound = 1 then row_number() over(partition by FTO.ups_order_number order by FTO.dl_update_timestamp desc) else 0 end rn 
        ,FTO.ORDER_CANCELLED_FLAG --c1.0
		,FTO.cust_COUNTRY as AccountRegion     ---c5.3
		,FTO.cust_ACCOUNT_TYPE as AccountType ---c5.3
  		,FTO.cust_CUSTOMER_ACCOUNT_NAME as AccountName    ---c5.3
		,FTO.cust_EXT_CUSTOMER_ACCOUNT_NUMBER as AccountNumber ---c5.3
		,trim(upper(nvl(FTO.service_SERVICE_NAME, 'UNASSIGNED'))) AS Nvl_ServiceMode -- c5.4
		,trim(upper(nvl(CASE WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
											 WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN FTO.local_CARRIERNAME
												ELSE FTO.CARRIER_CARRIER_NAME
									END, 'UNASSIGNED'))) AS Nvl_shipmentCarrier --c5.4
		,trim(upper(nvl(CASE 
					WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
						THEN FTO.service_SERVICE_NAME
					WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
						THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
					ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
					END, 'NOSERVICE'))) AS Nvl_Servicelevel --c5.5
FROM {fact_order} FTO
	INNER JOIN delta FTV ON FTO.{part_key} FTO.source_system_key = FTV.source_system_key and  FTO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER
	and (FTO.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FTO.ORDER_PLACED_DATE is null end
         )
 where FTO.onboarded_customer_flag = 1
            AND NOT (
            NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
            AND FTO.SOURCE_SYSTEM_KEY = 1002
            AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.2
            )
           and FTO.SOURCE_SYSTEM_KEY in {source_system_key}  --T1.2                        
)    
    
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key, source_system_key= source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q2 - digital_summary_order_lines_tv
def get_query_q2(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
CREATE OR REPLACE TEMP VIEW splus_digital_summary_order_lines_tv
--CREATE TABLE splus_digital_summary_order_lines_tv
AS (
	SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AS AccountId 
        ,FTO.CLIENT_SDUK --T2.0                   
		,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId 
		,CAST(NULL AS VARCHAR(10)) AS DP_SERVICELINE_KEY
		,CAST(NULL AS VARCHAR(10)) AS DP_ORGENTITY_KEY
		,FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
		,FTO.CUSTOMER_ORDER_NUMBER AS OrderNumber
		,cast(FTOL.UPS_ORDER_LINE_NUMBER AS string) AS LineNUmber
		,IM.PART_NUMBER AS SKU
		,IM.PART_DESCRIPTION AS SKUDescription
		,lower(IM.ITEM_DIMENSIONS) as SKUDimensions -- CHANGED AS PART OF DEFECT UPSGLD-23666
        --, case when FTO.source_system_name like '%SOFTEON%' then concat(CAST(IM.ITEM_LENGTH as VARCHAR(100)),'*',CAST(IM.ITEM_WIDTH as VARCHAR(100)),'*',CAST(IM.ITEM_HEIGHT as VARCHAR(100) )) else lower(IM.ITEM_DIMENSIONS) end as SKUDimensions --v1.5
		,IM.ITEM_WEIGHT AS SKUWeight
		,FTOL.ORDER_LINE_QUANTITY AS SKUQuantity
		,FTOL.SHIPPED_QUANTITY AS SKUShippedQuantity
		,FTO.CARRIER_CARRIER_CODE AS CarrierCode
		,'' AS TrackingNo
		,FTO.SOURCE_SYSTEM_KEY AS SourceSystemKey
		,IM.ITEM_DIMENSIONS_UOM AS SKUDimensions_UOM
		,IM.ITEM_WEIGHT_UOM AS SKUWeight_UOM
		,FTOL.OL_CANCELLED_DATE AS ShipmentLineCanceledDate
		,FTOL.UTC_OL_CANCELLED_DATE AS UTC_ShipmentLineCanceledDate 	--C5.1
		,FTOL.TZ_OFFSET_OL_CANCELLED_DATE AS TZ_OFFSET_ShipmentLineCanceledDate		--C5.1
		,FTOL.CANCEL_REASON AS ShipmentLineCanceledReason
        ,nvl(FTOL.ORDER_LINE_CANCELLED_FLAG, 'N') AS Nvl_OrderLineCancelledFlag --c1.0
		,FTOL.UPS_ORDER_LINE_REF_VALUE_1 AS LineRefVal1
		,FTOL.UPS_ORDER_LINE_REF_VALUE_2 AS LineRefVal2
		,FTOL.UPS_ORDER_LINE_REF_VALUE_3 AS LineRefVal3
		,FTOL.UPS_ORDER_LINE_REF_VALUE_4 AS LineRefVal4
		,FTOL.UPS_ORDER_LINE_REF_VALUE_5 AS LineRefVal5
		,FTO.order_sduk AS order_sduk
		,FTOL.ORDER_LINE_SDUK AS ORDER_LINE_SDUK
		,FTO.warehosue_CITY
		,FTO.warehosue_COUNTRY
        ,FTO.warehosue_WAREHOUSE_CODE --v1.3
		,greatest((case when FTO.rn > 1 then 1 else FTO.is_deleted end),FTOL.is_deleted) as is_deleted
        ,FTO.CREATION_DATE_KEY
        ,FTO.CREATION_MONTH_KEY
        ,nvl(FTO.ORDER_CANCELLED_FLAG, 'N') Nvl_OrderCancelledFlag --c1.0
		,FTO.AccountRegion     ---c5.3
		,FTO.AccountType    ---c5.3
  		,FTO.AccountName    ---c5.3
		,FTO.AccountNumber ---c5.3
		,FTO.Nvl_ServiceMode ---c5.4
  		,FTO.Nvl_shipmentCarrier ---c5.4
		,FTO.Nvl_Servicelevel --c5.5
	FROM splus_fact_order_tv FTO
	INNER JOIN {fact_order_line} FTOL ON 
			FTOL.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
			AND FTOL.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
	INNER JOIN {dim_item} IM ON (
			FTOL.ITEM_SDUK = IM.ITEM_SDUK
			AND FTOL.SOURCE_SYSTEM_KEY = IM.SOURCE_SYSTEM_KEY
			)
	where FTO.SOURCE_SYSTEM_KEY in {source_system_key}  --T1.2
		and FTOL.SOURCE_SYSTEM_KEY in {source_system_key} --T5.0
		and IM.SOURCE_SYSTEM_KEY in {source_system_key} --T5.0
	)    
    
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q3 - fact_order_line_details_stg
def get_query_q3(hwm,days_back,part_key, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    
 CREATE OR REPLACE TEMP VIEW splus_fact_order_line_details_stg as (
 --CREATE TABLE splus_fact_order_line_details_stg as (
    select FOLD.SOURCE_SYSTEM_KEY,
            FOLD.ORDER_LINE_DETAILS_SDUK,
            FOLD.dl_update_timestamp,
            FOLD.UPS_ORDER_NUMBER,
            FOLD.UPS_ORDER_LINE_NUMBER,
            FOLD.UPS_ORDER_LINE_DETAIL_NUMBER,
            FOLD.VENDOR_SERIAL_NUMBER,
            FOLD.VENDOR_LOT_NUMBER,
            FOLD.LPN_NUMBER,
            FOLD.DISPOSITION_VALUE,
            ITM.PART_NUMBER AS ItemNumber,
            FOLD.ORDER_LINE_SDUK,
            FOLD.CLIENT_SDUK,
            FOLD.WAREHOUSE_SDUK,
            FOLD.ITEM_SDUK,
            FOLD.IS_INBOUND,
            FOLD.SHELF_LIFE,
            FOLD.EXPIRATION_DATE,
            FOLD.PRODUCT_STATUS,
            FOLD.STORAGE_TYPE,
            FOLD.UTC_EXPIRATION_DATE,
			FOLD.TZ_OFFSET_EXPIRATION_DATE,	--C5.1
            FOLD.LOFST_EXPIRATION_DATE,
            FOLD.HOLD_CODE,
            FOLD.RECEIPT_NUMBER,
            FOLD.is_deleted,
			FOLD.SHIPPED_QUANTITY --c4.0
        FROM {fact_order_line_details} FOLD
        INNER JOIN delta FTV ON  FOLD.source_system_key = FTV.source_system_key and  FOLD.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER
         LEFT JOIN {dim_item}  ITM      ON FOLD.ITEM_SDUK=ITM.ITEM_KEY
         AND FOLD.SOURCE_SYSTEM_KEY=ITM.SOURCE_SYSTEM_KEY                                                       
         where FOLD.is_deleted = 0
         and FOLD.SOURCE_SYSTEM_KEY in {source_system_key} --T1.2
    )   
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q4 - var_inbound_tv_fix
def get_query_q4(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
  CREATE OR REPLACE TEMP VIEW splus_var_inbound_tv_fix
  --CREATE TABLE splus_var_inbound_tv_fix
AS (
	SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
        ,FTO.CLIENT_SDUK -- T2.0          
		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY
		,cast(NULL as STRING) AS DP_ORGENTITY_KEY
		,UPPER(FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY) FacilityId
		,FTO.warehosue_WAREHOUSE_CODE FacilityCode
		,FTO.UPS_ORDER_NUMBER
		,FTO.CUSTOMER_ORDER_NUMBER ClientASNNumber
		,FTO.UPS_ORDER_NUMBER UPSASNNumber
		,FTO.SOURCE_SYSTEM_KEY AS ASN_SOURCE_SYSTEM_KEY
		,FTO.SOURCE_SYSTEM_KEY
		,FTO.IS_MANAGED
		,FTO.ORDER_SDUK
		,case when FTO.rn > 1 then 1 else FTO.is_deleted end is_deleted
		,FTO.CREATION_DATE_KEY
		,FTO.CREATION_MONTH_KEY
		,FTO.AccountRegion     ---c5.3
		,FTO.AccountType --c5.3
  		,FTO.AccountName     --c5.3
		,FTO.AccountNumber --c5.3
		,FTO.Nvl_ServiceMode ---c5.4
  		,FTO.Nvl_shipmentCarrier ---c5.4
		,FTO.Nvl_Servicelevel --c5.5
	FROM splus_fact_order_tv FTO
	WHERE FTO.IS_INBOUND = 1
		AND FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY IS NOT NULL
		AND FTO.SOURCE_SYSTEM_KEY in {source_system_key}  --T1.2
	)
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q5 - var_inbound_line_tv_1
def get_query_q5(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    
   CREATE OR REPLACE TEMP VIEW splus_var_inbound_line_tv_1
  -- CREATE TABLE splus_var_inbound_line_tv_1
AS (
	SELECT INB.ORDER_SDUK || '|' || nvl(FIL.inbound_line_sduk, '') AS SDUK
        ,INB.CLIENT_SDUK -- T2.0                  
		,INB.AccountId
		,INB.DP_SERVICELINE_KEY
		,INB.DP_ORGENTITY_KEY
		,INB.FacilityId
		,INB.FacilityCode
		,INB.UPS_ORDER_NUMBER
		,INB.ClientASNNumber
		,INB.SOURCE_SYSTEM_KEY
		,INB.IS_MANAGED
		,INB.UPSASNNumber
		,INB.ASN_SOURCE_SYSTEM_KEY
		,FIL.ITEM_KEY
		,FIL.RCPT_HEADER_NUMBER
		,FIL.RCPT_LINE_NUMBER
		,FIL.INBND_LINE_SHIPPED_QTY
		,FIL.INBND_LINE_RECEIVED_QTY
		,FIL.INBND_HDR_CREATION_DATE
		,FIL.UTC_INBND_HDR_CREATION_DATE	--C5.1
		,FIL.TZ_OFFSET_INBND_HDR_CREATION_DATE	--C5.1
		,FIL.INBND_LINE_CREATION_DATE --c5.2
		,FIL.UTC_INBND_LINE_CREATION_DATE
        ,FIL.TZ_OFFSET_INBND_LINE_CREATION_DATE	--C5.1
		,FIL.IL_FIRST_RCVD_DATE --c5.2
        ,FIL.UTC_IL_FIRST_RCVD_DATE --added as part of version 1.1
		,FIL.TZ_OFFSET_IL_FIRST_RCVD_DATE	--C5.1
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_2
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_10
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_11
		,FIL.PO_HEADER_NUMBER
		,CAST(NULL AS DATE) AS IL_LAST_PUTAWAY_DATE
		,CAST(NULL AS STRING ) AS CASES
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_1
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_3
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_4
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_5
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_6
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_7
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_8
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_9
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_12
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_13
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_14
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_15
		,FIL.SOURCE_INBOUND_LINE_NUMBER AS LineNumber
		,greatest(INB.is_deleted, FIL.is_deleted) is_deleted
		,INB.CREATION_DATE_KEY
        ,INB.CREATION_MONTH_KEY
		,INB.AccountRegion     ---c5.3
		,INB.AccountType ---c5.3
  		,INB.AccountName     ---c5.3
		,INB.AccountNumber ---c5.3
		,INB.Nvl_ServiceMode ---c5.4
  		,INB.Nvl_shipmentCarrier ---c5.4
		,INB.Nvl_Servicelevel --c5.5
        ,case when INB.source_system_key = 1002 then row_number() over(partition by INB.SOURCE_SYSTEM_KEY,INB.ORDER_SDUK || '|' || nvl(FIL.inbound_line_sduk, '') order by INB.CREATION_DATE_KEY desc) else 0 end rn
	FROM splus_var_inbound_tv_fix INB
	LEFT JOIN {fact_inbound_line} FIL ON FIL.ASN_HEADER_NUMBER = INB.UPSASNNumber
		AND FIL.SOURCE_SYSTEM_KEY = INB.ASN_SOURCE_SYSTEM_KEY
	WHERE INB.SOURCE_SYSTEM_KEY = 1002 )  --T1.2
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q6 - var_inbound_line_tv_2
def get_query_q6(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    CREATE OR REPLACE TEMP VIEW splus_var_inbound_line_tv_2
   -- CREATE TABLE splus_var_inbound_line_tv_2
AS (
   SELECT FIL.inbound_line_sduk AS SDUK
        ,FIL.CLIENT_SDUK -- T2.0                  
		,C.GLD_ACCOUNT_MAPPED_KEY AccountId
		,C.DP_SERVICELINE_KEY
		,CAST(NULL AS STRING ) AS DP_ORGENTITY_KEY
		,UPPER(W.GLD_WAREHOUSE_MAPPED_KEY) FacilityId
		,W.WAREHOUSE_CODE AS FacilityCode
		,CAST(NULL AS STRING ) AS UPS_ORDER_NUMBER
		,CAST(NULL AS STRING ) AS ClientASNNumber
		,FIL.SOURCE_SYSTEM_KEY
		,CAST(NULL AS INT ) AS IS_MANAGED
		,FIL.ASN_HEADER_NUMBER AS UPSASNNumber
		,FIL.SOURCE_SYSTEM_KEY AS ASN_SOURCE_SYSTEM_KEY
		,FIL.ITEM_KEY
		,FIL.RCPT_HEADER_NUMBER
		,FIL.RCPT_LINE_NUMBER
		,FIL.INBND_LINE_SHIPPED_QTY
		,FIL.INBND_LINE_RECEIVED_QTY
		,FIL.INBND_HDR_CREATION_DATE
		,FIL.UTC_INBND_HDR_CREATION_DATE	--C5.1
		,FIL.TZ_OFFSET_INBND_HDR_CREATION_DATE	--C5.1
		,FIL.INBND_LINE_CREATION_DATE --c5.2
		,FIL.UTC_INBND_LINE_CREATION_DATE
        ,FIL.TZ_OFFSET_INBND_LINE_CREATION_DATE	--C5.1
		,FIL.IL_FIRST_RCVD_DATE --c5.2
        ,FIL.UTC_IL_FIRST_RCVD_DATE --added as part of version 1.1
		,FIL.TZ_OFFSET_IL_FIRST_RCVD_DATE	--C5.1
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_2
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_10
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_11
		,FIL.PO_HEADER_NUMBER
		,CAST(NULL AS DATE ) AS IL_LAST_PUTAWAY_DATE
		,CAST(NULL AS STRING ) AS CASES
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_1
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_3
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_4
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_5
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_6
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_7
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_8
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_9
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_12
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_13
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_14
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_15
		,FIL.SOURCE_INBOUND_LINE_NUMBER AS LineNumber
		,FIL.is_deleted is_deleted
		,FIL.CREATION_DATE_KEY
        ,FIL.CREATION_MONTH_KEY
		,C.COUNTRY as AccountRegion  --c5.6
        ,C.ACCOUNT_TYPE as AccountType  --c5.6
        ,C.CUSTOMER_ACCOUNT_NAME as AccountName --c5.6
        ,C.CUSTOMER_ACCOUNT_SDUK as AccountNumber --c5.6
        ,'NOT AVAILABLE' as Nvl_ServiceMode --c5.6
        ,'NOT AVAILABLE' as Nvl_shipmentCarrier --c5.6
        ,'NOT AVAILABLE' as Nvl_Servicelevel --c5.6 
        ,case when FIL.source_system_key = 1002 then row_number() over(partition by FIL.SOURCE_SYSTEM_KEY,FIL.INBOUND_LINE_SDUK order by coalesce(FIL.UTC_INBND_HDR_SHIPPED_DATE,FIL.UTC_INBND_LINE_CREATION_DATE) desc) else 0 end rn
	FROM {fact_inbound_line} FIL
	LEFT JOIN {dim_customer} C ON FIL.CLIENT_SDUK = C.CUSTOMER_ACCOUNT_SDUK
		AND FIL.SOURCE_SYSTEM_KEY = C.SOURCE_SYSTEM_KEY
	LEFT JOIN {dim_warehouse} W ON FIL.WAREHOUSE_SDUK = W.WAREHOUSE_SDUK
		AND FIL.SOURCE_SYSTEM_KEY = W.SOURCE_SYSTEM_KEY
	--LEFT JOIN splus_fact_order_tv SF ON SF.CLIENT_SDUK=FIL.CLIENT_SDUK  -----c5.3 --c5.6 commented the join condition 
	WHERE FIL.SOURCE_SYSTEM_KEY = 1002
		AND FIL.ASN_HEADER_NUMBER IS NULL
		AND W.GLD_WAREHOUSE_MAPPED_KEY IS NOT NULL
		AND FIL.UTC_INBND_HDR_CREATION_DATE BETWEEN date_sub(current_timestamp, 90)
			AND current_timestamp
		AND FIL.dl_update_timestamp > '{hwm}' 
		AND FIL.SOURCE_SYSTEM_KEY in {source_system_key}  --T1.2
	) 
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q7 - digital_summary_inbound_line_stg
def get_query_q7(hwm,days_back,part_key,source_system_key ):
    logger.debug("hwm: " + str(hwm))
    query =("""
    CREATE OR REPLACE TEMP VIEW splus_digital_summary_inbound_line_stg
    --CREATE TABLE splus_digital_summary_inbound_line_stg
AS (
with var_inbound_line_tv as (select * from splus_var_inbound_line_tv_1 union select * from splus_var_inbound_line_tv_2 )
	SELECT TD.SDUK || '|' || nvl(ITEM.item_sduk, '') sduk
        ,TD.CLIENT_SDUK -- T2.0                 
		,TD.AccountId AccountId
		,TD.DP_SERVICELINE_KEY
		,cast(TD.DP_ORGENTITY_KEY AS VARCHAR(100))
		,TD.FacilityId
		,TD.FacilityCode
		,TD.UPS_ORDER_NUMBER UPSOrderNumber
		,TD.UPSASNNumber
		,TD.ClientASNNumber
		,TD.PO_HEADER_NUMBER ClientPONumber
		,TD.RCPT_HEADER_NUMBER ReceiptNumber
		,TD.RCPT_LINE_NUMBER ReceiptLineNumber
		,SUM(TD.INBND_LINE_SHIPPED_QTY) OVER (
			PARTITION BY TD.FacilityId
			,TD.AccountId
			,TD.DP_ORGENTITY_KEY
			,TD.DP_SERVICELINE_KEY
			,TD.FacilityCode
			,TD.UPS_ORDER_NUMBER
			,TD.UPSASNNumber
			,TD.ClientASNNumber
			,TD.PO_HEADER_NUMBER
			,TD.RCPT_HEADER_NUMBER
			,TD.RCPT_LINE_NUMBER
			,TD.INBND_HDR_CREATION_DATE
			,TD.UTC_INBND_HDR_CREATION_DATE	--C5.1
			,TD.TZ_OFFSET_INBND_HDR_CREATION_DATE	--C5.1
			,ITEM.PART_NUMBER
			,ITEM.PART_DESCRIPTION
			,ITEM.ITEM_WEIGHT
			,ITEM.ITEM_DIMENSIONS_UOM
			,ITEM.ITEM_WEIGHT_UOM
			,ITEM.ITEM_LENGTH
			,ITEM.ITEM_WEIGHT
			,ITEM.ITEM_WIDTH
			,ITEM.ITEM_HEIGHT
			,TD.SOURCE_SYSTEM_KEY
			,TD.SOURCE_INBOUND_LINE_REFERENCE_2
			,TD.SOURCE_INBOUND_LINE_REFERENCE_10
			,TD.SOURCE_INBOUND_LINE_REFERENCE_11
			,TD.IL_LAST_PUTAWAY_DATE
			,TD.cases
			,TD.SOURCE_INBOUND_LINE_REFERENCE_1 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_3 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_4 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_5 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_6 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_7 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_8 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_9 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_12
			,TD.SOURCE_INBOUND_LINE_REFERENCE_13
			,TD.SOURCE_INBOUND_LINE_REFERENCE_14
			,TD.SOURCE_INBOUND_LINE_REFERENCE_15
			,TD.LineNumber 
			,TD.IL_FIRST_RCVD_DATE ---c5.2
   			,TD.INBND_LINE_CREATION_DATE ---c5.2
			,TD.UTC_INBND_LINE_CREATION_DATE 
			,case when TD.rn > 1 then 1 else TD.is_deleted end ORDER BY TD.IL_LAST_PUTAWAY_DATE DESC
			) AS ShippedQuantity
		,SUM(TD.INBND_LINE_RECEIVED_QTY) OVER (
			PARTITION BY TD.FacilityId
			,TD.AccountId
			,TD.DP_ORGENTITY_KEY
			,TD.DP_SERVICELINE_KEY
			,TD.FacilityCode
			,TD.UPS_ORDER_NUMBER
			,TD.UPSASNNumber
			,TD.ClientASNNumber
			,TD.PO_HEADER_NUMBER
			,TD.RCPT_HEADER_NUMBER
			,TD.RCPT_LINE_NUMBER
			,TD.INBND_HDR_CREATION_DATE
			,TD.UTC_INBND_HDR_CREATION_DATE	--C5.1
			,TD.TZ_OFFSET_INBND_HDR_CREATION_DATE	--C5.1
			,ITEM.PART_NUMBER
			,ITEM.PART_DESCRIPTION
			,ITEM.ITEM_WEIGHT
			,ITEM.ITEM_DIMENSIONS_UOM
			,ITEM.ITEM_WEIGHT_UOM
			,ITEM.ITEM_LENGTH
			,ITEM.ITEM_WEIGHT
			,ITEM.ITEM_WIDTH
			,ITEM.ITEM_HEIGHT
			,TD.SOURCE_SYSTEM_KEY
			,TD.SOURCE_INBOUND_LINE_REFERENCE_2
			,TD.SOURCE_INBOUND_LINE_REFERENCE_10
			,TD.SOURCE_INBOUND_LINE_REFERENCE_11
			,TD.IL_LAST_PUTAWAY_DATE
			,TD.cases
			,TD.SOURCE_INBOUND_LINE_REFERENCE_1 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_3 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_4 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_5 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_6 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_7 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_8 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_9 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_12
			,TD.SOURCE_INBOUND_LINE_REFERENCE_13
			,TD.SOURCE_INBOUND_LINE_REFERENCE_14
			,TD.SOURCE_INBOUND_LINE_REFERENCE_15
			,TD.IL_FIRST_RCVD_DATE ---c5.2
   			,TD.INBND_LINE_CREATION_DATE ---c5.2
			,TD.UTC_INBND_LINE_CREATION_DATE 
            ,TD.LineNumber 
			,case when TD.rn > 1 then 1 else TD.is_deleted end ORDER BY TD.IL_LAST_PUTAWAY_DATE DESC
			) AS ReceivedQuantity
		,TD.INBND_HDR_CREATION_DATE CreationDateTime
		,TD.UTC_INBND_HDR_CREATION_DATE UTC_CreationDateTime	--C5.1
		,TD.TZ_OFFSET_INBND_HDR_CREATION_DATE TZ_OFFSET_CreationDateTime	--C5.1
		,ITEM.PART_NUMBER SKU
		,ITEM.PART_DESCRIPTION SKUDescription
		,case when TD.SOURCE_SYSTEM_KEY in (1009,1011,1023,1014, 1032,1017,1016,1012,1027,1028) then concat(CAST(ITEM.ITEM_LENGTH as VARCHAR(100)),'*',CAST(ITEM.ITEM_WIDTH as VARCHAR(100)),'*',CAST(ITEM.ITEM_HEIGHT as VARCHAR(100) )) else lower(ITEM.ITEM_DIMENSIONS) end as SKUDimensions --v1.5 -- CHANGED AS PART OF DEFECT UPSGLD-23666 --T1.1 change add 1027 --v2.0 --T3.0
		,ITEM.ITEM_WEIGHT SKUWeight
		,ITEM.ITEM_DIMENSIONS_UOM AS SKUDimensions_UOM
		,ITEM.ITEM_WEIGHT_UOM AS SKUWeight_UOM
		,TD.SOURCE_SYSTEM_KEY AS SourceSystemKey
		,TD.SOURCE_INBOUND_LINE_REFERENCE_2 AS InboundLine_Reference2
		,TD.SOURCE_INBOUND_LINE_REFERENCE_10 AS InboundLine_Reference10
		,TD.SOURCE_INBOUND_LINE_REFERENCE_11 AS InboundLine_Reference11
		,cast(TD.IL_LAST_PUTAWAY_DATE AS TIMESTAMP) AS PutAwayDate
		,TD.cases
		,TD.SOURCE_INBOUND_LINE_REFERENCE_1 AS InboundLine_Reference1
		,TD.SOURCE_INBOUND_LINE_REFERENCE_3 AS InboundLine_Reference3
		,TD.SOURCE_INBOUND_LINE_REFERENCE_4 AS InboundLine_Reference4
		,TD.SOURCE_INBOUND_LINE_REFERENCE_5 AS InboundLine_Reference5
		,TD.SOURCE_INBOUND_LINE_REFERENCE_6 AS InboundLine_Reference6
		,TD.SOURCE_INBOUND_LINE_REFERENCE_7 AS InboundLine_Reference7
		,TD.SOURCE_INBOUND_LINE_REFERENCE_8 AS InboundLine_Reference8
		,TD.SOURCE_INBOUND_LINE_REFERENCE_9 AS InboundLine_Reference9
		,TD.SOURCE_INBOUND_LINE_REFERENCE_12 AS InboundLine_Reference12
		,TD.SOURCE_INBOUND_LINE_REFERENCE_13 AS InboundLine_Reference13
		,TD.SOURCE_INBOUND_LINE_REFERENCE_14 AS InboundLine_Reference14
		,TD.SOURCE_INBOUND_LINE_REFERENCE_15 AS InboundLine_Reference15
		--,TD.UTC_INBND_LINE_CREATION_DATE CreationDateTime_rcpt -- Commented as part of Version 1.1
        --,NVL(TD.UTC_IL_FIRST_RCVD_DATE,TD.UTC_INBND_LINE_CREATION_DATE) CreationDateTime_rcpt --Added as part of Version 1.1
		,NVL(TD.IL_FIRST_RCVD_DATE,TD.INBND_LINE_CREATION_DATE) CreationDateTime_rcpt --c5.2
		,NVL(TD.UTC_IL_FIRST_RCVD_DATE,TD.UTC_INBND_LINE_CREATION_DATE) UTC_CreationDateTime_rcpt	--C5.1
		,NVL(TD.TZ_OFFSET_IL_FIRST_RCVD_DATE,TD.TZ_OFFSET_INBND_LINE_CREATION_DATE) TZ_OFFSET_CreationDateTime_rcpt	--C5.1
		,TD.LineNumber
		,case when TD.rn > 1 then 1 else TD.is_deleted end IS_DELETED
        ,TD.CREATION_DATE_KEY
        ,TD.CREATION_MONTH_KEY
		,TD.AccountRegion     ---c5.3
		,TD.AccountType ----c5.3
  		,TD.AccountName     ---c5.3
		,TD.AccountNumber ---c5.3
		,TD.Nvl_ServiceMode ---c5.4
  		,TD.Nvl_shipmentCarrier ---c5.4
		,TD.Nvl_Servicelevel --c5.5
	FROM var_inbound_line_tv TD
	LEFT JOIN {dim_item} ITEM ON TD.ITEM_KEY = ITEM.ITEM_KEY
		AND TD.ASN_SOURCE_SYSTEM_KEY = ITEM.SOURCE_SYSTEM_KEY 
    WHERE TD.SOURCE_SYSTEM_KEY in {source_system_key} --T1.2
  		AND TD.AccountId IS NOT NULL 
        and TD.rn = 1                                                   
	QUALIFY row_number() OVER (
			PARTITION BY TD.FacilityId
            ,TD.CLIENT_SDUK -- T2.0              
			,TD.AccountId
			,TD.DP_ORGENTITY_KEY
			,TD.DP_SERVICELINE_KEY
			,TD.FacilityCode
			,TD.UPS_ORDER_NUMBER
			,TD.UPSASNNumber
			,TD.ClientASNNumber
			,TD.PO_HEADER_NUMBER
			,TD.RCPT_HEADER_NUMBER
			,TD.RCPT_LINE_NUMBER
			,TD.INBND_HDR_CREATION_DATE
			,TD.UTC_INBND_HDR_CREATION_DATE	--C5.1
			,TD.TZ_OFFSET_INBND_HDR_CREATION_DATE	--C5.1
			,ITEM.PART_NUMBER
			,ITEM.PART_DESCRIPTION
			,ITEM.ITEM_WEIGHT
			,ITEM.ITEM_DIMENSIONS_UOM
			,ITEM.ITEM_WEIGHT_UOM
			,ITEM.ITEM_LENGTH
			,ITEM.ITEM_WEIGHT
			,ITEM.ITEM_WIDTH
			,ITEM.ITEM_HEIGHT
			,TD.SOURCE_SYSTEM_KEY
			,TD.SOURCE_INBOUND_LINE_REFERENCE_2
			,TD.SOURCE_INBOUND_LINE_REFERENCE_10
			,TD.SOURCE_INBOUND_LINE_REFERENCE_11
			,TD.IL_LAST_PUTAWAY_DATE
			,TD.cases
			,TD.SOURCE_INBOUND_LINE_REFERENCE_1 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_3 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_4 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_5 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_6 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_7 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_8 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_9 
			,TD.SOURCE_INBOUND_LINE_REFERENCE_12
			,TD.SOURCE_INBOUND_LINE_REFERENCE_13
			,TD.SOURCE_INBOUND_LINE_REFERENCE_14
			,TD.SOURCE_INBOUND_LINE_REFERENCE_15
			--,TD.UTC_INBND_LINE_CREATION_DATE -- Commented as part of UPSGLD-22357 version 1.1
			,TD.IL_FIRST_RCVD_DATE ---c5.2
   			,TD.INBND_LINE_CREATION_DATE ---c5.2
            ,NVL(TD.UTC_IL_FIRST_RCVD_DATE,TD.UTC_INBND_LINE_CREATION_DATE) --Added as part of Version 1.1
			,NVL(TD.TZ_OFFSET_IL_FIRST_RCVD_DATE,TD.TZ_OFFSET_INBND_LINE_CREATION_DATE) --C5.1
			,TD.LineNumber 
			,case when TD.rn > 1 then 1 else TD.is_deleted end ORDER BY TD.SDUK || '|' || nvl(ITEM.item_sduk, '') DESC
			) = 1
	)
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key, source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Cosmos query
def get_query_cosmos(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    
WITH OLVendorDetail
AS (
	SELECT OL.UPSOrderNumber
		,OL.SourceSystemKey
        ,OL.CLIENT_SDUK -- T2.0                 
		,OL.SKU
		,OL.LineNumber
		,named_struct(
		'VSN', array_sort(collect_set(LD.VENDOR_SERIAL_NUMBER))
		,'VCL', array_sort(collect_set(LD.VENDOR_LOT_NUMBER))
		,'LPN', array_sort(collect_set(LD.LPN_NUMBER))
		,'Designator', array_sort(collect_set(LD.DISPOSITION_VALUE))
		) AS OrderLineVendorDetail_search
	FROM splus_digital_summary_order_lines_tv OL
	LEFT OUTER JOIN splus_fact_order_line_details_stg LD ON 
		LD.UPS_ORDER_NUMBER = OL.UPSOrderNumber
		AND LD.Source_System_Key = OL.SourceSystemKey
		AND LD.is_deleted = 0
		AND LD.UPS_ORDER_LINE_NUMBER = OL.LineNumber 
		AND LD.itemNumber = OL.SKU 
        AND CASE WHEN OL.sourcesystemkey in (1009, 1016, 1023, 1028) 
        then  LD.CLIENT_SDUK  = OL.CLIENT_SDUK  ELSE TRUE END --T2.0                                      
	WHERE OL.is_deleted = 0
	GROUP BY OL.UPSOrderNumber
		,OL.SourceSystemKey
        ,OL.CLIENT_SDUK -- T2.0                 
		,OL.SKU
		,OL.LineNumber
	)
	,OLDetail
AS (
	SELECT OL.UPSOrderNumber
		,OL.SourceSystemKey
        ,OL.CLIENT_SDUK -- T2.0                 
		,OL.LineNumber
		,collect_list(named_struct('itemNumber', LD.ItemNumber, 'vendorLotNumber', CASE 
					WHEN LD.ItemNumber = OL.SKU
						THEN LD.VENDOR_LOT_NUMBER
					END, 'vendorSerialNumber', CASE 
					WHEN LD.ItemNumber = OL.SKU
						THEN LD.VENDOR_SERIAL_NUMBER
					END, 'expirationDate', CASE 
					WHEN LD.ItemNumber = OL.SKU
						THEN LD.EXPIRATION_DATE
					END, 'ShippedQuantity',case when LD.itemNumber = OL.SKU then LD.SHIPPED_QUANTITY end, --c4.0 
					'VSN', array_sort(array(coalesce(LD.VENDOR_SERIAL_NUMBER, ''))), 'VCL', array_sort(array(coalesce(LD.VENDOR_LOT_NUMBER, ''))), 'LPN', array_sort(array(coalesce(LD.LPN_NUMBER, ''))), 'Designator', array_sort(array(coalesce(LD.DISPOSITION_VALUE, ''))), 'UTC_expirationDate',CASE 
					WHEN LD.ItemNumber = OL.SKU
						THEN LD.UTC_EXPIRATION_DATE
					END, 'TZ_OFFSET_expirationDate',
					CASE 
					WHEN LD.ItemNumber = OL.SKU
						THEN LD.TZ_OFFSET_EXPIRATION_DATE
					END )) orderlinedetail	--C5.1
	FROM splus_digital_summary_order_lines_tv OL
	LEFT OUTER JOIN splus_fact_order_line_details_stg LD ON 
		LD.UPS_ORDER_NUMBER = OL.UPSOrderNumber
		AND LD.SOURCE_SYSTEM_KEY = OL.SourceSystemKey
		AND LD.UPS_ORDER_LINE_NUMBER = OL.LineNumber
		AND (
			LD.VENDOR_LOT_NUMBER IS NOT NULL
			OR LD.VENDOR_SERIAL_NUMBER IS NOT NULL
			OR LD.LPN_NUMBER IS NOT NULL
		)
        AND CASE WHEN OL.SourceSystemKey in (1009, 1016, 1023, 1028)
        then LD.CLIENT_SDUK = OL.CLIENT_SDUK ELSE TRUE  END --T2.0                                     
		AND LD.is_deleted = 0
	WHERE OL.is_deleted = 0
	GROUP BY OL.UPSOrderNumber
		,OL.SourceSystemKey
		,OL.LineNumber
        ,OL.CLIENT_SDUK -- T2.0                 
	)
	,ILVendorDetail
AS (
	SELECT IL.UPSOrderNumber
		,IL.SourceSystemKey
        ,IL.CLIENT_SDUK -- T2.0                 
		,IL.SKU
		,IL.LineNumber
		,named_struct('VSN', array_sort(collect_set(LD.VENDOR_SERIAL_NUMBER)),
			--column changed
			'VCL', array_sort(collect_set(LD.VENDOR_LOT_NUMBER)),
			--column changed
			'LPN', array_sort(collect_set(LD.LPN_NUMBER)),
			--column changed
			'Designator', array_sort(collect_set(LD.DISPOSITION_VALUE)))
		--column changed
		AS OrderLineVendorDetail_search
	FROM splus_digital_summary_inbound_line_stg IL
	LEFT OUTER JOIN splus_fact_order_line_details_stg LD ON LD.UPS_Order_Number = IL.UPSOrderNumber
		AND LD.Source_System_Key = IL.SourceSystemKey --where IL.is_deleted = 0
		AND LD.is_deleted = 0
		AND IL.LineNumber = LD.UPS_ORDER_LINE_NUMBER --- version 1.5
		AND IL.SKU = LD.itemNumber --- version 1.5
        AND CASE WHEN IL.SourceSystemKey in (1009, 1016, 1023, 1028) then IL.CLIENT_SDUK = LD.CLIENT_SDUK ELSE TRUE END --T2.0                                      
	WHERE IL.is_deleted = 0
	GROUP BY IL.UPSOrderNumber
		,IL.SourceSystemKey
		,IL.CLIENT_SDUK --T2.0
		,IL.SKU
		,IL.LineNumber
	)
	,ILDetail
AS (
	SELECT LD.Receipt_Number
		,LD.Source_System_Key
        ,LD.CLIENT_SDUK -- T2.0                 
		,CASE 
			WHEN LD.Vendor_Serial_Number IS NOT NULL
				THEN LD.Vendor_Serial_Number
			END AS VendorSerialNumber
		,CASE 
			WHEN LD.Vendor_Lot_Number IS NOT NULL
				THEN LD.Vendor_Lot_Number
			END AS VendorLotNumber
		,CASE 
			WHEN LD.LPN_Number IS NOT NULL
				THEN LD.LPN_Number
			END AS LPNNumber
		,CASE 
			WHEN LD.Disposition_Value IS NOT NULL
				THEN LD.Disposition_Value
			END AS DispositionValue
	FROM splus_fact_order_line_details_stg LD
	WHERE LD.is_deleted = 0
		AND LD.dl_update_timestamp > '{hwm}'
	)
	select * from 
	(
	SELECT md5(CONCAT (
				nvl(OL.AccountId, '')
				--,nvl(OL.FacilityId, '') --c5.0
				,nvl(OL.SourceSystemKey, '') --c5.0
				,nvl(OL.UpsOrderNumber, '')
				,nvl(OL.order_sduk, '')
				,nvl(OL.order_line_sduk, '')
				)) AS id
		,OL.UpsOrderNumber
		,OL.SourceSystemKey
		,OL.AccountId
		,O.DP_SERVICELINE_KEY
		,'null' AS SERVICELINE_KEY
		,OL.DP_ORGENTITY_KEY
		,O.is_inbound
		,OL.LineNUmber AS LineNumber
		,OL.SKU
		,OL.SKUDescription
		,CAST(NVL(SKUQuantity, 0) AS INT) AS SKUQuantity
		,CAST(NVL(SKUShippedQuantity, 0) AS INT) SKUShippedQuantity
		,SKUWeight
		,SKUDimensions
		,SKUWeight_UOM
		,SKUDimensions_UOM
		,LineRefVal1 AS lineReferenceNumber1
		,LineRefVal2 AS lineReferenceNumber2
		,LineRefVal3 AS lineReferenceNumber3
		,LineRefVal4 AS lineReferenceNumber4
		,LineRefVal5 AS lineReferenceNumber5
		,cast(NULL AS string) AS lineReferenceNumber6 ----> Code change sprint 54
		,cast(NULL AS string) AS lineReferenceNumber7 ----> Code change sprint 54
		,cast(NULL AS string) AS lineReferenceNumber8 ----> Code change sprint 57
		,cast(NULL AS string) AS lineReferenceNumber9 ----> Code change sprint 57
		,cast(NULL AS string) AS lineReferenceNumber10 ----> Code change sprint 57
		,cast(NULL AS string) AS lineReferenceNumber11 ----> Code change sprint 57
		,cast(NULL AS string) AS lineReferenceNumber12 ----> Code change sprint 57
		,cast(NULL AS string) AS lineReferenceNumber13 ----> Code change sprint 57
		,cast(NULL AS string) AS lineReferenceNumber14 ----> Code change sprint 57
		,cast(NULL AS string) AS lineReferenceNumber15 ----> Code change sprint 57
		,CASE 
			WHEN OLD.orderlinedetail IS NULL
				THEN array(named_struct('itemNumber', NULL, 'vendorLotNumber', NULL, 'vendorSerialNumber', NULL, 'expirationDate', NULL,'ShippedQuantity',NULL, 'VSN', array(''), 'VCL', array(''), 'LPN', array(''), 'Designator', array(''),'UTC_expirationDate',NULL, 'TZ_OFFSET_expirationDate', NULL))
			ELSE OLD.orderlinedetail
			END AS OrderLineDetail --c4.0
		,OLVD.OrderLineVendorDetail_search AS OrderLineVendorDetail
		,
		---- sprint 57
		OLVD.OrderLineVendorDetail_search AS OrderLineVendorDetail_search
		,OL.CarrierCode
		,OL.ShipmentLineCanceledReason AS lineCancelledReason
		,date_format(OL.ShipmentLineCanceledDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS lineCancelledDateTime
		,date_format(OL.UTC_ShipmentLineCanceledDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_lineCancelledDateTime	--C5.1
		,OL.TZ_OFFSET_ShipmentLineCanceledDate AS TZ_OFFSET_lineCancelledDateTime	--C5.1
		,O.OriginTimeZone AS lineCancelledDateTimeZone
		,OL.order_sduk
		,OL.order_line_sduk
		,OL.FacilityId
		,OL.warehosue_WAREHOUSE_CODE AS FacilityCode --v1.3
		,OL.warehosue_CITY AS city ----> Code change sprint 54
		,OL.warehosue_COUNTRY AS country ----> Code change sprint 54
		,cast(NULL AS string) AS CustomerPONumber
		,cast(NULL AS string) AS asnNumber
		,cast(NULL AS string) AS ClientASNNumber
		,cast(NULL AS string) AS ReceiptNumber
		,cast(NULL AS string) CreationDateTime_rcpt -- version 1.3
		,cast(NULL AS string) UTC_CreationDateTime_rcpt	--C5.1
		,cast(NULL AS string) TZ_OFFSET_CreationDateTime_rcpt  --C5.1
		,cast(NULL AS TIMESTAMP) AS CreationDateTime
		,cast(NULL AS TIMESTAMP) AS UTC_CreationDateTime	--C5.1
		,cast(NULL AS string) AS TZ_OFFSET_CreationDateTime	--C5.1
		,cast(NULL AS TIMESTAMP) AS CreationDateTime_ms
		,cast(NULL AS TIMESTAMP) AS UTC_CreationDateTime_ms	--C5.1
		,cast(NULL AS string) AS TZ_OFFSET_CreationDateTime_ms	--C5.1
		,date_format(O.SummaryDateTimeReceived, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeReceived
		,date_format(O.UTC_SummaryDateTimeReceived, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeReceived 	--C5.1
		,O.TZ_OFFSET_SummaryDateTimeReceived AS TZ_OFFSET_SummaryDateTimeReceived 	--C5.1
		,date_format(O.SummaryDateTimeShipped, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeShipped
		,date_format(O.UTC_SummaryDateTimeShipped, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeShipped	--C5.1
		,O.TZ_OFFSET_SummaryDateTimeShipped AS TZ_OFFSET_SummaryDateTimeShipped	--C5.1
		,O.IS_ASN
		,O.OrderNumber
		,OL.is_deleted
		,O.shipmentOrderNumber -- version 1.4 Added shipmentOrderNumber
		,O.LoadID -- version 1.4 Added LoadId
        ,OL.CREATION_DATE_KEY
        ,OL.CREATION_MONTH_KEY
        ,OL.Nvl_OrderLineCancelledFlag --c1.0
        ,OL.Nvl_OrderCancelledFlag --c1.0
		,OL.CLIENT_SDUK --T2.0
		,OL.AccountRegion     ---c5.3
		,OL.AccountType ---c5.3
  		,OL.AccountName     ---c5.3
		,OL.AccountNumber ---c5.3
		,OL.Nvl_ServiceMode ---c5.4
  		,OL.Nvl_shipmentCarrier ---c5.4
		,OL.Nvl_Servicelevel --c5.5
	FROM splus_digital_summary_order_lines_tv OL
	LEFT JOIN OLDetail OLD ON OL.UPSOrderNumber = OLD.UPSOrderNumber
		AND OL.SourceSystemKey = OLD.SourceSystemKey
		AND OL.LineNumber = OLD.LineNumber
    AND CASE WHEN OL.SourceSystemKey in (1009, 1016, 1023, 1028) then
        OL.CLIENT_SDUK = OLD.CLIENT_SDUK ELSE TRUE END --T2.0                                          
	LEFT JOIN OLVendorDetail OLVD ON OL.UPSOrderNumber = OLVD.UPSOrderNumber
		AND OL.SourceSystemKey = OLVD.SourceSystemKey
		AND OL.LineNumber = OLVD.LineNumber
     AND CASE WHEN OL.SourceSystemKey in (1009, 1016, 1023, 1028) then 
     OL.CLIENT_SDUK = OLVD.CLIENT_SDUK ELSE TRUE END --T2.0                                          
	INNER JOIN (
		SELECT DSO.UPS_ORDER_NUMBER
            ,DSO.CLIENT_SDUK -- T2.0               
			,array_sort(collect_set(nvl((
							CASE 
								WHEN DSO.SOURCE_SYSTEM_NAME = 'SPLUS'
									AND DSO.IS_INBOUND = 0
									THEN FTOR.ORDER_REF_1_VALUE
								ELSE DSO.CUSTOMER_ORDER_NUMBER
								END
							), ""))) AS OrderNumber
			,DSO.SOURCE_SYSTEM_KEY
			,is_inbound
			,max(DSO.ORDER_PLACED_DATE) AS SummaryDateTimeReceived
			,max(DSO.UTC_ORDER_PLACED_DATE) AS UTC_SummaryDateTimeReceived	--C5.1
			,max(DSO.TZ_OFFSET_ORDER_PLACED_DATE) AS TZ_OFFSET_SummaryDateTimeReceived	--C5.1
			,max(DSO.ORIGIN_TIME_ZONE) AS OriginTimeZone
			,max(DSO.cust_DP_SERVICELINE_KEY) AS DP_SERVICELINE_KEY
			,max(DSO.ORDER_SHIPPED_DATE) AS SummaryDateTimeShipped
			,max(DSO.UTC_ORDER_SHIPPED_DATE) AS UTC_SummaryDateTimeShipped --C5.1
			,max(DSO.TZ_OFFSET_ORDER_SHIPPED_DATE) AS TZ_OFFSET_SummaryDateTimeShipped --C5.1
			,max(DSO.IS_ASN) AS IS_ASN
			,FTTR.SHIPMENT_ORDER_NUMBER AS shipmentOrderNumber
			,FTTR.LOAD_ID AS LoadID -- version 1.4 Added shipmentOrderNumber & LoadId
		FROM splus_fact_order_tv DSO --TBD
		LEFT JOIN {fact_order_reference} FTOR ON (
				FTOR.SOURCE_SYSTEM_KEY = DSO.SOURCE_SYSTEM_KEY
				AND FTOR.UPS_ORDER_NUMBER = DSO.UPS_ORDER_NUMBER
               -- AND CASE WHEN DSO.source_system_key in (1009, 1016, 1023, 1028) then  FTOR.CLIENT_SDUK = DSO.CLIENT_SDUK ELSE TRUE END --T2.0                                  
				AND FTOR.QUERY_SEQUENCE = 2
				)
		LEFT JOIN {fact_transportation} FTTR ON (
				CASE 
					WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
						THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, DSO.SOURCE_SYSTEM_KEY)
					ELSE FTTR.SOURCE_SYSTEM_KEY
					END = DSO.SOURCE_SYSTEM_KEY
				AND CASE 
					WHEN FTTR.TRANS_ONLY_FLAG -- has 1 to many relation ship hence bringing its key in the result
						= 'NON_TRANS'
						THEN FTTR.UPS_WMS_ORDER_NUMBER
					ELSE FTTR.UPS_ORDER_NUMBER
					END = DSO.UPS_ORDER_NUMBER
				)
		WHERE is_inbound in (0,3)  --T1.1
		GROUP BY DSO.UPS_ORDER_NUMBER
			,DSO.SOURCE_SYSTEM_KEY
            ,DSO.CLIENT_SDUK -- T2.0               
			,is_inbound
			,FTTR.SHIPMENT_ORDER_NUMBER
			,FTTR.LOAD_ID -- version 1.4
		QUALIFY ROW_NUMBER() OVER(PARTITION BY DSO.CLIENT_SDUK, DSO.UPS_ORDER_NUMBER,DSO.SOURCE_SYSTEM_KEY,is_inbound ORDER BY DSO.UPS_ORDER_NUMBER DESC)=1
		) O ON OL.UPSOrderNumber = O.UPS_ORDER_NUMBER
		AND OL.SourceSystemKey = O.SOURCE_SYSTEM_KEY
		AND CASE WHEN OL.SourceSystemKey in (1009, 1016, 1023, 1028) then  OL.CLIENT_SDUK = O.CLIENT_SDUK ELSE TRUE END --T2.0  
	
	UNION
	
	SELECT md5(nvl(IL.sduk, '')) AS id
		,IL.UpsOrderNumber
		,IL.SourceSystemKey
		,IL.AccountId
		,O.DP_SERVICELINE_KEY
		,IL.DP_SERVICELINE_KEY AS SERVICELINE_KEY
		,IL.DP_ORGENTITY_KEY
		,O.is_inbound
		,IL.LineNUmber AS LineNumber
		,IL.SKU
		,IL.SKUDescription
		,CAST(NVL(IL.ReceivedQuantity, 0) AS INT) AS SKUQuantity
		,CAST(NVL(IL.ShippedQuantity, 0) AS INT) AS SKUShippedQuantity
		,IL.SKUWeight
		,IL.SKUDimensions
		,IL.SKUWeight_UOM
		,IL.SKUDimensions_UOM
		,IL.InboundLine_Reference1 lineReferenceNumber1
		,IL.InboundLine_Reference2 lineReferenceNumber2
		,IL.InboundLine_Reference3 lineReferenceNumber3
		,IL.InboundLine_Reference4 AS lineReferenceNumber4
		,IL.InboundLine_Reference5 AS lineReferenceNumber5
		,IL.InboundLine_Reference6 AS lineReferenceNumber6
		,IL.InboundLine_Reference7 AS lineReferenceNumber7
		,IL.InboundLine_Reference8 AS lineReferenceNumber8
		,IL.InboundLine_Reference9 AS lineReferenceNumber9
		,IL.InboundLine_Reference10 AS lineReferenceNumber10
		,IL.InboundLine_Reference11 AS lineReferenceNumber11
		,IL.InboundLine_Reference12 AS lineReferenceNumber12
		,IL.InboundLine_Reference13 AS lineReferenceNumber13
		,IL.InboundLine_Reference14 AS lineReferenceNumber14
		,IL.InboundLine_Reference15 AS lineReferenceNumber15
		,(
			SELECT CASE WHEN collect_set(named_struct('itemNumber', LD.ItemNumber, 'vendorLotNumber', LD.VENDOR_LOT_NUMBER, 'vendorSerialNumber', LD.VENDOR_SERIAL_NUMBER, 'expirationDate', LD.EXPIRATION_DATE,'ShippedQuantity',LD.SHIPPED_QUANTITY,'UTC_expirationDate', LD.UTC_EXPIRATION_DATE,'TZ_OFFSET_expirationDate', LD.TZ_OFFSET_EXPIRATION_DATE)) = array()
         THEN array(named_struct('itemNumber', NULL, 'vendorLotNumber', NULL, 'vendorSerialNumber', NULL, 'expirationDate', NULL,'ShippedQuantity',NULL, 'VSN', array(''), 'VCL', array(''), 'LPN', array(''), 'Designator', array(''),'UTC_expirationDate',NULL,'TZ_OFFSET_expirationDate',NULL))
                    ELSE array_sort(collect_set(named_struct('itemNumber', LD.ItemNumber, 'vendorLotNumber', LD.VENDOR_LOT_NUMBER, 'vendorSerialNumber', LD.VENDOR_SERIAL_NUMBER, 'expirationDate', LD.EXPIRATION_DATE,'ShippedQuantity',LD.SHIPPED_QUANTITY, 'VSN', array(''), 'VCL', array(''), 'LPN', array(''), 'Designator', array(''),'UTC_expirationDate',LD.UTC_EXPIRATION_DATE,'TZ_OFFSET_expirationDate',LD.TZ_OFFSET_EXPIRATION_DATE)))
                    END val --c4.0  --C5.1
			FROM splus_fact_order_line_details_stg LD
			WHERE LD.UPS_ORDER_NUMBER = IL.UPSOrderNumber
				AND LD.SOURCE_SYSTEM_KEY = IL.SourceSystemKey
				AND LD.ItemNumber = IL.SKU
			) AS OrderLineDetail
		,ILVD.OrderLineVendorDetail_search AS OrderLineVendorDetail
		,
		-- version 1.3
		ILVD.OrderLineVendorDetail_search AS OrderLineVendorDetail_search
		,
		-- version 1.3
		cast(NULL AS string) AS CarrierCode
		,cast(NULL AS string) AS lineCancelledReason
		,cast(NULL AS string) AS lineCancelledDateTime
		,cast(NULL AS string) AS UTC_lineCancelledDateTime	--C5.1
		,cast(NULL AS string) AS TZ_OFFSET_lineCancelledDateTime	--C5.1
		,O.OriginTimeZone AS lineCancelledDateTimeZone
		,cast(NULL AS string) AS order_sduk
		,cast(NULL AS string) AS order_line_sduk
		,IL.FacilityId
		,IL.FacilityCode
		,dimDW.city AS city
		,
		----> Code change sprint 54
		dimDW.country AS country
		,
		----> Code change sprint 54
		IL.ClientPONumber AS CustomerPONumber
		,IL.UPSASNNumber AS asnNumber
		,IL.ClientASNNumber
		,IL.ReceiptNumber
		,date_format(IL.CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss') CreationDateTime_rcpt
		,date_format(IL.UTC_CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss') UTC_CreationDateTime_rcpt	--C5.1
		,IL.TZ_OFFSET_CreationDateTime_rcpt TZ_OFFSET_CreationDateTime_rcpt	--C5.1
		,
		-- version 1.3
		date_format(IL.CreationDateTime, 'yyyy-MM-dd HH:mm:ss') CreationDateTime
		,date_format(IL.UTC_CreationDateTime, 'yyyy-MM-dd HH:mm:ss') UTC_CreationDateTime	--C5.1
		,IL.TZ_OFFSET_CreationDateTime TZ_OFFSET_CreationDateTime	--C5.1
		,date_format(IL.CreationDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') CreationDateTime_ms
		,date_format(IL.UTC_CreationDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_CreationDateTime_ms	--C5.1
		,IL.TZ_OFFSET_CreationDateTime TZ_OFFSET_CreationDateTime_ms	--C5.1
		,
		--IL.PutAwayDate,
		date_format(O.SummaryDateTimeReceived, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeReceived
		,date_format(O.UTC_SummaryDateTimeReceived, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeReceived --C5.1
		,O.TZ_OFFSET_SummaryDateTimeReceived AS TZ_OFFSET_SummaryDateTimeReceived	--C5.1
		,date_format(O.SummaryDateTimeShipped, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeShipped
		,date_format(O.UTC_SummaryDateTimeShipped, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeShipped	--C5.1
		,O.TZ_OFFSET_SummaryDateTimeShipped AS TZ_OFFSET_SummaryDateTimeShipped	--C5.1
		,CASE WHEN IL.SourceSystemKey = 1011 AND NVL(IL.ClientASNNumber, '') <> '' THEN 1 ELSE NVL(O.IS_ASN,0) END AS IS_ASN --T3.0 change
		,O.OrderNumber
		,IL.is_deleted
		,O.shipmentOrderNumber
		,O.LoadID
        ,IL.CREATION_DATE_KEY
        ,IL.CREATION_MONTH_KEY
        --,cast(IL.CASES as int) CASES    --v1.5 Softeon changes    
        ,'N' AS Nvl_OrderLineCancelledFlag --c1.0
        ,O.Nvl_OrderCancelledFlag --c1.0
		,IL.CLIENT_SDUK -- T2.0
		,IL.AccountRegion     --c5.3
		,IL.AccountType -----c5.3
  		,IL.AccountName     -----c5.3
		,IL.AccountNumber -----c5.3
		,IL.Nvl_ServiceMode ---c5.4
  		,IL.Nvl_shipmentCarrier ---c5.4
		,IL.Nvl_Servicelevel --c5.5
	FROM splus_digital_summary_inbound_line_stg IL --Below inner join changed to left join sprint 57
	INNER JOIN (
		SELECT DSO.UPS_ORDER_NUMBER
            ,DSO.CLIENT_SDUK -- T2.0               
			,array_sort(collect_set(nvl((
							CASE 
								WHEN DSO.SOURCE_SYSTEM_NAME = 'SPLUS'
									AND DSO.IS_INBOUND = 0
									THEN FTOR.ORDER_REF_1_VALUE
								ELSE DSO.CUSTOMER_ORDER_NUMBER
								END
							), ""))) AS OrderNumber
			,DSO.SOURCE_SYSTEM_KEY
			,is_inbound
			,max(DSO.ORDER_PLACED_DATE) AS SummaryDateTimeReceived
			,max(DSO.UTC_ORDER_PLACED_DATE) AS UTC_SummaryDateTimeReceived	--C5.1
			,max(DSO.TZ_OFFSET_ORDER_PLACED_DATE) AS TZ_OFFSET_SummaryDateTimeReceived	--C5.1
			,max(DSO.ORIGIN_TIME_ZONE) AS OriginTimeZone
			,max(DSO.cust_DP_SERVICELINE_KEY) AS DP_SERVICELINE_KEY
			,max(DSO.ORDER_SHIPPED_DATE) AS SummaryDateTimeShipped
			,max(DSO.UTC_ORDER_SHIPPED_DATE) AS UTC_SummaryDateTimeShipped	--C5.1
			,max(DSO.TZ_OFFSET_ORDER_SHIPPED_DATE) AS TZ_OFFSET_SummaryDateTimeShipped	--C5.1
			,max(DSO.IS_ASN) AS IS_ASN
			,FTTR.SHIPMENT_ORDER_NUMBER AS shipmentOrderNumber
			,FTTR.LOAD_ID AS LoadID
            ,nvl(max(DSO.ORDER_CANCELLED_FLAG), 'N') Nvl_OrderCancelledFlag --c1.0
		FROM splus_fact_order_tv DSO --TBD
		LEFT JOIN {fact_order_reference} FTOR ON (
				FTOR.SOURCE_SYSTEM_KEY = DSO.SOURCE_SYSTEM_KEY
				AND FTOR.UPS_ORDER_NUMBER = DSO.UPS_ORDER_NUMBER
                --AND CASE WHEN DSO.source_system_key in (1009, 1016, 1023, 1028) then
                --FTOR.CLIENT_SDUK = DSO.CLIENT_SDUK ELSE TRUE END --T2.0                                  
				AND FTOR.QUERY_SEQUENCE = 2
				)
		LEFT JOIN {fact_transportation} FTTR ON (
				CASE 
					WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
						THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, DSO.SOURCE_SYSTEM_KEY)
					ELSE FTTR.SOURCE_SYSTEM_KEY
					END = DSO.SOURCE_SYSTEM_KEY
				AND CASE 
					WHEN FTTR.TRANS_ONLY_FLAG -- has 1 to many relation ship hence bringing its key in the result
						= 'NON_TRANS'
						THEN FTTR.UPS_WMS_ORDER_NUMBER
					ELSE FTTR.UPS_ORDER_NUMBER
					END = DSO.UPS_ORDER_NUMBER
				)
		WHERE is_inbound = 1
		GROUP BY DSO.UPS_ORDER_NUMBER
			,DSO.SOURCE_SYSTEM_KEY
            ,DSO.CLIENT_SDUK -- T2.0               
			,is_inbound
			,FTTR.SHIPMENT_ORDER_NUMBER
			,FTTR.LOAD_ID -- version 1.4
		QUALIFY ROW_NUMBER() OVER(PARTITION BY DSO.CLIENT_SDUK, DSO.UPS_ORDER_NUMBER,DSO.SOURCE_SYSTEM_KEY, is_inbound ORDER BY DSO.UPS_ORDER_NUMBER DESC)=1
		) O ON IL.UPSOrderNumber = O.UPS_ORDER_NUMBER
		AND IL.SourceSystemKey = CASE 
			WHEN O.Source_System_Key = 1011
				THEN IL.SourceSystemKey
			ELSE O.Source_System_Key
			END
    AND CASE WHEN IL.SourceSystemKey  in (1009, 1016, 1023, 1028) then IL.CLIENT_SDUK = O.CLIENT_SDUK ELSE TRUE END --T2.0                                        
	LEFT OUTER JOIN {dim_warehouse} dimDW ON dimDW.GLD_WAREHOUSE_MAPPED_KEY = IL.FacilityId
		AND dimDW.SOURCE_SYSTEM_KEY = IL.SourceSystemKey
	LEFT JOIN ILVendorDetail ILVD ON IL.UPSOrderNumber = ILVD.UPSOrderNumber
		AND IL.SourceSystemKey = ILVD.SourceSystemKey
        AND CASE WHEN IL.SourceSystemKey in (1009, 1016, 1023, 1028) then IL.CLIENT_SDUK = ILVD.CLIENT_SDUK ELSE TRUE  END --T2.0                                       
		AND ILVD.LineNumber = IL.LineNumber
		AND ILVD.SKU = IL.SKU
	
	UNION
	
	SELECT md5(nvl(IL.sduk, '')) AS id
		,IL.UpsOrderNumber
		,IL.SourceSystemKey
		,IL.AccountId
		,'null' AS DP_SERVICELINE_KEY
		,IL.DP_SERVICELINE_KEY AS SERVICELINE_KEY
		,IL.DP_ORGENTITY_KEY
		,1 AS is_inbound
		,IL.LineNUmber AS LineNumber
		,IL.SKU
		,IL.SKUDescription
		,CAST(NVL(IL.ReceivedQuantity, 0) AS INT) AS SKUQuantity
		,CAST(NVL(IL.ShippedQuantity, 0) AS INT) AS SKUShippedQuantity
		,IL.SKUWeight
		,IL.SKUDimensions 
		,IL.SKUWeight_UOM
		,IL.SKUDimensions_UOM
		,IL.InboundLine_Reference1 lineReferenceNumber1
		,IL.InboundLine_Reference2 lineReferenceNumber2
		,IL.InboundLine_Reference3 lineReferenceNumber3
		,IL.InboundLine_Reference4 AS lineReferenceNumber4
		,IL.InboundLine_Reference5 AS lineReferenceNumber5
		,IL.InboundLine_Reference6 AS lineReferenceNumber6
		,IL.InboundLine_Reference7 AS lineReferenceNumber7
		,IL.InboundLine_Reference8 AS lineReferenceNumber8
		,IL.InboundLine_Reference9 AS lineReferenceNumber9
		,IL.InboundLine_Reference10 AS lineReferenceNumber10
		,IL.InboundLine_Reference11 AS lineReferenceNumber11
		,IL.InboundLine_Reference12 AS lineReferenceNumber12
		,IL.InboundLine_Reference13 AS lineReferenceNumber13
		,IL.InboundLine_Reference14 AS lineReferenceNumber14
		,IL.InboundLine_Reference15 AS lineReferenceNumber15
		,(
			SELECT CASE WHEN collect_set(named_struct('itemNumber', LD.ItemNumber, 'vendorLotNumber', LD.VENDOR_LOT_NUMBER, 'vendorSerialNumber', LD.VENDOR_SERIAL_NUMBER, 'expirationDate', LD.EXPIRATION_DATE,'ShippedQuantity',LD.SHIPPED_QUANTITY)) = array()
            THEN array(named_struct('itemNumber', NULL, 'vendorLotNumber', NULL, 'vendorSerialNumber', NULL, 'expirationDate', NULL,'ShippedQuantity',NULL, 'VSN', array(''), 'VCL', array(''), 'LPN', array(''), 'Designator', array(''), 'UTC_expirationDate', NULL,'TZ_OFFSET_expirationDate', NULL))
             ELSE array_sort(collect_set(named_struct('itemNumber', LD.ItemNumber, 'vendorLotNumber', LD.VENDOR_LOT_NUMBER, 'vendorSerialNumber', LD.VENDOR_SERIAL_NUMBER, 'expirationDate', LD.EXPIRATION_DATE,'ShippedQuantity',LD.SHIPPED_QUANTITY, 'VSN', array(''), 'VCL', array(''), 'LPN', array(''), 'Designator', array(''),'UTC_expirationDate', LD.UTC_EXPIRATION_DATE,'TZ_OFFSET_expirationDate', LD.TZ_OFFSET_EXPIRATION_DATE)))
            END val --c4.0  --C5.1
			FROM splus_fact_order_line_details_stg LD
			WHERE LD.UPS_ORDER_NUMBER = IL.UPSOrderNumber
				AND LD.SOURCE_SYSTEM_KEY = IL.SourceSystemKey
				AND LD.ItemNumber = IL.SKU
			) AS OrderLineDetail
		,(
			SELECT named_struct('VSN', array_sort(collect_set(ILD.VendorSerialNumber)), 'VSL', array_sort(collect_set(ILD.VendorLotNumber)), 'LPN', array_sort(collect_set(ILD.LPNNumber)), 'DispositionValue', array_sort(collect_set(ILD.DispositionValue)))
			FROM ILDetail ILD
			WHERE ILD.Receipt_Number = IL.ReceiptNumber
				AND ILD.Source_System_Key = IL.SourceSystemKey
			GROUP BY ILD.Receipt_Number
				,ILD.Source_System_Key
			) AS OrderLineVendorDetail
		,(
			SELECT named_struct('VSN', array_sort(collect_set(ILD.VendorSerialNumber)), 'VSL', array_sort(collect_set(ILD.VendorLotNumber)), 'LPN', array_sort(collect_set(ILD.LPNNumber)), 'DispositionValue', array_sort(collect_set(ILD.DispositionValue)))
			FROM ILDetail ILD
			WHERE ILD.Receipt_Number = IL.ReceiptNumber
				AND ILD.Source_System_Key = IL.SourceSystemKey
			GROUP BY ILD.Receipt_Number
				,ILD.Source_System_Key
			) AS OrderLineVendorDetail_search
		,cast(NULL AS string) AS CarrierCode
		,cast(NULL AS string) AS lineCancelledReason
		,cast(NULL AS string) AS lineCancelledDateTime
		,cast(NULL AS string) AS UTC_lineCancelledDateTime	--C5.1
		,cast(NULL AS string) AS TZ_OFFSET_lineCancelledDateTime	--C5.1
		,cast(NULL AS string) AS lineCancelledDateTimeZone
		,cast(NULL AS string) AS order_sduk
		,cast(NULL AS string) AS order_line_sduk
		,IL.FacilityId
		,IL.FacilityCode
		,dimDW.city AS city
		,dimDW.country AS country
		,IL.ClientPONumber AS CustomerPONumber
		,IL.UPSASNNumber AS asnNumber
		,IL.ClientASNNumber
		,IL.ReceiptNumber
		,date_format(IL.CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss') CreationDateTime_rcpt
		,date_format(IL.UTC_CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss') UTC_CreationDateTime_rcpt	--C5.1
		,IL.TZ_OFFSET_CreationDateTime_rcpt TZ_OFFSET_CreationDateTime_rcpt --C5.1
		,date_format(IL.CreationDateTime, 'yyyy-MM-dd HH:mm:ss') CreationDateTime
		,date_format(IL.UTC_CreationDateTime, 'yyyy-MM-dd HH:mm:ss') UTC_CreationDateTime	--C5.1
		,IL.TZ_OFFSET_CreationDateTime TZ_OFFSET_CreationDateTime	--C5.1
		,date_format(IL.CreationDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') CreationDateTime_ms
		,date_format(IL.UTC_CreationDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_CreationDateTime_ms	--C5.1
		,IL.TZ_OFFSET_CreationDateTime TZ_OFFSET_CreationDateTime_ms	--C5.1
		,date_format(IL.CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeReceived
		,date_format(IL.UTC_CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeReceived	--C5.1
		,IL.TZ_OFFSET_CreationDateTime_rcpt AS TZ_OFFSET_SummaryDateTimeReceived	--C5.1
		,date_format(IL.CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeShipped
		,date_format(IL.UTC_CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeShipped	--C5.1
		,IL.TZ_OFFSET_CreationDateTime_rcpt AS TZ_OFFSET_SummaryDateTimeShipped --C5.1
		,0 AS IS_ASN -- CHANGED FOR DEFECT UPSGLD-21793
		,array('') AS OrderNumber
		,IL.is_deleted
		,'null' AS shipmentOrderNumber ---- version 1.4 Added shipmentOrderNumber
		,'null' AS LoadID ---- version 1.4 Added LoadID
        ,IL.CREATION_DATE_KEY
        ,IL.CREATION_MONTH_KEY
        ,'N' AS Nvl_OrderLineCancelledFlag --c1.0
        ,'N' AS Nvl_OrderCancelledFlag --c1.0
		,IL.CLIENT_SDUK --T2.0
		,IL.AccountRegion     ---c5.3
		,IL.AccountType ---c5.3
  		,IL.AccountName     ---c5.3
		,IL.AccountNumber ---c5.3
		,IL.Nvl_ServiceMode ---c5.4
  		,IL.Nvl_shipmentCarrier ---c5.4
		,IL.Nvl_Servicelevel --c5.5
	FROM splus_digital_summary_inbound_line_stg IL
	LEFT OUTER JOIN {dim_warehouse} dimDW ON dimDW.GLD_WAREHOUSE_MAPPED_KEY = IL.FacilityId
		AND dimDW.SOURCE_SYSTEM_KEY = IL.SourceSystemKey
	WHERE IL.SourceSystemKey = 1002
		AND IL.UPSOrderNumber IS NULL
		AND IL.UTC_CreationDateTime_rcpt >= CURRENT_DATE - {days_back}  --c5.6
	)
 	where SourceSystemKey in {source_system_key} --T1.2  
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Delta Soft Delete
def soft_delete_query(source_system_key):
    query="""
WITH TEMP
AS (
	SELECT DISTINCT t.id
		,il.Source_System_Key SourceSystemKey
	FROM {digital_summary_order_lines} t
	JOIN splus_var_inbound_line_tv_1 il ON (
			il.ups_order_number = t.upsordernumber
			AND il.Source_System_Key = t.SourceSystemKey
			)
	where t.SourceSystemKey in {source_system_key} --T1.2
	UNION
	
	SELECT DISTINCT t.id
		,il.Source_System_Key SourceSystemKey
	FROM {digital_summary_order_lines} t
	JOIN splus_var_inbound_line_tv_2 il ON (
			il.RCPT_HEADER_NUMBER = t.ReceiptNumber
			AND il.Source_System_Key = t.SourceSystemKey
			)
	where t.SourceSystemKey in {source_system_key} --T1.2
	)
MERGE INTO {digital_summary_order_lines} t
USING TEMP S
	ON (
			t.id = s.id
			AND t.SourceSystemKey = s.SourceSystemKey
   			AND t.SourceSystemKey in {source_system_key} --T1.2
			)
WHEN MATCHED
	THEN
		UPDATE
		SET t.is_deleted = 1
			,t.dl_update_timestamp = current_timestamp
			,t.dl_hash = 'NULL'
      """.format(**source_tables, source_system_key = source_system_key)
    logger.debug("query :"+query)
    return (query)

# COMMAND ----------

    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    #schema='sc360_gold_partition'
    table_name = 'digital_summary_order_lines'
    target_table = f'{schema}.{table_name}'
    source=f'{hwm_reference}'
    #source = 'sc360_gold_partition_v1'

    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_order_lines' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time    

# COMMAND ----------

        newpid = pid.replace('|','_')
        temp_fact_order = f"{schema}.fact_order_cte_{newpid}"
        logger.info({temp_fact_order})

# COMMAND ----------

print("hi",v_job_name,v_task_name,source_system_key)

# COMMAND ----------

        newpid = pid.replace('|','_')
        temp_fact_order = f"{schema}.fact_order_cte_{newpid}"
        logger.info({temp_fact_order})
        logger.info('getting hwm')
        ##hwm changes added c5.7 -- start
        new_silver_hwm = get_silver_highwatermark(v_job_name,v_task_name,source_system_key)
        if override_hwm == '' and overall_override_hwm == '':
            existing_gold_hwm = get_hwm(source,table_name)
            if(not new_silver_hwm):
              logger.info('getting hwm from delta control table')
              hwm = existing_gold_hwm
            elif(existing_gold_hwm < new_silver_hwm):
              logger.info('getting hwm from delta control table')
              hwm = existing_gold_hwm
            else:
              logger.info('getting new hwm from tbl_highwatermark_control table')
              hwm = new_silver_hwm
        ##hwm changes added c5.7 -- end
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    #schema='sc360_gold_partition'
    table_name = 'digital_summary_order_lines'
    target_table = f'{schema}.{table_name}'
    source=f'{hwm_reference}'
    #source = 'sc360_gold_partition_v1'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_order_lines' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        ##hwm changes added c5.7 -- start
        new_silver_hwm = get_silver_highwatermark(v_job_name,v_task_name,source_system_key)
        if override_hwm == '' and overall_override_hwm == '':
            existing_gold_hwm = get_hwm(source,table_name)
            if(not new_silver_hwm):
              logger.info('getting hwm from delta control table')
              hwm = existing_gold_hwm
            elif(existing_gold_hwm < new_silver_hwm):
              logger.info('getting hwm from delta control table')
              hwm = existing_gold_hwm
            else:
              logger.info('getting new hwm from tbl_highwatermark_control table')
              hwm = new_silver_hwm
        ##hwm changes added c5.7 -- end
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################
        
        
        
        ############################ Get Delta ###################################################
        delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        if hwm!='1900-01-01 00:00:00':

            delta.cache()
            delta.createOrReplaceTempView("delta")

            part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
            part_df.cache()
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return
            # unique_partitions = partition_key_string(part_df,'["SOURCESYSTEMKEY","CREATION_DATE_KEY"]') #c3.0
            unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
            unique_partitions = partition_key_string(part_df,'["Source_system_key","CREATION_DATE_KEY"]') #c3.0
            #unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey","CREATION_DATE_KEY"]') #c3.0
            unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
            part_key = unique_month_partitions.replace('t.','')
        else:
            delta.createOrReplaceTempView("delta")
            part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
            part_df.cache()
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return
            #unique_partitions=partition_key_string(part_df,'["SOURCESYSTEMKEY"]') #c3.0
            unique_partitions=partition_key_string(part_df,'["Source_system_key"]')  #c3.0
            unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')  #c3.0
            part_key = unique_partitions.replace('t.','') #c3.0
            #part_key ="CREATION_DATE_KEY >= '1900-01-01' and "
        logger.info(f'part_key: {part_key}') 

          
        ##################################################################################################


        logger.info('Reading Q1 ...')
        spark.sql(get_query_q1(hwm,days_back,part_key,source_system_key))
        
        logger.info('Reading Q2 ...')
        spark.sql(get_query_q2(hwm,days_back,part_key,source_system_key))
        
        logger.info('Reading Q3 ...')
        spark.sql(get_query_q3(hwm,days_back,part_key,source_system_key))
        
        logger.info('Reading Q4 ...')
        spark.sql(get_query_q4(hwm,days_back,part_key,source_system_key))
        
        logger.info('Reading Q5 ...')
        spark.sql(get_query_q5(hwm,days_back,part_key,source_system_key))
        
        logger.info('Reading Q6 ...')
        spark.sql(get_query_q6(hwm,days_back,part_key,source_system_key))
        
        # logger.info('Reading Q6_1 ...')
        # spark.sql(get_query_q6_1(hwm,days_back,part_key,source_system_key))
        
        logger.info('Reading Q7 ...')
        spark.sql(get_query_q7(hwm,days_back,part_key,source_system_key))
        
        logger.info('Getting source query')
        source_query = get_query_cosmos(hwm,days_back,part_key,source_system_key)
        
        logger.info('Soft Delete start ...')
        spark.sql(soft_delete_query(source_system_key))
        logger.info('Soft Delete completed ...')

        logger.info('Reading source data ...')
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
        partition_keys_value_string = unique_partitions_target
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}') #c3.0
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        #Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid,3600)
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
        purge_clause = f"SummaryDateTimeReceived < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)
                      
        logger.info('Process finished successfully.')
        
        #optimize
        # optimize1(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize) #c3.0
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")  #v9.0
        
        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added c5.7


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
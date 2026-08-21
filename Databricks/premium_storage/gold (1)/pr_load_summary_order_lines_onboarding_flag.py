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
# MAGIC <br> T3.1 : SOFTEON USPZN3 -- Kiran
# MAGIC <br> c4.0 : Added ShippedQuantity in Orderlinedetail Column
# MAGIC <br> c5.0 : Nandhini - Changing IS_ASN logic for 1011 source system
# MAGIC <br> T4.0 : Disposition Code changes - Dipen
# MAGIC <br> T5.0 : Timezone and localization changes
# MAGIC <br> c6.0 : Added GWS-NHC changes - Lalith
# MAGIC <br> c7.0 : Added filter condition to restrict the creation of stale records for GWSNHC- Nihanth
# MAGIC <br> c8.0 : UTC_CreationDateTime mapping change
# MAGIC <br> T6.0 : Softeon EU shipment consolidation
# MAGIC <br> c8.0 : Added distinct command to avoid duplicates - karthik
# MAGIC <br> c9.0 : new HWM changes 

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

##hwm changes added c9.0 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c9.0 --end

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back, source_system_key):
#def get_delta(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
CREATE
	OR replace TEMP VIEW delta AS
with cte as (
SELECT source_system_key,ups_order_number
,CLIENT_SDUK --T2.0
FROM {fact_order}
WHERE dl_update_timestamp >= '{hwm}'
AND onboarded_customer_flag = 1 

UNION

SELECT source_system_key,ups_order_number
,CLIENT_SDUK --T2.0
FROM {fact_order_line}
WHERE dl_update_timestamp >= '{hwm}'

UNION

SELECT FTOL.source_system_key,ups_order_number
,CLIENT_SDUK --T2.0
FROM {fact_order_line} FTOL
INNER JOIN {dim_item} IM ON (
		FTOL.ITEM_SDUK = IM.ITEM_SDUK
		AND FTOL.SOURCE_SYSTEM_KEY = IM.SOURCE_SYSTEM_KEY
		)
WHERE IM.dl_update_timestamp >= '{hwm}'

UNION

SELECT source_system_key,SOURCE_INBOUND_HEADER_NUMBER AS ups_order_number
,CLIENT_SDUK --T2.0
FROM {fact_inbound_line} FIL
WHERE dl_update_timestamp > '{hwm}'

UNION

SELECT source_system_key,ASN_HEADER_NUMBER AS ups_order_number
,CLIENT_SDUK --T2.0
FROM {fact_inbound_line} FIL
WHERE dl_update_timestamp > '{hwm}'

UNION

SELECT source_system_key,ups_order_number
,CLIENT_SDUK --T2.0
FROM {fact_order_line_details}
WHERE dl_update_timestamp >= '{hwm}')
select * from cte where source_system_key in {source_system_key}
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key ))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 0,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
#def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""
                 select distinct o.Source_system_key, o.Source_system_key as sourcesystemkey,o.CREATION_MONTH_KEY,O.CREATION_DATE_KEY
                FROM {fact_order} o --c3.0
                join delta d on o.source_system_key = d.source_system_key and o.ups_order_Number = d.ups_order_Number
                  -- start of T1.2       
                where o.Source_system_key in {source_system_key}        --T1.2     
                AND onboarded_customer_flag = 1 

                union
                
                select distinct o.Source_system_key, o.Source_system_key as sourcesystemkey,o.CREATION_MONTH_KEY,O.CREATION_DATE_KEY
                FROM {fact_inbound_line} o --c3.0
                WHERE o.SOURCE_SYSTEM_KEY = 1002
                    AND o.ASN_HEADER_NUMBER IS NULL
                    AND o.UTC_INBND_HDR_CREATION_DATE BETWEEN date_sub(current_timestamp, {days_back})
                        AND current_timestamp
                    AND o.dl_update_timestamp > '{hwm}'
                    and o.Source_system_key in {source_system_key}        --T1.2    
                --End of T1.2
 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q1 - fact_order_tv
def get_query_q1(hwm,days_back,part_key, source_system_key):
#def get_query_q1(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
CREATE OR REPLACE TEMP VIEW fact_order_tv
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
        ,FTO.UTC_ORDER_PLACED_DATE  		--T5.0
        ,FTO.TZ_OFFSET_ORDER_PLACED_DATE	--T5.0
		,FTO.ORIGIN_TIME_ZONE
		,FTO.ORDER_SHIPPED_DATE
        ,FTO.UTC_ORDER_SHIPPED_DATE			--T5.0
        ,FTO.TZ_OFFSET_ORDER_SHIPPED_DATE	--T5.0
		,FTO.IS_ASN
		,case when FTO.ORDER_PLACED_DATE is null then 1 else FTO.is_deleted end as is_deleted
        ,FTO.CREATION_DATE_KEY
        ,FTO.CREATION_MONTH_KEY
        ,case when FTO.source_system_key = 1002 and FTO.is_inbound = 1 then row_number() over(partition by FTO.ups_order_number order by FTO.dl_update_timestamp desc) 
         when FTO.source_system_name like '%SOFTEON%' and FTO.is_inbound = 1 then row_number() over(partition by FTO.CLIENT_SDUK, FTO.ups_order_number,FTO.source_system_key order by FTO.dl_update_timestamp desc)  -- v1.5
         else 0 end rn --T2.0
        ,FTO.ORDER_CANCELLED_FLAG --c1.0
        ,FTO.DOM_ORDER_NUMBER --T1.1
        ,FTO.PICKUP_NO --T6.0        
FROM {fact_order} FTO
	INNER JOIN delta FTV ON FTO.{part_key} FTO.source_system_key = FTV.source_system_key and  FTO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER
    AND CASE WHEN FTO.source_system_key in (1009, 1016, 1023, 1028, 1029) then 
    FTO.CLIENT_SDUK = FTV.CLIENT_SDUK ELSE TRUE END --T2.0                                               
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
#def get_query_q2(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
CREATE OR REPLACE TEMP VIEW digital_summary_order_lines_tv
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
		--,lower(IM.ITEM_DIMENSIONS) as SKUDimensions -- CHANGED AS PART OF DEFECT UPSGLD-23666
        , case when FTO.source_system_name like '%SOFTEON%' or FTO.SOURCE_SYSTEM_KEY=1001 then concat(CAST(IM.ITEM_LENGTH as VARCHAR(100)),'*',CAST(IM.ITEM_WIDTH as VARCHAR(100)),'*',CAST(IM.ITEM_HEIGHT as VARCHAR(100) )) else lower(IM.ITEM_DIMENSIONS) end as SKUDimensions --v1.5 --c6.0
		,IM.ITEM_WEIGHT AS SKUWeight
		,FTOL.ORDER_LINE_QUANTITY AS SKUQuantity
		,FTOL.SHIPPED_QUANTITY AS SKUShippedQuantity
		,FTO.CARRIER_CARRIER_CODE AS CarrierCode
		,'' AS TrackingNo
		,FTO.SOURCE_SYSTEM_KEY AS SourceSystemKey
		,IM.ITEM_DIMENSIONS_UOM AS SKUDimensions_UOM
		,IM.ITEM_WEIGHT_UOM AS SKUWeight_UOM
		,FTOL.OL_CANCELLED_DATE AS ShipmentLineCanceledDate
		,FTOL.UTC_OL_CANCELLED_DATE As UTC_ShipmentLineCanceledDate				--T5.0
		,FTOL.TZ_OFFSET_OL_CANCELLED_DATE as TZ_OFFSET_ShipmentLineCanceledDate	--T5.0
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
        ,FTOL.ALLOC_QTY         --T1.1
        ,FTOL.CANCEL_QTY        --T1.1
        ,FTOL.BACKORD_QTY       --T1.1
        ,FTO.DOM_ORDER_NUMBER   --T1.1
        ,FTOL.DISPOSITION_CODE	--T4.0
	FROM fact_order_tv FTO
	INNER JOIN {fact_order_line} FTOL ON 
			FTOL.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
			AND FTOL.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
            AND CASE WHEN FTO.source_system_key in (1009, 1016, 1023, 1028) then 
    FTOL.CLIENT_SDUK = FTO.CLIENT_SDUK ELSE TRUE END --T2.0                       
	INNER JOIN {dim_item} IM ON (
			FTOL.ITEM_SDUK = IM.ITEM_SDUK
			AND FTOL.SOURCE_SYSTEM_KEY = IM.SOURCE_SYSTEM_KEY
			)
    where FTO.SOURCE_SYSTEM_KEY in {source_system_key}  --T1.2                                                    
	)    
    
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q3 - fact_order_line_details_stg
def get_query_q3(hwm,days_back,part_key, source_system_key):
#def get_query_q3(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    
 CREATE OR REPLACE TEMP VIEW fact_order_line_details_stg as (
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
            FOLD.LOFST_EXPIRATION_DATE,
            FOLD.HOLD_CODE,
            FOLD.RECEIPT_NUMBER,
            FOLD.is_deleted,
			FOLD.SHIPPED_QUANTITY, --c4.0
            FOLD.TZ_OFFSET_EXPIRATION_DATE	--T5.0
        FROM {fact_order_line_details} FOLD
         LEFT JOIN {dim_item}  ITM      ON FOLD.ITEM_SDUK=ITM.ITEM_KEY
         AND FOLD.SOURCE_SYSTEM_KEY=ITM.SOURCE_SYSTEM_KEY
         where FOLD.is_deleted = 0  
         and FOLD.SOURCE_SYSTEM_KEY in {source_system_key}  --T1.2                                                              
    )   
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q4 - var_inbound_tv_fix
def get_query_q4(hwm,days_back,part_key,source_system_key):
#def get_query_q4(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    
  CREATE OR REPLACE TEMP VIEW var_inbound_tv_fix
AS (
	SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
        ,FTO.CLIENT_SDUK -- T2.0                                           
		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY
		,NULL AS DP_ORGENTITY_KEY
		,UPPER(FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY) FacilityId
		,FTO.warehosue_WAREHOUSE_CODE FacilityCode
		,FTO.UPS_ORDER_NUMBER
		-- ,FTO.CUSTOMER_ORDER_NUMBER ClientASNNumber
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY != 1011 THEN FTO.CUSTOMER_ORDER_NUMBER  ELSE
		 CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.CUSTOMER_ORDER_NUMBER ELSE  FTD.CLIENT_ASN END 
		 END ClientASNNumber
		-- ,FTO.UPS_ORDER_NUMBER UPSASNNumber
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY != 1011 THEN FTO.UPS_ORDER_NUMBER  ELSE
		 CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER ELSE  F.UPS_ORDER_NUMBER END 
		 END UPSASNNumber
		-- ,FTO.SOURCE_SYSTEM_KEY AS ASN_SOURCE_SYSTEM_KEY
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY != 1011 THEN FTO.SOURCE_SYSTEM_KEY ELSE
		 F.SOURCE_SYSTEM_KEY  END ASN_SOURCE_SYSTEM_KEY
		,FTO.SOURCE_SYSTEM_KEY
		,FTO.IS_MANAGED
		,FTO.ORDER_SDUK
		,case when FTO.rn > 1 then 1 else FTO.is_deleted end is_deleted
		,FTO.CREATION_DATE_KEY
		,FTO.CREATION_MONTH_KEY
	FROM fact_order_tv FTO
	LEFT JOIN {fact_transport_details} FTD  
 		ON (FTO.SOURCE_SYSTEM_KEY=FTD.SOURCE_SYSTEM_KEY AND FTO.UPS_ORDER_NUMBER=FTD.UPS_ORDER_NUMBER)
	LEFT JOIN {fact_order} F
		ON  F.CUSTOMER_ORDER_NUMBER = CASE WHEN FTO.IS_MANAGED = 0 AND FTO.SOURCE_SYSTEM_KEY != 1011 THEN FTO.CUSTOMER_ORDER_NUMBER ELSE FTD.CLIENT_ASN END
		AND F.IS_ASN = 1  
		AND F.SOURCE_SYSTEM_KEY = 1017
		AND FTO.SOURCE_SYSTEM_KEY = 1011 AND NVL(FTD.CLIENT_ASN,'') <> ''
	WHERE FTO.IS_INBOUND = 1
		AND FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY IS NOT NULL
		AND CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011  AND  NVL(FTD.CLIENT_ASN,'') = '' THEN false ELSE true END
		AND FTO.SOURCE_SYSTEM_KEY in {source_system_key}  --T1.2
	)
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q5 - var_inbound_line_tv_1
def get_query_q5(hwm,days_back,part_key,source_system_key):
#def get_query_q5(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    
   CREATE OR REPLACE TEMP VIEW var_inbound_line_tv_1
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
		,FIL.UTC_INBND_LINE_CREATION_DATE
  		,FIL.TZ_OFFSET_INBND_HDR_CREATION_DATE	--T5.0
        ,FIL.UTC_IL_FIRST_RCVD_DATE --added as part of version 1.1
        ,FIL.TZ_OFFSET_IL_FIRST_RCVD_DATE		--T5.0
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_2
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_10
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_11
		,FIL.PO_HEADER_NUMBER
		,NULL AS IL_LAST_PUTAWAY_DATE
		,FIL.CASES AS CASES --c6.0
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
        ,case when INB.source_system_key = 1002 then row_number() over(partition by INB.SOURCE_SYSTEM_KEY,INB.ORDER_SDUK || '|' || nvl(FIL.inbound_line_sduk, '') order by INB.CREATION_DATE_KEY desc) else 0 end rn
        ,FIL.DISPOSITION_CODE		--T4.0
		,FIL.UTC_INBND_HDR_CREATION_DATE --C8.0
	FROM var_inbound_tv_fix INB
	LEFT JOIN {fact_inbound_line} FIL ON FIL.ASN_HEADER_NUMBER = INB.UPSASNNumber
		AND FIL.SOURCE_SYSTEM_KEY = INB.ASN_SOURCE_SYSTEM_KEY
	WHERE INB.SOURCE_SYSTEM_KEY = 1002 and INB.SOURCE_SYSTEM_KEY in {source_system_key} )  --T1.2

    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q6 - var_inbound_line_tv_2
def get_query_q6(hwm,days_back,part_key,source_system_key):
#def get_query_q6(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    CREATE OR REPLACE TEMP VIEW var_inbound_line_tv_2
AS (
   SELECT FIL.inbound_line_sduk AS SDUK
        ,FIL.CLIENT_SDUK -- T2.0                                                    
		,C.GLD_ACCOUNT_MAPPED_KEY AccountId
		,C.DP_SERVICELINE_KEY
		,NULL AS DP_ORGENTITY_KEY
		,UPPER(W.GLD_WAREHOUSE_MAPPED_KEY) FacilityId
		,W.WAREHOUSE_CODE AS FacilityCode
		,NULL AS UPS_ORDER_NUMBER
		,NULL AS ClientASNNumber
		,FIL.SOURCE_SYSTEM_KEY
		,NULL AS IS_MANAGED
		,FIL.ASN_HEADER_NUMBER AS UPSASNNumber
		,FIL.SOURCE_SYSTEM_KEY AS ASN_SOURCE_SYSTEM_KEY
		,FIL.ITEM_KEY
		,FIL.RCPT_HEADER_NUMBER
		,FIL.RCPT_LINE_NUMBER
		,FIL.INBND_LINE_SHIPPED_QTY
		,FIL.INBND_LINE_RECEIVED_QTY
		,FIL.INBND_HDR_CREATION_DATE
		,FIL.UTC_INBND_LINE_CREATION_DATE
		,FIL.TZ_OFFSET_INBND_HDR_CREATION_DATE	--T5.0
        ,FIL.UTC_IL_FIRST_RCVD_DATE --added as part of version 1.1
        ,FIL.TZ_OFFSET_IL_FIRST_RCVD_DATE		--T5.0
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_2
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_10
		,FIL.SOURCE_INBOUND_LINE_REFERENCE_11
		,FIL.PO_HEADER_NUMBER
		,NULL AS IL_LAST_PUTAWAY_DATE
		,NULL AS CASES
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
        ,case when FIL.source_system_key = 1002 then row_number() over(partition by FIL.SOURCE_SYSTEM_KEY,FIL.INBOUND_LINE_SDUK order by coalesce(FIL.UTC_INBND_HDR_SHIPPED_DATE,FIL.UTC_INBND_LINE_CREATION_DATE) desc) else 0 end rn
        ,FIL.DISPOSITION_CODE		--T4.0
		,FIL.UTC_INBND_HDR_CREATION_DATE --C8.0
	FROM {fact_inbound_line} FIL
	LEFT JOIN {dim_customer} C ON FIL.CLIENT_SDUK = C.CUSTOMER_ACCOUNT_SDUK
		AND FIL.SOURCE_SYSTEM_KEY = C.SOURCE_SYSTEM_KEY
	LEFT JOIN {dim_warehouse} W ON FIL.WAREHOUSE_SDUK = W.WAREHOUSE_SDUK
		AND FIL.SOURCE_SYSTEM_KEY = W.SOURCE_SYSTEM_KEY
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

def get_query_q6_1(hwm,days_back,part_key,source_system_key):
#def get_query_q6_1(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    CREATE OR REPLACE TEMP VIEW var_inbound_line_tv_3
AS (
SELECT  INB.ORDER_SDUK || '|' || nvl(FIL.inbound_line_sduk,'') as SDUK 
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
        ,FIL.INBND_HDR_CREATION_DATE           --- version 1.4
        ,FIL.UTC_INBND_LINE_CREATION_DATE      --- version 1.4
        ,FIL.TZ_OFFSET_INBND_HDR_CREATION_DATE	--T5.0
        ,FIL.UTC_IL_FIRST_RCVD_DATE --added as part of version 1.1
        ,FIL.TZ_OFFSET_IL_FIRST_RCVD_DATE		--T5.0
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_2
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_10
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_11
        ,FIL.PO_HEADER_NUMBER
        ,NULL AS IL_LAST_PUTAWAY_DATE
        ,FIL.CASES AS CASES  --c6.0
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_1 ----> Code change sprint 54
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_3 ----> Code change sprint 54
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_4 ----> Code change sprint 54
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_5 ----> Code change sprint 54
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_6 ----> Code change sprint 57
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_7 ----> Code change sprint 57
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_8 ----> Code change sprint 57
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_9 ----> Code change sprint 57
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_12 ----> Code change sprint 57
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_13 ----> Code change sprint 57
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_14 ----> Code change sprint 57
        ,FIL.SOURCE_INBOUND_LINE_REFERENCE_15 ----> Code change sprint 57
        ,FIL.SOURCE_INBOUND_LINE_NUMBER AS LineNumber   ----> version 1.6
        ,Greatest(INB.is_deleted,FIL.is_deleted) as is_deleted
        ,INB.CREATION_DATE_KEY
        ,INB.CREATION_MONTH_KEY
        ,1 rn  --v1.5
        ,FIL.DISPOSITION_CODE		--T4.0
		,FIL.UTC_INBND_HDR_CREATION_DATE --C8.0
        FROM var_inbound_tv_fix INB  
        LEFT JOIN {fact_inbound_line} FIL ON FIL.SOURCE_INBOUND_HEADER_NUMBER = INB.UPSASNNumber AND FIL.SOURCE_SYSTEM_KEY = INB.ASN_SOURCE_SYSTEM_KEY
        AND CASE WHEN INB.source_system_key in (1009, 1016, 1023, 1028) then 
        INB.CLIENT_SDUK = FIL.CLIENT_SDUK  ELSE TRUE      END --T2.0
WHERE INB.SOURCE_SYSTEM_KEY <> 1002 
AND CASE WHEN INB.SOURCE_SYSTEM_KEY in (1001) THEN (FIL.inbound_line_sduk IS NOT NULL AND INB.ORDER_SDUK is not null) ELSE TRUE end  --c7.0
and INB.SOURCE_SYSTEM_KEY in {source_system_key}  --T1.2

	) 
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Q7 - digital_summary_inbound_line_stg
def get_query_q7(hwm,days_back,part_key,source_system_key ):
#def get_query_q7(hwm,days_back,part_key ):
    logger.debug("hwm: " + str(hwm))
    query =("""
    
    CREATE OR REPLACE TEMP VIEW digital_summary_inbound_line_stg
AS (
with var_inbound_line_tv as (select * from var_inbound_line_tv_1 union select * from var_inbound_line_tv_2 union select * from var_inbound_line_tv_3)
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
			,TD.UTC_INBND_LINE_CREATION_DATE 
            ,TD.LineNumber 
			,case when TD.rn > 1 then 1 else TD.is_deleted end ORDER BY TD.IL_LAST_PUTAWAY_DATE DESC
			) AS ReceivedQuantity
		,TD.INBND_HDR_CREATION_DATE CreationDateTime
		,TD.UTC_INBND_HDR_CREATION_DATE UTC_CreationDateTime				--T5.0  --c8.0
		,TD.TZ_OFFSET_INBND_HDR_CREATION_DATE TZ_OFFSET_CreationDateTime	--T5.0
		,ITEM.PART_NUMBER SKU
		,ITEM.PART_DESCRIPTION SKUDescription
		,case when TD.SOURCE_SYSTEM_KEY in (1001,1009,1011,1023,1014,1017,1016,1012,1027,1028,1029) then concat(CAST(ITEM.ITEM_LENGTH as VARCHAR(100)),'*',CAST(ITEM.ITEM_WIDTH as VARCHAR(100)),'*',CAST(ITEM.ITEM_HEIGHT as VARCHAR(100) )) else lower(ITEM.ITEM_DIMENSIONS) end as SKUDimensions --v1.5 -- CHANGED AS PART OF DEFECT UPSGLD-23666 --T1.1 change add 1027 --v2.0 -- T3.0 --T3.1 change add 1029  --c6.0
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
        ,NVL(TD.UTC_IL_FIRST_RCVD_DATE,TD.UTC_INBND_LINE_CREATION_DATE) CreationDateTime_rcpt --Added as part of Version 1.1
        ,NVL(TD.UTC_IL_FIRST_RCVD_DATE,TD.UTC_INBND_LINE_CREATION_DATE) UTC_CreationDateTime_rcpt	--T5.0
        ,NVL(TD.TZ_OFFSET_IL_FIRST_RCVD_DATE,TD.TZ_OFFSET_INBND_HDR_CREATION_DATE) TZ_OFFSET_CreationDateTime_rcpt	--T5.0
		,TD.LineNumber
		,case when TD.rn > 1 then 1 else TD.is_deleted end IS_DELETED
        ,TD.CREATION_DATE_KEY
        ,TD.CREATION_MONTH_KEY
        ,TD.DISPOSITION_CODE		--T4.0
	FROM var_inbound_line_tv TD
	LEFT JOIN {dim_item} ITEM ON TD.ITEM_KEY = ITEM.ITEM_KEY
		AND TD.ASN_SOURCE_SYSTEM_KEY = ITEM.SOURCE_SYSTEM_KEY 
     AND CASE WHEN TD.source_system_key in (1009, 1016, 1023, 1028) then
        TD.CLIENT_SDUK = ITEM.CUSTOMER_ACCOUNT_NUMBER ELSE TRUE END --T2.0                                                       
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
            ,NVL(TD.UTC_IL_FIRST_RCVD_DATE,TD.UTC_INBND_LINE_CREATION_DATE) --Added as part of Version 1.1
			,TD.LineNumber 
			,case when TD.rn > 1 then 1 else TD.is_deleted end ORDER BY TD.SDUK || '|' || nvl(ITEM.item_sduk, '') DESC
			) = 1
		AND TD.AccountId IS NOT NULL 
        and TD.rn = 1
		and TD.SOURCE_SYSTEM_KEY in {source_system_key} --T1.2                                                        
	)
    
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key, source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Cosmos query
def get_query_cosmos(hwm,days_back,part_key,source_system_key):
#def get_query_cosmos(hwm,days_back,part_key):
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
	FROM digital_summary_order_lines_tv OL
	LEFT OUTER JOIN fact_order_line_details_stg LD ON 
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
					'VSN', array_sort(array(coalesce(LD.VENDOR_SERIAL_NUMBER, ''))), 'VCL', array_sort(array(coalesce(LD.VENDOR_LOT_NUMBER, ''))), 'LPN', array_sort(array(coalesce(LD.LPN_NUMBER, ''))), 'Designator', array_sort(array(coalesce(LD.DISPOSITION_VALUE, ''))), 'UTC_expirationDate', CASE 
					WHEN LD.ItemNumber = OL.SKU
						THEN LD.UTC_EXPIRATION_DATE
					END,'TZ_OFFSET_expirationDate', CASE 
					WHEN LD.ItemNumber = OL.SKU
						THEN LD.TZ_OFFSET_EXPIRATION_DATE
					END)) orderlinedetail		--T5.0
	FROM digital_summary_order_lines_tv OL
	LEFT OUTER JOIN fact_order_line_details_stg LD ON 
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
	FROM digital_summary_inbound_line_stg IL
	LEFT OUTER JOIN fact_order_line_details_stg LD ON LD.UPS_Order_Number = IL.UPSOrderNumber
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
	FROM fact_order_line_details_stg LD
	WHERE LD.is_deleted = 0
		AND LD.dl_update_timestamp > '{hwm}'
	)
	,union_query
AS (
	SELECT 
	      distinct  --C8.0 
		     md5(CONCAT (
				nvl(OL.AccountId, '')
				,nvl(OL.FacilityId, '')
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
				THEN array(named_struct('itemNumber', NULL, 'vendorLotNumber', NULL, 'vendorSerialNumber', NULL, 'expirationDate', NULL,'ShippedQuantity',NULL, 'VSN', array(''), 'VCL', array(''), 'LPN', array(''), 'Designator', array(''), 'UTC_expirationDate', NULL, 'TZ_OFFSET_expirationDate', NULL)) --T5.0
			ELSE OLD.orderlinedetail
			END AS OrderLineDetail --c4.0
		,OLVD.OrderLineVendorDetail_search AS OrderLineVendorDetail
		,
		---- sprint 57
		OLVD.OrderLineVendorDetail_search AS OrderLineVendorDetail_search
		,OL.CarrierCode
		,OL.ShipmentLineCanceledReason AS lineCancelledReason
		,date_format(OL.ShipmentLineCanceledDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS lineCancelledDateTime
  		,date_format(OL.UTC_ShipmentLineCanceledDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_lineCancelledDateTime	--T5.0
  		,OL.TZ_OFFSET_ShipmentLineCanceledDate AS TZ_OFFSET_lineCancelledDateTime	--T5.0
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
		,cast(NULL AS string) UTC_CreationDateTime_rcpt --T5.0
		,NULL TZ_OFFSET_CreationDateTime_rcpt 			--T5.0
		,cast(NULL AS TIMESTAMP) AS CreationDateTime
		,cast(NULL AS TIMESTAMP) AS UTC_CreationDateTime	--T5.0
		,NULL AS TZ_OFFSET_CreationDateTime					--T5.0
		,cast(NULL AS TIMESTAMP) AS CreationDateTime_ms
		,cast(NULL AS TIMESTAMP) AS UTC_CreationDateTime_ms	--T5.0
		,NULL AS TZ_OFFSET_CreationDateTime_ms				--T5.0
		,date_format(O.SummaryDateTimeReceived, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeReceived
		,date_format(O.UTC_SummaryDateTimeReceived, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeReceived	--T5.0
  		,cast(right(O.TZ_OFFSET_SummaryDateTimeReceived, length(O.TZ_OFFSET_SummaryDateTimeReceived) - 19) as decimal(4,2))  AS TZ_OFFSET_SummaryDateTimeReceived	--T5.0
		,date_format(O.SummaryDateTimeShipped, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeShipped
		,date_format(O.UTC_SummaryDateTimeShipped, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeShipped		--T5.0
  		,cast(right(O.TZ_OFFSET_SummaryDateTimeShipped, length(O.TZ_OFFSET_SummaryDateTimeShipped) - 19) as decimal(4,2))  AS TZ_OFFSET_SummaryDateTimeShipped		--T5.0
		,O.IS_ASN
		,O.OrderNumber
		,OL.is_deleted
		,O.shipmentOrderNumber -- version 1.4 Added shipmentOrderNumber
		,O.LoadID -- version 1.4 Added LoadId
        ,OL.CREATION_DATE_KEY
        ,OL.CREATION_MONTH_KEY
		,null as CASES  --c6.0
        ,OL.Nvl_OrderLineCancelledFlag --c1.0
        ,OL.Nvl_OrderCancelledFlag --c1.0
        ,OL.ALLOC_QTY   as allocationQuantity --T1.1
        ,OL.CANCEL_QTY  as cancelQuantity     --T1.1
        ,OL.BACKORD_QTY as backOrderQuantity  --T1.1
        ,OL.DOM_ORDER_NUMBER as DOM_ORDER_NO  --T1.1
		,OL.CLIENT_SDUK --T2.0                        
		,OL.DISPOSITION_CODE	--T4.0
	FROM digital_summary_order_lines_tv OL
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
			,max(DSO.UTC_ORDER_PLACED_DATE) AS UTC_SummaryDateTimeReceived	--T5.0
  			,MAX(concat(date_format(DSO.ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss'),format_number(DSO.TZ_OFFSET_ORDER_PLACED_DATE,'00.00'))) as  TZ_OFFSET_SummaryDateTimeReceived --T5.0
			,max(DSO.ORIGIN_TIME_ZONE) AS OriginTimeZone
			,max(DSO.cust_DP_SERVICELINE_KEY) AS DP_SERVICELINE_KEY
			,max(DSO.ORDER_SHIPPED_DATE) AS SummaryDateTimeShipped
			,max(DSO.UTC_ORDER_SHIPPED_DATE) AS UTC_SummaryDateTimeShipped	--T5.0
   			,MAX(concat(date_format(DSO.ORDER_SHIPPED_DATE, 'yyyy-MM-dd HH:mm:ss'),format_number(DSO.TZ_OFFSET_ORDER_SHIPPED_DATE,'00.00'))) as  TZ_OFFSET_SummaryDateTimeShipped --T5.0
			,max(DSO.IS_ASN) AS IS_ASN
			,NVL(FTTRC.SHIPMENT_ORDER_NUMBER, FTTR.SHIPMENT_ORDER_NUMBER) AS shipmentOrderNumber --T6.0
			,NVL(FTTRC.LOAD_ID, FTTR.LOAD_ID) AS LoadID --T6.0
		FROM fact_order_tv DSO --TBD
		LEFT JOIN {fact_order_reference} FTOR ON (
				FTOR.SOURCE_SYSTEM_KEY = DSO.SOURCE_SYSTEM_KEY
				AND FTOR.UPS_ORDER_NUMBER = DSO.UPS_ORDER_NUMBER
                AND CASE WHEN DSO.source_system_key in (1009, 1016, 1023, 1028) then  FTOR.CLIENT_SDUK = DSO.CLIENT_SDUK ELSE TRUE END --T2.0 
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
    	--T6.0 Start
    	LEFT JOIN {fact_transportation} FTTRC ON (FTTRC.SOURCE_SYSTEM_KEY in (1011)
			AND FTTRC.CNSLDTD_SHIPMENT_FLAG = 'TRUE'
  			AND FTTRC.UPS_WMS_ORDER_NUMBER = DSO.PICKUP_NO
			AND DSO.SOURCE_SYSTEM_KEY = 1016 and length(DSO.PICKUP_NO) > 1
     		)
		--T6.0 End
		WHERE is_inbound in (0,3)  --T1.1
		GROUP BY DSO.UPS_ORDER_NUMBER
			,DSO.SOURCE_SYSTEM_KEY
            ,DSO.CLIENT_SDUK -- T2.0  
			,is_inbound
			,NVL(FTTRC.SHIPMENT_ORDER_NUMBER,FTTR.SHIPMENT_ORDER_NUMBER) --T6.0
			,NVL(FTTRC.LOAD_ID, FTTR.LOAD_ID) -- version 1.4 --T6.0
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
			SELECT CASE 
					WHEN collect_set(named_struct('itemNumber', LD.ItemNumber, 'vendorLotNumber', LD.VENDOR_LOT_NUMBER, 'vendorSerialNumber', LD.VENDOR_SERIAL_NUMBER, 'expirationDate', LD.EXPIRATION_DATE,'ShippedQuantity',LD.SHIPPED_QUANTITY,'UTC_expirationDate', LD.UTC_EXPIRATION_DATE,'TZ_OFFSET_expirationDate', LD.TZ_OFFSET_EXPIRATION_DATE )) = array()
						THEN array(named_struct('itemNumber', NULL, 'vendorLotNumber', NULL, 'vendorSerialNumber', NULL, 'expirationDate', NULL,'ShippedQuantity',NULL, 'VSN', array(''), 'VCL', array(''), 'LPN', array(''), 'Designator', array(''),'UTC_expirationDate', NULL, 'TZ_OFFSET_expirationDate', NULL))
					ELSE array_sort(collect_set(named_struct('itemNumber', LD.ItemNumber, 'vendorLotNumber', LD.VENDOR_LOT_NUMBER, 'vendorSerialNumber', LD.VENDOR_SERIAL_NUMBER, 'expirationDate', LD.EXPIRATION_DATE,'ShippedQuantity',LD.SHIPPED_QUANTITY, 'VSN', array(''), 'VCL', array(''), 'LPN', array(''), 'Designator', array(''), 'UTC_expirationDate', LD.UTC_EXPIRATION_DATE,'TZ_OFFSET_expirationDate', LD.TZ_OFFSET_EXPIRATION_DATE)))
					END val --c4.0	--T5.0
			FROM fact_order_line_details_stg LD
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
  		,cast(NULL AS string) AS UTC_lineCancelledDateTime			--T5.0
  		,cast(NULL AS string) AS TZ_OFFSET_lineCancelledDateTime	--T5.0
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
		,date_format(IL.UTC_CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss') UTC_CreationDateTime_rcpt	--T5.0
  		,IL.TZ_OFFSET_CreationDateTime_rcpt TZ_OFFSET_CreationDateTime_rcpt							--T5.0
		,
		-- version 1.3
		date_format(IL.CreationDateTime, 'yyyy-MM-dd HH:mm:ss') CreationDateTime
		,date_format(IL.UTC_CreationDateTime, 'yyyy-MM-dd HH:mm:ss') UTC_CreationDateTime			--T5.0
		,IL.TZ_OFFSET_CreationDateTime TZ_OFFSET_CreationDateTime									--T5.0
		,date_format(IL.CreationDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') CreationDateTime_ms
		,date_format(IL.UTC_CreationDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_CreationDateTime_ms	--T5.0
		,IL.TZ_OFFSET_CreationDateTime TZ_OFFSET_CreationDateTime_ms								--T5.0
		,
		--IL.PutAwayDate,
		date_format(O.SummaryDateTimeReceived, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeReceived
		,date_format(O.UTC_SummaryDateTimeReceived, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeReceived 	--T5.0
		,cast(right(O.TZ_OFFSET_SummaryDateTimeReceived,length(O.TZ_OFFSET_SummaryDateTimeReceived) - 19) as decimal(4,2))  AS TZ_OFFSET_SummaryDateTimeReceived --T5.0
		,date_format(O.SummaryDateTimeShipped, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeShipped
		,date_format(O.UTC_SummaryDateTimeShipped, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeShipped		--T5.0
  		,cast(right(O.TZ_OFFSET_SummaryDateTimeShipped,length(O.TZ_OFFSET_SummaryDateTimeShipped) - 19) as decimal(4,2)) AS TZ_OFFSET_SummaryDateTimeShipped	--T5.0
		--,CASE WHEN IL.SourceSystemKey = 1011 AND NVL(IL.ClientASNNumber, '') <> '' THEN 1 ELSE NVL(O.IS_ASN,0) END AS IS_ASN --T3.0 change
		,NVL(O.IS_ASN,0) AS IS_ASN --c5.0
		,O.OrderNumber
		,IL.is_deleted
		,O.shipmentOrderNumber
		,O.LoadID
        ,IL.CREATION_DATE_KEY
        ,IL.CREATION_MONTH_KEY
        ,cast(IL.CASES as int) CASES    --v1.5 Softeon changes  --c6.0  
        ,'N' AS Nvl_OrderLineCancelledFlag --c1.0
        ,O.Nvl_OrderCancelledFlag --c1.0
        ,0 as allocationQuantity  --T1.1
        ,0 as cancelQuantity      --T1.1
        ,0 as backOrderQuantity   --T1.1
        ,'' as DOM_ORDER_NO       --T1.1
		,IL.CLIENT_SDUK -- T2.0                         
		,IL.DISPOSITION_CODE		--T4.0
	FROM digital_summary_inbound_line_stg IL --Below inner join changed to left join sprint 57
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
			,max(DSO.UTC_ORDER_PLACED_DATE) AS UTC_SummaryDateTimeReceived	--T5.0
			,MAX(concat(date_format(DSO.UTC_ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss'),format_number(DSO.TZ_OFFSET_ORDER_PLACED_DATE,'00.00'))) as  TZ_OFFSET_SummaryDateTimeReceived 	--T5.0
			,max(DSO.ORIGIN_TIME_ZONE) AS OriginTimeZone
			,max(DSO.cust_DP_SERVICELINE_KEY) AS DP_SERVICELINE_KEY
			,max(DSO.ORDER_SHIPPED_DATE) AS SummaryDateTimeShipped
			,max(DSO.UTC_ORDER_SHIPPED_DATE) AS UTC_SummaryDateTimeShipped	--T5.0
			,MAX(concat(date_format(DSO.UTC_ORDER_SHIPPED_DATE, 'yyyy-MM-dd HH:mm:ss'),format_number(DSO.TZ_OFFSET_ORDER_SHIPPED_DATE,'00.00'))) as  TZ_OFFSET_SummaryDateTimeShipped 	--T5.0
			,max(DSO.IS_ASN) AS IS_ASN
			,NVL(FTTRC.SHIPMENT_ORDER_NUMBER, FTTR.SHIPMENT_ORDER_NUMBER) AS shipmentOrderNumber
			,NVL(FTTRC.LOAD_ID, FTTR.LOAD_ID) AS LoadID --T6.0
            ,nvl(max(DSO.ORDER_CANCELLED_FLAG), 'N') Nvl_OrderCancelledFlag --c1.0 --T6.0
		FROM fact_order_tv DSO --TBD
		LEFT JOIN {fact_order_reference} FTOR ON (
				FTOR.SOURCE_SYSTEM_KEY = DSO.SOURCE_SYSTEM_KEY
				AND FTOR.UPS_ORDER_NUMBER = DSO.UPS_ORDER_NUMBER
                AND CASE WHEN DSO.source_system_key in (1009, 1016, 1023, 1028) then
                FTOR.CLIENT_SDUK = DSO.CLIENT_SDUK ELSE TRUE END --T2.0                         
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
        --T6.0 Start
    	LEFT JOIN {fact_transportation} FTTRC ON (FTTRC.SOURCE_SYSTEM_KEY in (1011)
			AND FTTRC.CNSLDTD_SHIPMENT_FLAG = 'TRUE'
  			AND FTTRC.UPS_WMS_ORDER_NUMBER = DSO.PICKUP_NO
			AND DSO.SOURCE_SYSTEM_KEY = 1016 and length(DSO.PICKUP_NO) > 1
     		)
		--T6.0 End
		WHERE is_inbound = 1
		GROUP BY DSO.UPS_ORDER_NUMBER
			,DSO.SOURCE_SYSTEM_KEY
            ,DSO.CLIENT_SDUK -- T2.0  
			,is_inbound
			,NVL(FTTRC.SHIPMENT_ORDER_NUMBER, FTTR.SHIPMENT_ORDER_NUMBER) --T6.0
			,NVL(FTTRC.LOAD_ID, FTTR.LOAD_ID) -- version 1.4 --T6.0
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
			SELECT CASE 
					WHEN collect_set(named_struct('itemNumber', LD.ItemNumber, 'vendorLotNumber', LD.VENDOR_LOT_NUMBER, 'vendorSerialNumber', LD.VENDOR_SERIAL_NUMBER, 'expirationDate', LD.EXPIRATION_DATE,'ShippedQuantity',LD.SHIPPED_QUANTITY)) = array()
						THEN array(named_struct('itemNumber', NULL, 'vendorLotNumber', NULL, 'vendorSerialNumber', NULL, 'expirationDate', NULL,'ShippedQuantity',NULL, 'VSN', array(''), 'VCL', array(''), 'LPN', array(''), 'Designator', array(''), 'UTC_expirationDate', NULL,'TZ_OFFSET_expirationDate', NULL))
					ELSE array_sort(collect_set(named_struct('itemNumber', LD.ItemNumber, 'vendorLotNumber', LD.VENDOR_LOT_NUMBER, 'vendorSerialNumber', LD.VENDOR_SERIAL_NUMBER, 'expirationDate', LD.EXPIRATION_DATE,'ShippedQuantity',LD.SHIPPED_QUANTITY, 'VSN', array(''), 'VCL', array(''), 'LPN', array(''), 'Designator', array(''),'UTC_expirationDate', LD.UTC_EXPIRATION_DATE,'TZ_OFFSET_expirationDate', LD.TZ_OFFSET_EXPIRATION_DATE)))
					END val --c4.0	--T5.0
			FROM fact_order_line_details_stg LD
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
  		,cast(NULL AS string) AS UTC_lineCancelledDateTime			--T5.0
  		,cast(NULL AS string) AS TZ_OFFSET_lineCancelledDateTime	--T5.0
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
		,date_format(IL.UTC_CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss') UTC_CreationDateTime_rcpt				--T5.0
  		,IL.TZ_OFFSET_CreationDateTime_rcpt TZ_OFFSET_CreationDateTime_rcpt	--T5.0
		,date_format(IL.CreationDateTime, 'yyyy-MM-dd HH:mm:ss') CreationDateTime
		,date_format(IL.UTC_CreationDateTime, 'yyyy-MM-dd HH:mm:ss') UTC_CreationDateTime	--T5.0
		,IL.TZ_OFFSET_CreationDateTime TZ_OFFSET_CreationDateTime	--T5.0
		,date_format(IL.CreationDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') CreationDateTime_ms
  		,date_format(IL.UTC_CreationDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_CreationDateTime_ms	--T5.0
    	,IL.TZ_OFFSET_CreationDateTime TZ_OFFSET_CreationDateTime_ms	--T5.0
		,date_format(IL.CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeReceived
		,date_format(IL.UTC_CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeReceived	--T5.0
		,IL.TZ_OFFSET_CreationDateTime_rcpt AS TZ_OFFSET_SummaryDateTimeReceived	--T5.0
		,date_format(IL.CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeShipped
		,date_format(IL.UTC_CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_SummaryDateTimeShipped	--T5.0
		,IL.TZ_OFFSET_CreationDateTime_rcpt AS TZ_OFFSET_SummaryDateTimeShipped	--T5.0
		,0 AS IS_ASN -- CHANGED FOR DEFECT UPSGLD-21793
		,array('') AS OrderNumber
		,IL.is_deleted
		,'null' AS shipmentOrderNumber ---- version 1.4 Added shipmentOrderNumber
		,'null' AS LoadID ---- version 1.4 Added LoadID
        ,IL.CREATION_DATE_KEY
        ,IL.CREATION_MONTH_KEY
		,cast(IL.CASES as int) as CASES  --c6.0
        ,'N' AS Nvl_OrderLineCancelledFlag --c1.0
        ,'N' AS Nvl_OrderCancelledFlag --c1.0
        ,0 as allocationQuantity  --T1.1
        ,0 as cancelQuantity      --T1.1
        ,0 as backOrderQuantity   --T1.1
        ,'' as DOM_ORDER_NO       --T1.1
		,IL.CLIENT_SDUK --T2.0                        
  		,IL.DISPOSITION_CODE		--T4.0
	FROM digital_summary_inbound_line_stg IL
	LEFT OUTER JOIN {dim_warehouse} dimDW ON dimDW.GLD_WAREHOUSE_MAPPED_KEY = IL.FacilityId
		AND dimDW.SOURCE_SYSTEM_KEY = IL.SourceSystemKey
	WHERE IL.SourceSystemKey = 1002
		AND IL.UPSOrderNumber IS NULL
		AND IL.CreationDateTime_rcpt >= CURRENT_DATE - {days_back}
	)
SELECT *
FROM union_query  where SourceSystemKey in {source_system_key} --T1.2  
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Delta Soft Delete
def soft_delete_query(source_system_key):
#def soft_delete_query():
    query="""
WITH TEMP
AS (
	SELECT DISTINCT t.id
		,il.Source_System_Key SourceSystemKey
	FROM {digital_summary_order_lines} t
	JOIN var_inbound_line_tv_1 il ON (
			il.ups_order_number = t.upsordernumber
			AND il.Source_System_Key = t.SourceSystemKey
			)
	where t.SourceSystemKey in {source_system_key} --T1.2	
	UNION
	
	SELECT DISTINCT t.id
		,il.Source_System_Key SourceSystemKey
	FROM {digital_summary_order_lines} t
	JOIN var_inbound_line_tv_2 il ON (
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

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'digital_summary_order_lines'
    target_table = f'{schema}.{table_name}'
    source=f'{hwm_reference}'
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
        ##hwm changes added c9.0  -- start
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
        ##hwm changes added c9.0  -- end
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
            part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
            part_df.cache()
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return
            unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
            unique_partitions = partition_key_string(part_df,'["Source_system_key","CREATION_DATE_KEY"]') #c3.0
            #unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey","CREATION_DATE_KEY"]')
            unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]') #c3.0                                       
            part_key = unique_month_partitions.replace('t.','')
        else:
            part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
            part_df.cache()
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return        
            unique_partitions=partition_key_string(part_df,'["Source_system_key"]')  #c3.0
            unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')  #c3.0
            part_key = unique_partitions.replace('t.','') #c3.0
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
        
        logger.info('Reading Q6_1 ...')
        spark.sql(get_query_q6_1(hwm,days_back,part_key,source_system_key))
        
        logger.info('Reading Q7 ...')
        spark.sql(get_query_q7(hwm,days_back,part_key,source_system_key))
        
        logger.info('Getting source query')
        source_query = get_query_cosmos(hwm,days_back,part_key,source_system_key)
        
        logger.info('Soft Delete start ...')
        spark.sql(soft_delete_query(source_system_key))
        logger.info('Soft Delete completed ...')

        logger.info('Reading source data ...')
        src_df = spark.sql(source_query)
        # logger.info('source data count... ' + str(src_df.count()))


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
        purge_clause = f"sourcesystemkey in {source_system_key} and SummaryDateTimeReceived < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)
                      
        logger.info('Process finished successfully.')
        
        #optimize
		#optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")

        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added updating is_processed flag c9.0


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
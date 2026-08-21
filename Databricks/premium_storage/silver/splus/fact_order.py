# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC v1.0  Srijina Kongatan cw000001917 - Sprint 66 Change Updated IS_INBOUND to 2 and SOURCE_ORDER_SUB_TYPE to 'Transportation' for Transportation Data
# MAGIC <br/>v2.0 Venkata Ramayanam Sprint 69 - Added transport only milestone
# MAGIC <br>v3.0 Srijina Kongatan Sprint 66 - Modified Milestone
# MAGIC <br> v4.0 Srijina Kongatan Sprint 70 - Modified IS_MANAGED for Transport only data 
# MAGIC <br> c1.0 Nihanth Sprint 74 - UPSGLD-28786 Modified the order_placed_date for INT_ASN_NBR
# MAGIC <br> c1.1 Nandhini Sprint 80 - bug-26475 Modified the Order_SDUK logic for ASN Number
# MAGIC <br>PS-1.2 Nikhil Dhand CW000001745 Added account id filter</br>
# MAGIC <br>c1.3 added offset value cw000001913
# MAGIC <br>T1.0 SPL change for Managed shipments to outbound shipments
# MAGIC <br>c1.4 Nihanth new changes for carrier_carrier_name and carrier_level_of_service_desc columns
# MAGIC <br>c1.5 Nihanth Added customer offboarding changes
# MAGIC <br>c1.6 Invalid time zone issue fix
# MAGIC <br>c1.7 Nihanth Revert customer offboarding changes
# MAGIC <br>c1.8 Venkata/Nihanth Handle Warehousecodes with hypen values (WSDF4-1)
# MAGIC <br>T1.1 Sourav Chakraborty- Order_placed_date null fix
# MAGIC <br>UPSIT1.1 Updated optimize function for liquid clustering- Yamini Potturi
# MAGIC <br>T1.2 :is_semi_orchestrated for CTP (click to porch) cw000006256 - SAnjay Singh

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

dbutils.widgets.text("silver_fact_order_override_hwm", "","")
dbutils.widgets.get("silver_fact_order_override_hwm")
override_hwm = getArgument("silver_fact_order_override_hwm").strip()
logger.debug("silver_fact_order_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)


dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

dbutils.widgets.text("Account_id", "","")
dbutils.widgets.get("Account_id")
Account_id = getArgument("Account_id").strip()
Account_id = "','".join(Account_id.split(','))
Account_id = Account_id if Account_id == "" else f"('{Account_id}')"
logger.debug("Account_id: " + Account_id)

# COMMAND ----------

# DBTITLE 1,Last 90 days partitions
from pyspark.sql.functions import explode, sequence, to_date

def check_dim_changes(hwm,days_back,schema,table_name,start_time,pid,interval=1):
    
    hwm_new=hwm
    if hwm == '1900-01-01 00:00:00':
        return hwm
    back = 1
    last_run_ts = get_hwm(f'dimChanges_{schema}',table_name)
    last_run_ts = datetime.strptime(last_run_ts,'%Y-%m-%d %H:%M:%S') if isinstance(last_run_ts,str) else last_run_ts
    cond = ( (datetime.now() - last_run_ts ).seconds//3600 >= interval )
    
    last_update = int(cond)
    set_hwm(schema=f'dimChanges_{schema}',table_name=table_name,hwm=start_time,pid=pid,adjustment=0)
    
    logger.debug("last_update " + str(last_update))
    
    current_date =datetime.now(tz=timezone(time_zone))
    if last_update > 0:
        back = days_back
        d = timedelta(days = back)
        back_date=current_date - d
        hwm_new = back_date.strftime("%Y-%m-%d") + ' 00:00:00'
        logger.info("days_back " + str(days_back))
    
    
    d = timedelta(days = back)
    back_date=current_date - d
    beginDate = back_date.strftime("%Y-%m-%d")
    logger.debug("beginDate: " + beginDate)
    
    endDate = current_date.strftime("%Y-%m-%d")
    logger.debug("endDate: " + endDate)
    
    
    (
      spark.sql(f"select explode(sequence(to_date('{beginDate}'), to_date('{endDate}'), interval 1 day)) as calendarDate")
        .createOrReplaceTempView('dates')
    )
    
    return hwm_new

# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select 
                  RSH.CREATION_MONTH_KEY
                FROM
                  {splus_po_rcv_shipment_headers} RSH
                  JOIN {splus_po_rcv_shipment_lines} RSL ON RSH.SHIPMENT_HEADER_ID = RSL.SHIPMENT_HEADER_ID
				  WHERE rsl.dl_update_timestamp >= '{hwm}'  --c1.7
                --c1.7 starts--
				--LEFT JOIN {splus_inv_mtl_system_items_b} ITM ON RSL.ITEM_ID = ITM.INVENTORY_ITEM_ID
				--AND ITM.organization_id = 543
      			--inner join {dim_customer} CU on ITM.SEGMENT2=CU.CUSTOMER_ACCOUNT_SDUK AND CU.SOURCE_SYSTEM_KEY=1002  --c1.5
                --WHERE
                  --(rsl.dl_update_timestamp >= '{hwm}' OR CU.dl_update_timestamp >= '{hwm}')
				--c1.7 ends--
                union 
                select 
                  o.CREATION_MONTH_KEY
                from
                  {splus_nj_enterprise_orders} O
                WHERE O.dl_update_timestamp >= '{hwm}'  --c1.6
                --inner join {dim_customer} C on O.ACCOUNT_ID=C.CUSTOMER_ACCOUNT_SDUK AND C.SOURCE_SYSTEM_KEY=1002  --C1.5 --c1.7
				--WHERE (O.dl_update_timestamp >= '{hwm}' OR C.dl_update_timestamp >= '{hwm}')  --C1.5  --c1.7
                union 
                select 
                  L.CREATION_MONTH_KEY
                from
                  {splus_spldat_spl_internal_asn_intrans} L
                WHERE L.dl_update_timestamp >= '{hwm}'  --c1.6
                  --inner join {dim_customer} C on L.acct_nbr=C.CUSTOMER_ACCOUNT_SDUK AND C.SOURCE_SYSTEM_KEY=1002  --C1.5  --c1.7
                --WHERE
                  --(L.dl_update_timestamp >= '{hwm}' or C.dl_update_timestamp >= '{hwm}') --C1.5  --c1.7
                union 
                select date_format(calendarDate,'yyyy-MM') as CREATION_MONTH_KEY from dates ---for last 90 days
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,hwm_new,days_back,part_key,cond):
    logger.debug("hwm: " + str(hwm))
    query =("""
    WITH carrier_los
AS (
	SELECT DISTINCT A.ORDER_SDUK
		,A.CARRIER_LOS_SDUK
		,A.SOURCE_SYSTEM_KEY
		,nvl(B.CARRIER_LOS_SDUK, - 1) CARRIER_LOS_KEY
		,B.CARRIER_CODE
		,B.CARRIER_NAME
		,B.CARRIER_TYPE
		,B.LEVEL_OF_SERVICE_CODE
		,B.LEVEL_OF_SERVICE_DESC
		,B.WAREHOUSE_CODE
		,B.CARRIER_NUMERIC_ID
		,B.EXT_CARRIER_CODE
		,B.CARRIER_GROUP
		,B.GLD_CARRIER_MAPPED_KEY
	FROM (
		SELECT ord.ORDER_ID ORDER_SDUK
			,ord.CARRIER_LOS_SDUK
			,1002 SOURCE_SYSTEM_KEY
		FROM (
			SELECT S.ORDER_ID
				,S.SCHEDULE_ID
				,nvl(R.VENDOR_CD, R.VENDOR_ID) || ' || ' || COALESCE(R.VENDOR_SERVICE_NM, 'N/A') CARRIER_LOS_SDUK
				,MAX(S.SCHEDULE_ID) OVER (PARTITION BY S.ORDER_ID) MAX_SCHEDULE_ID
			FROM {splus_nj_enterprise_schedule} S
			INNER JOIN {splus_nj_enterprise_route_segment} R ON (S.SCHEDULE_ID = R.SCHEDULE_ID)
			INNER JOIN {splus_nj_enterprise_orders} O ON (S.ORDER_ID = O.ORDER_ID)
			WHERE S.HISTORY_SEQ_ID = 0
				AND R.SEGMENT_ID = 0
				and o.{part_key} O.dl_update_timestamp >= '{hwm_new}'
			) ord
		WHERE SCHEDULE_ID = MAX_SCHEDULE_ID
		) A
	LEFT JOIN {dim_carrier_los} B ON A.CARRIER_LOS_SDUK = B.CARRIER_LOS_SDUK
		AND A.SOURCE_SYSTEM_KEY = B.SOURCE_SYSTEM_KEY
	)
	,shipped_date
AS (
	SELECT 1002 SOURCE_SYSTEM_KEY
		,IOSH.ORDER_ID AS ORDER_SDUK
		,MAX(from_utc_timestamp(IOSH.STATUS_CHANGE_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END)) ORDER_SHIPPED_DATE    --C1.6
		,MAX(IOSH.STATUS_CHANGE_DTM) UTC_ORDER_SHIPPED_DATE
		,cast((timestampdiff(minute,MAX(IOSH.STATUS_CHANGE_DTM),MAX(from_utc_timestamp(IOSH.STATUS_CHANGE_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END)))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_SHIPPED_DATE	--c1.3  ---C1.6
		,MAX(IOSH.STATUS_CHANGE_DTM) LOFST_ORDER_SHIPPED_DATE
	FROM {splus_nj_enterprise_inventory_order_status_history} IOSH
	INNER JOIN {splus_nj_enterprise_orders} O ON (IOSH.ORDER_ID = O.ORDER_ID)
	LEFT JOIN {map_time_zone} MTZO ON (O.ORIGIN_TIME_ZONE_NM = MTZO.TIME_ZONE_NM)
	WHERE UPPER(IOSH.STATUS_CD) = 'SHIPPED'
		and o.{part_key} O.dl_update_timestamp >= '{hwm_new}'
	GROUP BY IOSH.ORDER_ID
	
	UNION
	
	SELECT 1002 SOURCE_SYSTEM_KEY
		,O.ORDER_ID AS ORDER_SDUK
		,MAX(from_utc_timestamp(R.SCH_PICKUP_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END)) ORDER_SHIPPED_DATE   --C1.6
		,MAX(R.SCH_PICKUP_DTM) UTC_ORDER_SHIPPED_DATE
		,cast((timestampdiff(minute,MAX(R.SCH_PICKUP_DTM),MAX(from_utc_timestamp(R.SCH_PICKUP_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END)))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_SHIPPED_DATE	--c1.3   --C1.6
		,MAX(R.SCH_PICKUP_DTM) LOFST_ORDER_SHIPPED_DATE
	FROM {splus_nj_enterprise_orders} O
	INNER JOIN {splus_nj_enterprise_schedule} S ON (O.ORDER_ID = S.ORDER_ID)
	INNER JOIN {splus_nj_enterprise_route_segment} R ON (S.SCHEDULE_ID = R.SCHEDULE_ID)
	LEFT JOIN {map_time_zone} MTZO ON (O.ORIGIN_TIME_ZONE_NM = MTZO.TIME_ZONE_NM)
	WHERE S.HISTORY_SEQ_ID = 0
		AND R.SEGMENT_ID = 0
		AND UPPER(O.ORDER_TYPE_CD) = 'TRA'
		and o.{part_key} O.dl_update_timestamp >= '{hwm_new}'
	GROUP BY O.ORDER_ID
	)
	,shipment_count
AS (
	SELECT 1002 SOURCE_SYSTEM_KEY
		,ORDER_ID ORDER_SDUK
		,COUNT(DISTINCT PACKAGE_SEQ_ID) SHIPMENT_COUNT
	FROM {splus_nj_enterprise_package} P
	WHERE EXISTS (
			SELECT 1
			FROM {splus_nj_enterprise_package} PINC
			WHERE P.ORDER_ID = PINC.ORDER_ID
			)
	GROUP BY ORDER_ID
	)
	,act_dt
AS (
	SELECT 1002 SOURCE_SYSTEM_KEY
		,CAST(IOSH.ORDER_ID AS string) ORDER_SDUK
		,MAX(from_utc_timestamp(O.DISPATCHED_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END)) ORDER_LATEST_ACTIVITY_DATE
		,MAX(IOSH.STATUS_CHANGE_DTM) UTC_ORDER_LATEST_ACTIVITY_DATE
		,cast((timestampdiff(minute,MAX(IOSH.STATUS_CHANGE_DTM),MAX(from_utc_timestamp(O.DISPATCHED_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END)))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE	--c1.3  --C1.6
		,MAX(IOSH.STATUS_CHANGE_DTM) LOFST_ORDER_LATEST_ACTIVITY_DATE
	FROM {splus_nj_enterprise_inventory_order_status_history} IOSH
	INNER JOIN {splus_nj_enterprise_orders} O ON (IOSH.ORDER_ID = O.ORDER_ID)
	LEFT JOIN {map_time_zone} MTZO ON (O.ORIGIN_TIME_ZONE_NM = MTZO.TIME_ZONE_NM)
	WHERE o.{part_key} O.dl_update_timestamp >= '{hwm_new}'
	GROUP BY IOSH.ORDER_ID
	)
SELECT ROW_NUM
	,SOURCE_SYSTEM_KEY
	,SOURCE_SYSTEM_NAME
	,DC_FSL_FLAG
	,CLIENT_SDUK
	,CARRIER_LOS_SDUK
	,UPS_ORDER_NUMBER
	,CUSTOMER_ORDER_NUMBER
	,REFERENCE_ORDER_NUMBER
	,UPS_PO_NUMBER
	,CUSTOMER_PO_NUMBER
	,SOURCE_ORDER_TYPE
	,SOURCE_ORDER_SUB_TYPE
	,ORIGIN_TIME_ZONE
	,DESTINATION_TIME_ZONE
	,SOURCE_ORDER_STATUS
	,SOURCE_ORDER_SUB_STATUS
	,ORDER_CANCELLED_FLAG
	,ORDER_PLACED_DATE
	,UTC_ORDER_PLACED_DATE
	,TZ_OFFSET_ORDER_PLACED_DATE	--c1.3
	,LOFST_ORDER_PLACED_DATE
	,ORDER_CANCELLED_DATE
	,UTC_ORDER_CANCELLED_DATE
	,TZ_OFFSET_ORDER_CANCELLED_DATE	--c1.3
	,LOFST_ORDER_CANCELLED_DATE
	,ORDER_PLACED_DATE_KEY
	,ORDER_PLACED_TIME_KEY
	,ORDER_CANCELLED_DATE_KEY
	,ORDER_CANCELLED_TIME_KEY
	,HAZMAT_ORDER_COUNT
	,SCRAP_ORDER_COUNT
	,STO_ORDER_COUNT
	,MEDICAL_ORDER_COUNT
	,ORDER_COUNT
	,ORDER_SDUK
	,CUSTOMER_ACCOUNT_SDUK
	,WAREHOUSE_SDUK
	,SERVICE_SDUK
	,ORIGIN_LOCATION_SDUK
	,DESTINATION_LOCATION_SDUK
	,ORDER_REC_CREATED_DATE
	,UTC_REC_CREATED_DATE
	,TZ_OFFSET_ORDER_REC_CREATED_DATE	--c1.3
	,LOFST_REC_CREATED_DATE
	,IS_INBOUND
	--- start v4.0
    ,CASE 
        WHEN (SOURCE_ORDER_TYPE = 'Transportation' AND service_TRANSPORTATION_NOT_REQUIRED = 1)		--T1.0 change
            THEN 0 
        ELSE IS_MANAGED 
     END IS_MANAGED 
     --End v4.0 Modified IS_MANAGED for Transport only
	,IS_INTERNATIONAL
	,MODIFY_TSTAMP
	,UTC_DML_DATE
	,UTC_MODIFY_TSTAMP
	,ITEM_SDUK
	,IS_ASN
	,TIME_ZONE
	,FREIGHT_CARRIER_CODE
	,WAYBILL_AIRBILL_NUM
	,DONOT_SHIP_BEFORE_DATE
	,UTC_DONOT_SHIP_BEFORE_DATE	--C1.3
	,TZ_OFFSET_DONOT_SHIP_BEFORE_DATE	--C1.3
	,TRANSACTION_TYPE_ID
	,CLIENT_KEY
	,WAREHOUSE_KEY
	,SERVICE_KEY
	,ORIGIN_LOCATION_KEY
	,DESTINATION_LOCATION_KEY
	----- all columns from TTM----
	,ttm_TransactionTypeName
	,ttm_MilestoneId
	,ttm_MilestoneName
	,ttm_MilestoneOrder
	,ttm_Is_Managed
	,ttm_Is_Inbound
	,ttm_Is_International
	,ttm_SOURCE_SYSTEM_KEY
	,ttm_IS_FTZ
	----- all columns from dim_customer----
	,cust_CUSTOMER_ACCOUNT_SDUK
	,cust_INT_CUSTOMER_ACCOUNT_NUMBER
	,cust_INT_CUSTOMER_NUMBER
	,cust_DIVISION
	,cust_EXT_CUSTOMER_ACCOUNT_NUMBER
	,cust_CUSTOMER_ACCOUNT_NAME
	,cust_CUSTOMER_NAME
	,cust_ACCOUNT_TYPE
	,cust_ADDRESS_LINE_1
	,cust_ADDRESS_LINE_2
	,cust_CITY
	,cust_PROVINCE
	,cust_POSTAL_CODE
	,cust_COUNTRY
	,cust_GLD_ACCOUNT_MAPPED_KEY
	,cust_ENABLE_CARRIER_UPDATE_FLAG
	,cust_DP_SERVICELINE_KEY
	,cust_DP_ORGENTITY_KEY
	,cust_MAPPED_WAREHOUSE_CODE
	,cust_CARRIER_HUB_FLAG
	----- all columns from warehouse----
	,warehosue_WAREHOUSE_CODE
	,warehosue_BUILDING_CODE
	,warehosue_ADDRESS_LINE_1
	,warehosue_ADDRESS_LINE_2
	,warehosue_CITY
	,warehosue_PROVINCE
	,warehosue_POSTAL_CODE
	,warehosue_COUNTRY
	,warehosue_WAREHOUSE_TIME_ZONE
	,warehosue_WAREHOUSE_SDUK
	,warehosue_GLD_WAREHOUSE_MAPPED_KEY
	----- all columns from service----
	,service_SERVICE_SDUK
	,service_SERVICE_CODE
	,service_SERVICE_NAME
	,service_E2K_SERVICE_CODE
	,service_E2K_CHARGE_CODE
	,service_TRANSPORTATION_NOT_REQUIRED
	----- all columns from source geo location----
	,origin_GEO_LOCATION_SDUK
	,origin_LOCATION_ID
	,origin_LOCATION_CODE
	,origin_LOCATION_NAME
	,origin_ADDRESS_LINE_1
	,origin_ADDRESS_LINE_2
	,origin_CITY
	,origin_PROVINCE
	,origin_POSTAL_CODE
	,origin_COUNTRY
	,origin_LOCATION_TYPE
	,origin_LOCATION_TIME_ZONE
	----- all columns from destination geo location----
	,DESTINATION_GEO_LOCATION_SDUK
	,DESTINATION_LOCATION_ID
	,DESTINATION_LOCATION_CODE
	,DESTINATION_LOCATION_NAME
	,DESTINATION_ADDRESS_LINE_1
	,DESTINATION_ADDRESS_LINE_2
	,DESTINATION_CITY
	,DESTINATION_PROVINCE
	,DESTINATION_POSTAL_CODE
	,DESTINATION_COUNTRY
	,DESTINATION_LOCATION_TYPE
	,DESTINATION_LOCATION_TIME_ZONE
	----- all columns from carrier los ----    
	,CARRIER_LOS_KEY
	,CARRIER_CARRIER_LOS_SDUK
	,CARRIER_CARRIER_CODE
	,CARRIER_CARRIER_NAME
	,CARRIER_CARRIER_TYPE
	,CARRIER_LEVEL_OF_SERVICE_CODE
	,CARRIER_LEVEL_OF_SERVICE_DESC
	,CARRIER_WAREHOUSE_CODE
	,CARRIER_CARRIER_NUMERIC_ID
	,CARRIER_EXT_CARRIER_CODE
	,CARRIER_CARRIER_GROUP
	,CARRIER_GLD_CARRIER_MAPPED_KEY
	-----all columns from local_courier_service-----------
	,local_ID
	,local_SOURCE_SYSTEM_KEY
	,local_SERVICE_NAME
	,local_CARRIERNAME
	,local_SERVICELEVELNAME
	----- all columns from map_ordersearchstatus ----    
	,OrderStatusName
	----- all columns from shipped date ----    
	,ORDER_SHIPPED_DATE
	,UTC_ORDER_SHIPPED_DATE
	,TZ_OFFSET_ORDER_SHIPPED_DATE	--c1.3
	,LOFST_ORDER_SHIPPED_DATE
	,ORDER_SHIPPED_DATE_KEY
	,ORDER_SHIPPED_TIME_KEY
	----- all columns from shipment count ----    
	,SHIPMENT_COUNT
	----- all columns from activity date ----    
	,ORDER_LATEST_ACTIVITY_DATE
	,UTC_ORDER_LATEST_ACTIVITY_DATE
	,TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE	--c1.3
	,LOFST_ORDER_LATEST_ACTIVITY_DATE
	,RANK
    ,creation_date_KEY
    ,CREATION_MONTH_KEY
    ,is_deleted
    ,onboarded_customer_flag
FROM (
	SELECT FO.ROW_NUM
		,FO.SOURCE_SYSTEM_KEY
		,'SPLUS' AS SOURCE_SYSTEM_NAME
		,FO.DC_FSL_FLAG
		,FO.CLIENT_SDUK
		,los.CARRIER_LOS_SDUK
		,FO.UPS_ORDER_NUMBER
		,FO.CUSTOMER_ORDER_NUMBER
		,FO.REFERENCE_ORDER_NUMBER
		,FO.UPS_PO_NUMBER
		,FO.CUSTOMER_PO_NUMBER
		,FO.SOURCE_ORDER_TYPE
		,FO.SOURCE_ORDER_SUB_TYPE
		,FO.ORIGIN_TIME_ZONE
		,FO.DESTINATION_TIME_ZONE
		,FO.SOURCE_ORDER_STATUS
		,FO.SOURCE_ORDER_SUB_STATUS
		,FO.ORDER_CANCELLED_FLAG
		,FO.ORDER_PLACED_DATE
		,FO.UTC_ORDER_PLACED_DATE
		,FO.TZ_OFFSET_ORDER_PLACED_DATE	--c1.3
		,FO.LOFST_ORDER_PLACED_DATE
		,FO.ORDER_CANCELLED_DATE
		,FO.UTC_ORDER_CANCELLED_DATE
		,FO.TZ_OFFSET_ORDER_CANCELLED_DATE	--c1.3
		,FO.LOFST_ORDER_CANCELLED_DATE
		,FO.ORDER_PLACED_DATE_KEY
		,FO.ORDER_PLACED_TIME_KEY
		,FO.ORDER_CANCELLED_DATE_KEY
		,FO.ORDER_CANCELLED_TIME_KEY
		,FO.HAZMAT_ORDER_COUNT
		,FO.SCRAP_ORDER_COUNT
		,FO.STO_ORDER_COUNT
		,FO.MEDICAL_ORDER_COUNT
		,FO.ORDER_COUNT
		,FO.ORDER_SDUK
		,FO.CUSTOMER_ACCOUNT_SDUK
		,FO.WAREHOUSE_SDUK
		,FO.SERVICE_SDUK
		,FO.ORIGIN_LOCATION_SDUK
		,FO.DESTINATION_LOCATION_SDUK
		,FO.ORDER_REC_CREATED_DATE
		,FO.UTC_REC_CREATED_DATE
		,FO.TZ_OFFSET_ORDER_REC_CREATED_DATE	--c1.3
		,FO.LOFST_REC_CREATED_DATE
		,FO.IS_INBOUND
		,FO.IS_MANAGED
		,FO.IS_INTERNATIONAL
		,FO.MODIFY_TSTAMP
		,FO.UTC_DML_DATE
		,FO.UTC_MODIFY_TSTAMP
		,FO.ITEM_SDUK
		,FO.IS_ASN
		,FO.TIME_ZONE
		,FO.FREIGHT_CARRIER_CODE
		,FO.WAYBILL_AIRBILL_NUMBER WAYBILL_AIRBILL_NUM
		,cast(NULL AS string) DONOT_SHIP_BEFORE_DATE
		,cast(NULL AS string) UTC_DONOT_SHIP_BEFORE_DATE		--C1.3
		,cast(NULL AS decimal(4,2)) TZ_OFFSET_DONOT_SHIP_BEFORE_DATE		--C1.3
		,TTM.TransactionTypeId AS TRANSACTION_TYPE_ID
		,nvl(C.CUSTOMER_ACCOUNT_SDUK, '-1') CLIENT_KEY
		,nvl(W.WAREHOUSE_SDUK, '-1') WAREHOUSE_KEY
		,nvl(S.SERVICE_SDUK, '-1') SERVICE_KEY
		,nvl(OL.GEO_LOCATION_SDUK, '-1') ORIGIN_LOCATION_KEY
		,nvl(DL.GEO_LOCATION_SDUK, '-1') DESTINATION_LOCATION_KEY
		----- all columns from TTM----
		,TTM.TransactionTypeName ttm_TransactionTypeName
		,TTM.MilestoneId ttm_MilestoneId
		,TTM.MilestoneName ttm_MilestoneName
		,TTM.MilestoneOrder ttm_MilestoneOrder
		,TTM.Is_Managed ttm_Is_Managed
		,TTM.Is_Inbound ttm_Is_Inbound
		,TTM.Is_International ttm_Is_International
		,TTM.SOURCE_SYSTEM_KEY ttm_SOURCE_SYSTEM_KEY
		,TTM.IS_FTZ ttm_IS_FTZ
		----- all columns from dim_customer----
		,nvl(C.CUSTOMER_ACCOUNT_SDUK, 'Not Available') cust_CUSTOMER_ACCOUNT_SDUK
		,nvl(C.INT_CUSTOMER_ACCOUNT_NUMBER, 'Not Available') cust_INT_CUSTOMER_ACCOUNT_NUMBER
		,nvl(C.INT_CUSTOMER_NUMBER, 'Not Available') cust_INT_CUSTOMER_NUMBER
		,C.DIVISION cust_DIVISION
		,nvl(C.EXT_CUSTOMER_ACCOUNT_NUMBER, 'Not Available') cust_EXT_CUSTOMER_ACCOUNT_NUMBER
		,nvl(C.CUSTOMER_ACCOUNT_NAME, 'Not Available') cust_CUSTOMER_ACCOUNT_NAME
		,nvl(C.CUSTOMER_NAME, 'Not Available') cust_CUSTOMER_NAME
		,nvl(C.ACCOUNT_TYPE, 'Not Available') cust_ACCOUNT_TYPE
		,nvl(C.ADDRESS_LINE_1, 'Not Available') cust_ADDRESS_LINE_1
		,C.ADDRESS_LINE_2 cust_ADDRESS_LINE_2
		,nvl(C.CITY, 'Not Available') cust_CITY
		,C.PROVINCE cust_PROVINCE
		,C.POSTAL_CODE cust_POSTAL_CODE
		,nvl(C.COUNTRY, 'Not Available') cust_COUNTRY
		,nvl(C.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') cust_GLD_ACCOUNT_MAPPED_KEY
		,nvl(C.ENABLE_CARRIER_UPDATE_FLAG, 0) cust_ENABLE_CARRIER_UPDATE_FLAG
		,C.DP_SERVICELINE_KEY cust_DP_SERVICELINE_KEY
		,C.DP_ORGENTITY_KEY cust_DP_ORGENTITY_KEY
		,C.MAPPED_WAREHOUSE_CODE cust_MAPPED_WAREHOUSE_CODE
		,C.CARRIER_HUB_FLAG cust_CARRIER_HUB_FLAG
		----- all columns from warehouse----
		,nvl(W.WAREHOUSE_CODE, 'Not Available') warehosue_WAREHOUSE_CODE
		,nvl(W.BUILDING_CODE, 'Not Available') warehosue_BUILDING_CODE
		,nvl(W.ADDRESS_LINE_1, 'Not Available') warehosue_ADDRESS_LINE_1
		,nvl(W.ADDRESS_LINE_2, 'Not Available') warehosue_ADDRESS_LINE_2
		,nvl(W.CITY, 'Not Available') warehosue_CITY
		,W.PROVINCE warehosue_PROVINCE
		,W.POSTAL_CODE warehosue_POSTAL_CODE
		,W.COUNTRY warehosue_COUNTRY
		,nvl(W.WAREHOUSE_TIME_ZONE, 'Not Available') warehosue_WAREHOUSE_TIME_ZONE
		,W.WAREHOUSE_SDUK warehosue_WAREHOUSE_SDUK
		,nvl(W.GLD_WAREHOUSE_MAPPED_KEY, 'Not Available') warehosue_GLD_WAREHOUSE_MAPPED_KEY
		----- all columns from service----
		,nvl(S.SERVICE_SDUK, 'Not Available') service_SERVICE_SDUK
		,nvl(S.SERVICE_CODE, 'Not Available') service_SERVICE_CODE
		,nvl(S.SERVICE_NAME, 'Not Available') service_SERVICE_NAME
		,S.E2K_SERVICE_CODE service_E2K_SERVICE_CODE
		,S.E2K_CHARGE_CODE service_E2K_CHARGE_CODE
		,nvl(S.TRANSPORTATION_NOT_REQUIRED, 0) service_TRANSPORTATION_NOT_REQUIRED
		----- all columns from source geo location----
		,nvl(OL.GEO_LOCATION_SDUK, 'Not Available') origin_GEO_LOCATION_SDUK
		,nvl(OL.LOCATION_ID, 0) origin_LOCATION_ID
		,OL.LOCATION_CODE origin_LOCATION_CODE
		,nvl(OL.LOCATION_NAME, 'Not Available') origin_LOCATION_NAME
		,nvl(OL.ADDRESS_LINE_1, 'Not Available') origin_ADDRESS_LINE_1
		,OL.ADDRESS_LINE_2 origin_ADDRESS_LINE_2
		,nvl(OL.CITY, 'Not Available') origin_CITY
		,OL.PROVINCE origin_PROVINCE
		,OL.POSTAL_CODE origin_POSTAL_CODE
		,nvl(OL.COUNTRY, 'Not Available') origin_COUNTRY
		,nvl(OL.LOCATION_TYPE, 'Not Available') origin_LOCATION_TYPE
		,nvl(OL.LOCATION_TIME_ZONE, 'Not Available') origin_LOCATION_TIME_ZONE
		----- all columns from destination geo location----
		,nvl(DL.GEO_LOCATION_SDUK, 'Not Available') DESTINATION_GEO_LOCATION_SDUK
		,nvl(DL.LOCATION_ID, 0) DESTINATION_LOCATION_ID
		,DL.LOCATION_CODE DESTINATION_LOCATION_CODE
		,nvl(DL.LOCATION_NAME, 'Not Available') DESTINATION_LOCATION_NAME
		,nvl(DL.ADDRESS_LINE_1, 'Not Available') DESTINATION_ADDRESS_LINE_1
		,DL.ADDRESS_LINE_2 DESTINATION_ADDRESS_LINE_2
		,nvl(DL.CITY, 'Not Available') DESTINATION_CITY
		,DL.PROVINCE DESTINATION_PROVINCE
		,DL.POSTAL_CODE DESTINATION_POSTAL_CODE
		,nvl(DL.COUNTRY, 'Not Available') DESTINATION_COUNTRY
		,nvl(DL.LOCATION_TYPE, 'Not Available') DESTINATION_LOCATION_TYPE
		,nvl(DL.LOCATION_TIME_ZONE, 'Not Available') DESTINATION_LOCATION_TIME_ZONE
		----- all columns from carrier los ----	
		,los.CARRIER_LOS_KEY
		,nvl(los.CARRIER_LOS_SDUK, 'Not Available') CARRIER_CARRIER_LOS_SDUK
		,nvl(los.CARRIER_CODE, 'Not Available') CARRIER_CARRIER_CODE
		,nvl2((case when los.CARRIER_NAME is not null then true else null end), los.CARRIER_NAME, nvl(T.CARRIER,'Not Available')) CARRIER_CARRIER_NAME  --c1.4
		,nvl(los.CARRIER_TYPE, 'Not Available') CARRIER_CARRIER_TYPE
		,nvl(los.LEVEL_OF_SERVICE_CODE, 'Not Available') CARRIER_LEVEL_OF_SERVICE_CODE
		,nvl2((case when los.LEVEL_OF_SERVICE_DESC is not null then true else null end), los.LEVEL_OF_SERVICE_DESC,nvl(T.SERVICE_LEVEL, 'Not Available')) CARRIER_LEVEL_OF_SERVICE_DESC  --c1.4
		,los.WAREHOUSE_CODE CARRIER_WAREHOUSE_CODE
		,los.CARRIER_NUMERIC_ID CARRIER_CARRIER_NUMERIC_ID
		,los.EXT_CARRIER_CODE CARRIER_EXT_CARRIER_CODE
		,los.CARRIER_GROUP CARRIER_CARRIER_GROUP
		,nvl(los.GLD_CARRIER_MAPPED_KEY, - 1) CARRIER_GLD_CARRIER_MAPPED_KEY
		-----all columns from local_courier_service-----------
		,LC.ID AS local_ID
		,LC.SOURCE_SYSTEM_KEY AS local_SOURCE_SYSTEM_KEY
		,LC.SERVICE_NAME AS local_SERVICE_NAME
		,LC.CARRIERNAME AS local_CARRIERNAME
		,LC.SERVICELEVELNAME AS local_SERVICELEVELNAME
		----- all columns from map_ordersearchstatus ----	
		,MS.OrderStatusName
		----- all columns from shipped date ----	
		,sdt.ORDER_SHIPPED_DATE
		,sdt.UTC_ORDER_SHIPPED_DATE
		,sdt.TZ_OFFSET_ORDER_SHIPPED_DATE	--c1.3
		,sdt.LOFST_ORDER_SHIPPED_DATE
		,CAST(NULL AS STRING) ORDER_SHIPPED_DATE_KEY
		,CAST(NULL AS STRING) ORDER_SHIPPED_TIME_KEY
		----- all columns from shipment count ----	
		,scnt.SHIPMENT_COUNT
		----- all columns from activity date ----	
		,act_dt.ORDER_LATEST_ACTIVITY_DATE
		,act_dt.UTC_ORDER_LATEST_ACTIVITY_DATE
		,act_dt.TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE	--c1.3
		,act_dt.LOFST_ORDER_LATEST_ACTIVITY_DATE
        --------Account_type_digital---------
        ,case when GLAT.ACCOUNT_ID is not null then 1 else 0 end  onboarded_customer_flag
		,ROW_NUMBER() OVER (
			PARTITION BY FO.ORDER_SDUK ORDER BY FO.UPS_ORDER_NUMBER DESC
			) RANK
        ,FO.creation_date_KEY
        ,FO.CREATION_MONTH_KEY
        ,FO.is_deleted
	FROM (
		SELECT ROW_NUMBER() OVER (
				PARTITION BY COALESCE(RSH.shipment_num, L.int_asn_nbr) ORDER BY nvl(RSH.CREATION_DATE, L.CREATION_DATE) DESC , SPH.segment1 DESC
				) ROW_NUM
			,1002 SOURCE_SYSTEM_KEY
			,CAST(NULL AS STRING) DC_FSL_FLAG
			,ITM.SEGMENT2 CLIENT_SDUK
			,CAST(NULL AS STRING) CARRIER_LOS_SDUK
			,COALESCE(RSH.shipment_num, L.int_asn_nbr) AS UPS_ORDER_NUMBER
			,RSH.WAYBILL_AIRBILL_NUM AS CUSTOMER_ORDER_NUMBER
			,CAST(NULL AS STRING) REFERENCE_ORDER_NUMBER
			,SPH.SEGMENT1 UPS_PO_NUMBER
			,RSL.ATTRIBUTE2 CUSTOMER_PO_NUMBER
			,CAST(NULL AS STRING) SOURCE_ORDER_TYPE
			,CAST(NULL AS STRING) SOURCE_ORDER_SUB_TYPE
			,CAST(NULL AS STRING) ORIGIN_TIME_ZONE
			,CAST(MTZD.TIME_ZONE_NM AS STRING) DESTINATION_TIME_ZONE
			,CAST(NULL AS STRING) SOURCE_ORDER_STATUS
			,CAST(NULL AS STRING) SOURCE_ORDER_SUB_STATUS
			,CAST(NULL AS STRING) ORDER_CANCELLED_FLAG
			--,CASE WHEN RSH.shipment_num IS NULL THEN L.CREATION_DATE ELSE RSH.CREATION_DATE END AS ORDER_PLACED_DATE  --c1.0
			-- T1.1 STARTS
			,nvl(from_utc_timestamp(CASE WHEN RSH.shipment_num IS NULL THEN L.CREATION_DATE ELSE RSH.CREATION_DATE end, NVL(CASE 
					WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZD.MAPPED_TIME_ZONE_NM
					END,'+00:00')),CASE WHEN RSH.shipment_num IS NULL THEN L.CREATION_DATE ELSE RSH.CREATION_DATE end) 
     AS ORDER_PLACED_DATE --c1.3 --c1.8 -- T1.1 ENDS
			,CASE WHEN RSH.shipment_num IS NULL THEN L.CREATION_DATE ELSE RSH.CREATION_DATE end AS UTC_ORDER_PLACED_DATE  --c1.3
			,cast((timestampdiff(minute,RSH.CREATION_DATE,from_utc_timestamp(CASE WHEN RSH.shipment_num IS NULL THEN L.CREATION_DATE ELSE RSH.CREATION_DATE end, NVL(CASE 
					WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZD.MAPPED_TIME_ZONE_NM
					END,'+00:00')))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_PLACED_DATE	--c1.3 --c1.8
			,RSH.CREATION_DATE LOFST_ORDER_PLACED_DATE
			,CAST(NULL AS TIMESTAMP) ORDER_CANCELLED_DATE
			,CAST(NULL AS TIMESTAMP) UTC_ORDER_CANCELLED_DATE
			,CAST(NULL AS decimal(4,2)) TZ_OFFSET_ORDER_CANCELLED_DATE	--c1.3
			,CAST(NULL AS TIMESTAMP) LOFST_ORDER_CANCELLED_DATE
			,CAST(NULL AS INT) ORDER_PLACED_DATE_KEY
			,CAST(NULL AS INT) ORDER_PLACED_TIME_KEY
			,CAST(NULL AS INT) ORDER_CANCELLED_DATE_KEY
			,CAST(NULL AS INT) ORDER_CANCELLED_TIME_KEY
			,CAST(NULL AS INT) HAZMAT_ORDER_COUNT
			,CAST(NULL AS INT) SCRAP_ORDER_COUNT
			,CAST(NULL AS INT) STO_ORDER_COUNT
			,CAST(NULL AS INT) MEDICAL_ORDER_COUNT
			,CAST(NULL AS INT) ORDER_COUNT
			,COALESCE(RSH.shipment_num, L.int_asn_nbr) ORDER_SDUK --c1.1
			,CAST(NULL AS INT) CUSTOMER_ACCOUNT_SDUK
			,nvl(CASE 
					WHEN RSH.shipment_num IS NOT NULL
						THEN (
								CASE 
									WHEN Charindex('-', RSL.to_subinventory) = 0
										THEN RSL.to_subinventory
									ELSE LEFT(RSL.to_subinventory, Charindex('-', RSL.to_subinventory) - 1)
									END
								)
					ELSE CASE 
							WHEN Charindex('-', MT.subinventory_code) = 0
								THEN MT.subinventory_code
							ELSE LEFT(MT.subinventory_code, Charindex('-', MT.subinventory_code) - 1)
							END
					END, CASE 
					WHEN Charindex('-', L.shipped_to_whse) = 0
						THEN L.shipped_to_whse
					ELSE LEFT(L.shipped_to_whse, Charindex('-', L.shipped_to_whse) - 1)
					END) AS WAREHOUSE_SDUK
			,CAST(NULL AS INT) SERVICE_SDUK
			,CAST(NULL AS INT) ORIGIN_LOCATION_SDUK
			,CAST(NULL AS INT) DESTINATION_LOCATION_SDUK
			,CAST(NULL AS TIMESTAMP) ORDER_REC_CREATED_DATE
			,CAST(NULL AS TIMESTAMP) UTC_REC_CREATED_DATE
			,CAST(NULL AS decimal(4,2)) TZ_OFFSET_ORDER_REC_CREATED_DATE	--c1.3
			,CAST(NULL AS TIMESTAMP) LOFST_REC_CREATED_DATE
			,0 IS_MANAGED
			,1 AS IS_INBOUND
			,0 AS IS_INTERNATIONAL
			,CAST(NULL AS TIMESTAMP) MODIFY_TSTAMP
			,CAST(NULL AS TIMESTAMP) UTC_DML_DATE
			,CAST(NULL AS TIMESTAMP) UTC_MODIFY_TSTAMP
			,RSL.ITEM_ID ITEM_SDUK
			,1 AS IS_ASN
			,MTZD.TIME_ZONE_NM TIME_ZONE
			,RSH.FREIGHT_CARRIER_CODE AS FREIGHT_CARRIER_CODE
			,RSH.WAYBILL_AIRBILL_NUM AS WAYBILL_AIRBILL_NUMBER
            ,RSH.creation_date_KEY
            ,RSH.CREATION_MONTH_KEY
            ,greatest(RSH.is_deleted,RSL.is_deleted) as is_deleted
		FROM {splus_po_rcv_shipment_headers} RSH
		INNER JOIN {splus_po_rcv_shipment_lines} RSL ON RSH.SHIPMENT_HEADER_ID = RSL.SHIPMENT_HEADER_ID
		LEFT JOIN {splus_splrep_po_headers_all} SPH ON RSL.PO_HEADER_ID = SPH.PO_HEADER_ID
		LEFT JOIN {splus_inv_mtl_system_items_b} ITM ON RSL.ITEM_ID = ITM.INVENTORY_ITEM_ID
			AND ITM.organization_id = 543
		LEFT JOIN {splus_spldat_spl_internal_asn_intrans} L ON L.receipt_nbr = RSH.receipt_num
			AND Upper(L.asn_status_code) IN ('FULLY RECEIVED')
			AND COALESce(L.LAST_UPDATE_DATE, L.CREATION_DATE) > CURRENT_DATE - 360
		LEFT JOIN {splus_apps_hr_locations} WHSE ON (
				Ifnull(CASE WHEN Charindex('-', RSL.to_subinventory) = 0
										THEN RSL.to_subinventory
									ELSE LEFT(RSL.to_subinventory, Charindex('-', RSL.to_subinventory) - 1)
									END, CASE 
						WHEN Charindex('-', L.shipped_to_whse) = 0
							THEN L.shipped_to_whse
						ELSE LEFT(L.shipped_to_whse, Charindex('-', L.shipped_to_whse) - 1)
						END) = WHSE.location_code --c1.8
				)
		LEFT OUTER JOIN {splus_nj_enterprise_warehouse} W ON WHSE.LOCATION_CODE = W.WAREHOUSE_CD
			AND W.ACCOUNT_ID IS NULL
			AND W.CONTACT_ID IS NOT NULL
		LEFT OUTER JOIN {splus_nj_enterprise_contact} C ON W.CONTACT_ID = C.CONTACT_ID
		LEFT JOIN {map_time_zone} MTZD ON nvl(WHSE.ATTRIBUTE3, C.TIME_ZONE_NM) = MTZD.TIME_ZONE_NM
		LEFT JOIN (
			SELECT Max(transaction_id) AS TRANSACTION_ID
				,shipment_line_id
				,transaction_type
			FROM {splus_po_rcv_transactions}
			GROUP BY shipment_line_id
				,transaction_type
			) RT ON RSL.shipment_line_id = RT.shipment_line_id
		LEFT JOIN {splus_inv_mtl_material_transactions} MT ON RT.transaction_id = MT.rcv_transaction_id
		--inner join {dim_customer} CU on ITM.SEGMENT2=CU.CUSTOMER_ACCOUNT_SDUK AND CU.SOURCE_SYSTEM_KEY=1002  --c1.5  --c1.7
		--WHERE RSH.{part_key} (RSL.dl_update_timestamp >= '{hwm_new}' OR CU.dl_update_timestamp >= '{hwm_new}')  --c1.5  --c1.7
		WHERE RSH.{part_key} RSL.dl_update_timestamp >= '{hwm_new}'  --c1.7
		
		UNION ALL
		
		SELECT 1 ROW_NUM
			,1002 SOURCE_SYSTEM_KEY
			,CAST(NULL AS STRING) DC_FSL_FLAG
			,Cast(L.acct_nbr AS STRING) CLIENT_SDUK
			,CAST(NULL AS STRING) CARRIER_LOS_SDUK
			,Cast(L.int_asn_nbr AS STRING) AS UPS_ORDER_NUMBER
			,CAST(NULL AS STRING) AS CUSTOMER_ORDER_NUMBER
			,CAST(NULL AS STRING) REFERENCE_ORDER_NUMBER
			,CAST(NULL AS STRING) UPS_PO_NUMBER
			,CAST(NULL AS STRING) CUSTOMER_PO_NUMBER
			,CAST(NULL AS STRING) SOURCE_ORDER_TYPE
			,CAST(NULL AS STRING) SOURCE_ORDER_SUB_TYPE
			,CAST(NULL AS STRING) ORIGIN_TIME_ZONE
			,CAST(MTZD.TIME_ZONE_NM AS STRING) DESTINATION_TIME_ZONE
			,CAST(NULL AS STRING) SOURCE_ORDER_STATUS
			,CAST(NULL AS STRING) SOURCE_ORDER_SUB_STATUS
			,CAST(NULL AS STRING) ORDER_CANCELLED_FLAG
			--,L.creation_date ORDER_PLACED_DATE
			-- T1.1 STARTS
			,nvl(from_utc_timestamp(L.creation_date,CASE 
					WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZD.MAPPED_TIME_ZONE_NM
					END),L.creation_date) ORDER_PLACED_DATE --c1.3  --C1.6 -- T1.1 ENDS
			,L.creation_date UTC_ORDER_PLACED_DATE
			,cast((timestampdiff(minute,L.creation_date,from_utc_timestamp(L.creation_date,CASE 
					WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZD.MAPPED_TIME_ZONE_NM
					END))/60) as decimal(4,2)) AS  TZ_OFFSET_ORDER_PLACED_DATE	--c1.3  --C1.6
			,L.creation_date LOFST_ORDER_PLACED_DATE
			,CAST(NULL AS TIMESTAMP) ORDER_CANCELLED_DATE
			,CAST(NULL AS TIMESTAMP) UTC_ORDER_CANCELLED_DATE
			,CAST(NULL AS decimal(4,2)) TZ_OFFSET_ORDER_CANCELLED_DATE	--c1.3
			,CAST(NULL AS TIMESTAMP) LOFST_ORDER_CANCELLED_DATE
			,CAST(NULL AS INT) ORDER_PLACED_DATE_KEY
			,CAST(NULL AS INT) ORDER_PLACED_TIME_KEY
			,CAST(NULL AS INT) ORDER_CANCELLED_DATE_KEY
			,CAST(NULL AS INT) ORDER_CANCELLED_TIME_KEY
			,CAST(NULL AS INT) HAZMAT_ORDER_COUNT
			,CAST(NULL AS INT) SCRAP_ORDER_COUNT
			,CAST(NULL AS INT) STO_ORDER_COUNT
			,CAST(NULL AS INT) MEDICAL_ORDER_COUNT
			,CAST(NULL AS INT) ORDER_COUNT
			,nvl(L.int_asn_nbr, '') ORDER_SDUK
			,CAST(NULL AS INT) CUSTOMER_ACCOUNT_SDUK
			,CASE 
				WHEN Charindex('-', L.shipped_to_whse) = 0
					THEN L.shipped_to_whse
				ELSE LEFT(L.shipped_to_whse, Charindex('-', L.shipped_to_whse) - 1)
				END WAREHOUSE_SDUK
			,CAST(NULL AS INT) SERVICE_SDUK
			,CAST(NULL AS INT) ORIGIN_LOCATION_SDUK
			,CAST(NULL AS INT) DESTINATION_LOCATION_SDUK
			,CAST(NULL AS TIMESTAMP) ORDER_REC_CREATED_DATE
			,CAST(NULL AS TIMESTAMP) UTC_REC_CREATED_DATE
			,CAST(NULL AS decimal(4,2)) TZ_OFFSET_ORDER_REC_CREATED_DATE	--c1.3
			,CAST(NULL AS TIMESTAMP) LOFST_REC_CREATED_DATE
			,0 IS_MANAGED
			,1 AS IS_INBOUND
			,0 AS IS_INTERNATIONAL
			,CAST(NULL AS TIMESTAMP) MODIFY_TSTAMP
			,CAST(NULL AS TIMESTAMP) UTC_DML_DATE
			,CAST(NULL AS TIMESTAMP) UTC_MODIFY_TSTAMP
			,Cast(L.inventory_item_id AS STRING) ITEM_SDUK
			,1 AS IS_ASN
			,MTZD.TIME_ZONE_NM TIME_ZONE
			,CAST(NULL AS STRING) AS FREIGHT_CARRIER_CODE
			,CAST(NULL AS STRING) AS WAYBILL_AIRBILL_NUMBER
            ,L.creation_date_KEY
            ,L.CREATION_MONTH_KEY
            ,L.is_deleted
		FROM {splus_spldat_spl_internal_asn_intrans} L
		LEFT JOIN {splus_inv_mtl_system_items_b} ITM ON L.inventory_item_id = ITM.inventory_item_id
			AND ITM.organization_id = 543
		LEFT JOIN {splus_apps_hr_locations} WHSE ON (L.shipped_from_whse = WHSE.location_code)
		LEFT JOIN {map_time_zone} MTZD ON WHSE.attribute3 = MTZD.time_zone_nm
		--inner join {dim_customer} C on L.acct_nbr=C.CUSTOMER_ACCOUNT_SDUK AND C.SOURCE_SYSTEM_KEY=1002  --C1.5 --c1.7
		WHERE nvl(L.LAST_UPDATE_DATE, L.CREATION_DATE) > CURRENT_DATE - 360
		--	AND Upper(L.asn_status_code) IN (
		--		'EXPECTED'
		--		,'INTRANSIT'
		--		)
			AND Ifnull(L.int_asn_nbr, '') <> ''
		 	AND L.dl_update_timestamp >= '{hwm}'  --c1.7
		 	--AND (L.dl_update_timestamp >= '{hwm}' or C.dl_update_timestamp >= '{hwm}') --C1.5  --c1.7
            qualify !ARRAY_contains(collect_set(UPPER(ASN_STATUS_CODE)) over(partition by int_asn_nbr order by int_asn_nbr ),'FULLY RECEIVED')
		
		UNION ALL
		
		SELECT 1 ROW_NUM
			,1002 SOURCE_SYSTEM_KEY
			,O.INVENTORY_ORDER_TYPE DC_FSL_FLAG
			,CAST(O.ACCOUNT_ID AS VARCHAR(255)) CLIENT_SDUK
			,CAST(NULL AS STRING) CARRIER_LOS_SDUK
			,O.ORDER_ID UPS_ORDER_NUMBER
			,ORF1.VALUE CUSTOMER_ORDER_NUMBER
			,ORF2.VALUE REFERENCE_ORDER_NUMBER
			,CAST(NULL AS STRING) UPS_PO_NUMBER
			,ORF3.VALUE AS CUSTOMER_PO_NUMBER
			,OT.DESCRIPTION SOURCE_ORDER_TYPE
			,CASE WHEN OT.DESCRIPTION = 'Transportation' 
                THEN OT.DESCRIPTION
                ELSE O.ORDER_SUBTYPE
                END SOURCE_ORDER_SUB_TYPE --v1.0 Sprint 66 Change
			,MTZO.TIME_ZONE_NM ORIGIN_TIME_ZONE
			,MTZD.TIME_ZONE_NM DESTINATION_TIME_ZONE
			,CASE 
				WHEN UPPER(O.ORDER_TYPE_CD) = 'TRA'
					THEN OS.ORDER_STATE_NM
				WHEN UPPER(O.ORDER_TYPE_CD) = 'INV'
					THEN IO.INVENTORY_ORDER_STATUS_CD
				END SOURCE_ORDER_STATUS
			,CAST(NULL AS STRING) SOURCE_ORDER_SUB_STATUS
			,CASE 
				WHEN O.CANCELLED_IND = 1
					THEN 'Y'
				ELSE 'N'
				END ORDER_CANCELLED_FLAG
			-- T1.1 STARTS 
			,nvl(from_utc_timestamp(O.DISPATCHED_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END),O.DISPATCHED_DTM) ORDER_PLACED_DATE -- T1.1 ENDS
			,O.DISPATCHED_DTM UTC_ORDER_PLACED_DATE
			,cast((timestampdiff(minute,O.DISPATCHED_DTM,from_utc_timestamp(O.DISPATCHED_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END))/60) as decimal(4,2)) AS  TZ_OFFSET_ORDER_PLACED_DATE	--c1.3
			,O.DISPATCHED_DTM LOFST_ORDER_PLACED_DATE
			,CASE 
				WHEN O.CANCELLED_IND = 1
					THEN from_utc_timestamp(O.ORDER_COMPLETION_TIME, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END)  --C1.6
				ELSE NULL
				END ORDER_CANCELLED_DATE
			,CASE 
				WHEN O.CANCELLED_IND = 1
					THEN O.ORDER_COMPLETION_TIME
				ELSE NULL
				END UTC_ORDER_CANCELLED_DATE
			,cast((timestampdiff(minute,CASE 
				WHEN O.CANCELLED_IND = 1
					THEN O.ORDER_COMPLETION_TIME
				ELSE NULL
				END,CASE 
				WHEN O.CANCELLED_IND = 1
					THEN from_utc_timestamp(O.ORDER_COMPLETION_TIME, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END)   ---C1.6
				ELSE NULL
				END)/60) as decimal(4,2)) AS  TZ_OFFSET_ORDER_CANCELLED_DATE	--c1.3
			,CASE 
				WHEN O.CANCELLED_IND = 1
					THEN from_utc_timestamp(O.ORDER_COMPLETION_TIME, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END)   --C1.6
				ELSE NULL
				END LOFST_ORDER_CANCELLED_DATE
			,replace(date_format(from_utc_timestamp(O.DISPATCHED_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END), 'yyyy-MM-dd'), '-', '') ORDER_PLACED_DATE_KEY  --C1.6
			,hour(from_utc_timestamp(O.DISPATCHED_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END)) ORDER_PLACED_TIME_KEY   --C1.6
			,CASE 
				WHEN O.CANCELLED_IND = 1
					THEN replace(date_format(from_utc_timestamp(O.DISPATCHED_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END), 'yyyy-MM-dd'), '-', '')  --C1.6
				ELSE NULL
				END ORDER_CANCELLED_DATE_KEY
			,CASE 
				WHEN O.CANCELLED_IND = 1
					THEN hour(from_utc_timestamp(O.ORDER_COMPLETION_TIME, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END))  --C1.6
				ELSE NULL
				END ORDER_CANCELLED_TIME_KEY
			,0 AS HAZMAT_ORDER_COUNT
			,0 AS SCRAP_ORDER_COUNT
			,CASE 
				WHEN UPPER(O.ORDER_TYPE_CD) = 'INV'
					AND UPPER(CD.LOCATION_CODE_TYPE_CD) = 'WH'
					AND CO.LOCATION_CODE_TYPE_CD <> CD.LOCATION_CODE_TYPE_CD
					THEN 1
				ELSE 0
				END STO_ORDER_COUNT
			,CASE 
				WHEN ACC.EXTERNAL_ACCOUNT_NUMBER = '28158'
					THEN 1
				ELSE 0
				END MEDICAL_ORDER_COUNT
			,1 ORDER_COUNT
			,O.ORDER_ID ORDER_SDUK
			,O.ACCOUNT_ID CUSTOMER_ACCOUNT_SDUK
			,CASE 
				WHEN UPPER(CO.LOCATION_CODE_TYPE_CD) = 'WH'
					THEN CAST(CO.LOCATION_CODE AS string)
				ELSE NULL
				END WAREHOUSE_SDUK
			,O.SERVICE_ID SERVICE_SDUK
			,CO.CONTACT_ID ORIGIN_LOCATION_SDUK
			,CD.CONTACT_ID DESTINATION_LOCATION_SDUK
			,from_utc_timestamp(O.CREATED_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END) ORDER_REC_CREATED_DATE   --C1.6
			,O.CREATED_DTM UTC_REC_CREATED_DATE
			,cast((timestampdiff(minute,O.CREATED_DTM,from_utc_timestamp(O.CREATED_DTM, CASE 
					WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan'
						THEN 'Canada/Saskatchewan'
					ELSE MTZO.MAPPED_TIME_ZONE_NM
					END))/60) as decimal(4,2)) AS  TZ_OFFSET_ORDER_REC_CREATED_DATE	--c1.3  --C1.6
			,O.CREATED_DTM LOFST_REC_CREATED_DATE
			,1 IS_MANAGED
			--,CASE WHEN OT.DESCRIPTION = 'Transportation' 
            --    THEN 2
            --    ELSE 0
            --    END IS_INBOUND --v1.0 Sprint 66 Change
            ,0 AS IS_INBOUND		--T1.0 change
			,0 IS_INTERNATIONAL
			,O.LAST_UPDATED_DTM AS MODIFY_TSTAMP
			,O.dl_update_timestamp AS UTC_DML_DATE
			,O.LAST_UPDATED_DTM AS UTC_MODIFY_TSTAMP
			,CAST(NULL AS DECIMAL) ITEM_SDUK
			,CAST(NULL AS INT) IS_ASN
			,CAST(NULL AS STRING) TIME_ZONE
			,CAST(NULL AS STRING) FREIGHT_CARRIER_CODE
			,CAST(NULL AS STRING) WAYBILL_AIRBILL_NUMBER
            ,O.creation_date_KEY
            ,O.CREATION_MONTH_KEY
            ,O.is_deleted
		FROM {splus_nj_enterprise_orders} O
		INNER JOIN {splus_nj_enterprise_order_type} OT ON O.ORDER_TYPE_CD = OT.ORDER_TYPE_CD
		INNER JOIN {splus_nj_enterprise_account} ACC ON O.ACCOUNT_ID = ACC.ACCOUNT_ID
		LEFT JOIN {splus_nj_enterprise_contact} CO ON O.ORIGIN_CONTACT_ID = CO.CONTACT_ID
		LEFT JOIN {splus_nj_enterprise_contact} CD ON O.DEST_CONTACT_ID = CD.CONTACT_ID
		LEFT JOIN {map_time_zone} MTZO ON nvl(O.ORIGIN_TIME_ZONE_NM, CO.TIME_ZONE_NM) = MTZO.TIME_ZONE_NM
		LEFT JOIN {map_time_zone} MTZD ON O.DEST_TIME_ZONE_NM = MTZD.TIME_ZONE_NM
		LEFT JOIN {splus_nj_enterprise_order_state} OS ON O.ORDER_STATE_CD = OS.ORDER_STATE_CD
		LEFT JOIN {splus_nj_enterprise_inventory_order} IO ON O.ORDER_ID = IO.ORDER_ID
		LEFT JOIN {splus_nj_enterprise_reference_field} ORF1 ON O.ORDER_ID = ORF1.ORDER_ID
			AND ORF1.FIELD_LABEL = 'SPS Order #'
		LEFT JOIN {splus_nj_enterprise_reference_field} ORF2 ON O.ORDER_ID = ORF2.ORDER_ID
			AND ORF2.FIELD_LABEL IN (
				'Delivery Number '
				,'Delivery No'
				)
		LEFT JOIN {splus_nj_enterprise_reference_field} ORF3 ON O.ORDER_ID = ORF3.ORDER_ID
			AND ORF3.FIELD_LABEL IN (
				'PO number'
				,'PO Number'
				,'Po number'
				)
		--inner join {dim_customer} C on O.ACCOUNT_ID=C.CUSTOMER_ACCOUNT_SDUK AND C.SOURCE_SYSTEM_KEY=1002  --C1.5  --c1.7
		--WHERE o.{part_key} (O.dl_update_timestamp >= '{hwm_new}' OR C.dl_update_timestamp >= '{hwm_new}')  --C1.5  --c1.7
		WHERE o.{part_key} O.dl_update_timestamp >= '{hwm_new}'  --c1.7
		) FO
	LEFT JOIN {map_transactiontype_milestone} TTM ON CASE 
			WHEN FO.IS_INBOUND = 1
				THEN FO.IS_INBOUND = TTM.IS_INBOUND
					AND FO.IS_INTERNATIONAL = TTM.IS_INTERNATIONAL
					AND FO.IS_MANAGED = TTM.IS_MANAGED
		            AND TTM.is_semi_orchestrated = 0   --T1.2 
          -- v2.0 : Added transport only milestone started
                WHEN FO.SOURCE_ORDER_SUB_TYPE = 'Transportation'		--T1.0 change
				THEN TTM.IS_INBOUND = 2
					AND FO.IS_INTERNATIONAL = TTM.IS_INTERNATIONAL
					AND FO.IS_MANAGED = TTM.IS_MANAGED
					AND TTM.TransactionTypeName in ('MANTRAN-MOVE-DOM-PS','MANTRAN-MOVE-INT-PS') ---v3.0
                    AND TTM.is_semi_orchestrated = 0    --T1.2
         --  v2.0 : transport only milestone complete
			ELSE FO.SOURCE_SYSTEM_KEY = TTM.SOURCE_SYSTEM_KEY 
            AND FO.IS_INBOUND = TTM.IS_INBOUND 
            AND FO.IS_INTERNATIONAL=TTM.IS_INTERNATIONAL 
            AND FO.IS_MANAGED=TTM.IS_MANAGED
            AND TTM.is_semi_orchestrated = 0             --T1.2
			END
	LEFT JOIN {dim_customer} C ON FO.CLIENT_SDUK = C.CUSTOMER_ACCOUNT_SDUK
		AND FO.SOURCE_SYSTEM_KEY = C.SOURCE_SYSTEM_KEY
	LEFT JOIN {account_type_digital} GLAT ON C.GLD_ACCOUNT_MAPPED_KEY = GLAT.ACCOUNT_ID
	LEFT JOIN {dim_warehouse} W ON FO.WAREHOUSE_SDUK = W.WAREHOUSE_SDUK
		AND FO.SOURCE_SYSTEM_KEY = W.SOURCE_SYSTEM_KEY
	LEFT JOIN {dim_service} S ON FO.SERVICE_SDUK = S.SERVICE_SDUK
		AND FO.SOURCE_SYSTEM_KEY = S.SOURCE_SYSTEM_KEY
	LEFT JOIN {dim_geo_location} OL ON FO.ORIGIN_LOCATION_SDUK = OL.GEO_LOCATION_SDUK
		AND FO.SOURCE_SYSTEM_KEY = OL.SOURCE_SYSTEM_KEY
	LEFT JOIN {dim_geo_location} DL ON FO.DESTINATION_LOCATION_SDUK = DL.GEO_LOCATION_SDUK
		AND FO.SOURCE_SYSTEM_KEY = DL.SOURCE_SYSTEM_KEY
	LEFT JOIN carrier_los los ON FO.ORDER_SDUK = los.ORDER_SDUK
		AND FO.SOURCE_SYSTEM_KEY = los.SOURCE_SYSTEM_KEY
	LEFT JOIN {splus_splwms_wms_tracking_number} T on FO.UPS_ORDER_NUMBER= T.SHIPPER_REFERENCE --c1.4
	LEFT JOIN shipped_date sdt ON FO.ORDER_SDUK = sdt.ORDER_SDUK
		AND FO.SOURCE_SYSTEM_KEY = sdt.SOURCE_SYSTEM_KEY
	LEFT JOIN shipment_count scnt ON FO.ORDER_SDUK = scnt.ORDER_SDUK
		AND FO.SOURCE_SYSTEM_KEY = scnt.SOURCE_SYSTEM_KEY
	LEFT JOIN act_dt act_dt ON FO.ORDER_SDUK = act_dt.ORDER_SDUK
		AND FO.SOURCE_SYSTEM_KEY = act_dt.SOURCE_SYSTEM_KEY
	LEFT JOIN {local_courier_service} lc ON LC.SOURCE_SYSTEM_KEY = S.SOURCE_SYSTEM_KEY
		AND LC.SERVICE_NAME = S.SERVICE_NAME
	LEFT JOIN {map_ordersearchstatus} MS ON MS.SOURCE_SYSTEM_KEY = FO.SOURCE_SYSTEM_KEY
		AND LOWER(MS.OrderStatusCode) = LOWER(FO.SOURCE_ORDER_STATUS)
	WHERE FO.ROW_NUM = 1 
    --and FO.ORDER_PLACED_DATE > current_date() - 90
	)
WHERE RANK = 1 AND ORDER_SDUK IS NOT NULL
AND {cond} --PS-1.2
;
        """.format(**source_tables,hwm=hwm,hwm_new=hwm_new,days_back=days_back,part_key=part_key,cond=cond))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_order'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_order' ####Notebook name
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
        
        
        ############################ Check dim changes ###################################################
        hwm_new=check_dim_changes(hwm,days_back,schema,table_name,start_time,pid)
        logger.info('hwm_new: {hwm_new}'.format(hwm_new=hwm_new))
        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        if hwm!='1900-01-01 00:00:00':
            part_df =spark.sql(get_query_part(hwm,days_back))
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return
            unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
            part_key = unique_partitions.replace('t.','')
        else:
            unique_partitions=''
            part_key ="CREATION_DATE_KEY >= '1900-01-01' and "
        logger.info(f'part_key: {part_key}')
        ##################################################################################################
        

        logger.info('Getting source query')
        #PS-1.2
        cond = '1=1' if Account_id == '' else "nvl(cust_GLD_ACCOUNT_MAPPED_KEY, 'Not Available') in {Account_id}".format(Account_id = Account_id)
        source_query = get_query(hwm,hwm_new,days_back,part_key,cond)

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
        primary_keys = ['SOURCE_SYSTEM_KEY','ORDER_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1002 and '
        partition_keys_value_string = unique_partitions
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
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
       
        ## Audit success
        audit_result['status'] = 'success'
        logger.info('Process finished successfully.')
        
        #optimize
        optimize_clustered_table(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')    #UPSIT1.1
        # optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')

		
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

# COMMAND ----------



# COMMAND ----------


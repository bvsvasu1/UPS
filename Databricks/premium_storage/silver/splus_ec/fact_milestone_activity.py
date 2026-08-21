# Databricks notebook source
# MAGIC %md
# MAGIC | Version | Date | UPS Id | Employee Name | Description |
# MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
# MAGIC | PS-0.1 | 2023-April-14 | CW000001750 | Ankan Mukherjee | Initial version |
# MAGIC | PS-0.2 | 2023-July-11 | CW000002133 | Vybhav Uttarkar | Activity date timezone update |
# MAGIC | PS-0.3 | 2023-July-17 | GD000012733 | Vishal Sharma | dateTimeZone updated for columns: SCH_PICKUP_DTM,ACT_PICKUP_DTM,SCH_DROPOFF_DTM,ACT_DROPOFF_DTM,removed duplicate column mile.ACT_PICKUP_DTM |
# MAGIC | PS-0.4 | 2023-August-08 | CW000002133 | Vybhav Uttarkar | Updated pickup and dropoff timezone logic, updated pickup time as not null insead of dropoff at in-transit |
# MAGIC | PS-0.5 | 2023-August-06 | CW000001745 | Nikhil Dhand |  Added account id filter |
# MAGIC | c1.0 | 2023-September-11 | CW000003111 | Nihanth |  Modified the in-transit milestone logic to populate all the legs |
# MAGIC | c1.1 | 2023-September-19 | CW000003111 | Nihanth  |  Timezone Localization changes |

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

dbutils.widgets.text("silver_fact_milestone_activity_override_hwm", "","")
dbutils.widgets.get("silver_fact_milestone_activity_override_hwm")
override_hwm = getArgument("silver_fact_milestone_activity_override_hwm").strip()
logger.debug("silver_fact_milestone_activity_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

#PS-0.5
dbutils.widgets.text("Account_id", "","")
dbutils.widgets.get("Account_id")
Account_id = getArgument("Account_id").strip()
Account_id = "','".join(Account_id.split(','))
Account_id = Account_id if Account_id == "" else f"('{Account_id}')"
logger.debug("Account_id: " + Account_id)
  


# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm, days_back):
    logger.debug("hwm: " + str(hwm))
    query = """ 
               select  O.CREATION_MONTH_KEY
               FROM {master50_ent_orders} O
               WHERE
                  O.dl_update_timestamp >= '{hwm}'
                  
                  UNION
                
                select ord.CREATION_MONTH_KEY
                	FROM {master50_ent_orders} ord
                INNER JOIN {master50_ent_schedule} sch ON ord.ORDER_ID = sch.ORDER_ID
                INNER JOIN {master50_ent_route_segment} seg ON sch.SCHEDULE_ID = seg.SCHEDULE_ID  
                WHERE seg.dl_update_timestamp >= '{hwm}'
                
                UNION
                
                SELECT ord.CREATION_MONTH_KEY
                FROM {master50_ent_orders} ord
                    INNER JOIN {master50_ent_flag_for_review_notes} rev ON rev.ORDER_ID = ord.ORDER_ID
                    WHERE rev.dl_update_timestamp >= '{hwm}' 
                    
                UNION
                    
                SELECT ord.CREATION_MONTH_KEY
                FROM {master50_ent_orders} ord
                    INNER JOIN {master50_ent_order_notes} notes ON notes.ORDER_ID = ord.ORDER_ID
                    WHERE notes.dl_update_timestamp >= '{hwm}'            
 """.format(**source_tables, hwm=hwm, days_back=days_back)
    logger.debug("query : " + query)
    return query

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,cond):
    logger.debug("hwm: " + str(hwm))
    query =("""
   WITH psb
AS (
	SELECT ORDER_ID
		,SHIPPING_BILL_NUMBER
		,FILTERED_SEGMENT_ID
		,row_number() over(PARTITION BY ORDER_ID,FILTERED_SEGMENT_ID ORDER BY PACKAGE_SEQUENCE_ID DESC) as rn
	FROM {master50_ent_package_shipping_bill}
	)
	,mile
AS (
	--created
	SELECT 1 AS RANK
		,1013 AS SOURCE_SYSTEM_KEY
		,NULL AS SEGMENT_ID
		,ord.ORDER_ID AS UPS_ORDER_NUMBER
		,ord.ORDER_STATE_CD
		,'OC' ACTIVITY_CODE  --c1.1
    	,from_utc_timestamp(to_utc_timestamp(ord.CREATED_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM )AS ACTIVITY_DATE 
     	--PS-0.2 	--PS-0.4 --c1.1.
    	,to_utc_timestamp(ord.CREATED_DTM,'America/New_York') AS UTC_ACTIVITY_DATE --c1.1
    	,cast((timestampdiff(minute,to_utc_timestamp(ord.CREATED_DTM,'America/New_York'),from_utc_timestamp(to_utc_timestamp( ord.CREATED_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM))/60) as decimal(4,2)) as TZ_OFFSET_ACTIVITY_DATE  --c1.1
		,NULL AS SCH_PICKUP_DTM
    	,NULL AS UTC_SCH_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_PICKUP_DTM --c1.1
		,NULL AS ACT_PICKUP_DTM
    	,NULL AS UTC_ACT_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_PICKUP_DTM --c1.1
		,NULL AS DEPARTURE_STATUS
		,NULL AS SCH_DROPOFF_DTM
    	,NULL AS UTC_SCH_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_DROPOFF_DTM --c1.1
		,NULL AS ACT_DROPOFF_DTM
    	,NULL AS UTC_ACT_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_DROPOFF_DTM --c1.1
		,NULL AS ARRIVAL_STATUS
		,NULL AS CUSTOMER_ACCOUNT_SDUK
		,ord.ACCOUNT_ID CLIENT_SDUK
		,NULL AS WAREHOUSE_SDUK
		,NULL AS ITEM_SDUK
		,NULL AS VENDOR_NAME
		,NULL AS VENDOR_SERVICE_NM
		,NULL AS PICKUP_TIMEZONE_NM
		,NULL AS DROPOFF_TIMEZONE_NM
		,NULL AS PICKUP_LOCATION_ID
		,NULL AS DROPOFF_LOCATION_ID
		,NULL AS PICKUP_LOCATION_NM
		,NULL AS DROPOFF_LOCATION_NM
		,ord.SERVICE_ID SERVICE_SDUK
		,ord.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME
		,NULL AS VENDOR_TYPE_CD
		,NULL AS CARRIER_TYPE
		,ord.is_deleted
		,ord.dl_update_timestamp
 		,ord.CREATION_DATE_KEY
		,ord.CREATION_MONTH_KEY
		,NULL AS PICKUP_STREET
		,NULL AS PICKUP_SUITE
		,NULL AS PICKUP_CITY
		,NULL AS PICKUP_PROVINCE
		,NULL AS PICKUP_POSTAL
		,NULL AS PICKUP_COUNTRY
		,NULL AS DROPOFF_STREET
		,NULL AS DROPOFF_SUITE
		,NULL AS DROPOFF_CITY
		,NULL AS DROPOFF_PROVINCE 
		,NULL AS DROPOFF_POSTAL
		,NULL AS DROPOFF_COUNTRY
		,NULL AS VENDOR_CD
		,NULL AS VENDOR_REFERENCE
	FROM {master50_ent_orders} ord
	WHERE ord.dl_update_timestamp >= '{hwm}'

	--c1.1 starts---
 
	UNION
 
  	--booked
  	SELECT 1 AS RANK
		,1013 AS SOURCE_SYSTEM_KEY
		,NULL AS SEGMENT_ID
		,ord.ORDER_ID AS UPS_ORDER_NUMBER
		,ord.ORDER_STATE_CD
		,'VNA' ACTIVITY_CODE --c1.1
    	,from_utc_timestamp(to_utc_timestamp(ord.ORDER_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM) AS ACTIVITY_DATE 
     	--PS-0.2 	--PS-0.4 --c1.1
    	,to_utc_timestamp(ord.ORDER_DTM,'America/New_York') AS UTC_ACTIVITY_DATE --c1.1
    	,cast((timestampdiff(minute,to_utc_timestamp(ord.ORDER_DTM,'America/New_York'),from_utc_timestamp(to_utc_timestamp(ord.	ORDER_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM))/60) as decimal(4,2)) as TZ_OFFSET_ACTIVITY_DATE --c1.1
		,NULL AS SCH_PICKUP_DTM
		,NULL AS UTC_SCH_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_PICKUP_DTM --c1.1
		,NULL AS ACT_PICKUP_DTM
    	,NULL AS UTC_ACT_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_PICKUP_DTM --c1.1
		,NULL AS DEPARTURE_STATUS
		,NULL AS SCH_DROPOFF_DTM
    	,NULL AS UTC_SCH_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_DROPOFF_DTM --c1.1
		,NULL AS ACT_DROPOFF_DTM
    	,NULL AS UTC_ACT_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_DROPOFF_DTM --c1.1
		,NULL AS ARRIVAL_STATUS
		,NULL AS CUSTOMER_ACCOUNT_SDUK
		,ord.ACCOUNT_ID CLIENT_SDUK
		,NULL AS WAREHOUSE_SDUK
		,NULL AS ITEM_SDUK
		,NULL AS VENDOR_NAME
		,NULL AS VENDOR_SERVICE_NM
		,NULL AS PICKUP_TIMEZONE_NM
		,NULL AS DROPOFF_TIMEZONE_NM
		,NULL AS PICKUP_LOCATION_ID
		,NULL AS DROPOFF_LOCATION_ID
		,NULL AS PICKUP_LOCATION_NM
		,NULL AS DROPOFF_LOCATION_NM
		,ord.SERVICE_ID SERVICE_SDUK
		,ord.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME
		,NULL AS VENDOR_TYPE_CD
		,NULL AS CARRIER_TYPE
		,ord.is_deleted
		,ord.dl_update_timestamp
 		,ord.CREATION_DATE_KEY
		,ord.CREATION_MONTH_KEY
		,NULL AS PICKUP_STREET
		,NULL AS PICKUP_SUITE
		,NULL AS PICKUP_CITY
		,NULL AS PICKUP_PROVINCE
		,NULL AS PICKUP_POSTAL
		,NULL AS PICKUP_COUNTRY
		,NULL AS DROPOFF_STREET
		,NULL AS DROPOFF_SUITE
		,NULL AS DROPOFF_CITY
		,NULL AS DROPOFF_PROVINCE 
		,NULL AS DROPOFF_POSTAL
		,NULL AS DROPOFF_COUNTRY
		,NULL AS VENDOR_CD
		,NULL AS VENDOR_REFERENCE
	FROM {master50_ent_orders} ord
	WHERE ord.dl_update_timestamp >= '{hwm}'
  
	--c1.1 ends-- 
	
	UNION
	
	--vendor assigned
	SELECT 1 AS RANK
		,1013 AS SOURCE_SYSTEM_KEY
		,NULL AS SEGMENT_ID
		,ord.ORDER_ID AS UPS_ORDER_NUMBER
		,ord.ORDER_STATE_CD
		,'VA' ACTIVITY_CODE
		,from_utc_timestamp(to_utc_timestamp(notes.NOTE_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM) ACTIVITY_DATE --PS-0.2 --PS-0.4
  		,to_utc_timestamp(notes.NOTE_DTM,'America/New_York') UTC_ACTIVITY_DATE --c1.1
    	,cast((timestampdiff(minute,to_utc_timestamp(notes.NOTE_DTM,'America/New_York'),from_utc_timestamp(to_utc_timestamp(notes.NOTE_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM))/60) as decimal(4,2)) TZ_OFFSET_ACTIVITY_DATE --c1.1
		,NULL AS SCH_PICKUP_DTM
		,NULL AS UTC_SCH_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_PICKUP_DTM --c1.1
		,NULL AS ACT_PICKUP_DTM
    	,NULL AS UTC_ACT_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_PICKUP_DTM --c1.1
		,NULL AS DEPARTURE_STATUS
		,NULL AS SCH_DROPOFF_DTM
    	,NULL AS UTC_SCH_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_DROPOFF_DTM --c1.1
		,NULL AS ACT_DROPOFF_DTM
    	,NULL AS UTC_ACT_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_DROPOFF_DTM --c1.1
		,NULL AS ARRIVAL_STATUS
		,NULL AS CUSTOMER_ACCOUNT_SDUK
		,ord.ACCOUNT_ID CLIENT_SDUK
		,NULL AS WAREHOUSE_SDUK
		,NULL AS ITEM_SDUK
		,NULL AS VENDOR_NAME
		,NULL AS VENDOR_SERVICE_NM
		,NULL AS PICKUP_TIMEZONE_NM
		,NULL AS DROPOFF_TIMEZONE_NM
		,NULL AS PICKUP_LOCATION_ID
		,NULL AS DROPOFF_LOCATION_ID
		,NULL AS PICKUP_LOCATION_NM
		,NULL AS DROPOFF_LOCATION_NM
		,ord.SERVICE_ID SERVICE_SDUK
		,ord.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME
		,NULL AS VENDOR_TYPE_CD
		,NULL AS CARRIER_TYPE
		,GREATEST(ord.is_deleted, notes.is_deleted) AS is_deleted
		,ord.dl_update_timestamp
		,ord.CREATION_DATE_KEY
		,ord.CREATION_MONTH_KEY
		,NULL AS PICKUP_STREET
		,NULL AS PICKUP_SUITE
		,NULL AS PICKUP_CITY
		,NULL AS PICKUP_PROVINCE
		,NULL AS PICKUP_POSTAL
		,NULL AS PICKUP_COUNTRY
		,NULL AS DROPOFF_STREET
		,NULL AS DROPOFF_SUITE
		,NULL AS DROPOFF_CITY
		,NULL AS DROPOFF_PROVINCE 
		,NULL AS DROPOFF_POSTAL
		,NULL AS DROPOFF_COUNTRY
		,NULL AS VENDOR_CD
		,NULL AS VENDOR_REFERENCE
	FROM {master50_ent_orders} ord
	INNER JOIN {master50_ent_order_notes} notes ON notes.ORDER_ID = ord.ORDER_ID
	WHERE notes.NOTE LIKE 'Assigned segment 1%' QUALIFY RANK() OVER (
			PARTITION BY ord.ORDER_ID ORDER BY notes.NOTE_DTM
			) = 1
			and ord.dl_update_timestamp >= '{hwm}' 
	
	UNION
	
	--in transit
	SELECT row_number()over(PARTITION BY ord.ORDER_ID,seg.SEGMENT_ID order by seg.dl_update_timestamp) AS RANK
		,1013 AS SOURCE_SYSTEM_KEY
		,seg.SEGMENT_ID
		,ord.ORDER_ID UPS_ORDER_NUMBER
		,ord.ORDER_STATE_CD
		,CONCAT (
			'VT'
			,seg.SEGMENT_ID
			) ACTIVITY_CODE
		,from_utc_timestamp(to_utc_timestamp(seg.ACT_PICKUP_DTM, 'America/New_York'),seg.PICKUP_TIMEZONE_NM) ACTIVITY_DATE --PS-0.2 --PS-0.4
		,to_utc_timestamp(seg.ACT_PICKUP_DTM, 'America/New_York') UTC_ACTIVITY_DATE --c1.1
    	,CAST((timestampdiff(minute,to_utc_timestamp(seg.ACT_PICKUP_DTM, 'America/New_York'),from_utc_timestamp(to_utc_timestamp(seg.ACT_PICKUP_DTM, 'America/New_York'),seg.PICKUP_TIMEZONE_NM))/60) as decimal(4,2)) TZ_OFFSET_ACTIVITY_DATE --c1.1
		,from_utc_timestamp(to_utc_timestamp(seg.SCH_PICKUP_DTM, 'America/New_York'),seg.PICKUP_TIMEZONE_NM) SCH_PICKUP_DTM --PS-0.3 --PS-0.4
		,to_utc_timestamp(seg.SCH_PICKUP_DTM, 'America/New_York') UTC_SCH_PICKUP_DTM --c1.1
    	,CAST((timestampdiff(minute,to_utc_timestamp(seg.SCH_PICKUP_DTM, 'America/New_York'),from_utc_timestamp(to_utc_timestamp(seg.SCH_PICKUP_DTM, 'America/New_York'),seg.PICKUP_TIMEZONE_NM))/60) as decimal(4,2)) TZ_OFFSET_SCH_PICKUP_DTM --c1.1
		,from_utc_timestamp(to_utc_timestamp(seg.ACT_PICKUP_DTM, 'America/New_York'),seg.PICKUP_TIMEZONE_NM) ACT_PICKUP_DTM --PS-0.3 --PS-0.4
		,to_utc_timestamp(seg.ACT_PICKUP_DTM, 'America/New_York') UTC_ACT_PICKUP_DTM --c1.1
    	,CAST((timestampdiff(minute,to_utc_timestamp(seg.ACT_PICKUP_DTM, 'America/New_York'),from_utc_timestamp(to_utc_timestamp(seg.ACT_PICKUP_DTM, 'America/New_York'),seg.PICKUP_TIMEZONE_NM))/60) as decimal(4,2)) TZ_OFFSET_ACT_PICKUP_DTM --c1.1
		,CASE 
			WHEN seg.SCH_PICKUP_DTM > seg.ACT_PICKUP_DTM
				THEN 'EARLY'
			WHEN seg.SCH_PICKUP_DTM = seg.ACT_PICKUP_DTM
				THEN 'ON TIME'
			WHEN seg.SCH_PICKUP_DTM < seg.ACT_PICKUP_DTM
				THEN 'LATE'
			END AS DEPARTURE_STATUS
		,from_utc_timestamp(to_utc_timestamp(seg.SCH_DROPOFF_DTM, 'America/New_York'),seg.DROPOFF_TIMEZONE_NM) SCH_DROPOFF_DTM --PS-0.3 --PS-0.4
		,to_utc_timestamp(seg.SCH_DROPOFF_DTM, 'America/New_York') UTC_SCH_DROPOFF_DTM --c1.1
    	,CAST((timestampdiff(minute,to_utc_timestamp(seg.SCH_DROPOFF_DTM, 'America/New_York'),from_utc_timestamp(to_utc_timestamp(seg.SCH_DROPOFF_DTM, 'America/New_York'),seg.DROPOFF_TIMEZONE_NM))/60) as decimal(4,2)) TZ_OFFSET_SCH_DROPOFF_DTM --c1.1
		,from_utc_timestamp(to_utc_timestamp(seg.ACT_DROPOFF_DTM, 'America/New_York'),seg.DROPOFF_TIMEZONE_NM) ACT_DROPOFF_DTM --PS-0.3 --PS-0.4
		,to_utc_timestamp(seg.ACT_DROPOFF_DTM, 'America/New_York') UTC_ACT_DROPOFF_DTM --c1.1
    	,CAST((timestampdiff(minute,to_utc_timestamp(seg.ACT_DROPOFF_DTM, 'America/New_York'),from_utc_timestamp(to_utc_timestamp(seg.ACT_DROPOFF_DTM, 'America/New_York'),seg.DROPOFF_TIMEZONE_NM))/60) as decimal(4,2)) TZ_OFFSET_ACT_DROPOFF_DTM --c1.1
		,CASE 
			WHEN seg.SCH_DROPOFF_DTM > seg.ACT_DROPOFF_DTM
				THEN 'EARLY'
			WHEN seg.SCH_DROPOFF_DTM = seg.ACT_DROPOFF_DTM
				THEN 'ON TIME'
			WHEN seg.SCH_DROPOFF_DTM < seg.ACT_DROPOFF_DTM
				THEN 'LATE'
			END AS ARRIVAL_STATUS
		,NULL AS CUSTOMER_ACCOUNT_SDUK
		,ord.ACCOUNT_ID CLIENT_SDUK
		,NULL AS WAREHOUSE_SDUK
		,NULL AS ITEM_SDUK
		,seg.VENDOR_NM VENDOR_NAME
		,seg.VENDOR_SERVICE_NM
		,seg.PICKUP_TIMEZONE_NM
		,seg.DROPOFF_TIMEZONE_NM
		,seg.PICKUP_LOCATION_ID
		,seg.DROPOFF_LOCATION_ID
		,pl.LOCATION_NM PICKUP_LOCATION_NM
		,dl.LOCATION_NM DROPOFF_LOCATION_NM
		,ord.SERVICE_ID SERVICE_SDUK
		,ord.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME
		,seg.VENDOR_TYPE_CD
		,vt.DESCRIPTION AS CARRIER_TYPE
		,GREATEST(ord.is_deleted, sch.is_deleted, seg.is_deleted) is_deleted
		,seg.dl_update_timestamp
		,ord.CREATION_DATE_KEY
		,ord.CREATION_MONTH_KEY
		,pl.STREET PICKUP_STREET
		,pl.SUITE PICKUP_SUITE
		,pl.CITY PICKUP_CITY
		,pl.PROVINCE_CD PICKUP_PROVINCE
		,pl.POSTAL_CD PICKUP_POSTAL
		,pl.COUNTRY_CD PICKUP_COUNTRY
		,dl.STREET DROPOFF_STREET
		,dl.SUITE DROPOFF_SUITE
		,dl.CITY DROPOFF_CITY
		,dl.PROVINCE_CD DROPOFF_PROVINCE 
		,dl.POSTAL_CD DROPOFF_POSTAL
		,dl.COUNTRY_CD DROPOFF_COUNTRY
		,seg.VENDOR_CD
		,seg.VENDOR_REFERENCE
	FROM {master50_ent_orders} ord
	INNER JOIN {master50_ent_schedule} sch ON ord.ORDER_ID = sch.ORDER_ID
	INNER JOIN {master50_ent_route_segment} seg ON sch.SCHEDULE_ID = seg.SCHEDULE_ID
	INNER JOIN {master50_ent_vendor_type} vt ON seg.VENDOR_TYPE_CD = vt.VENDOR_TYPE_CD
	LEFT JOIN {master50_ent_route_segment_location} pl ON pl.ROUTE_SEGMENT_LOCATION_ID = seg.PICKUP_LOCATION_ID
	LEFT JOIN {master50_ent_route_segment_location} dl ON dl.ROUTE_SEGMENT_LOCATION_ID = seg.DROPOFF_LOCATION_ID
	WHERE sch.HISTORY_SEQ_ID = 0
		--AND seg.ACT_PICKUP_DTM IS NOT NULL --PS-0.4  --c1.0
		AND seg.dl_update_timestamp >= '{hwm}' 
    QUALIFY RANK=1
	
	UNION
	
	--deliver
	--FR
	SELECT 1 AS RANK
		,1013 AS SOURCE_SYSTEM_KEY
		,NULL AS SEGMENT_ID
		,ord.ORDER_ID UPS_ORDER_NUMBER
		,ord.ORDER_STATE_CD
		,'FR' ACTIVITY_CODE  --c1.1
    	,from_utc_timestamp(to_utc_timestamp(NVL(NVL(ord.ORDER_COMPLETION_TIME,ord.CLOSED_DTM), ord.FINALIZED_DTM),'America/New_York'),ord.DEST_TIME_ZONE_NM) ACTIVITY_DATE --PS-0.2 --PS-0.4  -c1.1
    	,to_utc_timestamp(NVL(NVL(ord.ORDER_COMPLETION_TIME,ord.CLOSED_DTM), ord.FINALIZED_DTM),'America/New_York') UTC_ACTIVITY_DATE--c1.1
    	,cast((timestampdiff(minute,to_utc_timestamp(NVL(NVL(ord.ORDER_COMPLETION_TIME,ord.CLOSED_DTM), ord.FINALIZED_DTM),'America/New_York'),from_utc_timestamp(to_utc_timestamp(NVL(NVL(ord.ORDER_COMPLETION_TIME,ord.CLOSED_DTM), ord.FINALIZED_DTM),'America/New_York'),ord.DEST_TIME_ZONE_NM))/60) as decimal(4,2)) TZ_OFFSET_ACTIVITY_DATE  --c1.1
		,NULL AS SCH_PICKUP_DTM
		,NULL AS UTC_SCH_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_PICKUP_DTM --c1.1
		,NULL AS ACT_PICKUP_DTM
    	,NULL AS UTC_ACT_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_PICKUP_DTM --c1.1
		,NULL AS DEPARTURE_STATUS
		,NULL AS SCH_DROPOFF_DTM
    	,NULL AS UTC_SCH_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_DROPOFF_DTM --c1.1
		,NULL AS ACT_DROPOFF_DTM
    	,NULL AS UTC_ACT_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_DROPOFF_DTM --c1.1
		,NULL AS ARRIVAL_STATUS
		,NULL AS CUSTOMER_ACCOUNT_SDUK
		,ord.ACCOUNT_ID CLIENT_SDUK
		,NULL AS WAREHOUSE_SDUK
		,NULL AS ITEM_SDUK
		,NULL AS VENDOR_NAME
		,NULL AS VENDOR_SERVICE_NM
		,NULL AS PICKUP_TIMEZONE_NM
		,NULL AS DROPOFF_TIMEZONE_NM
		,NULL AS PICKUP_LOCATION_ID
		,NULL AS DROPOFF_LOCATION_ID
		,NULL AS PICKUP_LOCATION_NM
		,NULL AS DROPOFF_LOCATION_NM
		,ord.SERVICE_ID SERVICE_SDUK
		,ord.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME
		,NULL AS VENDOR_TYPE_CD
		,NULL AS CARRIER_TYPE
		,ord.is_deleted
		,ord.dl_update_timestamp
		,ord.CREATION_DATE_KEY
		,ord.CREATION_MONTH_KEY
		,NULL AS PICKUP_STREET
		,NULL AS PICKUP_SUITE
		,NULL AS PICKUP_CITY
		,NULL AS PICKUP_PROVINCE
		,NULL AS PICKUP_POSTAL
		,NULL AS PICKUP_COUNTRY
		,NULL AS DROPOFF_STREET
		,NULL AS DROPOFF_SUITE
		,NULL AS DROPOFF_CITY
		,NULL AS DROPOFF_PROVINCE 
		,NULL AS DROPOFF_POSTAL
		,NULL AS DROPOFF_COUNTRY
		,NULL AS VENDOR_CD
		,NULL AS VENDOR_REFERENCE
	FROM {master50_ent_orders} ord
	WHERE UPPER(TRIM(ord.ORDER_STATE_CD)) IN (
			'FR'
			--,'PP'  --c1.1
			)
		AND ord.dl_update_timestamp >= '{hwm}' 

	--c1.1 starts--
 
	UNION
	
  	--deliver
  	--'PP'
  	SELECT 1 AS RANK
		,1013 AS SOURCE_SYSTEM_KEY
		,NULL AS SEGMENT_ID
		,ord.ORDER_ID UPS_ORDER_NUMBER
		,ord.ORDER_STATE_CD
		,'PP' ACTIVITY_CODE
    	,from_utc_timestamp(to_utc_timestamp(ord.FINALIZED_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM) AS ACTIVITY_DATE --PS-0.2 --PS-0.4 --c1.1
    	,to_utc_timestamp(ord.FINALIZED_DTM,'America/New_York') UTC_ACTIVITY_DATE--c1.1
    	,CAST((timestampdiff(minute,to_utc_timestamp(ord.FINALIZED_DTM,'America/New_York'),from_utc_timestamp(to_utc_timestamp(ord.FINALIZED_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM))/60) AS decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE--c1.1
		,NULL AS SCH_PICKUP_DTM
		,NULL AS UTC_SCH_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_PICKUP_DTM --c1.1
		,NULL AS ACT_PICKUP_DTM
    	,NULL AS UTC_ACT_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_PICKUP_DTM --c1.1
		,NULL AS DEPARTURE_STATUS
		,NULL AS SCH_DROPOFF_DTM
    	,NULL AS UTC_SCH_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_DROPOFF_DTM --c1.1
		,NULL AS ACT_DROPOFF_DTM
    	,NULL AS UTC_ACT_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_DROPOFF_DTM --c1.1
		,NULL AS ARRIVAL_STATUS
		,NULL AS CUSTOMER_ACCOUNT_SDUK
		,ord.ACCOUNT_ID CLIENT_SDUK
		,NULL AS WAREHOUSE_SDUK
		,NULL AS ITEM_SDUK
		,NULL AS VENDOR_NAME
		,NULL AS VENDOR_SERVICE_NM
		,NULL AS PICKUP_TIMEZONE_NM
		,NULL AS DROPOFF_TIMEZONE_NM
		,NULL AS PICKUP_LOCATION_ID
		,NULL AS DROPOFF_LOCATION_ID
		,NULL AS PICKUP_LOCATION_NM
		,NULL AS DROPOFF_LOCATION_NM
		,ord.SERVICE_ID SERVICE_SDUK
		,ord.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME
		,NULL AS VENDOR_TYPE_CD
		,NULL AS CARRIER_TYPE
		,ord.is_deleted
		,ord.dl_update_timestamp
		,ord.CREATION_DATE_KEY
		,ord.CREATION_MONTH_KEY
		,NULL AS PICKUP_STREET
		,NULL AS PICKUP_SUITE
		,NULL AS PICKUP_CITY
		,NULL AS PICKUP_PROVINCE
		,NULL AS PICKUP_POSTAL
		,NULL AS PICKUP_COUNTRY
		,NULL AS DROPOFF_STREET
		,NULL AS DROPOFF_SUITE
		,NULL AS DROPOFF_CITY
		,NULL AS DROPOFF_PROVINCE 
		,NULL AS DROPOFF_POSTAL
		,NULL AS DROPOFF_COUNTRY
		,NULL AS VENDOR_CD
		,NULL AS VENDOR_REFERENCE
	FROM {master50_ent_orders} ord
	WHERE UPPER(TRIM(ord.ORDER_STATE_CD)) IN (
			'PP'
			)
		AND ord.dl_update_timestamp >= '{hwm}'

	--c1.1 ends--
	
	UNION
	
	--PG
	SELECT 1 AS RANK
		,1013 AS SOURCE_SYSTEM_KEY
		,NULL AS SEGMENT_ID
		,ord.ORDER_ID UPS_ORDER_NUMBER
		,ord.ORDER_STATE_CD
		,'PG' AS ACTIVITY_CODE
		,from_utc_timestamp(to_utc_timestamp(rev.NOTE_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM) AS ACTIVITY_DATE --PS-0.2 --PS-0.4
		,to_utc_timestamp(rev.NOTE_DTM,'America/New_York') UTC_ACTIVITY_DATE --c1.1
    	,cast((timestampdiff(minute,to_utc_timestamp(rev.NOTE_DTM,'America/New_York'),From_utc_timestamp(to_utc_timestamp(rev.NOTE_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM))/60) as decimal(4,2)) as TZ_OFFSET_ACTIVITY_DATE --c1.1
		,NULL AS SCH_PICKUP_DTM
		,NULL AS UTC_SCH_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_PICKUP_DTM --c1.1
		,NULL AS ACT_PICKUP_DTM
    	,NULL AS UTC_ACT_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_PICKUP_DTM --c1.1
		,NULL AS DEPARTURE_STATUS
		,NULL AS SCH_DROPOFF_DTM
    	,NULL AS UTC_SCH_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_DROPOFF_DTM --c1.1
		,NULL AS ACT_DROPOFF_DTM
    	,NULL AS UTC_ACT_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_DROPOFF_DTM --c1.1
		,NULL AS ARRIVAL_STATUS
		,NULL AS CUSTOMER_ACCOUNT_SDUK
		,ord.ACCOUNT_ID CLIENT_SDUK
		,NULL AS WAREHOUSE_SDUK
		,NULL AS ITEM_SDUK
		,NULL AS VENDOR_NAME
		,NULL AS VENDOR_SERVICE_NM
		,NULL AS PICKUP_TIMEZONE_NM
		,NULL AS DROPOFF_TIMEZONE_NM
		,NULL AS PICKUP_LOCATION_ID
		,NULL AS DROPOFF_LOCATION_ID
		,NULL AS PICKUP_LOCATION_NM
		,NULL AS DROPOFF_LOCATION_NM
		,ord.SERVICE_ID SERVICE_SDUK
		,ord.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME
		,NULL AS VENDOR_TYPE_CD
		,NULL AS CARRIER_TYPE
		,GREATEST(ord.is_deleted, rev.is_deleted) is_deleted
		,rev.dl_update_timestamp
		,ord.CREATION_DATE_KEY
		,ord.CREATION_MONTH_KEY
		,NULL AS PICKUP_STREET
		,NULL AS PICKUP_SUITE
		,NULL AS PICKUP_CITY
		,NULL AS PICKUP_PROVINCE
		,NULL AS PICKUP_POSTAL
		,NULL AS PICKUP_COUNTRY
		,NULL AS DROPOFF_STREET
		,NULL AS DROPOFF_SUITE
		,NULL AS DROPOFF_CITY
		,NULL AS DROPOFF_PROVINCE 
		,NULL AS DROPOFF_POSTAL
		,NULL AS DROPOFF_COUNTRY
		,NULL AS VENDOR_CD
		,NULL AS VENDOR_REFERENCE
	FROM {master50_ent_orders} ord
	INNER JOIN {master50_ent_flag_for_review_notes} rev ON rev.ORDER_ID = ord.ORDER_ID
	WHERE NOTE LIKE '%Flag For Review cleared%'
		AND UPPER(TRIM(ord.ORDER_STATE_CD)) IN (
			'FR'
			,'PP'
			,'PG'
			) QUALIFY RANK() OVER (
			PARTITION BY ord.ORDER_ID ORDER BY rev.NOTE_DTM
			) = 1
		AND rev.dl_update_timestamp >= '{hwm}' 
	
	UNION
	
	--ANC
	SELECT 1 AS RANK
		,1013 AS SOURCE_SYSTEM_KEY
		,NULL AS SEGMENT_ID
		,ord.ORDER_ID UPS_ORDER_NUMBER
		,ord.ORDER_STATE_CD
		,'ANC' AS ACTIVITY_CODE
		,from_utc_timestamp(to_utc_timestamp(notes.NOTE_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM) AS ACTIVITY_DATE --PS-0.2 --PS-0.4
		,to_utc_timestamp(notes.NOTE_DTM,'America/New_York') UTC_ACTIVITY_DATE --c1.1
    	,cast((timestampdiff(minute,to_utc_timestamp(notes.NOTE_DTM,'America/New_York'),from_utc_timestamp(to_utc_timestamp(notes.NOTE_DTM,'America/New_York'),ord.DEST_TIME_ZONE_NM))/60) as decimal(4,2)) TZ_OFFSET_ACTIVITY_DATE --c1.1
		,NULL AS SCH_PICKUP_DTM
    	,NULL AS UTC_SCH_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_PICKUP_DTM --c1.1
		,NULL AS ACT_PICKUP_DTM
    	,NULL AS UTC_ACT_PICKUP_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_PICKUP_DTM --c1.1
		,NULL AS DEPARTURE_STATUS
		,NULL AS SCH_DROPOFF_DTM
    	,NULL AS UTC_SCH_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_SCH_DROPOFF_DTM --c1.1
		,NULL AS ACT_DROPOFF_DTM
    	,NULL AS UTC_ACT_DROPOFF_DTM --c1.1
    	,NULL AS TZ_OFFSET_ACT_DROPOFF_DTM --c1.1
		,NULL AS ARRIVAL_STATUS
		,NULL AS CUSTOMER_ACCOUNT_SDUK
		,ord.ACCOUNT_ID CLIENT_SDUK
		,NULL AS WAREHOUSE_SDUK
		,NULL AS ITEM_SDUK
		,NULL AS VENDOR_NAME
		,NULL AS VENDOR_SERVICE_NM
		,NULL AS PICKUP_TIMEZONE_NM
		,NULL AS DROPOFF_TIMEZONE_NM
		,NULL AS PICKUP_LOCATION_ID
		,NULL AS DROPOFF_LOCATION_ID
		,NULL AS PICKUP_LOCATION_NM
		,NULL AS DROPOFF_LOCATION_NM
		,ord.SERVICE_ID SERVICE_SDUK
		,ord.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME
		,NULL AS VENDOR_TYPE_CD
		,NULL AS CARRIER_TYPE
		,GREATEST(ord.is_deleted, notes.is_deleted) is_deleted
		,notes.dl_update_timestamp
		,ord.CREATION_DATE_KEY
		,ord.CREATION_MONTH_KEY
		,NULL AS PICKUP_STREET
		,NULL AS PICKUP_SUITE
		,NULL AS PICKUP_CITY
		,NULL AS PICKUP_PROVINCE
		,NULL AS PICKUP_POSTAL
		,NULL AS PICKUP_COUNTRY
		,NULL AS DROPOFF_STREET
		,NULL AS DROPOFF_SUITE
		,NULL AS DROPOFF_CITY
		,NULL AS DROPOFF_PROVINCE 
		,NULL AS DROPOFF_POSTAL
		,NULL AS DROPOFF_COUNTRY
		,NULL AS VENDOR_CD
		,NULL AS VENDOR_REFERENCE
	FROM {master50_ent_orders} ord
	INNER JOIN {master50_ent_order_notes} notes ON notes.ORDER_ID = ord.ORDER_ID
	WHERE LOWER(TRIM(notes.NOTE)) LIKE '%(final destination)'
		AND (notes.NOTE_DTM < ord.CLOSED_DTM
		OR ord.ORDER_STATE_CD = 'ANC')
		AND notes.dl_update_timestamp >= '{hwm}' 
		QUALIFY RANK() OVER (
			PARTITION BY ord.ORDER_ID ORDER BY notes.NOTE_DTM DESC
			) = 1
	)
SELECT mile.RANK
,mile.SOURCE_SYSTEM_KEY
,mile.SEGMENT_ID
,mile.UPS_ORDER_NUMBER
--,mile.ORDER_STATE_CD
,mile.ACTIVITY_CODE
,mile.ACTIVITY_DATE
,mile.UTC_ACTIVITY_DATE --c1.1
,mile.TZ_OFFSET_ACTIVITY_DATE --c1.1
,mile.SCH_PICKUP_DTM
,mile.UTC_SCH_PICKUP_DTM --c1.1
,mile.TZ_OFFSET_SCH_PICKUP_DTM --c1.1
,mile.ACT_PICKUP_DTM
,mile.UTC_ACT_PICKUP_DTM --c1.1
,mile.TZ_OFFSET_ACT_PICKUP_DTM --c1.1 
,mile.DEPARTURE_STATUS
,mile.SCH_DROPOFF_DTM
,mile.UTC_SCH_DROPOFF_DTM --c1.1
,mile.TZ_OFFSET_SCH_DROPOFF_DTM --c1.1
,mile.ACT_DROPOFF_DTM
,mile.UTC_ACT_DROPOFF_DTM --c1.1
,mile.TZ_OFFSET_ACT_DROPOFF_DTM --c1.1
,mile.ARRIVAL_STATUS
,mile.CUSTOMER_ACCOUNT_SDUK
,mile.CLIENT_SDUK
,mile.WAREHOUSE_SDUK
,mile.ITEM_SDUK
,mile.VENDOR_NAME
,mile.VENDOR_SERVICE_NM
,mile.PICKUP_TIMEZONE_NM
,mile.DROPOFF_TIMEZONE_NM
,mile.PICKUP_LOCATION_ID
,mile.DROPOFF_LOCATION_ID
,mile.PICKUP_LOCATION_NM
,mile.DROPOFF_LOCATION_NM
,mile.SERVICE_SDUK
,mile.PROOF_OF_DELIVERY_NAME
,mile.VENDOR_TYPE_CD
,mile.CARRIER_TYPE
,mile.is_deleted
,mile.dl_update_timestamp
,mile.CREATION_DATE_KEY
,mile.CREATION_MONTH_KEY
,mile.PICKUP_STREET
,mile.PICKUP_SUITE
,mile.PICKUP_CITY
,mile.PICKUP_PROVINCE
,mile.PICKUP_POSTAL
,mile.PICKUP_COUNTRY
,mile.DROPOFF_STREET
,mile.DROPOFF_SUITE
,mile.DROPOFF_CITY
,mile.DROPOFF_PROVINCE 
,mile.DROPOFF_POSTAL
,mile.DROPOFF_COUNTRY
,mile.VENDOR_CD
,mile.VENDOR_REFERENCE
	,concat_ws('||', mile.UPS_ORDER_NUMBER, mile.SEGMENT_ID, mile.ACTIVITY_CODE) LOAD_TRACK_SDUK
	,concat_ws(',', sl.CITY, sl.COUNTRY_CD) ACTIVITY_NOTES
	,psb.SHIPPING_BILL_NUMBER TRACKING_NUMBER
FROM mile
LEFT JOIN {master50_ent_route_segment_location} sl ON mile.PICKUP_LOCATION_ID = sl.ROUTE_SEGMENT_LOCATION_ID
LEFT JOIN psb ON mile.UPS_ORDER_NUMBER = psb.ORDER_ID and mile.SEGMENT_ID = psb.FILTERED_SEGMENT_ID and psb.rn = 1

      AND mile.dl_update_timestamp >= '{hwm}' 
      where {cond} --PS-0.5
    
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,cond=cond))
    logger.info("query : " + query)
    return(query)   

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_milestone_activity'
    target_table = f'{schema}.{table_name}'
    source='SPLUS_EC'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_milestone_activity' ####Notebook name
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
        
        
        
        ############################ GET source partitions ###############################################
        part_df = spark.sql(get_query_part(hwm,days_back))
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')
        ##################################################################################################
        
        ##################################################################################################

        logger.info('Getting source query')
        #PS-0.5
        cond = '1=1' if Account_id == '' else '''mile.CLIENT_SDUK in (select CUSTOMER_ACCOUNT_SDUK from {dim_customer} ACC where nvl(ACC.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') in {Account_id})'''.format(**source_tables,Account_id = Account_id)
        source_query = get_query(hwm,days_back,part_key,cond)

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
        
        # SCD1 primary keys
        primary_keys = ['SOURCE_SYSTEM_KEY','LOAD_TRACK_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1013 and '
        partition_keys_value_string = unique_partitions
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ###################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ########################### SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                
        ### Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        ### Audit success
        audit_result['status'] = 'success'
        logger.info('Process finished successfully.')
        
        #optimize
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1013')


    except Exception as e:
        ### Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)

# COMMAND ----------

main()
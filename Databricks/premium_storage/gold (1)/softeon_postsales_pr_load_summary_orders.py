# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC <br>c1.0 Venkata/Nandhini Created notebook for softeon postsales
# MAGIC </br> CH1.0  Added ExceptionDescription column (CW00003967- Ravi Bakthavachalam)</br>
# MAGIC CH2.0  Healthcare Smallpack-DO Integration - Added IsSmallpackFlag field in DetailMilestone Struct and isPODFlag,CurrentMilestone,POD Name/Date fields in TrackingNumber struct - Vismay (CW000003986)</br>
# MAGIC <br>C2.0 Added new field Channel as part of FG 107839
# MAGIC </br>c3.0 ShipmentType and inboundType chnage from Managed Transportation to Transportation Management
# MAGIC </br> c4.0 Adding new inbound milestone name("CLOSED ASN") in the filter conditions for ma_ActivityDate_1 and ma_ActivityDate_2
# MAGIC </br> c5.0 Adding new milestone name("SHIPPED") in the filter conditions for missed delivered counts. Bug-161523
# MAGIC </br> c6.0 Added cases logic as part of bug fix 165052 
# MAGIC </br> c7.0 Added new CTE detailwipactivity as part of new story
# MAGIC </br> c8.0 Added normalized columns for ExceptionReason,ExceptionType,ExceptionCreatedDate
# MAGIC </br> T7.0 : Adding three new field for AI search story
# MAGIC </br> c9.0 : Added new logic changes for hwm 
# MAGIC <br> T8.0 added logic for UTC_ActualpickupDatetime and TZ_OFFSET_ActualpickupDatetime ---cw000009092</br>
# MAGIC <br>T9.0 : Updated logic for columns OrderLineCount and SKUQuantity_sum --- Siddhi Sharma (cw000005575)</br>
# MAGIC <br>T10.0 : Bug 233482: Order Activity Date Not Populating GLD - CW000004444@ups.com - Chaitanya Jirge</br>
# MAGIC </br> T17.0 : L1,L2 pages count fix - Dipen
# MAGIC <br> T18.0 : click to porch change - stiching of outbound orders with smallpack orders
# MAGIC </br> c10.0 : dbt changes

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

dbutils.widgets.text("summary_orders_override_hwm", "","")
dbutils.widgets.get("summary_orders_override_hwm")
override_hwm = getArgument("summary_orders_override_hwm").strip()
logger.debug("summary_orders_override_hwm: " + override_hwm)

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
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""with cte as (
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,c.client_sduk 
                    ,c.cust_GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY
                FROM {fact_order} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} 
                
                UNION

                SELECT FTTR.UPS_WMS_SOURCE_SYSTEM_KEY as SOURCE_SYSTEM_KEY
                    ,FTTR.UPS_WMS_ORDER_NUMBER as UPS_ORDER_NUMBER
                    ,FO.client_sduk 
                    ,FO.cust_GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY
                FROM {fact_transportation} FTTR
                inner join {dim_customer} DC on FTTR.CLIENT_SDUK = DC.CUSTOMER_ACCOUNT_SDUK and FTTR.SOURCE_SYSTEM_KEY = DC.SOURCE_SYSTEM_KEY
                inner join {fact_order} FO on FTTR.UPS_WMS_ORDER_NUMBER = FO.UPS_ORDER_NUMBER and FTTR.UPS_WMS_SOURCE_SYSTEM_KEY = FO.SOURCE_SYSTEM_KEY and DC.GLD_ACCOUNT_MAPPED_KEY = FO.cust_GLD_ACCOUNT_MAPPED_KEY
                WHERE FTTR.dl_update_timestamp >= '{hwm}'                 
                AND FTTR.UPS_WMS_SOURCE_SYSTEM_KEY in {source_system_key}  
                
                
                UNION
                
                SELECT C.SourceSystemKey as source_system_key
                    ,C.upsorderNumber as ups_order_Number
                    ,C.client_sduk 
                    ,C.AccountId as cust_GLD_ACCOUNT_MAPPED_KEY
                FROM {digital_summary_milestone_activity} C
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND C.SourceSystemKey in {source_system_key} 
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.client_sduk 
                    ,FO.cust_GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY
                FROM {fact_order_line} C
                INNER JOIN {fact_order} FO on C.SOURCE_SYSTEM_KEY=FO.SOURCE_SYSTEM_KEY AND C.UPS_ORDER_NUMBER=FO.UPS_ORDER_NUMBER AND C.CLIENT_SDUK=FO.CLIENT_SDUK
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} 
                
                UNION
                
                SELECT FTTR.ups_wms_source_system_key as SOURCE_SYSTEM_KEY
                    ,FTTR.ups_wms_order_Number as UPS_ORDER_NUMBER
                    ,FO.client_sduk 
                    ,FO.cust_GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY
                FROM {fact_transportation_exception} C
                inner join {fact_transportation} FTTR on C.UPS_ORDER_NUMBER = FTTR.UPS_ORDER_NUMBER and C.SOURCE_SYSTEM_KEY = FTTR.SOURCE_SYSTEM_KEY and C.CLIENT_SDUK = FTTR.CLIENT_SDUK
                inner join {dim_customer} DC on FTTR.CLIENT_SDUK = DC.CUSTOMER_ACCOUNT_SDUK and FTTR.SOURCE_SYSTEM_KEY = DC.SOURCE_SYSTEM_KEY
                inner join {fact_order} FO on FTTR.UPS_WMS_ORDER_NUMBER = FO.UPS_ORDER_NUMBER and FTTR.UPS_WMS_SOURCE_SYSTEM_KEY = FO.SOURCE_SYSTEM_KEY and DC.GLD_ACCOUNT_MAPPED_KEY = FO.cust_GLD_ACCOUNT_MAPPED_KEY
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND FTTR.UPS_WMS_SOURCE_SYSTEM_KEY in {source_system_key}
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.client_sduk 
                    ,FO.cust_GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY
                FROM {fact_order_reference} C
                INNER JOIN {fact_order} FO on C.SOURCE_SYSTEM_KEY=FO.SOURCE_SYSTEM_KEY AND C.UPS_ORDER_NUMBER=FO.UPS_ORDER_NUMBER AND C.CLIENT_SDUK=FO.CLIENT_SDUK
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} 
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.client_sduk
                    ,FO.cust_GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY 
                FROM {fact_shipment} C
                INNER JOIN {fact_order} FO on C.SOURCE_SYSTEM_KEY=FO.SOURCE_SYSTEM_KEY AND C.UPS_ORDER_NUMBER=FO.UPS_ORDER_NUMBER AND C.CLIENT_SDUK=FO.CLIENT_SDUK
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} 
                
                UNION

                SELECT C.source_system_key
                    ,C.ASN_HEADER_NUMBER as UPS_ORDER_NUMBER
                    ,C.client_sduk
                    ,FO.cust_GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY 
                FROM  {fact_inbound_line} C
                INNER JOIN {fact_order} FO on C.SOURCE_SYSTEM_KEY=FO.SOURCE_SYSTEM_KEY AND C.ASN_HEADER_NUMBER=FO.UPS_ORDER_NUMBER AND C.CLIENT_SDUK=FO.CLIENT_SDUK
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} 
                
                UNION

                SELECT C.source_system_key
                    ,C.SOURCE_INBOUND_HEADER_NUMBER as UPS_ORDER_NUMBER
                    ,C.client_sduk
                    ,FO.cust_GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY 
                FROM  {fact_inbound_line} C
                INNER JOIN {fact_order} FO on C.SOURCE_SYSTEM_KEY=FO.SOURCE_SYSTEM_KEY AND C.SOURCE_INBOUND_HEADER_NUMBER = FO.UPS_ORDER_NUMBER AND C.CLIENT_SDUK=FO.CLIENT_SDUK
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} 
                
                UNION

                SELECT SourceSystemKey AS SOURCE_SYSTEM_KEY,
                UPSORDERNUMBER AS UPS_ORDER_NUMBER
                ,client_sduk 
                ,AccountId as cust_GLD_ACCOUNT_MAPPED_KEY
                FROM {digital_summary_transportation_callcheck}
                WHERE dl_update_timestamp >= '{hwm}'
                AND SOURCESYSTEMKEY in {source_system_key} 
                
                UNION

                SELECT FTTR.UPS_WMS_SOURCE_SYSTEM_KEY AS SOURCE_SYSTEM_KEY, 
                FTTR.UPS_WMS_ORDER_NUMBER AS UPS_ORDER_NUMBER
                ,FO.client_sduk 
                ,FO.cust_GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY 
                FROM {fact_transportation_rates_charges} C
                inner join {fact_transportation} FTTR on C.UPS_ORDER_NUMBER = FTTR.UPS_ORDER_NUMBER and C.SOURCE_SYSTEM_KEY = FTTR.SOURCE_SYSTEM_KEY and C.CLIENT_SDUK = FTTR.CLIENT_SDUK
                inner join {dim_customer} DC on FTTR.CLIENT_SDUK = DC.CUSTOMER_ACCOUNT_SDUK and FTTR.SOURCE_SYSTEM_KEY = DC.SOURCE_SYSTEM_KEY
                inner join {fact_order} FO on FTTR.UPS_WMS_ORDER_NUMBER = FO.UPS_ORDER_NUMBER and FTTR.UPS_WMS_SOURCE_SYSTEM_KEY = FO.SOURCE_SYSTEM_KEY and DC.GLD_ACCOUNT_MAPPED_KEY = FO.cust_GLD_ACCOUNT_MAPPED_KEY
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND FTTR.UPS_WMS_SOURCE_SYSTEM_KEY in {source_system_key} 
                
                UNION

                SELECT FTTR.UPS_WMS_SOURCE_SYSTEM_KEY as SOURCE_SYSTEM_KEY, 
                 FTTR.UPS_WMS_ORDER_NUMBER AS UPS_ORDER_NUMBER
                ,FO.client_sduk 
                ,FO.cust_GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY
                FROM {fact_transportation_references} C
                inner join {fact_transportation} FTTR on C.UPS_ORDER_NUMBER = FTTR.UPS_ORDER_NUMBER and C.SOURCE_SYSTEM_KEY = FTTR.SOURCE_SYSTEM_KEY and C.CLIENT_SDUK = FTTR.CLIENT_SDUK
                inner join {dim_customer} DC on FTTR.CLIENT_SDUK = DC.CUSTOMER_ACCOUNT_SDUK and FTTR.SOURCE_SYSTEM_KEY = DC.SOURCE_SYSTEM_KEY
                inner join {fact_order} FO on FTTR.UPS_WMS_ORDER_NUMBER = FO.UPS_ORDER_NUMBER and FTTR.UPS_WMS_SOURCE_SYSTEM_KEY = FO.SOURCE_SYSTEM_KEY and DC.GLD_ACCOUNT_MAPPED_KEY = FO.cust_GLD_ACCOUNT_MAPPED_KEY
                WHERE c.dl_update_timestamp >= '{hwm}'
                AND FTTR.UPS_WMS_SOURCE_SYSTEM_KEY in {source_system_key} 

                UNION      
                                                                                          
                SELECT SourceSystemKey AS SOURCE_SYSTEM_KEY, UPSOrderNumber AS UPS_ORDER_NUMBER
                ,null client_sduk
                ,null cust_GLD_ACCOUNT_MAPPED_KEY
                FROM {digital_summary_transportation_references}
                WHERE dl_update_timestamp >= '{hwm}'  
                AND SOURCESYSTEMKEY in {source_system_key} 

                --T21.0 start
                UNION
                select fo.SOURCE_SYSTEM_KEY, 
                        fo.UPS_ORDER_NUMBER, 
                        fo.CLIENT_SDUK,
						fo.cust_GLD_ACCOUNT_MAPPED_KEY
                from {fact_order} fo
                join {fact_shipment} fs 
                    on fs.UPS_ORDER_NUMBER = fo.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
                join {digital_summary_orders} parcels
                    on parcels.UPSORDERNUMBER = fs.TRACKING_NUMBER and parcels.SOURCESYSTEMKEY = 1024
                where fo.IS_MANAGED != 1
                    and fo.is_deleted = 0 and fs.is_deleted = 0 and parcels.is_deleted = 0
                    and fo.onboarded_customer_flag = 1
                    and fo.SOURCE_SYSTEM_KEY in {source_system_key}
                    and fo.source_system_key != 1024
                    and (fo.dl_update_timestamp > '{hwm}' or parcels.dl_update_timestamp > '{hwm}' or fs.dl_update_timestamp > '{hwm}')
                    and parcels.DateTimeReceived > date(fo.ORDER_PLACED_DATE)  - 7
                    and parcels.SOURCESYSTEMKEY = 1024
					and substr(parcels.UPSORDERNUMBER, 3, 6) = parcels.Account_number
                --T21.0 end
                
                )
                select * from cte where source_system_key in {source_system_key}
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

#T18.0start
def get_porch_view(hwm, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query = ("""
        select fo.SOURCE_SYSTEM_KEY as SourceSystemKey, 
            fo.UPS_ORDER_NUMBER as UPSOrderNumber, 
            fo.CLIENT_SDUK, 
            fo.IS_INBOUND
            ,fo.cust_GLD_ACCOUNT_MAPPED_KEY
            ,sort_array(collect_list(DISTINCT fs.TRACKING_NUMBER)) as TRACKING_NUMBER_list
            ,MAX(try_cast(parcels.actualShipmentDateTime_main as timestamp)) 	AS ACTUAL_SHIPMENT_DATE
            ,MAX(try_cast(parcels.ActualDeliveryDate as timestamp))	            AS ACTUAL_DELIVERY_DATE
            ,MAX(try_cast(parcels.actualScheduledDeliveryDateTime as timestamp))  AS SCHEDULED_DELIVERY_DATE
		    ,MAX(try_cast(parcels.actualScheduledDeliveryDateTime as timestamp))  As ORIGINAL_SCHEDULED_DELIVERY_DATE --c12.0
    		,MAX(try_cast(parcels.UTC_actualScheduledDeliveryDateTime as timestamp)) AS  UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE 
            ,MAX(parcels.UTC_ActualScheduledDeliveryDateTime) 			        AS UTC_SCHEDULED_DELIVERY_DATE
            ,MAX(parcels.UTC_ActualDeliveryDate) 				                AS UTC_ACTUAL_DELIVERY_DATE 
            ,MAX(try_cast(parcels.expectedShipByDateTime as timestamp)) 		AS SCHEDULED_SHIPMENT_DATE
            ,MAX(try_cast(parcels.UTC_expectedShipByDateTime as timestamp)) 	AS UTC_SCHEDULED_SHIPMENT_DATE
            ,MAX(try_cast(parcels.UTC_actualShipmentDateTime_main as timestamp)) 				AS UTC_ACTUAL_SHIPMENT_DATE
            ,MAX(parcels.TZ_OFFSET_actualShipmentDateTime_main) 		                        AS TZ_OFFSET_ACTUAL_SHIPMENT_DATE
            ,MAX(parcels.TZ_OFFSET_ActualDeliveryDate) 		                                    AS TZ_OFFSET_ACTUAL_DELIVERY_DATE  
            ,MAX(parcels.TZ_OFFSET_actualScheduledDeliveryDateTime)  	                        AS TZ_OFFSET_SCHEDULED_DELIVERY_DATE
            ,MAX(parcels.TZ_OFFSET_expectedShipByDateTime)  	                                AS TZ_OFFSET_SCHEDULED_SHIPMENT_DATE  
    		,MAX(parcels.TZ_OFFSET_actualScheduledDeliveryDateTime)                           AS TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE
            ,MAX(parcels.TZ_OFFSET_originalPickupDateTime)                                      AS TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE  --c19.0
            ,MAX(parcels.TZ_OFFSET_ScheduledPickUpDateTime)                                     AS TZ_OFFSET_LOAD_LATEST_PICKUP_DATE  --c19.0
            ,MAX(try_cast(parcels.originalPickupDateTime as timestamp)) 			        AS LOAD_EARLIEST_PICKUP_DATE
            ,MAX(try_cast(parcels.ScheduledPickUpDateTime as timestamp)) 				    AS LOAD_LATEST_PICKUP_DATE
			,MAX(try_cast(parcels.UTC_originalPickupDateTime as timestamp))  		        AS UTC_LOAD_EARLIEST_PICKUP_DATE    --c19.0
            ,MAX(try_cast(parcels.UTC_ScheduledPickUpDateTime as timestamp))			    AS UTC_LOAD_LATEST_PICKUP_DATE  --c19.0
            ,max(ttm.TransactionTypeId) as TransactionTypeId 
        from {fact_order} fo
        join delta d on fo.source_system_key = d.source_system_key and fo.ups_order_Number = d.ups_order_Number
		    and case when fo.Source_system_key in (1009,1016,1023,1028,1000,1020,1030) then d.client_sduk = fo.client_sduk else true end
        join {fact_shipment} fs 
            on fs.UPS_ORDER_NUMBER = fo.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
        join {digital_summary_orders} parcels
            on parcels.UPSORDERNUMBER = fs.TRACKING_NUMBER and parcels.SOURCESYSTEMKEY = 1024
        LEFT JOIN {map_transactiontype_milestone} TTM ON 
                        fo.IS_INBOUND = TTM.IS_INBOUND 
                        AND fo.IS_INTERNATIONAL=TTM.IS_INTERNATIONAL 
                        AND fo.IS_MANAGED=TTM.IS_MANAGED
                        and TTM.SOURCE_SYSTEM_KEY is null
                        and TTM.is_semi_orchestrated = 1 
        where fo.IS_MANAGED != 1
        and fo.is_deleted = 0 and fs.is_deleted = 0 and parcels.is_deleted = 0
        and fo.onboarded_customer_flag = 1
        and fo.SOURCE_SYSTEM_KEY in {source_system_key}
        and fo.source_system_key != 1024
        and parcels.DateTimeReceived > date(fo.ORDER_PLACED_DATE)  - 7
		and substr(parcels.UPSORDERNUMBER, 3, 6) = parcels.Account_number
        group by fo.UPS_ORDER_NUMBER, fo.CLIENT_SDUK, fo.SOURCE_SYSTEM_KEY, fo.IS_INBOUND, fo.cust_GLD_ACCOUNT_MAPPED_KEY
    """.format(**source_tables,hwm=hwm, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)
#T18.0end

# COMMAND ----------

# DBTITLE 0,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""select distinct o.Source_system_key ,o.Source_system_key as sourcesystemkey, o.CREATION_MONTH_KEY,o.CREATION_DATE_KEY
                ,o.client_sduk 
                FROM {fact_order} o 
                join delta d on o.source_system_key = d.source_system_key and o.ups_order_Number = d.ups_order_Number
                where (o.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  o.ORDER_PLACED_DATE is null end
         )
         and  o.Source_system_key in {source_system_key} 
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""

WITH fact_order_cte AS (
		SELECT FTO.*
            ,FTTR.CARRIER_MODE 							AS CARRIER_MODE 
            ,FTTR.UPS_ORDER_NUMBER 						AS UPS_TRANSPORT_ORDER_NUMBER
            ,FTTR.SOURCE_SYSTEM_KEY 					AS UPS_TRANSPORT_SOURCE_SYSTEM_KEY
            ,FTTR.SOURCE_ORDER_TYPE 					AS TRANS_SOURCE_ORDER_TYPE
            ,FTTR.SOURCE_ORDER_STATE 					AS SOURCE_ORDER_STATE
            ,NVL(FTTR.ACTUAL_SHIPMENT_DATE,SPO.ACTUAL_SHIPMENT_DATE) 					AS ACTUAL_SHIPMENT_DATE
            ,NVL(FTTR.ACTUAL_DELIVERY_DATE,SPO.ACTUAL_DELIVERY_DATE) 					AS ACTUAL_DELIVERY_DATE
            ,NVL(FTTR.SCHEDULED_DELIVERY_DATE,SPO.SCHEDULED_DELIVERY_DATE) 				AS SCHEDULED_DELIVERY_DATE
		    ,NVL(FTTR.LOAD_LATEST_DELIVERY_DATE,SPO.ORIGINAL_SCHEDULED_DELIVERY_DATE)   AS  ORIGINAL_SCHEDULED_DELIVERY_DATE  
			,FTTR.LEVEL_OF_SERVICE_CODE                 AS 	LEVEL_OF_SERVICE_CODE
			,FTTR.CARRIER_CODE                 			AS 	CARRIER_CODE
            ,NVL(FTTR.UTC_LOAD_LATEST_DELIVERY_DATE,SPO.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE) 		AS UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE
            ,NVL(FTTR.UTC_SCHEDULED_DELIVERY_DATE,SPO.UTC_SCHEDULED_DELIVERY_DATE) 			AS UTC_SCHEDULED_DELIVERY_DATE
            ,NVL(FTTR.UTC_ACTUAL_DELIVERY_DATE,SPO.UTC_ACTUAL_DELIVERY_DATE) 				AS UTC_ACTUAL_DELIVERY_DATE 
            ,NVL(FTTR.SCHEDULED_SHIPMENT_DATE,SPO.SCHEDULED_SHIPMENT_DATE) 				AS SCHEDULED_SHIPMENT_DATE
            ,NVL(FTTR.UTC_SCHEDULED_SHIPMENT_DATE,SPO.UTC_SCHEDULED_SHIPMENT_DATE) 			AS UTC_SCHEDULED_SHIPMENT_DATE
            ,NVL(FTTR.UTC_ACTUAL_SHIPMENT_DATE,SPO.UTC_ACTUAL_SHIPMENT_DATE) 				AS UTC_ACTUAL_SHIPMENT_DATE
			,NVL(FTTR.TZ_OFFSET_ACTUAL_SHIPMENT_DATE,SPO.TZ_OFFSET_ACTUAL_SHIPMENT_DATE) 		AS TZ_OFFSET_ACTUAL_SHIPMENT_DATE  
            ,NVL(FTTR.TZ_OFFSET_ACTUAL_DELIVERY_DATE,SPO.TZ_OFFSET_ACTUAL_DELIVERY_DATE) 		AS TZ_OFFSET_ACTUAL_DELIVERY_DATE  
            ,NVL(FTTR.TZ_OFFSET_SCHEDULED_DELIVERY_DATE,SPO.TZ_OFFSET_SCHEDULED_DELIVERY_DATE) 	AS TZ_OFFSET_SCHEDULED_DELIVERY_DATE  
            ,NVL(FTTR.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE,SPO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE) 	AS TZ_OFFSET_SCHEDULED_SHIPMENT_DATE  
            ,NVL(FTTR.TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE,SPO.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE) AS TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE  
            ,FTTR.ORIGIN_COMPANY 						AS ORIGIN_COMPANY
            ,FTTR.LOAD_ID 								AS LOAD_ID
            ,FTTR.SOURCE_ORDER_STATUS 					AS trans_SOURCE_ORDER_STATUS 
            ,FTTR.SHIPMENT_NOTES 						AS SHIPMENT_NOTES
            ,FTTR.GFF_SHIPMENT_NUMBER 					AS GFF_SHIPMENT_NUMBER
            ,FTTR.GFF_SHIPMENT_INSTANCE_NUMBER 			AS GFF_SHIPMENT_INSTANCE_NUMBER
            ,FTTR.PROOF_OF_DELIVERY_NAME 				AS PROOF_OF_DELIVERY_NAME
            ,FTTR.EQUIPMENT_TYPE 						AS EQUIPMENT_TYPE
            ,FTTR.AUTHORIZER_NAME 						AS AUTHORIZER_NAME
            ,FTTR.DELIVERY_INSTRUCTIONS 				AS DELIVERY_INSTRUCTIONS
            ,FTTR.DESTINATION_CONTACT 					AS DESTINATION_CONTACT
            ,NVL(FTTR.LOAD_EARLIEST_PICKUP_DATE,SPO.LOAD_EARLIEST_PICKUP_DATE) 			AS LOAD_EARLIEST_PICKUP_DATE
            ,NVL(FTTR.LOAD_LATEST_PICKUP_DATE,SPO.LOAD_LATEST_PICKUP_DATE) 				AS LOAD_LATEST_PICKUP_DATE
			,NVL(FTTR.UTC_LOAD_EARLIEST_PICKUP_DATE,SPO.UTC_LOAD_EARLIEST_PICKUP_DATE) 		AS UTC_LOAD_EARLIEST_PICKUP_DATE    
            ,NVL(FTTR.UTC_LOAD_LATEST_PICKUP_DATE,SPO.UTC_LOAD_LATEST_PICKUP_DATE) 			AS UTC_LOAD_LATEST_PICKUP_DATE  
            ,NVL(FTTR.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE,SPO.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE) 	AS TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE  
            ,NVL(FTTR.TZ_OFFSET_LOAD_LATEST_PICKUP_DATE,SPO.TZ_OFFSET_LOAD_LATEST_PICKUP_DATE) 	AS TZ_OFFSET_LOAD_LATEST_PICKUP_DATE  
            ,FTTR.COLD_CHAIN_INDICATOR 					AS COLD_CHAIN_INDICATOR
            ,FTTR.SHIPMENT_ORDER_NUMBER 				AS SHIPMENT_ORDER_NUMBER_FTO 
			,FTTR.PROOF_DELIVERY_DEPT 
			,FTTR.POD_DETAILS 
			,FTTR.LOAD_LATEST_DELIVERY_DATE as LoadLatestDeliveryDate
			,FTTR.UTC_LOAD_LATEST_DELIVERY_DATE as UTC_LoadLatestDeliveryDate 
			,FTTR.TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE as TZ_OFFSET_LoadLatestDeliveryDate   
			,FTO.is_deleted
            ,case when FTO.source_system_key = 1002 and FTO.is_inbound = 1 then row_number() over(partition by FTO.ups_order_number order by FTO.dl_update_timestamp desc) else 0 end rn 
            ,FTO.CREATION_DATE_KEY
            ,FTO.CREATION_MONTH_KEY
            --,try_cast(NULL AS string) AS LoadLatestDeliveryDate           
            ,FTO.warehosue_BUILDING_CODE                       
            ,FTO.BILL_TO                      
            ,FTO.BILL_TO_NAME                        
            ,FTO.BOFLAG                        
            ,FTO.ENTRY_DATE                        
            ,FTO.HDR_HOLD_FLAG                        
            ,FTO.HOLD_REASON_CODE                        
            ,FTO.DOM_ORDER_NUMBER              
			,FTO.SOURCE_ORDER_TYPE                      
            ,FTO.SOURCE_ORDER_SUB_TYPE                       
            ,FTO.CUSTOMER_ORDER_NUMBER                        
            ,FTO.cust_CUSTOMER_ACCOUNT_SDUK                        
            ,FTO.SUGG_LOCATION                 
            ,FTO.BACK_ORDER_FLAG_DATE            
            ,FTO.BOFLAG_REASON_CODE            
            ,FTO.BOFLAG_REASON_DESCRIPTION     
            ,FTO.HOLD_ORDER_FLAG_DATE         
            ,FTO.HOLD_REASON_DESCRIPTION       
            ,FTO.cust_CUSTOMER_ACCOUNT_NAME    
            ,FTO.DONOT_SHIP_BEFORE_DATE       
            ,FTO.DONOT_SHIP_AFTER_DATE         
            ,FTO.ORDER_CANCELLED_DATE          
            ,FTO.EST_SHIP_DATE                 
            ,FTO.SUGG_DESCRIPTION             
            ,FTO.BULD_COD_DESCRIPTION         
            ,FTO.ORIGINAL_ORDER_NO             
            ,FTO.FULL_ORDER_NO                 
            ,FTO.ORIGINAL_ORDER_NO            
            ,FTTR.SECTOR
            ,FTO.CUST_ID --C2.0 
			,FTTR.CLIENT_SDUK as TRANSPORT_CLIENT_SDUK	 -- c10.0
            ,date_format(FTO.ORDER_REC_CREATED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') as invoiceDateTime   -- c10.0
            ,date_format(FTO.UTC_ORDER_REC_CREATED_dATE, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_invoiceDateTime   -- c10.0
            ,FTO.TZ_OFFSET_ORDER_REC_CREATED_dATE as TZ_OFFSET_InvoiceDateTime   -- c10.0
            ,CASE WHEN --FTTR.UPS_ORDER_NUMBER is null and 																		--T18.0 uncomment this line
            spo.UPSOrderNumber is not null THEN 1 ELSE 0 END as Is_Semi_Orchestrated        							--T18.0 small pack striching
            --,CASE WHEN FTTR.UPS_ORDER_NUMBER is null THEN spo.TRACKING_NUMBER_list ELSE NULL END as TRACKING_NUMBER_list		--T18.0 small pack striching
            ,spo.TRACKING_NUMBER_list as TRACKING_NUMBER_list																	--T18.0 small pack striching
            ,CASE WHEN SPO.upsOrderNumber is not null THEN SPO.TransactionTypeId ELSE FTO.TRANSACTION_TYPE_ID END AS TransactionTypeIdOrch       --T18.0
		FROM {fact_order} FTO
		join delta d on FTO.{part_key} FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number and d.client_sduk = fto.client_sduk 
		and d.cust_GLD_ACCOUNT_MAPPED_KEY= FTO.cust_GLD_ACCOUNT_MAPPED_KEY 
        and (FTO.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FTO.ORDER_PLACED_DATE is null end
         )
		LEFT JOIN {fact_transportation} FTTR ON (
				CASE 
					WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
						THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
					ELSE FTTR.SOURCE_SYSTEM_KEY
					END = FTO.SOURCE_SYSTEM_KEY
				AND CASE 
					WHEN FTTR.TRANS_ONLY_FLAG -- has 1 to many relation ship hence bringing its key in the result
						= 'NON_TRANS'
						THEN FTTR.UPS_WMS_ORDER_NUMBER
					ELSE FTTR.UPS_ORDER_NUMBER
					END = FTO.UPS_ORDER_NUMBER
				)
				AND FTTR.UPS_WMS_SOURCE_SYSTEM_KEY in {source_system_key} 
        left join {dim_customer} DC on FTTR.CLIENT_SDUK = DC.CUSTOMER_ACCOUNT_SDUK 
		and FTTR.SOURCE_SYSTEM_KEY = DC.SOURCE_SYSTEM_KEY and DC.GLD_ACCOUNT_MAPPED_KEY=FTO.cust_GLD_ACCOUNT_MAPPED_KEY
		--T18.0 start
        LEFT JOIN smallpack_stiched_orders SPO 
        	on FTO.source_system_key = SPO.SourceSystemKey and FTO.ups_order_Number = SPO.UPSOrderNumber 
			and case when FTO.Source_system_key in (1028) then SPO.client_sduk = fto.client_sduk else true end
        --T18.0 end
        where FTO.onboarded_customer_flag = 1
        AND FTO.SOURCE_SYSTEM_KEY in {source_system_key}
            AND NOT (
            NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
            AND FTO.SOURCE_SYSTEM_KEY = 1002
            AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 
            )
			QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.client_sduk, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
		)
    ,dom_fact_order_cte AS (select UPS_ORDER_NUMBER, DOM_ORDER_NUMBER,
	client_sduk 
	from fact_order_cte where NVL(TRIM(DOM_ORDER_NUMBER),'') != '' and SOURCE_SYSTEM_KEY != 1027)   
	,fact_order_line AS (
		SELECT FTOL.SOURCE_SYSTEM_KEY
			,FTOL.UPS_ORDER_NUMBER
			,FTOL.client_sduk 
			,SUM(FTOL.ORDER_LINE_COUNT) ORDER_LINE_COUNT
			,SUM(FTOL.SHIPPED_QUANTITY) SHIPPED_QUANTITY
			,max(CASE 
					WHEN nvl(FTOL.ORDER_LINE_CANCELLED_FLAG, 'Y') = 'Y'
						THEN nvl(FTOL.ORDER_LINE_CANCELLED_FLAG, 'Y')
					ELSE NULL
					END) AS ShipmentLineCanceledFlag
			,max(CASE 
					WHEN nvl(FTOL.ORDER_LINE_CANCELLED_FLAG, 'Y') = 'Y'
						THEN FTOL.OL_CANCELLED_DATE
					ELSE NULL
					END) AS ShipmentLineCanceledDate
			 
			,max(CASE 
					WHEN nvl(FTOL.ORDER_LINE_CANCELLED_FLAG, 'Y') = 'Y'
						THEN FTOL.UTC_OL_CANCELLED_DATE
					ELSE NULL
					END) AS UTC_ShipmentLineCanceledDate
			,max(CASE 
					WHEN nvl(FTOL.ORDER_LINE_CANCELLED_FLAG, 'Y') = 'Y'
						THEN FTOL.TZ_OFFSET_OL_CANCELLED_DATE
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentLineCanceledDate
			 
			--,SUM(FTOL.ORDER_LINE_QUANTITY) SKUQuantity_sum --T9.0 commented
      		,SUM(nvl(FTOL.ORDER_LINE_QUANTITY,0)) SKUQuantity_sum --T9.0

   			,array_sort(collect_set(FTOL.DISPOSITION_CODE)) as DISPOSITION_CODE_LIST		
		FROM {fact_order_line} FTOL
		join delta d on FTOL.source_system_key = d.source_system_key and FTOL.ups_order_Number = d.ups_order_Number and FTOL.is_deleted=0 and d.client_sduk = ftol.client_sduk 
		AND FTOL.SOURCE_SYSTEM_KEY in {source_system_key}
		GROUP BY FTOL.SOURCE_SYSTEM_KEY
			,FTOL.UPS_ORDER_NUMBER
			,FTOL.client_sduk 
		),  
        inbound_line2 as (select 
                    FTO.SOURCE_SYSTEM_KEY,
                    FTO.UPS_ORDER_NUMBER,
					FTO.client_sduk, 
                    array_sort(collect_set(nvl(TD.UPS_ORDER_NUMBER,""))) AS TransportOrderNumber 
                    from {fact_order} FTO
                    inner join {fact_transport_details} TD on  TD.CLIENT_ASN = FTO.CUSTOMER_ORDER_NUMBER   
                    where 
                    FTO.IS_INBOUND = 1 and FTO.IS_ASN = 1  and NVL(FTO.CUSTOMER_ORDER_NUMBER,'') <> '' 
                    and FTO.IS_MANAGED = 0 AND TD.source_system_key = 1011 and FTO.is_deleted = 0 
                    AND FTO.SOURCE_SYSTEM_KEY in {source_system_key}
                    GROUP BY
                    FTO.Source_System_key,
                    FTO.UPS_ORDER_NUMBER,
					FTO.client_sduk 
                    ), 
    inbound_line_sil AS (
			select sil.UPSOrderNumber
				,sil.SourceSystemKey
				,sil.client_sduk 
                ,sum(sil.inbound_line_count) AS inbound_line_count
                ,SUM(sil.inbound_ShippedQuantity_sum) inbound_ShippedQuantity_sum
                ,SUM(nvl(sil.inbound_cases_sum,0)) inbound_cases_sum
				,array_sort(collect_set(named_struct('UPSASNNumber' , nvl(sil.UPSASNNumber, '') , 'inbound_line_count' , nvl(sil.inbound_line_count, ''),'inbound_ShippedQuantity_sum' , nvl(sil.inbound_ShippedQuantity_sum, ''),'inbound_cases_sum' , nvl(sil.inbound_cases_sum, '') ))) AS inbound_shipment_listing 
				,array_sort(flatten(collect_set(sil.DISPOSITION_CODE_LIST)))	as DISPOSITION_CODE_LIST	
				from 
			(
			SELECT  
                d.ups_order_number UPSOrderNumber
				,d.Source_System_Key SourceSystemKey
				,d.ups_order_number UPSASNNumber
				,d.client_sduk 
				,COUNT(d.ups_order_number) AS inbound_line_count
                ,SUM(OL.INBND_LINE_SHIPPED_QTY) inbound_ShippedQuantity_sum
                --,SUM(nvl(OL.CASES,0)) inbound_cases_sum --replace null with ol.CASES --Commented as part of Bug fix 165052 --c6.0
                ,case when d.source_system_key in (1028) then 
				sum(nvl(OL.INBND_LINE_RECEIVED_CASES,0)) else SUM(NVL(OL.CASES,0)) end as inbound_cases_sum -- Added as part of bug fix 165052 --c6.0
				,array_sort(collect_set(OL.DISPOSITION_CODE)) as DISPOSITION_CODE_LIST		
			FROM delta d
			
            left join {fact_inbound_line} OL on d.ups_order_number = (case when OL.source_system_key  in (1028) then OL.SOURCE_INBOUND_HEADER_NUMBER else OL.ASN_HEADER_NUMBER end)                                        
				AND d.Source_System_Key = OL.Source_System_Key
				and case when d.Source_system_key in (1028) then d.client_sduk = ol.client_sduk else true end
			    AND ol.is_deleted = 0
				AND OL.SOURCE_SYSTEM_KEY in {source_system_key}
            group by d.ups_order_number
				,d.Source_System_Key
				,d.client_sduk 
			) sil
			group by sil.UPSOrderNumber
				,sil.SourceSystemKey
				,sil.client_sduk 
			) 
            ----------------- Advance Search --------------            
            ,inbound_line_receiptNumbers AS (
                select 
                rcpt.UPSOrderNumber
				,rcpt.SourceSystemKey   
				,rcpt.client_sduk             
				,named_struct('ReceiptNumber',array_sort(collect_set(distinct rcpt.ReceiptNumber ))) as ReceiptNumber  
				from 
			(
			SELECT  
                d.ups_order_number UPSOrderNumber
				,d.Source_System_Key SourceSystemKey							
                ,OL.RCPT_HEADER_NUMBER ReceiptNumber
				,d.client_sduk 
			FROM delta d
			left join {fact_inbound_line} OL on d.ups_order_number = OL.ASN_HEADER_NUMBER
				AND d.Source_System_Key = OL.Source_System_Key
				and case when d.Source_system_key in (1028) then d.client_sduk = ol.client_sduk else true end 
			    AND ol.is_deleted = 0
				AND OL.SOURCE_SYSTEM_KEY in {source_system_key}
            group by d.ups_order_number
				,d.Source_System_Key
                ,OL.RCPT_HEADER_NUMBER
				,d.client_sduk 
                
			) rcpt
			group by rcpt.UPSOrderNumber
				,rcpt.SourceSystemKey   
				,rcpt.client_sduk       
			)             
            ---------------- Advance Search ------
                       
        ,tracking_mg_smallpack
        (
        SELECT 
            t.UPS_Order_Number
            ,t.source_system_key
			,t.client_sduk 
            ,max(O.UPS_PREMIER_CATEGORY) as UPS_PREMIER_CATEGORY
            from delta dso
            inner join {fact_shipment} t  on (dso.ups_order_number = t.ups_order_number  
                                                               and dso.source_system_key=t.source_system_key
                                                               and dso.source_system_key=1011
                                                               and t.is_deleted=0 
															   and case when dso.Source_system_key in (1028) then dso.client_sduk = t.client_sduk else true end
                                                               --and dso.is_deleted=0
                                                               AND t.SOURCE_SYSTEM_KEY in {source_system_key}
                                                               )
            inner join {fact_order} O  on (t.tracking_number = O.ups_order_number
                                                       and O.source_system_key=1024
                                                       and O.is_deleted=0
													   and case when dso.Source_system_key in (1028) then dso.client_sduk = O.client_sduk else true end
													   AND O.SOURCE_SYSTEM_KEY in {source_system_key} 
                                                       )                                         
            group by t.ups_order_number,t.source_system_key
			,t.client_sduk 
         )
          
           
    ,temperature_log_At_Risk AS (
			SELECT  
                CC.UPSOrderNumber as UPS_Order_Number
				,CC.SourceSystemKey as Source_System_Key
				,cc.client_sduk 
				,max(CC.TemperatureInCelsius) as maxtemplog
                ,min(CC.TemperatureInCelsius) as mintemplog  
                ,MAX(CC.COMPLETE_DATE) AS COMPLETE_DATE
			FROM fact_order_cte O
			LEFT JOIN {digital_summary_transportation_callcheck} CC ON O.UPS_TRANSPORT_ORDER_NUMBER = CC.UPSOrderNumber 
		AND CC.STATUSDETAILTYPE = 'TemperatureTracking' 
		and case when o.Source_system_key in (1028) then o.client_sduk = cc.client_sduk else true end
            group by CC.UPSOrderNumber
                    ,CC.SourceSystemKey
					,cc.client_sduk 
			) 
			
		    ,CALLCHECK AS (
			SELECT  
							CC.*
			FROM fact_order_cte FTO
			LEFT JOIN {digital_summary_transportation_callcheck}  CC   ON CC.STATUSDETAILTYPE = 'TemperatureTracking'
		AND CC.IS_LATEST_TEMPERATURE = 'Y'
		AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER  ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = CC.UPSOrderNumber 
		AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = CC.SourceSystemKey
		QUALIFY ROW_NUMBER() OVER( PARTITION BY CC.CLIENT_SDUK, CC.UPSOrderNumber, CC.SourceSystemKey ORDER BY CC.COMPLETE_DATE DESC ) = 1
			) 

  	 --T18.0start
    ,CurrentMilestone AS (
		SELECT ma.*	,(MilestoneName) as CurrentMilestoneName
					,(try_cast(ActivityDate AS TIMESTAMP)) as CurrentMilestoneDate
					,fto.Is_Semi_Orchestrated as Is_Semi_Orchestrated
		FROM {digital_summary_milestone_activity} ma
		JOIN fact_order_cte fto on ma.sourcesystemkey = fto.source_system_key 
  				and ma.upsorderNumber = fto.ups_order_Number
				and ma.AccountId = fto.cust_GLD_ACCOUNT_MAPPED_KEY
				--and FTO.TRANSACTION_TYPE_ID = ma.TransactionTypeId		--handling international to domestic conversion
				and fto.client_sduk = ma.client_sduk
		WHERE ma.CurrentMilestoneFlag = 'Y' and NVL(ma.MilestoneName,'') <> ''
			and ma.is_deleted = 0 AND ma.SOURCESYSTEMKEY in {source_system_key}
		QUALIFY ROW_NUMBER() OVER ( 
  			PARTITION BY ma.SourceSystemKey,ma.UPSOrderNumber,ma.AccountId , ma.client_sduk
     		ORDER BY ma.MilestoneOrder desc, ma.ActivityDate DESC ) = 1
       )
       
    ,activity_union as (
		select sma.*
		from {digital_summary_milestone_activity} sma
		join fact_order_cte fto on sma.sourcesystemkey = fto.source_system_key and sma.upsordernumber = fto.ups_order_Number 
			and case when sma.sourcesystemkey in (1028) then fto.client_sduk = sma.client_sduk else true end and fto.is_inbound = sma.is_inbound
		where fto.Is_Semi_Orchestrated = 0
		
		union
		
		select sma.*
		from {digital_summary_milestone_activity} sma
		join CurrentMilestone cm on 
			sma.sourcesystemkey = cm.sourcesystemkey and sma.client_sduk = cm.client_sduk 
			and sma.UpsOrderNumber = cm.UpsOrderNumber and sma.is_inbound = cm.is_inbound
			and sma.MilestoneOrder <= cm.MilestoneOrder
		where cm.Is_Semi_Orchestrated = 1
  	)
    --T18.0end
                 
	,Milestone_Activity AS (
		SELECT ma.SourceSystemKey
			,ma.AccountId
			,ma.UPSOrderNumber
			,ma.client_sduk 
			,(CASE WHEN (ma.SourceSystemKey IN (1000,1020)) THEN MAX(case when CurrentMilestoneFlag = 'Y' then MilestoneOrder else null end) 
            ELSE 
			MIN(CASE 
					WHEN ma.CurrentMilestoneFlag = 'Y'
						THEN ma.MilestoneOrder
					ELSE NULL
					END) END) AS MilestoneOrder 
			,MAX(CASE 
					WHEN ma.ActivityName = 'Booking Created'
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ShipmentBookedDate
			 
			,MAX(CASE 
					WHEN ma.ActivityName = 'Booking Created'
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_ShipmentBookedDate
			,MAX(CASE 
					WHEN ma.ActivityName = 'Booking Created'
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentBookedDate
			 
			,MAX(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' 
							,'071'
							)
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ShipmentEstimatedDeliveryDate
			
			,MAX(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' 
							,'071'
							)
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_ShipmentEstimatedDeliveryDate
			,MAX(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' 
							,'071'
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentEstimatedDeliveryDate
			 
			,MAX(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER'  
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' 
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'DEPART CONSIGNEE' 
                            ,'FR' 
							)
                            OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10')    
						THEN case when UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' 
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'DEPART CONSIGNEE' 
                            ,'FR' 
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10')                               
                            then ma.ActivityDate else null end
					ELSE NULL
					END) AS ShipmentActualDeliveryDate
			
			,MAX(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER'  
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' 
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'DEPART CONSIGNEE' 
                            ,'FR' 
							)
                            OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10')    
						THEN case when UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' 
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'DEPART CONSIGNEE' 
                            ,'FR' 
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode ='10')                                
                            then ma.UTC_ActivityDate else null end
					ELSE NULL
					END) AS UTC_ShipmentActualDeliveryDate
			,MAX(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER'  
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' 
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'DEPART CONSIGNEE' 
                            ,'FR' 
							)
                            OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10')   
						THEN case when UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' 
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'DEPART CONSIGNEE' 
                            ,'FR' 
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode ='10')                               
                            then ma.TZ_OFFSET_ActivityDate else null end
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentActualDeliveryDate
			 
			,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ShipmentActualpickupDatetime
     ,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END)  AS UTC_ShipmentActualpickupDatetime---T8.0 newly added sprint 120---
      ,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END)  AS TZ_OFFSET_ShipmentActualpickupDatetime---T8.0 newly added sprint 120---
			,MAX(ma.ActivityDate) AS ActivityDate
			,MAX(ma.UTC_ActivityDate) AS UTC_ActivityDate  
			,MAX(ma.TZ_OFFSET_ActivityDate) AS TZ_OFFSET_ActivityDate  
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') 
						THEN 1
					ELSE 0
					END) AS activity_flag
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' 
							)
						THEN ma.ActivityDate
					ELSE NULL
					END) AS estimatedDeliveryDateTime
			
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' 
							)
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_estimatedDeliveryDateTime
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' 
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_estimatedDeliveryDateTime
			
			,max(CASE 
					WHEN MA.CurrentMilestoneFlag = 'Y'
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ActivityDate_CurrMile
			,max(CASE 
					WHEN MA.CurrentMilestoneFlag = 'Y'
						THEN ma.MilestoneOrder
					ELSE NULL
					END) AS MilestoneOrder_CurrMile
			,max(CASE 
					WHEN ma.ActivityCode = 'CC'
						THEN date_format(ma.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS')
					ELSE NULL
					END) AS claimClosureDateTime
			 
			,max(CASE 
					WHEN ma.ActivityCode = 'CC'
						THEN date_format(ma.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS')
					ELSE NULL
					END) AS UTC_claimClosureDateTime
			,max(CASE 
					WHEN ma.ActivityCode = 'CC'
						THEN try_cast(ma.TZ_OFFSET_ActivityDate as decimal(4,2))
					ELSE NULL
					END) AS TZ_OFFSET_claimClosureDateTime
			 
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER' 
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' 
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' 
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') 
							OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    
						THEN ma.ActivityDate
					ELSE NULL
					END) AS actualDeliveryDateTime_Movement
			 
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER' 
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' 
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' 
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10')    
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_actualDeliveryDateTime_Movement
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER' 
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' 
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' 
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10')    
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_actualDeliveryDateTime_Movement
			 
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') 
						THEN 1
					ELSE 0
					END) AS activity_Movement_flag
			,max(CASE 
					WHEN ma.ActivityCode = 'COSD'
						THEN ma.ACTIVITY_NOTES
					ELSE NULL
					END) AS claimStatus
			,try_cast(NULL AS string) AS claimStatus_movement
			,max(CASE 
					WHEN upper(ma.ActivityCode) = 'DELIVER'
						AND ma.ActivityDate IS NOT NULL
						THEN 1
					ELSE 0
					END) AS ActivityCodeDelivery_status
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10')    
						THEN ma.ActivityDate
					ELSE NULL
					END) AS m1_ActualDeliveryDateTime
			
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10')   
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_m1_ActualDeliveryDateTime
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10')    
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_m1_ActualDeliveryDateTime
			 
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'071'
							,'AC' 
							)
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ma_shipmentEstimatedDateTime
			 
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'071'
							,'AC' 
							)
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_ma_shipmentEstimatedDateTime
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'071'
							,'AC' 
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ma_shipmentEstimatedDateTime
			 
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10')  
						THEN 1
					ELSE 0
					END) AS ma_ShipmentDeliveryDate_flag
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'RECS'
							,'REC30'
							,'REC90'
							)
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ma_shipmentReceivedDate
			
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'RECS'
							,'REC30'
							,'REC90'
							)
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_ma_shipmentReceivedDate
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'RECS'
							,'REC30'
							,'REC90'
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ma_shipmentReceivedDate
			
			,max(
				case when MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND  MA.CurrentMilestoneFlag = 'Y' then ma.ActivityDate else null end)
				 AS ma_ActivityDate_1  --c4.0
			 
			,max(
				case when MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND  MA.CurrentMilestoneFlag = 'Y' then ma.UTC_ActivityDate else null end)
				 AS UTC_ma_ActivityDate_1  --c4.0
			,max(
				case when MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND  MA.CurrentMilestoneFlag = 'Y' then ma.TZ_OFFSET_ActivityDate else null end)
				 AS TZ_OFFSET_ma_ActivityDate_1  --c4.0
			
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90') and MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND MA.CurrentMilestoneFlag = 'Y' then ma.ActivityDate else null end ) AS ma_ActivityDate_2  --c4.0
			
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90') and MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND MA.CurrentMilestoneFlag = 'Y' then ma.UTC_ActivityDate else null end ) AS UTC_ma_ActivityDate_2  --c4.0
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90') and MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND MA.CurrentMilestoneFlag = 'Y' then ma.TZ_OFFSET_ActivityDate else null end ) AS TZ_OFFSET_ma_ActivityDate_2  --c4.0
			
			,max(
				ma.ActivityDate
				) AS ma_ActivityDate_3
			
			,max(
				ma.UTC_ActivityDate
				) AS UTC_ma_ActivityDate_3
			,max(
				ma.TZ_OFFSET_ActivityDate
				) AS TZ_OFFSET_ma_ActivityDate_3
			 
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90')  then ma.ActivityDate else null end 
				) AS ma_ActivityDate_4
			 
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90')  then ma.UTC_ActivityDate else null end 
				) AS UTC_ma_ActivityDate_4
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90')  then ma.TZ_OFFSET_ActivityDate else null end 
				) AS TZ_OFFSET_ma_ActivityDate_4
			 
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN ( 
							'D'
							,'D1'
							,'D9'
							,'REGULAR DELIVERY SCAN'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN' 
							
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') 
						THEN ma.PROOF_OF_DELIVERY_NAME
					ELSE NULL
					END) AS proof_of_delivery_name 
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN ( 
							'D'
							,'D1'
							,'D9'
							,'REGULAR DELIVERY SCAN'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN' 
						
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') 
						THEN ma.PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS proof_of_delivery_date_time 
			
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN ( 
							'D'
							,'D1'
							,'D9'
							,'REGULAR DELIVERY SCAN'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN' 
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') 
						THEN ma.UTC_PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS UTC_proof_of_delivery_date_time
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN ( 
							'D'
							,'D1'
							,'D9'
							,'REGULAR DELIVERY SCAN'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN' 
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') 
						THEN ma.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS TZ_OFFSET_proof_of_delivery_date_time
			
		/*FROM {digital_summary_milestone_activity} ma
		join delta d on ma.sourcesystemkey = d.source_system_key and ma.upsorderNumber = d.ups_order_Number
		and case when ma.sourcesystemkey in (1028) then d.client_sduk = ma.client_sduk else true end*/
		FROM activity_union ma				--T18.0
		WHERE ma.is_deleted = 0
		AND ma.SOURCESYSTEMKEY in {source_system_key}
		GROUP BY SourceSystemKey
			,AccountId
			,UPSOrderNumber
			,ma.client_sduk 
		)
            
    ,trans_missed_delivery AS (
            select o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY, 
			o.client_sduk, 
            count(*) MissedDeliveredCount 
            from fact_order_cte  o
            LEFT JOIN CurrentMilestone ML ON (						--T17.0
            o.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
            AND o.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
            AND o.UPS_ORDER_NUMBER = ML.UPSOrderNumber  
			and case when o.SOURCE_SYSTEM_KEY in (1028) then o.client_sduk = ML.client_sduk else true end
			)
            where ML.CurrentMilestoneNAME in ('TRANSPORTATION PLANNING','IN TRANSIT','CUSTOMS','PICKUP READY','LOADING BEGIN','PICKED UP','BOOKED','SHIPPED') --c5.0
            and coalesce(o.OrderStatusName, o.SOURCE_ORDER_STATUS,'') <> 'Cancelled' 
            and nvl(o.ORDER_CANCELLED_FLAG,'N') <> 'Y'
            group by o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY,o.client_sduk 
            )
            
     ,trans_missed_delivery_managed AS (
            select o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY,
			o.client_sduk,
            count(*) MissedDeliveredCount_managed 
            from fact_order_cte  o
            LEFT JOIN CurrentMilestone ML ON (						--T17.0
            o.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
            AND o.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
            AND o.UPS_ORDER_NUMBER = ML.UPSOrderNumber 
			and case when o.SOURCE_SYSTEM_KEY in (1028) then o.client_sduk = ML.client_sduk else true end )
            where ML.CurrentMilestoneNAME in ('TRANSPORTATION PLANNING','IN TRANSIT','CUSTOMS','PICKUP READY','SHIPPED') --c5.0
            and NVL(o.OrderStatusName, o.SOURCE_ORDER_STATUS) <> 'Cancelled' and o.IS_MANAGED=1
            and nvl(o.ORDER_CANCELLED_FLAG,'N') <> 'Y'
            group by o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY
			,o.client_sduk 
            )
            
	    ,trans_missed_delivery_movement AS (                                       
			      select o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY,
				  o.client_sduk, 
            count(*) MissedDeliveredCount_movement 
            from fact_order_cte  o
            LEFT JOIN CurrentMilestone ML ON (						--T17.0
            o.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
            AND o.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
            AND o.UPS_ORDER_NUMBER = ML.UPSOrderNumber  
			and case when o.SOURCE_SYSTEM_KEY in (1028) then o.client_sduk = ML.client_sduk else true end )    
            inner join {fact_transportation} t
            on o.UPS_ORDER_NUMBER= t.Ups_Order_Number and o.SOURCE_SYSTEM_KEY =t.SOURCE_SYSTEM_KEY
			and case when o.SOURCE_SYSTEM_KEY in (1028) then o.client_sduk = t.client_sduk else true end
            and ML.CurrentMilestoneNAME in ('TRANSPORTATION PLANNING','IN TRANSIT','CUSTOMS','PICKUP READY','LOADING BEGIN','PICKED UP','BOOKED','SHIPPED') --c5.0
            and nvl(o.OrderStatusName,'') <> 'Cancelled'
            and nvl(o.ORDER_CANCELLED_FLAG,'N') <> 'Y'
            group by o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY,o.client_sduk) 		
	-------------------T18.0Start----------------------------------------------------------
	,max_exception AS (
		SELECT  EX.UPS_ORDER_NUMBER carrierShipmentNumber
		,o.UPS_ORDER_NUMBER UPSOrderNumber 
		,o.UPS_TRANSPORT_ORDER_NUMBER 
		,o.SOURCE_SYSTEM_KEY SourceSystemKey 
			,EX.SOURCE_SYSTEM_KEY ExceptionSourceSystemKey
			,O.client_sduk --T2.6 
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS ExceptionCreatedDate 
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_ExceptionCreatedDate
			,EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ TZ_OFFSET_ExceptionCreatedDate  
            ,EX.UTC_EXCEPTION_CREATED_DATE_OTZ AS UTCExceptionCreatedDate 
			,EX.EXCEPTION_CREATED_DATE_OTZ OTZ_ExceptionCreatedDate
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_OTZ_ExceptionCreatedDate 
			,EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ TZ_OFFSET_OTZ_ExceptionCreatedDate 
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS OTZExceptionCreatedDate 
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
			,CASE 
				WHEN MA.activity_flag = 0
					THEN rank() OVER (
							PARTITION BY EX.UPS_ORDER_NUMBER
							,EX.SOURCE_SYSTEM_KEY ORDER BY EX.EXCEPTION_CREATED_DATE_OTZ DESC
							)
				ELSE NULL
				END max_exception_rn
			,rank() OVER (
				PARTITION BY EX.UPS_ORDER_NUMBER
				,EX.SOURCE_SYSTEM_KEY ORDER BY EX.EXCEPTION_CREATED_DATE_OTZ DESC
				) max_exception2_rn
			,EX.EXCEPTION_TYPE, 
  				EX.EXCEPTION_CAUSE, 
  				EX.EXCEPTION_ERROR 
			,row_number() over (partition by EX.SOURCE_SYSTEM_KEY,EX.UPS_ORDER_NUMBER order by EX.EXCEPTION_CREATED_DATE_OTZ desc) exception_rn
		FROM fact_order_cte o
		JOIN {fact_transportation_exception} EX ON O.UPS_TRANSPORT_ORDER_NUMBER = EX.UPS_ORDER_NUMBER
		AND EX.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
		--and case when o.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then o.client_sduk = EX.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
		and Ex.is_deleted = 0
		LEFT JOIN {map_milestone_activity} MMA ON MMA.ActivityCode = EX.EXCEPTION_EVENT
			AND MMA.SOURCE_SYSTEM_KEY = EX.SOURCE_SYSTEM_KEY 
		LEFT JOIN Milestone_Activity MA ON o.UPS_ORDER_NUMBER = MA.UPSOrderNumber
			AND o.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
		where o.Is_Semi_Orchestrated = 0
   --smallpack stitching---
			UNION
			SELECT EX.UPS_ORDER_NUMBER carrierShipmentNumber
			,o.UPS_ORDER_NUMBER UPSOrderNumber 
			,o.UPS_TRANSPORT_ORDER_NUMBER
			,o.SOURCE_SYSTEM_KEY SourceSystemKey
			,EX.SOURCE_SYSTEM_KEY ExceptionSourceSystemKey
			,O.client_sduk --T2.6 
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS ExceptionCreatedDate 
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_ExceptionCreatedDate
			,EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ TZ_OFFSET_ExceptionCreatedDate  
            ,EX.UTC_EXCEPTION_CREATED_DATE_OTZ AS UTCExceptionCreatedDate 
			,EX.EXCEPTION_CREATED_DATE_OTZ OTZ_ExceptionCreatedDate
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_OTZ_ExceptionCreatedDate 
			,EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ TZ_OFFSET_OTZ_ExceptionCreatedDate 
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS OTZExceptionCreatedDate 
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
			,CASE 
				WHEN MA.activity_flag = 0
					THEN rank() OVER (
							PARTITION BY EX.UPS_ORDER_NUMBER
							,EX.SOURCE_SYSTEM_KEY ORDER BY EX.EXCEPTION_CREATED_DATE_OTZ DESC
							)
				ELSE NULL
				END max_exception_rn
			,rank() OVER (
				PARTITION BY EX.UPS_ORDER_NUMBER
				,EX.SOURCE_SYSTEM_KEY ORDER BY EX.EXCEPTION_CREATED_DATE_OTZ DESC
				) max_exception2_rn
			,EX.EXCEPTION_TYPE, 
  				EX.EXCEPTION_CAUSE, 
  				EX.EXCEPTION_ERROR 
			,row_number() over (partition by EX.SOURCE_SYSTEM_KEY,EX.UPS_ORDER_NUMBER order by EX.EXCEPTION_CREATED_DATE_OTZ desc) exception_rn
		
		FROM fact_order_cte o
		--INNER JOIN {fact_shipment} fs on o.UPS_ORDER_NUMBER = fs.UPS_ORDER_NUMBER AND o.SOURCE_SYSTEM_KEY = fs.SOURCE_SYSTEM_KEY
		--and case when o.SOURCE_SYSTEM_KEY in (1028) then o.client_sduk = fs.client_sduk else true end
		JOIN {fact_transportation_exception} EX ON array_contains(o.TRACKING_NUMBER_list, EX.UPS_ORDER_NUMBER)
		AND EX.SOURCE_SYSTEM_KEY in (1024)
		and Ex.is_deleted = 0
		LEFT JOIN {map_milestone_activity} MMA ON MMA.ActivityCode = EX.EXCEPTION_EVENT
		AND MMA.SOURCE_SYSTEM_KEY = EX.SOURCE_SYSTEM_KEY 
		LEFT JOIN Milestone_Activity MA ON o.UPS_ORDER_NUMBER = MA.UPSOrderNumber
		AND o.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
		where o.Is_Semi_Orchestrated = 1
		)
	,exception AS (
		SELECT UPSOrderNumber
			,SourceSystemKey
			,client_sduk 
			,array_sort(collect_set(CASE 
					WHEN max_exception_rn = 1
						THEN named_struct('exceptionReason', nvl(me.ExceptionReason, ''), 'exceptionType', nvl(me.exceptionType, ''), 'ExceptionCreatedDate',nvl(me.ExceptionCreatedDate, ''),'ExceptionDescription',nvl(me.ExceptionDescription,''), 'ExceptionPrimaryIndicator', nvl(ExceptionPrimaryIndicator, ''),'UTC_ExceptionCreatedDate',nvl(me.UTC_ExceptionCreatedDate,''),'TZ_OFFSET_ExceptionCreatedDate', try_cast(me.TZ_OFFSET_ExceptionCreatedDate as decimal(4,2)),'carrierShipmentNumber',nvl(carrierShipmentNumber, ''))
					ELSE NULL
					END)) AS exception_list1
			,array_sort(collect_set(CASE 
					WHEN max_exception2_rn = 1
						THEN named_struct('exceptionReason', nvl(me.ExceptionReason, ''), 'exceptionType', nvl(me.exceptionType, ''), 'ExceptionCreatedDate',nvl(me.ExceptionCreatedDate, ''),'ExceptionDescription',nvl(me.ExceptionDescription,''),'ExceptionPrimaryIndicator', nvl(ExceptionPrimaryIndicator, ''),'UTCExceptionCreatedDate',nvl(me.UTCExceptionCreatedDate, ''),'OTZExceptionCreatedDate',nvl(me.OTZExceptionCreatedDate,''),'UTC_OTZ_ExceptionCreatedDate',nvl(me.UTC_OTZ_ExceptionCreatedDate,''),'TZ_OFFSET_OTZ_ExceptionCreatedDate',try_cast(me.TZ_OFFSET_OTZ_ExceptionCreatedDate as decimal(4,2)),'TZ_OFFSET_ExceptionCreatedDate',try_cast(me.TZ_OFFSET_ExceptionCreatedDate as decimal(4,2)),'carrierShipmentNumber',nvl(carrierShipmentNumber, '') )
					ELSE NULL
					END)) AS exception_list2  
			,array_sort(collect_set(named_struct('exceptionType', nvl(ExceptionType, ''), 'ExceptionReasonType', nvl(ExceptionReasonType, ''), 'exceptionReason', nvl(exceptionReason, ''), 'ExceptionDescription',nvl(ExceptionDescription,''),'ExceptionPrimaryIndicator', nvl(ExceptionPrimaryIndicator, ''), 'ExceptionCategory', nvl(ExceptionCategory, ''), 'OTZ_ExceptionCreatedDate', nvl(OTZ_ExceptionCreatedDate, ''),'UTC_OTZ_ExceptionCreatedDate',nvl(UTC_OTZ_ExceptionCreatedDate, ''),'UTC_ExceptionCreatedDate', nvl(UTC_ExceptionCreatedDate, ''),'ExceptionCreatedDate',nvl(ExceptionCreatedDate,''),'TZ_OFFSET_OTZ_ExceptionCreatedDate',try_cast(TZ_OFFSET_OTZ_ExceptionCreatedDate as decimal(4,2)),'TZ_OFFSET_ExceptionCreatedDate',try_cast(TZ_OFFSET_ExceptionCreatedDate as decimal(4,2)),'carrierShipmentNumber',nvl(carrierShipmentNumber, '')))) AS exception_list3
            ,lower(array_join(collect_set(trim(SUBSTRING_INDEX(nvl(exceptionReason, ''),'*',3))) ,'|')) as exceptionReason_cleansed 
            ,array_join(collect_set(case when me.ExceptionReason <>'' then trim(nvl(me.ExceptionReason, '')) end ),'|') as normalized_exceptionReason -- c8.0
            ,array_join(collect_set(case when me.exceptionType <>'' then me.exceptionType end ), '|') as normalized_exceptionType -- c8.0
            ,max(me.ExceptionCreatedDate) as normalized_exceptionDateTime   --c8.0
			,count(me.ExceptionCreatedDate) as total_exception 
		FROM max_exception me
		GROUP BY UPSOrderNumber
			,SourceSystemKey
			,client_sduk 
		)
  -------------------T18.0End----------------------------------------------------------
        ,origin_location AS 
	(
			SELECT MA.UPSOrderNumber
				,MA.SourceSystemKey
				,MA.client_sduk
				,MA.ACTIVITY_NOTES
				,MA.ActivityDate
				,ROW_NUMBER() OVER (
					PARTITION BY UPSOrderNumber ORDER BY ActivityDate DESC
					) ROWNUM
			FROM {digital_summary_milestone_activity} MA
			WHERE MA.is_deleted = 0
				AND MA.ACTIVITY_NOTES IS NOT NULL
				AND MA.SourceSystemKey = 1030
				AND MA.ActivityCode = 'ZS'
	) 
 --T7.0 start
 	,last_activity AS (
		SELECT MA.UPSOrderNumber
			,MA.SourceSystemKey
			,MA.client_sduk 
			,MA.ACTIVITY_NOTES
			,MA.ActivityDate
			,MA.ActivityName
			,MA.ActivityCode
			,ROW_NUMBER() OVER (
				PARTITION BY MA.UPSOrderNumber,MA.client_sduk ORDER BY MA.ActivityDate DESC
				) ROWNUM
		FROM {digital_summary_milestone_activity} MA
		join delta d on ma.sourcesystemkey = d.source_system_key and ma.upsorderNumber = d.ups_order_Number
		WHERE MA.is_deleted = 0
			AND MA.SOURCESYSTEMKEY in {source_system_key}
	)
	--T7.0 end
	,last_location AS (
		SELECT MA.UPSOrderNumber
			,MA.SourceSystemKey
			,MA.client_sduk 
			,MA.ACTIVITY_NOTES
			,MA.ActivityDate
			,ROW_NUMBER() OVER (
				PARTITION BY UPSOrderNumber ORDER BY ActivityDate DESC
				) ROWNUM
		FROM last_activity MA
		WHERE MA.ACTIVITY_NOTES IS NOT NULL
   			AND MA.ACTIVITY_NOTES <> '' 
			AND MA.ActivityCode NOT IN (
				'AB'
				,'E'
				)
		)
	,last_location_wn_nt_delivered AS (
		SELECT *
		FROM (
			SELECT MA.UPSOrderNumber
				,MA.SourceSystemKey
				,MA.client_sduk 
				,MA.ACTIVITY_NOTES
				,MA.ActivityDate
				,ROW_NUMBER() OVER (
					PARTITION BY UPSOrderNumber ORDER BY ActivityDate DESC
					) RN
			FROM {digital_summary_milestone_activity} MA ANTI
			JOIN (
				SELECT DISTINCT UPSOrderNumber
                ,client_sduk 
					FROM {digital_summary_milestone_activity}
					WHERE is_deleted = 0
						AND ActivityCode IN (
							'D1'
							,'DELIVER'
							)
						AND SourceSystemKey <> '1011'
				UNION
					SELECT DISTINCT UPSOrderNumber,client_sduk
					FROM {digital_summary_milestone_activity}
					WHERE is_deleted = 0
						AND ActivityCode IN (
							'D1'
							,'DELIVER'
							,'10'
							)
						AND SourceSystemKey = '1011'
				) D ON MA.UPSOrderNumber = D.UPSOrderNumber
			 and case when MA.SourceSystemKey in (1028) then MA.client_sduk = d.client_sduk else true end
			WHERE MA.is_deleted = 0
				AND MA.SOURCESYSTEMKEY in {source_system_key}
				AND MA.ACTIVITY_NOTES IS NOT NULL
				AND MA.ActivityCode NOT IN (
					'AB'
					,'E'
					)
			)
		WHERE RN = 1
		)
    , shipunit_references	 AS (
			SELECT UPSOrderNumber
					,SourceSystemKey
                        
                    ,Max(CASE WHEN TR.ReferenceType = 'PACKAGE REFERENCE' THEN  TR.ReferenceValue ELSE NULL END ) AS packageReference 
					,array_sort(collect_set(named_struct('referenceType', nvl(TR.ReferenceType, ''), 'referenceValue', nvl(TR.ReferenceValue, '')))) AS shipunit_reference 
			FROM {digital_summary_transportation_references} TR       
			WHERE ReferenceLevel in ('SHIPMENT_REFERENCE','shipunit_reference') and TR.is_deleted = 0
			AND TR.SOURCESYSTEMKEY in {source_system_key}
			GROUP BY UPSOrderNumber
					,SourceSystemKey
     
     	UNION
		SELECT UPS_ORDER_NUMBER,Source_System_Key, null as packageReference
			,array_distinct(flatten(collect_list(filter(array(
			named_struct('referenceType', nvl(ORDER_REF_1_LABEL, ''), 'referenceValue', nvl(ORDER_REF_1_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_2_LABEL, ''), 'referenceValue', nvl(ORDER_REF_2_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_3_LABEL, ''), 'referenceValue', nvl(ORDER_REF_3_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_4_LABEL, ''), 'referenceValue', nvl(ORDER_REF_4_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_5_LABEL, ''), 'referenceValue', nvl(ORDER_REF_5_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_6_LABEL, ''), 'referenceValue', nvl(ORDER_REF_6_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_7_LABEL, ''), 'referenceValue', nvl(ORDER_REF_7_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_8_LABEL, ''), 'referenceValue', nvl(ORDER_REF_8_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_9_LABEL, ''), 'referenceValue', nvl(ORDER_REF_9_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_10_LABEL, ''), 'referenceValue', nvl(ORDER_REF_10_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_11_LABEL, ''), 'referenceValue', nvl(ORDER_REF_11_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_12_LABEL, ''), 'referenceValue', nvl(ORDER_REF_12_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_13_LABEL, ''), 'referenceValue', nvl(ORDER_REF_13_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_14_LABEL, ''), 'referenceValue', nvl(ORDER_REF_14_VALUE, ''))
			,named_struct('referenceType', nvl(ORDER_REF_15_LABEL, ''), 'referenceValue', nvl(ORDER_REF_15_VALUE, ''))
			), x -> x.referenceType <> '' and x.referenceValue <> '')))) shipunit_reference
		FROM {fact_order_reference}
		WHERE source_system_key = 1013
		GROUP BY source_system_key
			,UPS_ORDER_NUMBER
     
			)
  
   
    ,shipitem_references AS (
			SELECT UPSOrderNumber
					,SourceSystemKey
 
					,array_sort(collect_set(named_struct('referenceType', nvl(TR.ReferenceType, ''), 'referenceValue', nvl(TR.ReferenceValue, '')))) AS shipitem_reference
			FROM {digital_summary_transportation_references} TR     
			WHERE ReferenceLevel = 'shipitem_reference' and TR.is_deleted = 0
   			AND TR.SOURCESYSTEMKEY in {source_system_key}
			GROUP BY UPSOrderNumber
					,SourceSystemKey

			)
    --c0 start
    ,loadReference_Claim AS (
        select d.UPS_Order_Number ,d.Source_System_Key ,d.client_sduk 
        ,TR.REFERENCE_TYPE 
        ,TR.REFERENCE_VALUE 
        ,TR.REFERENCE_LEVEL
        from {fact_transportation_references} TR
        join fact_order_cte d on d.UPS_TRANSPORT_ORDER_NUMBER = TR.UPS_ORDER_NUMBER 
        where TR.REFERENCE_LEVEL = 'LoadReference_Claim' and TR.is_deleted = 0
    )
    --c0 end
    
 
	,in_max_act_name AS (
		SELECT array_sort(collect_set(named_struct('ActivityName', nvl(MMA.ActivityName, ''), 'MilestoneName', nvl(MA.MilestoneName, '')))) AS in_Activity_name_LIST
        ,array_sort(collect_set(named_struct('WIP_ActivityName', nvl(MMA.ActivityName,''),
                                  'upper_WIP_ActivityName',upper(MMA.ActivityName),
                                  'Type',CASE 
                                   WHEN MA.is_inbound=0 THEN 'OUT' 
                                   WHEN MA.is_inbound=1 THEN 'IN' 
                                   WHEN MA.is_inbound=2 THEN 'MM' 
                                   WHEN MA.is_inbound=3 THEN 'DOM' 
                                   END,
                         'WIPActivityOrderId', null,'ActivityCode' , nvl(MA.ActivityCode, ''), 'ActivityDate' , nvl(MA.ActivityDate, ''),'MilestoneName', nvl(MA.MilestoneName, '')))) AS in_Activity_name_LIST_PS -- T10.0
        	,MA.UPSOrderNumber
			,MA.SourceSystemKey
			,MA.client_sduk 
		FROM CurrentMilestone MA
		/*
  		FROM Milestone_Activity tmpActivity
		INNER JOIN {digital_summary_milestone_activity} MA ON MA.is_deleted = 0
			AND MA.SOURCESYSTEMKEY in {source_system_key}
			AND tmpActivity.UPSOrderNumber = MA.UPSOrderNumber
			AND tmpActivity.SourceSystemKey = MA.SourceSystemKey
			AND tmpActivity.ActivityDate_CurrMile = MA.ActivityDate
		and case when tmpActivity.SourceSystemKey in (1028) then tmpActivity.client_sduk = MA.client_sduk else true end
		*/
		INNER JOIN {map_milestone_activity} MMA ON MMA.ActivityName = MA.ActivityName
			AND MMA.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
		GROUP BY MA.UPSOrderNumber
				,MA.SourceSystemKey
				,MA.client_sduk 
		)
    ,max_activity_name AS (  
        SELECT array_sort(collect_set(named_struct('WIP_ActivityName', nvl(WA.WIP_ActivityName,''),
                                  'upper_WIP_ActivityName',upper(WA.WIP_ActivityName),
                                  'Type',nvl(WA.Type, ''),
								'WIPActivityOrderId', nvl(WA.WIPActivityOrderId, ''),
								'ActivityCode' , nvl(tmpActivity.ActivityCode, ''), 
								'ActivityDate' , nvl(tmpActivity.ActivityDate, ''),
								'MilestoneName', nvl(WA.MilestoneName, '')))) AS Activity_name_LIST --T10.0
            ,tmpActivity.UPSOrderNumber
            ,tmpActivity.SourceSystemKey
			,tmpActivity.client_sduk 
        	,upper(WA.WIP_ActivityName) as CurrentWIPActivityName	--T17.0
			,upper(WA.Type) as CurrentWIPActivityType				--T17.0
        FROM CurrentMilestone tmpActivity							--T17.0
            INNER JOIN {wh_wip_mapping_activity} WA ON tmpActivity.ActivityName = WA.ActivityName
                AND tmpActivity.SourceSystemKey = WA.SOURCE_SYSTEM_KEY       
        GROUP BY tmpActivity.UPSOrderNumber
            ,tmpActivity.SourceSystemKey
			,tmpActivity.client_sduk 
			,upper(WA.WIP_ActivityName)								--T17.0
			,upper(WA.Type)											--T17.0
        )          
	,order_tracking AS (
		SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c10.0
            ,case when lower(nvl(FST.Actual_Weight_UOM,FS.Actual_Weight_UOM))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
			when (FST.Actual_Weight_UOM is null or FST.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
			Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c10.0
			,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.CARRIER_CODE  
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_CODE
				END CarrierCode
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_NAME
				END Carrier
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
			,FTO.client_sduk 
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,NULL ATTRIBUTE4 
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = FS.client_sduk else true end
                AND FS.is_deleted = 0 
                --AND FS.SOURCE_SYSTEM_KEY in {source_system_key} --T21.0
				)
		Left JOIN {fact_shipment} FST ON (
                FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FST.SOURCE_SYSTEM_KEY
                AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FST.UPS_ORDER_NUMBER
                and FS.TRACKING_NUMBER=fst.tracking_number
                AND FST.is_deleted = 0 
                AND FST.SOURCE_SYSTEM_KEY in {source_system_key}
                )  -- c10.0
		WHERE (COALESCE(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP, '') NOT IN (
				'LTL'
				,'TL'
				)
			OR (
				FTO.IS_INBOUND = 0
				AND FTO.IS_MANAGED = 0
				)
			OR FTO.UPS_TRANSPORT_ORDER_NUMBER IS NULL)
			AND FS.SOURCE_SYSTEM_KEY <> 1011  
            
                  
        UNION
        
        SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
            ,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
            ,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
            ,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
            ,FTO.UPS_ORDER_NUMBER UPSOrderNumber
            ,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
            ,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
            ,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c10.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c10.0
            ,CASE 
                WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
                    THEN FTO.service_SERVICE_NAME
                WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
                    THEN FTO.local_CARRIERNAME
                ELSE FTO.CARRIER_CARRIER_CODE
                END CarrierCode
            ,CASE 
                WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
                    THEN FTO.service_SERVICE_NAME
                WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
                    THEN FTO.local_CARRIERNAME
                ELSE FTO.CARRIER_CARRIER_NAME
                END Carrier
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
			,FTO.client_sduk
			,FTO.Is_Semi_Orchestrated				--T21.0 
            ,NULL ATTRIBUTE4 
        FROM fact_order_cte FTO
        INNER JOIN {fact_shipment} FS ON (
                FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
                AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				and case when FS.SOURCE_SYSTEM_KEY in (1028) then FTO.order_sduk = FS.order_sduk else true end 
                and FS.is_deleted = 0
                )
        WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
                'LTL'
                ,'TL'
                ) 
                and FTO.source_system_key in (1028)      
		
		UNION
		
		SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c10.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c10.0
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_CODE
				END CarrierCode
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_NAME
				END Carrier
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
			,FTO.client_sduk 
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,NULL ATTRIBUTE4 
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = FS.client_sduk else true end
                and FS.is_deleted = 0
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}
				)
		WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
				'LTL'
				,'TL'
				)
            AND FS.SOURCE_SYSTEM_KEY <> 1011          
     

	  ------------------------------------Order Tracking for Mercury gate ----------------------------------------------------------- 
      
	UNION

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c10.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c10.0
			,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.CARRIER_CODE  
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_CODE
				END CarrierCode
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_NAME
				END Carrier                     
                             
			--,NVL(FS.TRACKING_NUMBER, FS.ITEM_SCAN_CODE) TRACKING_NUMBER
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
			,FTO.client_sduk
			,FTO.Is_Semi_Orchestrated				--T21.0 
            ,NULL ATTRIBUTE4                              
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID   
                AND FS.is_deleted = 0 
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}
				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           
		WHERE (COALESCE(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP, '') NOT IN (
				'LTL'
				,'TL'
				)
			OR (
				FTO.IS_INBOUND = 0
				AND FTO.IS_MANAGED = 0
				)
			OR FTO.UPS_TRANSPORT_ORDER_NUMBER IS NULL)
			AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg is NULL  
	  
	  UNION 

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c10.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c10.0
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_CODE
				END CarrierCode
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_NAME
				END Carrier
			--,NVL(FS.TRACKING_NUMBER, FS.ITEM_SCAN_CODE) TRACKING_NUMBER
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
			,FTO.client_sduk 
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,NULL ATTRIBUTE4                                
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID  
                and FS.is_deleted = 0
    				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           
		WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
				'LTL'
				,'TL'
				) 
			   AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg is NULL 

      UNION

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c10.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c10.0
			,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.CARRIER_CODE  
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_CODE
				END CarrierCode
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_NAME
				END Carrier
			,NVL(FS.TRACKING_NUMBER, FS.ITEM_SCAN_CODE) TRACKING_NUMBER   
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
			,FTO.client_sduk 
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,FS.ATTRIBUTE4                           
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID  
                AND FS.is_deleted = 0 
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}
				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           
		WHERE (COALESCE(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP, '') NOT IN (
				'LTL'
				,'TL'
				)
			OR (
				FTO.IS_INBOUND = 0
				AND FTO.IS_MANAGED = 0
				)
			OR FTO.UPS_TRANSPORT_ORDER_NUMBER IS NULL)
			AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg = 'Y' AND FS.ATTRIBUTE4 IS NOT NULL AND FS.UPS_ORDER_NUMBER = FS.ATTRIBUTE4  
	  
	  UNION 

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c10.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c10.0
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_CODE
				END CarrierCode
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_NAME
				END Carrier
			,NVL(FS.TRACKING_NUMBER, FS.ITEM_SCAN_CODE) TRACKING_NUMBER   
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
			,FTO.client_sduk 
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,FS.ATTRIBUTE4                               
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID  
                and FS.is_deleted = 0
				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           
		WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
				'LTL'
				,'TL'
				) 
 AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg = 'Y' AND FS.ATTRIBUTE4 IS NOT NULL AND FS.UPS_ORDER_NUMBER = FS.ATTRIBUTE4  

	  UNION

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c10.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c10.0
			,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.CARRIER_CODE  
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_CODE
				END CarrierCode
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_NAME
				END Carrier
			,NVL(FS.TRACKING_NUMBER, FS.ITEM_SCAN_CODE) TRACKING_NUMBER   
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
			,FTO.client_sduk 
			,FTO.Is_Semi_Orchestrated				--T21.0
			,NULL ATTRIBUTE4 
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID  
                AND FS.is_deleted = 0 
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}
				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           
		WHERE (COALESCE(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP, '') NOT IN (
				'LTL'
				,'TL'
				)
			OR (
				FTO.IS_INBOUND = 0
				AND FTO.IS_MANAGED = 0
				)
			OR FTO.UPS_TRANSPORT_ORDER_NUMBER IS NULL)
			AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg = 'Y' AND FS.ATTRIBUTE4 IS NULL  
	  
	  UNION 

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c10.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c10.0
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_CODE
				END CarrierCode
			,CASE 
				WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
					THEN FTO.service_SERVICE_NAME
				WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
					THEN FTO.local_CARRIERNAME
				ELSE FTO.CARRIER_CARRIER_NAME
				END Carrier
			,NVL(FS.TRACKING_NUMBER, FS.ITEM_SCAN_CODE) TRACKING_NUMBER   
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
			,FTO.client_sduk 
			,FTO.Is_Semi_Orchestrated				--T21.0
			,NULL ATTRIBUTE4 
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID  
                and FS.is_deleted = 0
				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           
		WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
				'LTL'
				,'TL'
				)     
			   AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg = 'Y' AND FS.ATTRIBUTE4 IS NULL    
        )
	---------- END Order Tracking for Mercury gate ----------
	,tracking AS (
		SELECT SOT.UPSOrderNumber as UPSOrderNumber
			,SOT.sourcesystemkey as sourcesystemkey
			,SOT.client_sduk 
            ,MIN(SOT.TemperatureRange_Min) as TemperatureRange_Min  
			,MAX(SOT.TemperatureRange_Max) as TemperatureRange_Max  
			,MAX(SOT.BilledWeightUOM) as BilledWeightUOM  -- c10.0
            ,SUM(SOT.BilledWeight) as BilledWeight  -- c10.0
			,COUNT(CASE 
					WHEN SOT.TRACKING_NUMBER IS NOT NULL
						THEN SOT.TRACKING_NUMBER
					ELSE NULL
					END) CarrierShipmentCount 
			,array_sort(collect_set(nvl(SOT.TRACKING_NUMBER, ""))) AS TRACKING_NUMBER_LIST
            ,Sum(nvl(try_cast(SOT.SHIPMENT_QUANTITY AS INT), 0)) as Sumshipmenquantity
			,array_sort(collect_set(named_struct('ShipmentDimensions', nvl(SOT.ShipmentDimensions, ''), 
                'ShipmentWeight', nvl(SOT.ShipmentWeight, ''), 
                'Tracking_Number', CASE WHEN SOT.TRACKING_NUMBER IS NOT NULL THEN SOT.TRACKING_NUMBER ELSE NULL END, 
                'CarrierCode', nvl(SOT.CarrierCode, ''), 
                'CarrierType', nvl(SOT.CarrierType, ''), 
                'carrierName', CASE WHEN SOT.sourcesystemkey = '1011' THEN nvl(SOT.CarrierCode, '') ELSE nvl(SOT.Carrier, '') END, 
                'ShipmentDimensions_UOM', nvl(SOT.ShipmentDimensions_UOM, ''), 
                'ShipmentWeight_UOM', nvl(SOT.ShipmentWeight_UOM, ''), 
                'LOAD_AREA', nvl(SOT.LOAD_AREA, ''), 
                'ShipmentDescription', nvl(SOT.SHIPMENT_DESCRIPTION, ''), 
                'ShipmentQuantity', nvl(try_cast(SOT.SHIPMENT_QUANTITY AS INT), 0), 
                'UnitOfMeasurement', nvl(SOT.UOM, ''), 
                'TempRangeMin', nvl(SOT.TemperatureRange_Min, ''), 
                'TempRangeMax', nvl(SOT.TemperatureRange_Max, ''),
                'CurrentMilestone', SMA.CurrentMilestoneName,   ----T21.0
                'isPODFlag', case when (upper(SMA.CurrentMilestoneName) = 'DELIVERED') and (SMA.PROOF_OF_DELIVERY_DATE_TIME is not null OR SMA.PROOF_OF_DELIVERY_NAME is not null) then 'true' else 'false' end, --CH9.0  ----T7.0
				'ProofofDeliveryName',nvl(SMA.PROOF_OF_DELIVERY_NAME,''), --CH9.0
                'ProofofDeliveryDateTime',nvl(SMA.PROOF_OF_DELIVERY_DATE_TIME,'') --CH9.0
                ))) tracking
		FROM (SELECT * FROM order_tracking QUALIFY DENSE_RANK() OVER(PARTITION BY client_sduk ,UPSOrderNumber,sourcesystemkey ORDER BY ATTRIBUTE4 NULLS LAST)=1) SOT 
  		--------T18.0 Start----------
		left join (
        	select MA.UpsOrderNumber ,MA.SourceSystemKey, MA.MilestoneName CurrentMilestoneName,
    			MA.PROOF_OF_DELIVERY_DATE_TIME,MA.PROOF_OF_DELIVERY_NAME,MA.ActivityName,MA.ActivityDate,OT.TRACKING_NUMBER
			from {digital_summary_milestone_activity} MA 
			inner join order_tracking OT 
				on MA.SourceSystemKey = ot.sourcesystemkey and MA.UPSOrderNumber = ot.UPSOrderNumber and MA.TrackingNumber = OT.TRACKING_NUMBER
			qualify ROW_NUMBER() OVER(PARTITION BY MA.UpsOrderNumber ,MA.SourceSystemKey, MA.TrackingNumber 
   									ORDER BY MA.MilestoneOrder desc, PROOF_OF_DELIVERY_DATE_TIME nulls last) = 1
			) SMA on SOT.TRACKING_NUMBER = SMA.TRACKING_NUMBER 
		where SOT.Is_Semi_Orchestrated = 0 OR (SOT.Is_Semi_Orchestrated = 1 AND SMA.CurrentMilestoneName IS NOT NULL)
		--------T18.0 End----------	
		GROUP BY sot.UPSOrderNumber
			,sot.sourcesystemkey
			,sot.client_sduk 
		)
	,detail_milestone AS (
		SELECT AccountId
			,UPSOrderNumber
			,DP_SERVICELINE_KEY
            ,SourceSystemKey                                 
			,client_sduk 
			,sort_array(collect_list(named_struct('MilestoneOrder', MilestoneOrder, 
   					'ShipmentMileStone', ShipmentMileStones, 'templateType', templateType, 
        			'MilesStoneEstimatedDateTime', MilesStoneEstimatedDateTime, 'UTC_MilesStoneEstimatedDateTime', UTC_MilesStoneEstimatedDateTime,'TZ_OFFSET_MilesStoneEstimatedDateTime', TZ_OFFSET_MilesStoneEstimatedDateTime,  'MilesStoneCompletionDateTime', MilesStoneCompletionDateTime,'UTC_MilesStoneCompletionDateTime', UTC_MilesStoneCompletionDateTime,'TZ_OFFSET_MilesStoneCompletionDateTime', TZ_OFFSET_MilesStoneCompletionDateTime, 'activityCount', activityCount,'IsSmallpackFlag','', 
           			'carrierShipmentNumber', TrackingNumber))) AS DetailMilestone  --CH2.0 --T18.0
		FROM (
			SELECT TBL.MilestoneOrder
				,TBL.MilestoneName ShipmentMileStones
				,TBL.templateType AS templateType
				,MAX(TBL.TrackingNumber) as TrackingNumber			--T18.0
				,MAX(date_format(TBL.MilesStoneEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) MilesStoneEstimatedDateTime
				,MAX(date_format(TBL.UTC_MilesStoneEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) UTC_MilesStoneEstimatedDateTime 
				,MAX(try_cast(TBL.TZ_OFFSET_MilesStoneEstimatedDateTime as decimal(4,2))) TZ_OFFSET_MilesStoneEstimatedDateTime  
				,MAX(date_format(TBL.MilesStoneCompletionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) AS MilesStoneCompletionDateTime
				,MAX(date_format(TBL.UTC_MilesStoneCompletionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) AS UTC_MilesStoneCompletionDateTime 
				,MAX(try_cast(TBL.TZ_OFFSET_MilesStoneCompletionDateTime as decimal(4,2))) AS TZ_OFFSET_MilesStoneCompletionDateTime 
				,MAX(TBL.activityCount) AS activityCount
				,TBL.AccountId
				,TBL.UPSOrderNumber
				,TBL.DP_SERVICELINE_KEY
                ,SourceSystemKey                                   
				,client_sduk 
			FROM (
				SELECT FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
					,FTO.SOURCE_SYSTEM_KEY AS SourceSystemKey
					,FTO.SOURCE_SYSTEM_NAME AS SourceSystemName
					,FTO.client_sduk 
					,FTO.cust_GLD_ACCOUNT_MAPPED_KEY AS AccountId
					,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY
					,FTO.cust_DP_ORGENTITY_KEY DP_ORGENTITY_KEY
					,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
					,FTO.warehosue_WAREHOUSE_CODE AS WarehouseCode
					,TM.TransactionTypeName
					,TM.MilestoneName
					,TM.MilestoneOrder
					,TM.TransactionTypeName AS templateType
					,MA.PlannedMilestoneDate MilesStoneEstimatedDateTime
					,MA.UTC_PlannedMilestoneDate UTC_MilesStoneEstimatedDateTime  
					,MA.TZ_OFFSET_PlannedMilestoneDate TZ_OFFSET_MilesStoneEstimatedDateTime
					,MA.TrackingNumber															--T18.0
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN NVL(MA.MilestoneDate, MA.ActivityDate)
						END MilesStoneCompletionDateTime
					 
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN NVL(MA.UTC_MilestoneDate, MA.UTC_ActivityDate)
						END UTC_MilesStoneCompletionDateTime
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN NVL(MA.TZ_OFFSET_MilestoneDate, MA.TZ_OFFSET_ActivityDate)
						END TZ_OFFSET_MilesStoneCompletionDateTime
					 
					,sum(CASE 
							WHEN MA.MilestoneName IS NULL
								THEN 0
							ELSE 1
							END) OVER (
						PARTITION BY FTO.UPS_ORDER_NUMBER
						,FTO.SOURCE_SYSTEM_KEY
						,MA.CLIENT_SDUK 
						,MA.MilestoneName
						) activityCount
				FROM fact_order_cte FTO
				INNER JOIN {map_transactiontype_milestone} TM ON FTO.TransactionTypeIdOrch = TM.TransactionTypeId
				--INNER JOIN {map_transactiontype_milestone} TM ON (
				--	CASE WHEN FTO.Is_Semi_Orchestrated = 1 THEN
				--		CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 141 ELSE 140 END
				--	ELSE
        		--		FTO.TRANSACTION_TYPE_ID
				--	END = TM.TransactionTypeId)		--T18.0
				--LEFT JOIN {digital_summary_milestone_activity} MA ON FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber
				LEFT JOIN activity_union MA ON FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber						--T18.0
					AND MA.SOURCESYSTEMKEY in {source_system_key}
					AND TM.MilestoneOrder = MA.MilestoneOrder
					AND MA.is_deleted = 0
					AND FTO.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
				    and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = MA.client_sduk else true end 
				WHERE TM.MilestoneName <> 'ALERT'
				) TBL
			GROUP BY ShipmentMileStones
				,templateType
				,MilestoneOrder
				,AccountId
				,UPSOrderNumber
				,DP_SERVICELINE_KEY
                ,SourceSystemKey                                  
				,client_sduk 
			)
		GROUP BY AccountId
			,UPSOrderNumber
			,DP_SERVICELINE_KEY
            ,SourceSystemKey                                 
			,client_sduk 
		)
        
        ,ItemNumber AS (
        select OL.UPS_ORDER_NUMBER,OL.SOURCE_SYSTEM_KEY,0 as IS_INBOUND,named_struct('SKU',array_sort(collect_set(distinct itm.PART_NUMBER))) as ItemNumber
        from {fact_order_line} OL
        INNER JOIN {dim_item} itm
                ON OL.ITEM_SDUK=itm.ITEM_SDUK
                AND OL.SOURCE_SYSTEM_KEY=itm.SOURCE_SYSTEM_KEY
                AND OL.is_deleted = 0                         
                AND itm.SOURCE_SYSTEM_KEY in {source_system_key}
                AND OL.SOURCE_SYSTEM_KEY in {source_system_key}
        group by OL.UPS_ORDER_NUMBER,OL.SOURCE_SYSTEM_KEY
        
        UNION
       
       
        select (case when IL.source_system_key  in (1028) then IL.SOURCE_INBOUND_HEADER_NUMBER else IL.ASN_HEADER_NUMBER end) as UPS_ORDER_NUMBER,IL.SOURCE_SYSTEM_KEY,1 as IS_INBOUND, 
        named_struct('SKU',array_sort(collect_set(distinct itm.PART_NUMBER))) as ItemNumber
        from {fact_inbound_line} IL
        INNER JOIN {dim_item} itm
                ON IL.ITEM_SDUK=itm.ITEM_SDUK
                AND IL.SOURCE_SYSTEM_KEY=itm.SOURCE_SYSTEM_KEY
                AND IL.SOURCE_SYSTEM_KEY in {source_system_key}
                AND itm.SOURCE_SYSTEM_KEY in {source_system_key}
        group by (case when IL.source_system_key  in (1028) then IL.SOURCE_INBOUND_HEADER_NUMBER else IL.ASN_HEADER_NUMBER end),IL.SOURCE_SYSTEM_KEY 
        )

           ,OrderVendorLineDetail AS (
			select d.UPS_Order_Number, d.Source_System_Key, 
			d.client_sduk,	
			named_struct('VSN',array_sort(collect_set(LD.VENDOR_SERIAL_NUMBER)),
			'VCL',array_sort(collect_set(LD.VENDOR_LOT_NUMBER)),
			'LPN',array_sort(collect_set(LD.LPN_NUMBER)),
			'Designator',array_sort(collect_set(LD.DISPOSITION_VALUE)))  as OrderLineDetail
			  from {fact_order_line_details} LD
              inner join delta d on LD.UPS_Order_Number = d.UPS_Order_Number AND LD.Source_System_Key = d.Source_System_Key
			  and case when LD.SOURCE_SYSTEM_KEY in (1028) then LD.client_sduk = d.client_sduk else true end
			  where LD.is_deleted = 0 
			  --and LD.LineNumber = O.LineNUmber
			AND LD.SOURCE_SYSTEM_KEY in {source_system_key} 
			  group by d.UPS_Order_Number, d.Source_System_Key,
			   d.client_sduk 
			)
            ,PickUpDate AS (
			SELECT ma.UPSOrderNumber
			,MAX(ma.ActivityDate)  as PickUpDate
			,MAX(ma.UTC_ActivityDate)  as UTC_PickUpDate  
			,MAX(ma.TZ_OFFSET_ActivityDate)  as TZ_OFFSET_PickUpDate  
			--FROM {digital_summary_milestone_activity} MA
  			 FROM activity_union MA										--T18.0
            JOIN fact_order_cte fto ON fto.UPS_Order_Number = ma.UPSOrderNumber 
            WHERE MA.SourceSystemKey in (1011,1024,1025) 
            AND MA.SOURCESYSTEMKEY in {source_system_key}
            and MA.is_deleted = 0 and MA.ActivityDate between case when date('{hwm}') = '1900-01-01' then current_date else date('{hwm}') end - {days_back}
            and case when date('{hwm}') = '1900-01-01' then current_date else date('{hwm}') end + {days_back} 
			and MA.ActivityCode in('AM','AF','CP','Pickup Scan','Arrive Shipper','Depart Shipper')
			group by ma.UPSOrderNumber
			)
            
            ,total_charge AS (
                SELECT  RC.UPS_ORDER_NUMBER,
                        RC.SOURCE_SYSTEM_KEY,
                        SUM(try_cast(RC.CHARGE AS DECIMAL(10, 2))) AS totalCharge,
                        RC.CURRENCY_CODE,
                        RC.CHARGE_LEVEL
                FROM {fact_transportation_rates_charges} RC
                INNER JOIN fact_order_cte FTO ON RC.is_deleted = 0 
                AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = RC.UPS_ORDER_NUMBER				 
                AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = RC.SOURCE_SYSTEM_KEY
                group by RC.UPS_ORDER_NUMBER,
                        RC.SOURCE_SYSTEM_KEY,
                        RC.CURRENCY_CODE,
                        RC.CHARGE_LEVEL
            )
            ,financial_total_charge AS (
            SELECT FTO.UPS_ORDER_NUMBER,
            FTO.SOURCE_SYSTEM_KEY,
            FTO.client_sduk,
            max(FTO.totalcurrency) as totalcurrency,
            sum(FTO.TotalCustomerCharge) as TotalCustomerCharge,
            max(try_cast(T.SHIPMENT_QUANTITY AS DECIMAL(10,2))) ShipmentQnty ,  -- c10.0
            collect_list(NAMED_STRUCT(
                'ChargeDescription', ChargeDetails.ChargeDescription,
                'NetCharge', ChargeDetails.NetCharge,
                'ChargeCurrency', ChargeDetails.ChargeCurrency,
                'InvoiceDateTime', ChargeDetails.InvoiceDateTime,
                'BilledWeight', T.BilledWeight
                
            )) as ChargeDetails,    --c10.0
            max(FTO.invoiceDateTime) as invoiceDateTime,  -- c10.0
            max(FTO.UTC_invoiceDateTime) as UTC_invoiceDateTime,   --c10.0
            max(FTO.TZ_OFFSET_InvoiceDateTime) as TZ_OFFSET_InvoiceDateTime   -- c10.0
            FROM
            (
              SELECT O.UPS_ORDER_NUMBER
              ,O.SOURCE_SYSTEM_KEY
              ,O.client_sduk --T2.6
              ,SUM(try_cast(P.CHARGE AS DECIMAL(10, 2))) as TotalCustomerCharge 
              ,max(P.CURRENCY_CODE) AS totalcurrency
              ,named_struct('ChargeDescription',upper(P.CHARGE_DESCRIPTION),
				                    'NetCharge',sum(try_cast(P.CHARGE as decimal(10,2))),
                            'ChargeCurrency' ,upper(P.CURRENCY_CODE),
                            'InvoiceDateTime',o.invoiceDateTime
                           ) as ChargeDetails       -- c10.0
              ,o.invoiceDateTime   -- c10.0
              ,o.UTC_invoiceDateTime   -- c10.0
              ,o.TZ_OFFSET_InvoiceDateTime   -- c10.0
			        FROM fact_order_cte O
              JOIN {fact_transportation} ST ON ST.is_deleted = 0
                AND CASE WHEN IS_INBOUND in (2,1) THEN O.UPS_ORDER_NUMBER ELSE O.UPS_TRANSPORT_ORDER_NUMBER END = ST.UPS_ORDER_NUMBER   
                AND CASE WHEN IS_INBOUND IN (2,1) THEN O.SOURCE_SYSTEM_KEY ELSE O.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = ST.SOURCE_SYSTEM_KEY	--T8.0
				      and case when O.SOURCE_SYSTEM_KEY in ( 1028) then O.TRANSPORT_CLIENT_SDUK = ST.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0 -- c10.0
				      --AND ST.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1	--T8.0
              JOIN {fact_transportation_rates_charges} P on 
                    P.UPS_ORDER_NUMBER = ST.UPS_ORDER_NUMBER and P.SOURCE_SYSTEM_KEY=ST.SOURCE_SYSTEM_KEY AND P.CHARGE_LEVEL = 'CUSTOMER_RATES'  
					    and case when P.SOURCE_SYSTEM_KEY in (1028) then P.client_sduk = ST.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
				      --AND P.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1		--T8.0
			        WHERE O.SOURCE_ORDER_STATUS<>'Cancelled' 
                   and p.is_deleted = 0 
			        GROUP BY O.UPS_ORDER_NUMBER
                    ,O.SOURCE_SYSTEM_KEY
					,O.client_sduk --T2.6
					,upper(P.CHARGE_DESCRIPTION)  -- c10.0
                    ,upper(P.CURRENCY_CODE)  -- c10.0
                    ,O.invoiceDateTime   -- c10.0
                    ,O.UTC_invoiceDateTime   -- c10.0
                    ,O.TZ_OFFSET_InvoiceDateTime   -- c10.0
			        ) FTO
           
                    JOIN 
                    (
                        select UPSORderNumber, SourceSystemKey,client_sduk,
                        SUM(TRY_CAST(SHIPMENT_QUANTITY AS DECIMAL(10,2))) AS SHIPMENT_QUANTITY, 
                            SUM(TRY_CAST(BilledWeight AS DECIMAL(10,2))) AS BilledWeight
                                                   
                  from order_tracking
                        group by UPSORderNumber, SourceSystemKey, client_sduk
                    ) T
			        ON FTO.UPS_ORDER_NUMBER=T.UPSORDERNUMBER and FTO.SOURCE_SYSTEM_KEY=T.SourceSystemKey  --and T.is_deleted = 0   
			        and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = T.client_sduk else true end
              group by
              FTO.UPS_ORDER_NUMBER,
              FTO.SOURCE_SYSTEM_KEY,
              FTO.client_sduk
            )  
               
            ,Optoro_warehouse_id as
			(
			select FTO.Source_System_Key,FTO.OPTORO_SKU,collect_set(FTO.warehosue_WAREHOUSE_CODE) as Optoro_warehouseidArray 
   			from fact_order_cte FTO 
			where FTO.SOURCE_SYSTEM_KEY=1031 
			group by FTO.Source_System_Key,FTO.OPTORO_SKU
			)        
			----------c7.0 start--------------
            ,detailwipactivity as 
			(
       			select AccountId, UPSOrderNumber,DP_SERVICELINE_KEY,SourceSystemKey,client_sduk
            ,sort_array(collect_list(named_struct('MilestoneName',MilestoneName,'wip_activityName', wip_activityName,'ActivityCode',ActivityCode,
            'ActivityName',ActivityName,'ActivityDate',ActivityDate,'UTCActivityDate',UTC_ActivityDate))) 
				AS DetailWipActivity
				,MAX(CASE WHEN lower(wip_activityName) = 'shipped' THEN ActivityDate ELSE NULL END) AS ShippedDate					--T17.0
				,MAX(CASE WHEN lower(wip_activityName) = 'shipped' THEN UTC_ActivityDate ELSE NULL END) AS UTC_ShippedDate			--T17.0
    			,MAX(CASE WHEN lower(wip_activityName) = 'shipped' THEN TZ_OFFSET_ActivityDate ELSE NULL END) AS TZ_OFFSET_ShippedDate			  --T17.0
				From 
				(
					select FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId, FTO.UPS_Order_Number UPSOrderNumber, FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY, FTO.Source_System_Key sourcesystemkey,FTO.client_sduk,WA.MilestoneName, WA.wip_activityName, mA.ActivityCode,MA.ActivityName, MA.ActivityDate, MA.UTC_ActivityDate, MA.TZ_OFFSET_ActivityDate
            FROM fact_order_cte FTO 
            --inner join {digital_summary_milestone_activity} MA on FTO.UPS_ORDER_NUMBER = MA.UPSORDERNUMBER and FTO.SOURCE_SYSTEM_KEY=MA.SOURCESYSTEMKEY
            inner join activity_union MA on FTO.UPS_ORDER_NUMBER = MA.UPSORDERNUMBER and FTO.SOURCE_SYSTEM_KEY=MA.SOURCESYSTEMKEY --T18.0
            inner join {wh_wip_mapping_activity} WA ON MA.ActivityName = WA.ActivityName         
            where 
            case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = MA.client_sduk else true end 
            AND FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber AND FTO.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
            AND  ma.ActivityName = wa.ActivityName AND  WA.ActivityCode = MA.ActivityCode          
            AND WA.SOURCE_SYSTEM_KEY = MA.SourceSystemKey         
            AND WA.MilestoneName = MA.MilestoneName  AND MA.is_deleted = 0 AND FTO.IS_INBOUND = 0 AND MA.IS_INBOUND = 0 AND FTO.is_deleted = 0
            )  
            Group by AccountId, UPSOrderNumber, DP_SERVICELINE_KEY, SourceSystemKey,client_sduk
			)
            ----------c7.0 End--------------   



SELECT distinct md5(concat_ws(',', FTO.SOURCE_SYSTEM_KEY, FTO.UPS_ORDER_NUMBER, FTO.ORDER_SDUK, FTO.CLIENT_SDUK)) AS id
	,FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
	,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
	,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
	,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
	,FTO.UPS_ORDER_NUMBER UPSOrderNumber
	,FTO.UPS_ORDER_NUMBER shipmentNumber
	,FTO.CUSTOMER_ORDER_NUMBER OrderNumber_old
	,FTO.CUSTOMER_ORDER_NUMBER referenceNumber
    ,CASE WHEN  FTO.UPS_PREMIER_CATEGORY = 'PRG' then 'GOLD' 
          when  FTO.UPS_PREMIER_CATEGORY = 'PRS' then 'SILVER'
          when  FTO.UPS_PREMIER_CATEGORY = 'PRP' then 'PLATINUM'          
          END as upsPremierCategory  
	,FTO.REFERENCE_ORDER_NUMBER ReferenceOrder
	,FTO.CUSTOMER_PO_NUMBER CustomerPO
	,FTO.CUSTOMER_PO_NUMBER customerPONumber
  ,nvl(FTO.UPS_PREMIER_CATEGORY,'SmallPackOnly') as Nvl_upsPremierCategory 
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') DateTimeReceived
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE as decimal(4,2)) TZ_OFFSET_DateTimeReceived 
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd') ShipmentCreationDate
	,date_format(FTO.UTC_ORDER_PLACED_DATE, 'yyyy-MM-dd') UTC_ShipmentCreationDate  
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE as decimal(4,2)) TZ_OFFSET_ShipmentCreationDate  
	,try_cast(FTO.UTC_ORDER_PLACED_DATE as timestamp) as UTC_DateTimeReceived
	,FTO.ORDER_LATEST_ACTIVITY_DATE LatestStatusDate
	,try_cast(FTO.UTC_ORDER_LATEST_ACTIVITY_DATE as timestamp) as UTC_LatestStatusDate
	,try_cast(FTO.TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE as decimal(4,2)) as TZ_OFFSET_LatestStatusDate  
	,FTO.ORDER_CANCELLED_FLAG OrderCancelledFlag
	,case when FTO.ORDER_PLACED_DATE is null or FTO.rn > 1 then 1 else FTO.is_deleted end as is_deleted 
	,FTO.ORDER_CANCELLED_DATE DateTimeCancelled_old
	,date_format(FTO.ORDER_CANCELLED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentCanceledDateTime
	,date_format(FTO.UTC_ORDER_CANCELLED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentCanceledDateTime 
	,try_cast(FTO.TZ_OFFSET_ORDER_CANCELLED_DATE as decimal(4,2)) AS TZ_OFFSET_shipmentCanceledDateTime 
	,try_cast(FTO.UTC_ORDER_CANCELLED_DATE as timestamp) as UTC_DateTimeCancelled
	,date_format(dwa.ShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') DateTimeShipped	--T17.0
	,try_cast(dwa.TZ_OFFSET_ShippedDate as decimal(4,2)) TZ_OFFSET_DateTimeShipped --c19.0
	,date_format(dwa.ShippedDate, 'yyyy-MM-dd') AS ShipmentShippedDate --T17.0
	,date_format(dwa.UTC_ShippedDate, 'yyyy-MM-dd') AS UTC_ShipmentShippedDate  --c19.0	--T17.0
	,try_cast(dwa.TZ_OFFSET_ShippedDate as decimal(4,2)) AS TZ_OFFSET_ShipmentShippedDate  --c19.0
	,try_cast(dwa.UTC_ShippedDate as timestamp) UTC_DateTimeShipped --T17.0
	,try_cast(NULL AS string) AS RouteCode
	,try_cast(NULL AS string) AS ClientOrderType
	,try_cast(NULL AS string) AS CancelledReasonCode
	,try_cast(NULL AS string) shipmentCanceledReason
	,try_cast(NULL AS string) AS LogiNext_OrderFlag
	,try_cast(NULL AS string) AS LogiNext_OrderCurrentSegment
	,NVL(FTO.OrderStatusName, FTO.SOURCE_ORDER_STATUS) OrderStatusName
	,NVL(FTO.OrderStatusName, FTO.SOURCE_ORDER_STATUS) inventoryShipmentStatus
	,CASE    
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
		ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
		END ServiceLevel
	,CASE   
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
		ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
		END shipmentServiceLevel
	,CASE 
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN FTO.local_CARRIERNAME
		ELSE FTO.CARRIER_CARRIER_NAME
		END Carrier
	,CASE    
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN FTO.local_CARRIERNAME
		ELSE FTO.CARRIER_CARRIER_NAME
		END shipmentCarrier
	,CASE 
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
		ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
		END ServiceLevelCode
	,CASE     
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
		ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
		END shipmentServiceLevelCode
	,CASE 
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN FTO.local_CARRIERNAME
		ELSE FTO.CARRIER_CARRIER_CODE
		END CarrierCode
	,CASE 
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN FTO.local_CARRIERNAME
		ELSE FTO.CARRIER_CARRIER_CODE
		END shipmentCarrierCode
	,FTO.DESTINATION_LOCATION_NAME ConsigneeName
	,CASE 
		WHEN FTO.IS_INBOUND
        IN (
				1
				,2
        ,3	
				)
			THEN FTO.origin_ADDRESS_LINE_1
		ELSE FTO.warehosue_ADDRESS_LINE_1
		END OriginAddress1
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				) 
			THEN FTO.origin_ADDRESS_LINE_1
		ELSE FTO.warehosue_ADDRESS_LINE_1
		END shipmentOrigin_addressLine1
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				)
			THEN FTO.origin_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END OriginAddress2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				)
			THEN FTO.origin_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END shipmentOrigin_addressLine2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				) 
			THEN FTO.origin_CITY
		ELSE FTO.warehosue_CITY
		END OriginCity
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				) 
			THEN FTO.origin_CITY
		ELSE FTO.warehosue_CITY
		END shipmentOrigin_city
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				)
			THEN FTO.origin_PROVINCE
		ELSE FTO.warehosue_PROVINCE
		END OriginProvince
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				) 
			THEN FTO.origin_PROVINCE
		ELSE FTO.warehosue_PROVINCE
		END shipmentOrigin_stateProvince
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				)
			THEN FTO.origin_POSTAL_CODE
		ELSE FTO.warehosue_POSTAL_CODE
		END OriginPostalCode
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				) 
			THEN FTO.origin_POSTAL_CODE
		ELSE FTO.warehosue_POSTAL_CODE
		END shipmentOrigin_postalCode
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				)
			THEN FTO.origin_COUNTRY
		ELSE FTO.warehosue_COUNTRY
		END OriginCountry
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
        ,3	
				) 
			THEN FTO.origin_COUNTRY
		ELSE FTO.warehosue_COUNTRY
		END shipmentOrigin_country
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
        ,3	
				) 
			THEN FTO.DESTINATION_ADDRESS_LINE_1
		ELSE FTO.warehosue_ADDRESS_LINE_1
		END DestinationAddress1
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
        ,3	
				,5  
				) 
			THEN FTO.DESTINATION_ADDRESS_LINE_1
		ELSE FTO.warehosue_ADDRESS_LINE_1
		END shipmentDestination_addressLine1
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
        ,3	
				) 
			THEN FTO.DESTINATION_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END DestinationAddress2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	
				,5  
				) 
			THEN FTO.DESTINATION_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END shipmentDestination_addressLine2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	
				) 
			THEN FTO.DESTINATION_CITY
		ELSE FTO.warehosue_CITY
		END DestinationCity
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	
				,5 
				) 
			THEN FTO.DESTINATION_CITY
		ELSE FTO.warehosue_CITY
		END shipmentDestination_city
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	
				) 
			THEN FTO.DESTINATION_PROVINCE
		ELSE FTO.warehosue_PROVINCE
		END DestinationProvince
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	
				,5  
				) 
			THEN FTO.DESTINATION_PROVINCE
		ELSE FTO.warehosue_PROVINCE
		END shipmentDestination_stateProvince
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	
				) 
			THEN FTO.DESTINATION_POSTAL_CODE
		ELSE FTO.warehosue_POSTAL_CODE
		END DestinationPostalcode
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	
				,5  
				) 
			THEN FTO.DESTINATION_POSTAL_CODE
		ELSE FTO.warehosue_POSTAL_CODE
		END shipmentDestination_postalCode
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	
				) 
			THEN FTO.DESTINATION_COUNTRY
		ELSE FTO.warehosue_COUNTRY
		END DestinationCountry
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	
				,5  
				) 
			THEN FTO.DESTINATION_COUNTRY
		ELSE FTO.warehosue_COUNTRY
		END shipmentDestination_country
	,FTO.SOURCE_ORDER_SUB_TYPE OrderType_old
	,FTO.SOURCE_ORDER_SUB_TYPE shipmentDescription 
	,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
	,FTO.SOURCE_SYSTEM_NAME SourceSystemName
	,FTO.SHIPMENT_COUNT ShipmentCount
	,STO_ORDER_COUNT IsSTO
	,'' TrackingNo 
	,try_cast(NULL AS string) AS ORDER_REF_1_LABEL
	,FTOR.ORDER_REF_1_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_2_LABEL
	,FTOR.ORDER_REF_2_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_3_LABEL
	,FTOR.ORDER_REF_3_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_4_LABEL
	,FTOR.ORDER_REF_4_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_5_LABEL
	,FTOR.ORDER_REF_5_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_6_LABEL
	,FTOR.ORDER_REF_6_VALUE AS ORDER_REF_6_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_7_LABEL
	,FTOR.ORDER_REF_7_VALUE AS ORDER_REF_7_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_8_LABEL
	,FTOR.ORDER_REF_8_VALUE AS ORDER_REF_8_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_9_LABEL
	,FTOR.ORDER_REF_9_VALUE AS ORDER_REF_9_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_10_LABEL
	,FTOR.ORDER_REF_10_VALUE AS ORDER_REF_10_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_11_LABEL
	,FTOR.ORDER_REF_11_VALUE AS ORDER_REF_11_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_12_LABEL
	,FTOR.ORDER_REF_12_VALUE AS ORDER_REF_12_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_13_LABEL
	,FTOR.ORDER_REF_13_VALUE AS ORDER_REF_13_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_14_LABEL
	,FTOR.ORDER_REF_14_VALUE AS ORDER_REF_14_VALUE
	,try_cast(NULL AS string) AS ORDER_REF_15_LABEL
	,FTOR.ORDER_REF_15_VALUE AS ORDER_REF_15_VALUE
	,FTOR.ORDER_REF_1_VALUE referenceNumber1
	,FTOR.ORDER_REF_2_VALUE referenceNumber2
	,FTOR.ORDER_REF_3_VALUE referenceNumber3
	,FTOR.ORDER_REF_4_VALUE referenceNumber4
	,FTOR.ORDER_REF_5_VALUE referenceNumber5
	,FTOR.ORDER_REF_6_VALUE referenceNumber6
	,FTOR.ORDER_REF_7_VALUE referenceNumber7
	,FTOR.ORDER_REF_8_VALUE referenceNumber8
	,FTOR.ORDER_REF_9_VALUE referenceNumber9
	,FTOR.ORDER_REF_10_VALUE referenceNumber10
	,FTOR.ORDER_REF_11_VALUE referenceNumber11
	,FTOR.ORDER_REF_12_VALUE referenceNumber12
	,FTOR.ORDER_REF_13_VALUE referenceNumber13
	,FTOR.ORDER_REF_14_VALUE referenceNumber14
	,FTOR.ORDER_REF_15_VALUE referenceNumber15
	,CASE 
		WHEN FTO.TRANS_SOURCE_ORDER_TYPE = 'Transportation'
			THEN 1
		ELSE 0
		END TransOnly
	,CASE 
		WHEN FTO.SOURCE_ORDER_STATE = 'Vendor Assigned'
			AND FTO.ACTUAL_SHIPMENT_DATE IS NULL
			THEN 'InTransit to Pick-up'
		WHEN FTO.ACTUAL_SHIPMENT_DATE IS NOT NULL
			AND FTO.ACTUAL_DELIVERY_DATE IS NULL
			THEN 'InTransit to Delivery'
		WHEN FTO.ACTUAL_DELIVERY_DATE IS NOT NULL
			THEN 'Delivered'
		WHEN FTO.ACTUAL_DELIVERY_DATE > FTO.SCHEDULED_DELIVERY_DATE
			THEN 'Late Deliveries'
		END TransMilestone
	,FTTE.EXCEPTION_REASON ExceptionCode
	,FTTE.EXCEPTION_REASON shipmentPrimaryException
	,FTTE.EXCEPTION_REASON primaryException
	,CASE 
		WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
			THEN NULL 
		ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
		END OriginalScheduledDeliveryDateTime_old
	,try_cast(FTO.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE as timestamp) UTC_OriginalScheduledDeliveryDateTime
	,FTO.SCHEDULED_DELIVERY_DATE ActualScheduledDeliveryDateTime_old
	,try_cast(FTO.UTC_SCHEDULED_DELIVERY_DATE as timestamp) UTC_ActualScheduledDeliveryDateTime
	,FTO.ACTUAL_DELIVERY_DATE ActualDeliveryDate_old
	,try_cast(FTO.UTC_ACTUAL_DELIVERY_DATE as timestamp) UTC_ActualDeliveryDate
	,CASE 
		WHEN FTO.IS_INBOUND = 1
			THEN FTO.SCHEDULED_SHIPMENT_DATE
		ELSE FTO.DONOT_SHIP_BEFORE_DATE
		END AS ScheduleShipmentDate
	,nvl(date_format(try_cast(FTO.DONOT_SHIP_AFTER_DATE AS DATE), 'yyyy-MM-dd'),'') AS MustShipByDate 
 	,try_cast(FTO.UTC_SCHEDULED_SHIPMENT_DATE as timestamp) UTC_ScheduleShipmentDate
	,FTO.ACTUAL_SHIPMENT_DATE ActualShipmentDateTime_orders
	,try_cast(FTO.UTC_ACTUAL_SHIPMENT_DATE as timestamp) UTC_ActualShipmentDateTime
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%'
			THEN FTO.warehosue_BUILDING_CODE
		ELSE FTO.warehosue_WAREHOUSE_CODE
		END AS OrderWarehouse
	,FTO.ORIGIN_COMPANY AS OriginContactName
	,FTO.ORIGIN_COMPANY shipmentOrigin_contactName
	,FTO.LOAD_ID
	,FTO.trans_SOURCE_ORDER_STATUS SOURCE_ORDER_STATUS
	,try_cast(NULL AS string) AS TRANS_MILESTONE
	,try_cast(NULL AS string) transportationMileStone 
	,FTO.CARRIER_MODE AS ServiceMode
	,nvl(FTO.CARRIER_MODE, 'UNASSIGNED') AS ShipmentMode
	,FTO.CARRIER_MODE shipmentService
	,try_cast(FTO.UPS_TRANSPORT_ORDER_NUMBER AS string) AS upsTransportShipmentNumber
	,FTO.IS_INBOUND
	,FTO.SHIPMENT_NOTES
	,FTO.IS_ASN
	,FTO.ttm_TransactionTypeName TransactionTypeName
	,FTO.GFF_SHIPMENT_NUMBER GFF_ShipmentNumber
	,FTO.GFF_SHIPMENT_NUMBER gffShipmentNumber
	,FTO.GFF_SHIPMENT_INSTANCE_NUMBER
	,FTO.GFF_SHIPMENT_INSTANCE_NUMBER GFF_ShipmentInstanceId
	,FTO.GFF_SHIPMENT_INSTANCE_NUMBER gffShipmentInstanceId
	,FTO.FREIGHT_CARRIER_CODE Freight_Carriercode
	,FTO.WAYBILL_AIRBILL_NUM
	,FTO.EQUIPMENT_TYPE EquipmentType_old
	,FTO.ORIGIN_TIME_ZONE AS OriginTimeZone
	,FTO.DESTINATION_TIME_ZONE AS DestinationTimeZone
	,FTO.DESTINATION_LOCATION_CODE AS DestinationLocationCode
	,FTO.ORIGIN_TIME_ZONE AS ShippedDateTimeZone
	,FTO.DESTINATION_TIME_ZONE AS ActualScheduledDeliveryDateTimeZone
	,FTO.ORIGIN_LOCATION_CODE AS OriginLocationCode_old
	,FTO.AUTHORIZER_NAME AS AuthorizerName
	,FTO.DELIVERY_INSTRUCTIONS AS DeliveryInstructions_old
	,FTO.DESTINATION_CONTACT AS DestinationContactName
	,FTO.DESTINATION_CONTACT shipmentDestination_contactName
	,FTO.LOAD_EARLIEST_PICKUP_DATE AS PickUPDateTime
	,date_format(FTO.LOAD_LATEST_PICKUP_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS ScheduledPickUpDateTime
	,date_format(FTO.UTC_LOAD_LATEST_PICKUP_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ScheduledPickUpDateTime  
	,try_cast(FTO.TZ_OFFSET_LOAD_LATEST_PICKUP_DATE as decimal(4,2)) AS TZ_OFFSET_ScheduledPickUpDateTime  
	,FTO.cust_EXT_CUSTOMER_ACCOUNT_NUMBER AS Account_number
	,FTO.IS_MANAGED 
    ,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%'
     THEN nvl(FTO.COLD_CHAIN_INDICATOR, 'N')
     ELSE FTO.COLD_CHAIN_INDICATOR 
     END     AS COLD_CHAIN_INDICATOR 
	,FTO.SHIPMENT_ORDER_NUMBER_FTO AS SHIPMENT_ORDER_NUMBER 
	--,OL.ORDER_LINE_COUNT OrderLineCount --T9.0 Commented
 	,nvl(OL.ORDER_LINE_COUNT,0) OrderLineCount --T9.0
	,OL.SHIPPED_QUANTITY
	,CASE 
		WHEN OL.ShipmentLineCanceledFlag = 'Y'
			THEN 'Y'
		ELSE 'N'
		END AS ShipmentLineCanceledFlag
	,date_format(OL.ShipmentLineCanceledDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS ShipmentLineCanceledDate
	,date_format(OL.UTC_ShipmentLineCanceledDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ShipmentLineCanceledDate  
	,try_cast(OL.TZ_OFFSET_ShipmentLineCanceledDate as decimal(4,2)) AS TZ_OFFSET_ShipmentLineCanceledDate  
	 --,try_cast(ol.SKUQuantity_sum AS BIGINT) AS SKUQuantity_sum --T9.0 Commented
  	,try_cast(nvl(ol.SKUQuantity_sum, 0) AS BIGINT) AS SKUQuantity_sum  --T9.0 	
    ,ML.CurrentMilestoneName CurrentMilestone
	,ML.CurrentMilestoneDate 
	,max_act.ShipmentEstimatedDeliveryDate AS EstimatedDeliveryDateTime_old
	,max_act.ShipmentBookedDate
	,date_format(max_act.ShipmentBookedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentBookedOnDateTime
	,date_format(max_act.UTC_ShipmentBookedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentBookedOnDateTime 
	,try_cast(max_act.TZ_OFFSET_ShipmentBookedDate as decimal(4,2)) AS TZ_OFFSET_shipmentBookedOnDateTime 
	,max_act.ShipmentActualDeliveryDate ActualDeliveryDateTime_old
	,date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS ActualDeliveryDateTime_date
	,date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS UTC_ActualDeliveryDateTime_date  
	,try_cast(max_act.TZ_OFFSET_ShipmentActualDeliveryDate as decimal(4,2)) AS TZ_OFFSET_ActualDeliveryDateTime_date  
	,max_act.ShipmentActualpickupDatetime Actualpickupdatetime
  ,date_format(max_act.UTC_ShipmentActualpickupDatetime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ActualpickupDatetime ---T8.0 newly added sprint 120
  ,try_cast(max_act.TZ_OFFSET_ShipmentActualpickupDatetime as decimal(4,2)) AS TZ_OFFSET_ActualpickupDatetime---T8.0 newly added sprint 120
	,date_format(max_act.actualDeliveryDateTime_Movement, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualDeliveryDateTime_Movement
	,date_format(max_act.UTC_actualDeliveryDateTime_Movement, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualDeliveryDateTime_Movement  
	,try_cast(max_act.TZ_OFFSET_actualDeliveryDateTime_Movement as decimal(4,2)) AS TZ_OFFSET_actualDeliveryDateTime_Movement  
	,CASE 
		WHEN max_act.activity_flag = 1
			THEN date_format(max_act.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS')
		ELSE NULL
		END AS actualDeliveryDateTime_inbound
	 
	,date_format(CASE 
		WHEN max_act.activity_flag = 1
			THEN max_act.UTC_ActivityDate
		ELSE NULL
		END, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualDeliveryDateTime_inbound
	,try_cast(CASE 
		WHEN max_act.activity_flag = 1
			THEN max_act.TZ_OFFSET_ActivityDate
		ELSE NULL
		END  as decimal(4,2)) AS TZ_OFFSET_actualDeliveryDateTime_inbound
   
	,date_format(max_act.estimatedDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS estimatedDeliveryDateTime_inbound
	,date_format(max_act.UTC_estimatedDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_estimatedDeliveryDateTime_inbound 
	,try_cast(max_act.TZ_OFFSET_estimatedDeliveryDateTime as decimal(4,2)) AS TZ_OFFSET_estimatedDeliveryDateTime_inbound 
	,date_format(max_act.claimClosureDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS claimClosureDateTime
	,date_format(max_act.UTC_claimClosureDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_claimClosureDateTime  
	,try_cast(max_act.TZ_OFFSET_claimClosureDateTime as decimal(4,2)) AS TZ_OFFSET_claimClosureDateTime  
	,max_act.claimStatus
	,max_act.ActivityCodeDelivery_status AS ActivityCodeDelivery_status
	,date_format(max_act.m1_ActualDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS m1_ActualDeliveryDateTime
	,date_format(max_act.UTC_m1_ActualDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_m1_ActualDeliveryDateTime  
	,try_cast(max_act.TZ_OFFSET_m1_ActualDeliveryDateTime as decimal(4,2)) AS TZ_OFFSET_m1_ActualDeliveryDateTime  
	,date_format(max_act.ma_shipmentEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_shipmentEstimatedDateTime
	 
	,date_format(max_act.UTC_ma_shipmentEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_shipmentEstimatedDateTime
	,try_cast(max_act.TZ_OFFSET_ma_shipmentEstimatedDateTime as decimal(4,2)) AS TZ_OFFSET_ma_shipmentEstimatedDateTime
	 
	,CASE 
		WHEN ma_ShipmentDeliveryDate_flag = 1
			THEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd')
		ELSE NULL
		END AS ShipmentDeliveryDate
	
	,CASE 
		WHEN ma_ShipmentDeliveryDate_flag = 1
			THEN date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd')
		ELSE NULL
		END AS UTC_ShipmentDeliveryDate
	,CASE 
		WHEN ma_ShipmentDeliveryDate_flag = 1
			THEN try_cast(max_act.TZ_OFFSET_ShipmentActualDeliveryDate as decimal(4,2))
		ELSE NULL
		END AS TZ_OFFSET_ShipmentDeliveryDate
	 
	,date_format(max_act.ma_shipmentReceivedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentReceivedDate
	,date_format(max_act.UTC_ma_shipmentReceivedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentReceivedDate   
	,try_cast(max_act.TZ_OFFSET_ma_shipmentReceivedDate as decimal(4,2)) AS TZ_OFFSET_shipmentReceivedDate  
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_1
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_1 
	,try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_1 	
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_2
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_2  
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_2  
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_3
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_3  
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_3  
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_4
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_4  
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_4  
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_2
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_2  
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_2  
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_1
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_1  
	,try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_1  
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_3
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_3  
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_3  
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_4
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_4  
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_4  
	,array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd'), '')) AS ma_ActivityDate_list
	
	,array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd'), '')) AS UTC_ma_ActivityDate_list
	,array(try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end as decimal(4,2)), try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end as decimal(4,2))) AS TZ_OFFSET_ma_ActivityDate_list
	
	,CASE 
		WHEN nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS ma_ActivityDate_list_distinct
	
	,CASE 
		WHEN nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS UTC_ma_ActivityDate_list_distinct
	,CASE 
		WHEN nvl(try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end as decimal(4,2)), '') = nvl(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end as decimal(4,2)), '')
			THEN array(try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end as decimal(4,2)))
		ELSE array(try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end as decimal(4,2)), try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end as decimal(4,2)))
		END AS TZ_OFFSET_ma_ActivityDate_list_distinct
	 
	,array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd'), '')) AS in_ma_ActivityDate_list
	
	,array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd'), '')) AS UTC_in_ma_ActivityDate_list
	,array(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)), try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2))) AS TZ_OFFSET_in_ma_ActivityDate_list
	 
	,CASE 
		WHEN nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS in_ma_ActivityDate_list_distinct  
	 
	,CASE 
		WHEN nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS UTC_in_ma_ActivityDate_list_distinct
	,CASE 
		WHEN nvl(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)), '') = nvl(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2)), '')
			THEN array(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)))
		ELSE array(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)), try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2)))
		END AS TZ_OFFSET_in_ma_ActivityDate_list_distinct
	
	,date_format(case when fto.source_system_key = 1013 then FTO.ORDER_COMPLETION_TIME else max_act.proof_of_delivery_date_time end, 'yyyy-MM-dd HH:mm:ss.SSS') as proof_of_delivery_date_time 
	,date_format(case when fto.source_system_key = 1013 then FTO.UTC_ORDER_COMPLETION_TIME else max_act.UTC_proof_of_delivery_date_time end, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_proof_of_delivery_date_time  
	,try_cast(case when fto.source_system_key = 1013 then FTO.TZ_OFFSET_ORDER_COMPLETION_TIME else max_act.TZ_OFFSET_proof_of_delivery_date_time end as decimal(4,2)) as TZ_OFFSET_proof_of_delivery_date_time  
	,max_act.activity_Movement_flag
	,max_act.claimStatus_movement 
 ----deliveryStatus
,CASE
  WHEN FTO.is_inbound = 0 THEN CASE
    WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%'
    and ML.CurrentMilestoneNAME in ('UNLOADING BEGIN', 'DELIVERED') THEN CASE
      WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) THEN 'LATE'
      WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
      OR (
        try_cast(max_act.ShipmentActualDeliveryDate AS DATE) IS NULL
        OR try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) IS NULL
      ) THEN 'ONTIME'
    END
    ELSE try_cast(NULL AS string)
  END
  ELSE CASE
    WHEN FTO.is_inbound = 1
    and FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%' THEN CASE
      WHEN try_cast(
        CASE
          WHEN ma_ShipmentDeliveryDate_flag = 1 THEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd')
          ELSE NULL
        END AS DATE
      ) > try_cast(FTO.LoadLatestDeliveryDate AS DATE) THEN 'LATE'
      WHEN try_cast(
        CASE
          WHEN ma_ShipmentDeliveryDate_flag = 1 THEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd')
          ELSE NULL
        END AS DATE
      ) <= try_cast(FTO.LoadLatestDeliveryDate AS DATE) THEN 'ONTIME'
      WHEN try_cast(FTO.LoadLatestDeliveryDate AS DATE) IS NULL
      or try_cast(FTO.SCHEDULED_DELIVERY_DATE AS DATE) IS NULL THEN 'ONTIME'
    END
    ELSE try_cast(NULL AS string)
  END
END AS deliveryStatus 
----deliveryStatus_movement
	,CASE
    WHEN (
      FTO.SECTOR <> 'HC'
      OR FTO.SECTOR IS NULL
    )
    and (
      FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%'
      OR FTO.SOURCE_SYSTEM_KEY = 1011
    ) THEN CASE
      WHEN nvl(
        FTO.LoadLatestDeliveryDate,
        FTO.SCHEDULED_DELIVERY_DATE
      ) IS NULL THEN 'ONTIME'
      ELSE CASE
        WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.LoadLatestDeliveryDate AS DATE) THEN 'LATE'
        WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.LoadLatestDeliveryDate AS DATE) THEN 'ONTIME'
      END
    END
    ELSE try_cast(NULL AS string)
  END AS deliveryStatus_movement
	,try_cast(NULL AS string) as deliveryStatus_inbound
	--deliveryStatus_managed
	,CASE
    WHEN (
      FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%'
      AND FTO.IS_INBOUND in (0, 2, 3)
    ) THEN CASE
      WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > CAST (
        (
          CASE
            WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011) THEN NULL
            ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
          END
        ) AS DATE
      ) THEN 'LATE'
      WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(
        (
          CASE
            WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011) THEN NULL
            ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
          END
        ) AS DATE
      )
      OR (
        try_cast(max_act.ShipmentActualDeliveryDate AS DATE) IS NULL
        OR try_cast(
          (
            CASE
              WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011) THEN NULL
              ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
            END
          ) AS DATE
        ) IS NULL
      ) THEN 'ONTIME'
    END
    ELSE CASE
      WHEN (
        FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%'
        AND FTO.IS_INBOUND in (1)
      ) THEN CASE
        WHEN try_cast(
          CASE
            WHEN ma_ShipmentDeliveryDate_flag = 1 THEN max_act.ShipmentActualDeliveryDate
            ELSE NULL
          END AS DATE
        ) > try_cast(
          (
            CASE
              WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011) THEN NULL
              ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
            END
          ) AS DATE
        ) THEN 'LATE'
        WHEN try_cast(
          CASE
            WHEN ma_ShipmentDeliveryDate_flag = 1 THEN max_act.ShipmentActualDeliveryDate
            ELSE NULL
          END AS DATE
        ) <= try_cast(
          (
            CASE
              WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011) THEN NULL
              ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
            END
          ) AS DATE
        )
        OR (
          try_cast(
            CASE
              WHEN ma_ShipmentDeliveryDate_flag = 1 THEN max_act.ShipmentActualDeliveryDate
              ELSE NULL
            END AS DATE
          ) IS NULL
          OR try_cast(
            (
              CASE
                WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011) THEN NULL
                ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
              END
            ) AS DATE
          ) IS NULL
        ) THEN 'ONTIME'
        ELSE try_cast(NULL AS string)
      END
      ELSE try_cast(NULL AS string)
    END
  END AS deliveryStatus_managed

,origin_location.ACTIVITY_NOTES originScanLocation    
	,MA.ACTIVITY_NOTES AS lastKnownLocation 
	,LLD.ACTIVITY_NOTES AS lastKnownLocationMovement 
	,SUR.shipunit_reference AS shipment_referenceType 
	,sir.shipitem_reference AS transportation_referenceType 
    ,date_format(pdate.PickUpDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS PickUpDate
	,date_format(pdate.UTC_PickUpDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_PickUpDate 
	,try_cast(pdate.TZ_OFFSET_PickUpDate as decimal(4,2)) AS TZ_OFFSET_PickUpDate 
	,tic.totalCharge  totalInvoiceCharge 
	,tic.CURRENCY_CODE totalInvoiceChargeCurrency 
	,CASE WHEN FTO.IS_INBOUND = 0 and (cg.totalCharge is null or cg.totalCharge = 0) THEN nvl(ftc.TotalCustomerCharge,0) ELSE nvl(cg.totalCharge,0) END totalCharge
    ,CASE WHEN FTO.IS_INBOUND = 0 and (cg.totalCharge is null or cg.totalCharge = 0) THEN nvl(ftc.TotalCustomerCharge,0) ELSE nvl(cg.totalCharge,0) END * nvl(t.CarrierShipmentCount,1) totalChargeMovement  
    ,CASE WHEN FTO.IS_INBOUND = 0 and (cg.totalCharge is null or cg.totalCharge = 0) THEN nvl(ftc.totalcurrency,'') ELSE cg.CURRENCY_CODE END  totalChargeCurrency
    ,nvl(ftc.TotalCustomerCharge,0) TotalCustomerCharge_financial
    ,nvl(ftc.totalcurrency,'') totalcurency_financial
    ,nvl(ftc.ShipmentQnty,0) ShipmentQnty
	,ftc.ChargeDetails   -- c10.0 
    ,ftc.invoiceDateTime   -- c10.0 
    ,ftc.UTC_invoiceDateTime   -- c10.0
    ,ftc.TZ_OFFSET_InvoiceDateTime    -- c10.0
    ,t.BilledWeightUOM  -- c10.0
    ,TRY_CAST(t.BilledWeight AS DECIMAL(10,2)) as  BilledWeight -- c10.0
    ,case when ftc.UPS_ORDER_NUMBER is null then 0 else 1 end financial_flag
	,inb_line.TransportOrderNumber as TransportOrderNumber   
	,inb_line_sil.inbound_shipment_listing inbound_shipment_listing 
	,inb_line_sil.inbound_line_count
	,inb_line_sil.inbound_ShippedQuantity_sum
	,inb_line_sil.inbound_cases_sum
	,t.TRACKING_NUMBER_LIST AS carrierShipmentNumber
	,concat_ws(',', array_remove(t.TRACKING_NUMBER_LIST,'')) AS Track_num
	,t.tracking AS TrackingNumber 
	,FTO.Is_Semi_Orchestrated									--T18.0
	,e.exception_list1 AS exception
	,e.exception_list2 AS exception2
	,e.exception_list3 AS exception_list
	,array_size(e.exception_list1) AS Exception_count 
	,e.normalized_exceptionReason  --c8.0
    ,e.normalized_exceptionType    --c8.0
    ,date_format(e.normalized_exceptionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') as normalized_exceptionDateTime  --c8.0
	,dm.DetailMilestone AS DetailMilestone 
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.SCHEDULED_SHIPMENT_DATE
			ELSE FTO.DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualShipmentDateTime
	 
	,try_cast(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE
			END as decimal(4,2)) AS TZ_OFFSET_actualShipmentDateTime
    
	,date_format(FTO.ACTUAL_SHIPMENT_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualShipmentDateTime_main
	,date_format(FTO.UTC_ACTUAL_SHIPMENT_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualShipmentDateTime_main  
	,try_cast(FTO.TZ_OFFSET_ACTUAL_SHIPMENT_DATE as decimal(4,2)) AS TZ_OFFSET_actualShipmentDateTime_main  
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentCreateOnDateTime
	,date_format(FTO.UTC_ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentCreateOnDateTime  
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE as decimal(4,2)) AS TZ_OFFSET_shipmentCreateOnDateTime  
    ,date_format(CASE WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%'
    				THEN FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE END
            	 , 'yyyy-MM-dd HH:mm:ss.SSS') originalScheduledDeliveryDateTime     
	 
    ,try_cast(CASE WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' 
            THEN FTO.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE END as decimal(4,2)
            ) TZ_OFFSET_originalScheduledDeliveryDateTime
    
	,date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualDeliveryDateTime
	,date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualDeliveryDateTime 
	,try_cast(max_act.TZ_OFFSET_ShipmentActualDeliveryDate as decimal(4,2)) AS TZ_OFFSET_actualDeliveryDateTime  
	,date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS ShipmentDeliveryDate_movement
	,date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS UTC_ShipmentDeliveryDate_movement  
	,try_cast(max_act.TZ_OFFSET_ShipmentActualDeliveryDate as decimal(4,2)) AS TZ_OFFSET_ShipmentDeliveryDate_movement  
	,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY warehouseId
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%'
			THEN FTO.warehosue_BUILDING_CODE
		ELSE FTO.warehosue_WAREHOUSE_CODE
		END warehouseCode
	,ML.CurrentMilestoneName milestoneStatus
	,date_format(max_act.ShipmentEstimatedDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS estimatedDeliveryDateTime	
	,date_format( max_act.UTC_ShipmentEstimatedDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_estimatedDeliveryDateTime
	,try_cast(max_act.TZ_OFFSET_ShipmentEstimatedDeliveryDate as decimal(4,2)) AS TZ_OFFSET_estimatedDeliveryDateTime   
	,FTO.ORIGIN_TIME_ZONE AS shipmentCreateOnDateTimeZone
	,FTO.DESTINATION_TIME_ZONE AS originalScheduledDeliveryDateTimeZone
	,date_format(dwa.ShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shippedDateTime	--T17.0
	,date_format(dwa.UTC_ShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shippedDateTime  --c19.0	--T17.0
	,try_cast(dwa.TZ_OFFSET_ShippedDate as decimal(4,2)) AS TZ_OFFSET_shippedDateTime  --c19.0
	,FTO.LOAD_ID AS LoadID
	,FTO.DESTINATION_LOCATION_CODE AS shipmentDestination_locationCode
	,FTO.cust_GLD_ACCOUNT_MAPPED_KEY AS dpProductLineKey
	,FTO.cust_EXT_CUSTOMER_ACCOUNT_NUMBER AS Accountnumber
	,CASE  
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
		ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
		END AS isShipmentServiceLevelResultSet
    
	,CC.IS_TEMPERATURE AS isTemperatureTracked
	,CC.IS_TEMPERATURE
	,CC.STATUSDETAILTYPE
    ,NVL(CC.TemperatureValue, CC.TemperatureInCelsius) AS latestTemperature
	,CC.TemperatureDateTime AS temperatureDateTime
	,try_cast(CC.UTC_TemperatureDateTime as timestamp) AS UTC_temperatureDateTime  
	,try_cast(CC.TZ_OFFSET_TemperatureDateTime as decimal(4,2)) AS TZ_OFFSET_temperatureDateTime  
    ,CC.TemperatureCity AS temperatureCity
    ,CC.TemperatureState AS temperatureState
    ,CC.TemperatureCountry AS temperatureCountry
    ,CC.TemperatureInCelsius AS latestTemperatureInCelsius
    ,CC.TemperatureInFahrenheit As latestTemperatureInFahrenheit
    ,claim_type.REFERENCE_VALUE AS claimType
    ,'' AS claimAmountCurrency
    ,claim_amt.REFERENCE_VALUE AS claimAmount
    ,claim_dt.REFERENCE_VALUE AS claimFilingDateTime
    ,claim_paid.REFERENCE_VALUE AS claimAmountPaid
	,'' AS claimAmountPaidCurrency
    ,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%' THEN man.Activity_name_LIST  
          ELSE null END AS WIP_ActivityName   
	,NVL(man.CurrentWIPActivityName, '') as CurrentWIPActivityName			--T17.0
    ,NVL(man.CurrentWIPActivityType, '') as CurrentWIPActivityType			--T17.0
	,to_date(dwa.ShippedDate) as ActualShippedDate								--T17.0
	,dwa.ShippedDate as ActualShippedDateTime									--T17.0
	,in_man.in_Activity_name_LIST AS in_WIP_ActivityName
	,'shipmentCanceledBy' shipmentCanceledBy
	,FTO.UPS_ORDER_NUMBER upsShipmentNumber
	,FTO.CUSTOMER_ORDER_NUMBER clientShipmentNumber
	,FTO.CUSTOMER_ORDER_NUMBER AS orderNumber
	,try_cast(NULL AS STRING) AS LineNumber
	,try_cast(NULL AS STRING) AS shipmentLineCanceledDateTime
	,try_cast(NULL AS TIMESTAMP) AS UTC_shipmentLineCanceledDateTime  
	,try_cast(NULL AS decimal(4,2)) AS TZ_OFFSET_shipmentLineCanceledDateTime   
	,try_cast(NULL AS STRING) AS shipmentLineCanceledBy
	,try_cast(NULL AS STRING) AS shipmentLineCanceledReason
	,CASE  
		WHEN FTO.IS_INBOUND = 0
			THEN 'Outbound'
		WHEN FTO.IS_INBOUND = 1
			THEN 'Inbound'
		WHEN FTO.IS_INBOUND = 2
			THEN 'Transportation Management' --c3.0
        WHEN FTO.IS_INBOUND = 3  
			THEN 'Distributed Order'  
		WHEN FTO.IS_INBOUND = 5  
			THEN 'Return'
		END AS shipmentType

	,date_format(FTO.ORDER_CANCELLED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS DateTimeCancelled
	,try_cast(FTO.TZ_OFFSET_ORDER_CANCELLED_DATE as decimal(4,2)) AS TZ_OFFSET_DateTimeCancelled 
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentPlaceDateTime
	,date_format(FTO.UTC_ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentPlaceDateTime 
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE as decimal(4,2)) AS TZ_OFFSET_shipmentPlaceDateTime 
	,date_format(FTO.SCHEDULED_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualScheduledDeliveryDateTime
	,try_cast(FTO.TZ_OFFSET_SCHEDULED_DELIVERY_DATE as decimal(4,2)) AS TZ_OFFSET_actualScheduledDeliveryDateTime  
	,FTO.DESTINATION_LOCATION_NAME AS consignee
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%'
			THEN FTO.warehosue_BUILDING_CODE
		ELSE FTO.warehosue_WAREHOUSE_CODE
		END originLocationCode
	,FTO.DESTINATION_LOCATION_CODE AS ShipmentDestination_d
	,FTO.AUTHORIZER_NAME AS authorizorName
	,FTO.DELIVERY_INSTRUCTIONS AS deliveryInstructions
	,FTO.ORIGIN_TIME_ZONE AS shipmentPlaceDateTimeZone
	,FTO.ORIGIN_TIME_ZONE AS shipmentCanceledDateTimeZone
	,FTO.ORIGIN_TIME_ZONE AS shipmentCreateDateTimeZone
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.SCHEDULED_SHIPMENT_DATE
			ELSE FTO.DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentCreateDateTime
	 
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.UTC_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.UTC_DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentCreateDateTime
	,try_cast(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE
			END as decimal(4,2)) AS TZ_OFFSET_shipmentCreateDateTime
	
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.SCHEDULED_SHIPMENT_DATE
			ELSE FTO.DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS expectedShipByDateTime
	
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.UTC_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.UTC_DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_expectedShipByDateTime
	,try_cast(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE
			END as decimal(4,2)) AS TZ_OFFSET_expectedShipByDateTime
  
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.SCHEDULED_SHIPMENT_DATE
			ELSE FTO.DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd') AS expectedShipByDate
	
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.UTC_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.UTC_DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd') AS UTC_expectedShipByDate
	,try_cast(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE
			END as decimal(4,2)) AS TZ_OFFSET_expectedShipByDate
  
	,FTO.ttm_TransactionTypeName templateType
	,FTO.DESTINATION_LOCATION_CODE AS ShipmentDestination_destinationLocationCode
	,CASE 
		WHEN FTO.IS_ASN = 1
			THEN 'ASN'
		ELSE 'Transportation Management'  --c3.0
		END AS inboundType 

    ,CASE 
        WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' 
            THEN FTO.LoadLatestDeliveryDate
    ELSE try_cast(NULL AS string)
    END  as LoadLatestDeliveryDate 
	 
    ,try_cast(CASE 
        WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%'
            THEN FTO.UTC_LoadLatestDeliveryDate
    ELSE NULL
    END as timestamp)  as UTC_LoadLatestDeliveryDate
    ,try_cast(CASE 
        WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%'  
            THEN FTO.TZ_OFFSET_LoadLatestDeliveryDate
    ELSE NULL
    END as decimal(4,2)) as TZ_OFFSET_LoadLatestDeliveryDate
     
	,FTO.UPS_ORDER_NUMBER AS FTZShipmentNumber
    ,SUR.packageReference AS packageReference 
	,FTO.warehosue_WAREHOUSE_CODE AS LocationCode
	,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY wse_warehouseId
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%'
			THEN FTO.warehosue_BUILDING_CODE
		ELSE FTO.warehosue_WAREHOUSE_CODE
		END wse_warehouseCode
	,FTO.warehosue_WAREHOUSE_TIME_ZONE wse_warehouseTimeZone
	,FTO.warehosue_ADDRESS_LINE_1 wse_addressLine1
	,FTO.warehosue_ADDRESS_LINE_2 wse_addressLine2
	,FTO.warehosue_CITY wse_city
	,FTO.warehosue_PROVINCE wse_stateProvince
	,FTO.warehosue_POSTAL_CODE wse_postalCode
	,FTO.warehosue_COUNTRY wse_country
	,date_format(FTO.LOAD_EARLIEST_PICKUP_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS originalPickupDateTime
	,date_format(FTO.UTC_LOAD_EARLIEST_PICKUP_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_originalPickupDateTime 
	,try_cast(FTO.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE as decimal(4,2)) AS TZ_OFFSET_originalPickupDateTime  
	,date_format(FTO.ACTUAL_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS ActualDeliveryDate
	,try_cast(FTO.TZ_OFFSET_ACTUAL_DELIVERY_DATE as decimal(4,2)) AS TZ_OFFSET_ActualDeliveryDate 
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1000,1011) THEN FTO.SOURCE_ORDER_TYPE ELSE FTO.SOURCE_ORDER_SUB_TYPE END AS orderType 
	,try_cast(NULL AS string) AS temperatureThresholdMin 
	,try_cast(NULL AS string) AS temperatureThresholdMax 
	,try_cast(NULL AS string) AS temperatureThresholdUOM 
	,try_cast(NULL AS string) TemperatureThreshold 
	,FTO.EQUIPMENT_TYPE AS equipmentType
	,try_cast(NULL AS string)  AS MissedDeliveredCount_movement 
    ,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%'
	then nvl(tmd.MissedDeliveredCount,0)
	else (CASE WHEN FTO.SOURCE_SYSTEM_NAME NOT like '%SOFTEON%' then nvl(tmd.MissedDeliveredCount,0)
          ELSE try_cast(null as STRING) END)
	end as	MissedDeliveredCount
	,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%'
	then nvl(tmdman.MissedDeliveredCount_managed
    ,0)
	else (CASE WHEN FTO.SOURCE_SYSTEM_NAME NOT like '%SOFTEON%' then nvl(tmdman.MissedDeliveredCount_managed,0)
          ELSE try_cast(null as STRING) END)
    end as	MissedDeliveredCount_managed
	,nvl(FTO.ORDER_CANCELLED_FLAG, 'N') Nvl_OrderCancelledFlag
	,nvl(NVL(FTO.OrderStatusName, FTO.SOURCE_ORDER_STATUS), '') Nvl_OrderStatusName
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						1
						,2
            ,3	
						) 
					THEN FTO.origin_CITY
				ELSE FTO.warehosue_CITY
				END)) Upper_OriginCity
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						0
						,2
            ,3	
						) 
					THEN FTO.DESTINATION_CITY
				ELSE FTO.warehosue_CITY
				END)) Upper_DestinationCity
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						1
						,2
            ,3	
						) 
					THEN FTO.origin_COUNTRY
				ELSE FTO.warehosue_COUNTRY
				END)) Upper_OriginCountry
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						0
						,2
            ,3	
						) 
					THEN FTO.DESTINATION_COUNTRY
				ELSE FTO.warehosue_COUNTRY
				END)) Upper_DestinationCountry
	,nvl(FTO.IS_ASN, 0) AS nvl_IS_ASN
	,CASE WHEN NVL(CC.COMPLETE_DATE,'') = '' THEN 'N' ELSE 'Y' END AS Nvl_Is_Temperature  
	,upper(ML.CurrentMilestoneName) AS upper_milestoneStatus
	,upper(NULL) AS Upper_TemperatureThreshold
	,CONCAT (
		upper(trim(CASE 
					WHEN FTO.IS_INBOUND IN (
							1
							,2
              ,3	
							) 
						THEN FTO.origin_CITY
					ELSE FTO.warehosue_CITY
					END))
		,','
		,upper(trim(CASE 
					WHEN FTO.IS_INBOUND IN (
							1
							,2
              ,3	
							) 
						THEN FTO.origin_COUNTRY
					ELSE FTO.warehosue_COUNTRY
					END))
		) Concat_origin_City_Country
	,CONCAT (
		upper(trim(CASE 
					WHEN FTO.IS_INBOUND IN (
							0
							,2
              ,3	
							) 
						THEN FTO.DESTINATION_CITY
					ELSE FTO.warehosue_CITY
					END))
		,','
		,upper(trim(CASE 
					WHEN FTO.IS_INBOUND IN (
							0
							,2
              ,3	
							) 
						THEN FTO.DESTINATION_COUNTRY
					ELSE FTO.warehosue_COUNTRY
					END))
		) Concat_destination_City_Country
	,trim(upper(nvl(CASE 
					WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
						THEN FTO.service_SERVICE_NAME
					WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
						THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
					ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
					END, 'NOSERVICE'))) AS Nvl_Servicelevel 
	,trim(upper(nvl(CASE  
					WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
						THEN FTO.service_SERVICE_NAME
					WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
						THEN FTO.local_CARRIERNAME
					ELSE FTO.CARRIER_CARRIER_NAME
					END, 'UNASSIGNED'))) AS Nvl_Carrier
	,trim(upper(nvl(FTO.CARRIER_MODE, 'UNASSIGNED'))) AS Nvl_ServiceMode 
	,trim(upper(nvl(CASE   
					WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
						THEN FTO.service_SERVICE_NAME
					WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
						THEN FTO.local_CARRIERNAME
					ELSE FTO.CARRIER_CARRIER_NAME
					END, 'UNASSIGNED'))) AS Nvl_shipmentCarrier 
	, trim(upper(nvl(FTO.SOURCE_ORDER_SUB_TYPE, '')))  AS Nvl_shipmentDescription 
	,nvl(NULL, Array(named_struct('WIP_ActivityName', '', 'upper_WIP_ActivityName', '', 'Type', '', 'WIPActivityOrderId', '','ActivityCode' , '', 'ActivityDate' , '','MilestoneName', ''))) AS Nvl_WIP_ActivityName 
	,CASE 
		WHEN DSTR.UPS_ORDER_NUMBER IS NULL   
			THEN 0
		ELSE 1
		END AS ISCLAIM_financial 
	,CASE 
		WHEN FTO.IS_INBOUND = 0
			THEN 'OUTBOUND'
		WHEN FTO.IS_INBOUND = 1
			THEN 'INBOUND'
		WHEN FTO.IS_INBOUND = 2
			THEN 'MOVEMENT'
        WHEN FTO.IS_INBOUND = 3			
			THEN 'DISTRIBUTED ORDER'		
		WHEN FTO.IS_INBOUND = 5  
			THEN 'RETURN'
		END AS upper_shipmentType
	,nvl(date_format(dwa.ShippedDate, 'yyyy-MM-dd'), '') AS nvl_ShipmentShippedDate	--T17.0
	,date_format(dwa.UTC_ShippedDate, 'yyyy-MM-dd') AS UTC_nvl_ShipmentShippedDate  --c19.0	--T17.0
	,try_cast(dwa.TZ_OFFSET_ShippedDate as decimal(4,2)) AS TZ_OFFSET_nvl_ShipmentShippedDate  --c19.0
	,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%' OR FTO.SOURCE_SYSTEM_KEY in (1011,1013) 
     THEN nvl(FTO.COLD_CHAIN_INDICATOR, 'N')
     ELSE null
     END	 AS coldchainindicator
	,FTO.SHIPMENT_ORDER_NUMBER_FTO AS shipmentOrderNumber 
	,FTO.ORIGIN_COMPANY AS shipperName 
	,CASE 
		WHEN DSTR.UPS_ORDER_NUMBER IS NULL  
			THEN 'N'
		ELSE 'Y'
		END AS ISCLAIM
	,CASE 
		WHEN ML.CurrentMilestoneName = 'DELIVERED'
			THEN max_act.proof_of_delivery_name
					ELSE NULL
			END AS ProofofDelivery_Name
	,OVLD.OrderLineDetail as OrderLineVendorDetail 
    ,FTO.CREATION_DATE_KEY
    ,FTO.CREATION_MONTH_KEY
    ,itm.ItemNumber
 --SmallPack and Coyote Flag
    ,CASE WHEN ((FTO.SOURCE_SYSTEM_KEY = 1024) OR (concat_ws(',',t.TRACKING_NUMBER_LIST) like '%1Z%'
            AND FTO.is_managed = 1
            AND FTO.SOURCE_SYSTEM_KEY != 1024
            ))
        THEN 1 ELSE 0 END AS IS_SMALLPACK_FLAG
    ,CASE WHEN ((FTO.SOURCE_SYSTEM_KEY = 1025) OR
            (
            FTO.SOURCE_SYSTEM_KEY != 1025
            AND FTO.is_managed = 1
            AND (CASE 
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN FTO.local_CARRIERNAME
		ELSE FTO.CARRIER_CARRIER_CODE
		END  IN ('CLLQ', 'CLNL') 
        OR 
        CASE WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
		ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
		END IN ('CLLQ', 'CLNL'))
            ))
        THEN 1 ELSE 0 END AS IS_COYOTE_FLAG
    ,CASE WHEN e.exceptionReason_cleansed='' 
            THEN ''
         WHEN e.exceptionReason_cleansed rlike '\\\\b(on time|ontime)\\\\b' 
            THEN ''
         WHEN e.exceptionReason_cleansed like '%damage%' 
            THEN 'Damage'
         WHEN  e.exceptionReason_cleansed  like '%early%' 
            THEN 'Other'
         WHEN e.exceptionReason_cleansed rlike '\\\\blate\\\\b' 
            THEN 'Late'
         WHEN e.exceptionReason_cleansed  like '%other%' 
            THEN 'Other'
         WHEN e.exceptionReason_cleansed like '%short%'
            THEN 'Short'
               ELSE 'Other' END  as exceptionType 
       ,CASE  WHEN e.exceptionReason_cleansed='' 
            THEN ''
         WHEN e.exceptionReason_cleansed rlike '\\\\b(on time|ontime)\\\\b' 
            THEN ''
         WHEN e.exceptionReason_cleansed  like '%consignee%' 
            THEN 'Consignee'
         WHEN e.exceptionReason_cleansed like '%carrier%' 
            THEN 'Carrier'
         WHEN e.exceptionReason_cleansed like '%customer%' 
            THEN 'Customer'
         WHEN e.exceptionReason_cleansed  like '%customs%' 
            THEN 'Customs'
         WHEN e.exceptionReason_cleansed  like '%warehouse%'
            THEN 'Warehouse'
             ELSE 'Other' END as exceptionCause
      ,CASE  WHEN e.exceptionReason_cleansed='' 
            THEN ''
        WHEN e.exceptionReason_cleansed rlike '\\\\b(on time|ontime)\\\\b' 
            THEN ''
        WHEN e.exceptionReason_cleansed rlike '\\\\bcontrollable\\\\b' 
            THEN 'Controllable'
             ELSE 'Uncontrollable' END  as exceptionStatus  
    ,CASE WHEN (FTO.SOURCE_SYSTEM_KEY = 1024) THEN 'Y' ELSE 'N' END AS IS_STANDALONE_SMALLPACK_FLAG
    ,CASE WHEN (FTO.SOURCE_SYSTEM_KEY = 1025) THEN 'Y' ELSE 'N' END AS IS_STANDALONE_COYOTE_FLAG
    ,CASE WHEN e.exceptionReason_cleansed not rlike '\\\\blate\\\\b' Then 1 else 0 end as onTimeDeliveryFlag
    ,CASE When e.exception_list3 is not null then 1 else 0 end as errorShipmentFlag 
    ,nvl(t.Sumshipmenquantity,0) as Sum_shipmenquantity 
    ,inb_line_rcptNumber.ReceiptNumber
    ,FTO.CUSTOMER_ORDER_NUMBER ClientASNNumber
    ,FTO.warehosue_BUILDING_CODE      as ActualDc				    
    ,FTO.BILL_TO                      as BillTo					 
    ,FTO.BILL_TO_NAME                 as BillToName				 
    ,CASE WHEN (FTO.BOFLAG = 'Y' OR FTO.BOFLAG = 'y') 
    	THEN 'Y' ELSE 'N' END  as BoFlag					   
    ,FTO.ENTRY_DATE                   as EntryDate				  
	,try_cast(FTO.UTC_ENTRY_DATE  as timestamp)    as UTC_EntryDate			  
	,try_cast(FTO.TZ_OFFSET_ENTRY_DATE as decimal(4,2))    as TZ_OFFSET_EntryDate	   
    ,CASE WHEN (FTO.HDR_HOLD_FLAG = 'Y' OR FTO.HDR_HOLD_FLAG = 'y') 
    	THEN 'Y' ELSE 'N' END       as HdrHoldFlag			  
    ,FTO.HOLD_REASON_CODE             as HoldReasonCode			 
    ,FTO.DOM_ORDER_NUMBER             as DOM_ORDER_NO			  
    ,FTO.SOURCE_ORDER_SUB_TYPE        as OrderSubType			    
    ,FTO.CUSTOMER_ORDER_NUMBER        as PickTicketNo			  
    ,FTO.cust_CUSTOMER_ACCOUNT_SDUK   as ShipTo					      
    ,FTO.SUGG_LOCATION                as SuggLocation			  
	,FTO.BACK_ORDER_FLAG_DATE         as boFlagDate               
	,try_cast(FTO.UTC_BACK_ORDER_FLAG_DATE as timestamp)     as UTC_boFlagDate 
	,try_cast(FTO.TZ_OFFSET_BACK_ORDER_FLAG_DATE as decimal(4,2)) as TZ_OFFSET_boFlagDate    
    ,FTO.BOFLAG_REASON_CODE           as boFlagReasonCode         
    ,FTO.BOFLAG_REASON_DESCRIPTION    as boFlagReasonDescription  
    ,FTO.HOLD_ORDER_FLAG_DATE         as hdrHoldFlagDate          
	,try_cast(FTO.UTC_HOLD_ORDER_FLAG_DATE as timestamp)    as UTC_hdrHoldFlagDate      
    ,try_cast(FTO.TZ_OFFSET_HOLD_ORDER_FLAG_DATE as decimal(4,2)) as TZ_OFFSET_hdrHoldFlagDate    
    ,FTO.HOLD_REASON_DESCRIPTION      as hdrHoldReasonDescription  
    ,DFTO.UPS_ORDER_NUMBER            as distributionOrderNumber  
    ,FTO.cust_CUSTOMER_ACCOUNT_NAME   as shipToName					
    ,FTO.DONOT_SHIP_BEFORE_DATE       as firstShipDate				
	,try_cast(FTO.UTC_DONOT_SHIP_BEFORE_DATE as timestamp)   as UTC_firstShipDate
    ,try_cast(FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE as decimal(4,2)) as TZ_OFFSET_firstShipDate 
    ,FTO.ORDER_CANCELLED_DATE         as CancelledDate	
	,try_cast(FTO.UTC_ORDER_CANCELLED_DATE as timestamp)     as UTC_CancelledDate
    ,try_cast(FTO.TZ_OFFSET_ORDER_CANCELLED_DATE as decimal(4,2)) as TZ_OFFSET_CancelledDate
    ,FTO.DONOT_SHIP_AFTER_DATE        as lastShipDate				
	,try_cast(FTO.UTC_DONOT_SHIP_AFTER_DATE as timestamp)    as UTC_lastShipDate		
    ,try_cast(FTO.TZ_OFFSET_DONOT_SHIP_AFTER_DATE as decimal(4,2)) as TZ_OFFSET_lastShipDate  
    ,FTO.SUGG_DESCRIPTION             as suggLocationDescription	
    ,FTO.BULD_COD_DESCRIPTION         as actualDCDescription		
    ,FTO.ORIGINAL_ORDER_NO            as originalOrderNumber		
    ,FTO.FULL_ORDER_NO                as fullOrderNumber			
    ,FTO.ORIGINAL_ORDER_NO            as parentOrderNumber			
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1013 THEN 1 ELSE 0 END IS_EC_FLAG 

    ,CASE  WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) 
                and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'Weather'
       WHEN templog_atrisk.maxtemplog > t.TemperatureRange_Max  and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'TemperatureExcursionMax'
       WHEN templog_atrisk.mintemplog < t.TemperatureRange_Min and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'TemperatureExcursionMin'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y' 
                   and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'Delayed'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Short'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Damage'
              ELSE NULL END as atRiskRuleName 
       ,CASE  WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y' 
                and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'Weather'
       WHEN templog_atrisk.maxtemplog > t.TemperatureRange_Max  and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'TemperatureExcursionMax'
       WHEN templog_atrisk.mintemplog < t.TemperatureRange_Min and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'TemperatureExcursionMin'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) 
                and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'Delayed'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Short'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Damage'
              ELSE 'None' END as Nvl_atRiskRuleName 
       
       ,CASE  WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) 
            and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'High'
       WHEN templog_atrisk.maxtemplog > t.TemperatureRange_Max  and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Medium'
       WHEN templog_atrisk.mintemplog < t.TemperatureRange_Min and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Medium'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) 
               and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'Medium'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Medium'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Medium'
                ELSE NULL END as atRiskSeverityFlag 
      
       ,CASE  WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) 
            and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
            THEN True
       WHEN templog_atrisk.maxtemplog > t.TemperatureRange_Max  and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN True
       WHEN templog_atrisk.mintemplog < t.TemperatureRange_Min and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN True
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) 
               and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
            THEN True
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
            THEN True
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
            THEN True
               ELSE False END as atRiskFlag  
	,FTO.service_ServiceType serviceType     
	,FTO.PROOF_DELIVERY_DEPT as proofDeliveryDept 
	,FTO.POD_DETAILS as podDetails 
	,FTO.ORDER_COMPLETION_TIME as orderCompletionTime 
	,try_cast(FTO.UTC_ORDER_COMPLETION_TIME as timestamp) as UTC_orderCompletionTime  
	,try_cast(FTO.TZ_OFFSET_ORDER_COMPLETION_TIME as decimal(4,2)) as TZ_OFFSET_orderCompletionTime  
    
,case when CCG.is_ColdChainGround = 'Y' then 'true' else 'false' END as is_coldChainGround 
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1030 THEN 1 ELSE 0 END AS IS_MAILINNOVATIONS_FLAG
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1030 AND Substring(FTO.UPS_ORDER_NUMBER,3,3) = '023' THEN 1 ELSE 0 END AS IS_RETURNS_FLAG
	,FTO.OPTORO_INITIAL_QTY AS Optoro_InitialQty
	,FTO.OPTORO_QTY AS Optoro_Qty
    ,FTO.OPTORO_SKU AS OptoroSKU
    ,FTO.OPTORO_SKU_DESC AS OptoroSKU_DESC
	,FTO.UPC AS UPC
	,FTO.ASIN AS ASIN
	,FTO.INITIAL_SERIAL_NUMBER AS Serial_Number
	,FTO.INITIAL_PROGRAM_IDENTIFIER AS Program_Identifier
	,FTO.INITIAL_SHIPMENT_IDENTIFIER AS Shipment_Identifier
	,FTO.INITIAL_TRACKING_NUMBER AS Initial_Tracking_Number
    ,FTO.INITIAL_CONDITION_DESC AS Initial_Condition_Desc
	,FTO.INITIAL_CHANNEL AS Initial_Channel
	,FTO.RETURN_REASON AS Return_Reason
	,FTO.INITIAL_ASN AS Initial_ASN_Number
	,FTO.OUTBOUND_ASN AS Outbound_ASN_Number
	,FTO.OUTBOUND_SHIPMENT_IDENTIFIER AS Outbound_Shipment_Identifier
	,FTO.BOL_NUMBER AS BOL_Number
	,FTO.OPTORO_TRACKING_NUMBER AS Optoro_Tracking_number
	,FTO.OUTBOUND_CHANNEL AS Outbound_Channel
	,FTO.INITIAL_REFERENCE_TYPE AS optoro_referenceType
	,FTO.OUTBOUND_CONDITION_DESC AS outbound_condition_Desc
	,FTO.TO_DISPOSITION AS to_disposition
	,FTO.TO_CONDITION_DESC AS to_condition_Desc 
 	,FTO.DISPOSTION_TIMESTAMP AS disposition_datetime
	,FTO.OPTORO_COMPANY AS Optoro_Company
	,FTO.OPTORO_CONTACT_NAME AS Optoro_contact_Name
 	,optwid.Optoro_warehouseidArray AS Optoro_warehouseidArray
	,FTO.OPTORO_ELIGIBILITY_FLAGS AS Optoro_eligibility_flags
	,try_cast(FTO.TZ_OFFSET_ORIGIN as decimal(4,2)) as TZ_OFFSET_ORIGIN 
	,try_cast(FTO.TZ_OFFSET_DESTINATION as decimal(4,2)) as TZ_OFFSET_DESTINATION  
	,CASE WHEN FTO.IS_INBOUND = 1 THEN inb_line_sil.DISPOSITION_CODE_LIST
		ELSE OL.DISPOSITION_CODE_LIST END as DISPOSITION_CODE_LIST	
    ,FTO.CUST_ID AS CHANNEL --C2.0
	,dwa.DetailWipActivity --c7.0	
 	,la.ActivityName as Current_Activity			--T7.0
	,nvl(FTO.IS_INTERNATIONAL,0) as IS_INTERNATIONAL		--T7.0
FROM fact_order_cte FTO
LEFT JOIN max_exception OTP on 
OTP.UPSOrderNumber = FTO.UPS_ORDER_NUMBER
and FTO.client_sduk = OTP.client_sduk 
AND OTP.exception_rn = 1
LEFT JOIN (
	SELECT SOURCE_SYSTEM_KEY
		,UPS_ORDER_NUMBER
		,client_Sduk 
		,EXCEPTION_REASON
		,row_number() OVER (
			PARTITION BY SOURCE_SYSTEM_KEY
			,UPS_ORDER_NUMBER ORDER BY UTC_EXCEPTION_CREATED_DATE DESC
			) rn
	FROM {fact_transportation_exception}
	WHERE EXCEPTION_PRIMARY_INDICATOR = 1
	) FTTE ON (
		FTTE.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
		AND FTTE.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
		and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = FTTE.client_sduk else true end 
		)
	AND FTTE.rn = 1
LEFT JOIN {fact_order_reference} FTOR ON (
		FTOR.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
		AND FTOR.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
		and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = FTOR.client_sduk else true end
		AND FTOR.QUERY_SEQUENCE = 2
		AND FTOR.SOURCE_SYSTEM_KEY in {source_system_key}
		)
LEFT JOIN fact_order_line OL ON OL.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
	AND OL.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
	and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = OL.client_sduk else true end
--LEFT JOIN Milestone ML ON (				--T17.0
LEFT JOIN CurrentMilestone ML ON (					--T17.0
		FTO.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
		AND FTO.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
		AND FTO.UPS_ORDER_NUMBER = ML.UPSOrderNumber
		and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = ML.client_sduk else true end
		)
LEFT JOIN Milestone_Activity max_act ON (
		FTO.SOURCE_SYSTEM_KEY = max_act.SourceSystemKey
		AND FTO.cust_GLD_ACCOUNT_MAPPED_KEY = max_act.AccountId
		AND FTO.UPS_ORDER_NUMBER = max_act.UPSOrderNumber
		and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = max_act.client_sduk else true end
		)
        LEFT JOIN origin_location ON FTO.UPS_ORDER_NUMBER = origin_location.UPSOrderNumber 
		and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = origin_location.client_sduk else true end
	AND origin_location.ROWNUM = 1
LEFT JOIN last_location MA ON FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber
		and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = MA.client_sduk else true end
	AND MA.ROWNUM = 1   
LEFT JOIN last_location_wn_nt_delivered LLD ON FTO.UPS_ORDER_NUMBER = LLD.UPSOrderNumber
		and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = LLD.client_sduk else true end
LEFT JOIN tracking t ON FTO.UPS_ORDER_NUMBER = t.UPSOrderNumber
	AND FTO.SOURCE_SYSTEM_KEY = t.SourceSystemKey
	and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = t.client_sduk else true  end
LEFT JOIN exception e ON --FTO.UPS_TRANSPORT_ORDER_NUMBER = e.UPSOrderNumber ---T18.0---
FTO.UPS_ORDER_NUMBER = e.UPSOrderNumber and FTO.SOURCE_SYSTEM_KEY = e.SourceSystemKey ---T18.0---
	and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = e.client_sduk else true  end
LEFT JOIN detail_milestone dm ON FTO.UPS_ORDER_NUMBER = dm.UPSOrderNumber
                                and FTO.SOURCE_SYSTEM_KEY = dm.SourceSystemKey                          
								and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = dm.client_sduk else true end
LEFT JOIN in_max_act_name in_man ON FTO.UPS_ORDER_NUMBER = in_man.UPSOrderNumber
	AND FTO.SOURCE_SYSTEM_KEY = in_man.SourceSystemKey
	and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = in_man.client_sduk else true end
	AND FTO.IS_INBOUND = 1
	AND FTO.IS_ASN = 1
    left join inbound_line2 inb_line
    on inb_line.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER  
            AND inb_line.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
			and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = inb_line.client_sduk else true end
left join inbound_line_sil inb_line_sil
    on inb_line_sil.UPSOrderNumber = FTO.UPS_ORDER_NUMBER
            AND inb_line_sil.SourceSystemKey = FTO.SOURCE_SYSTEM_KEY
			and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = inb_line_sil.client_sduk else true end
            AND FTO.IS_INBOUND = 1
left join inbound_line_receiptNumbers inb_line_rcptNumber
    on inb_line_rcptNumber.UPSOrderNumber = FTO.UPS_ORDER_NUMBER
            AND inb_line_rcptNumber.SourceSystemKey = FTO.SOURCE_SYSTEM_KEY
			and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = inb_line_rcptNumber.client_sduk else true end
            AND FTO.IS_INBOUND = 1  
LEFT JOIN ItemNumber itm ON FTO.UPS_ORDER_NUMBER=itm.UPS_ORDER_NUMBER  
    AND FTO.SOURCE_SYSTEM_KEY=itm.SOURCE_SYSTEM_KEY
    AND FTO.IS_INBOUND = itm.IS_INBOUND 
LEFT JOIN OrderVendorLineDetail OVLD
			on OVLD.UPS_Order_Number = FTO.UPS_Order_Number  
            AND OVLD.Source_System_Key = FTO.Source_System_Key
			and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = OVLD.client_sduk else true end         
LEFT JOIN max_activity_name man ON FTO.UPS_Order_Number = man.UPSOrderNumber
        AND FTO.Source_System_Key = man.SourceSystemKey    
		and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = man.client_sduk else true end

LEFT JOIN shipunit_references SUR on SUR.UPSOrderNumber = FTO.UPS_Order_Number  
            AND SUR.SourceSystemKey = FTO.Source_System_Key                     
			

LEFT JOIN trans_missed_delivery tmd on tmd.UPS_Order_Number = FTO.UPS_Order_Number  
           AND tmd.SOURCE_SYSTEM_KEY = FTO.Source_System_Key 
		   and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = tmd.client_sduk else true end
LEFT JOIN {dim_geo_location} GLO ON FTO.ORIGIN_LOCATION_SDUK = GLO.GEO_LOCATION_SDUK AND GLO.SOURCE_SYSTEM_KEY = 1024 and FTO.SOURCE_SYSTEM_KEY = GLO.SOURCE_SYSTEM_KEY
AND GLO.SOURCE_SYSTEM_KEY in {source_system_key}
LEFT JOIN PickUpDate pdate ON FTO.UPS_Order_Number = pdate.UPSOrderNumber 
LEFT JOIN trans_missed_delivery_managed tmdman on tmdman.UPS_Order_Number = FTO.UPS_Order_Number  
           AND tmdman.SOURCE_SYSTEM_KEY = FTO.Source_System_Key  
		   and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = tmdman.client_sduk else true end
LEFT JOIN trans_missed_delivery_movement tmdm on tmdm.UPS_Order_Number = FTO.UPS_Order_Number  
           AND tmdm.SOURCE_SYSTEM_KEY = FTO.Source_System_Key  
LEFT JOIN dom_fact_order_cte DFTO ON DFTO.DOM_ORDER_NUMBER = FTO.UPS_Order_Number and FTO.Source_System_Key = 1027
   LEFT JOIN temperature_log_At_Risk templog_atrisk 
            ON FTO.UPS_TRANSPORT_ORDER_NUMBER  = templog_atrisk.UPS_ORDER_NUMBER
            AND FTO.Source_System_Key=templog_atrisk.Source_System_Key
			and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = templog_atrisk.client_sduk else true  end

	LEFT JOIN CALLCHECK CC ON CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER  ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = CC.UPSOrderNumber 
	AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = CC.SourceSystemKey

LEFT JOIN tracking_mg_smallpack tspack
            ON FTO.UPS_ORDER_NUMBER = tspack.UPS_ORDER_NUMBER
            AND FTO.Source_System_Key=tspack.Source_System_Key
			and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = tspack.client_sduk else true end
LEFT JOIN total_charge tic ON FTO.Source_System_Key = tic.Source_System_Key 
                        and FTO.UPS_TRANSPORT_ORDER_NUMBER = tic.UPS_ORDER_NUMBER 
                        and tic.Charge_Level = 'CUSTOMER_INVOICE'
LEFT JOIN total_charge cg ON FTO.Source_System_Key = cg.Source_System_Key 
                        and FTO.UPS_TRANSPORT_ORDER_NUMBER = cg.UPS_ORDER_NUMBER 
                        and cg.Charge_Level = 'CUSTOMER_RATES'
LEFT JOIN shipitem_references sir
    ON sir.UPSORDERNUMBER = FTO.UPS_ORDER_NUMBER AND sir.SourceSystemKey = FTO.Source_System_Key 
LEFT JOIN (select distinct UPS_ORDER_NUMBER,SOURCE_SYSTEM_KEY   
			,client_sduk 
            from {fact_transportation_references} 
            where  REFERENCE_LEVEL = 'LoadReference_Claim' and is_deleted = 0
            AND REFERENCE_TYPE in ('Claim Type','Claim Amount')) DSTR ON 
            FTO.UPS_TRANSPORT_ORDER_NUMBER = DSTR.UPS_ORDER_NUMBER  
		AND FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = DSTR.SOURCE_SYSTEM_KEY
		and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = DSTR.client_sduk else true end 
LEFT JOIN loadReference_Claim claim_type ON 
	Case when FTO.IS_INBOUND = 0 then FTO.UPS_TRANSPORT_ORDER_NUMBER else FTO.UPS_ORDER_NUMBER end  = claim_type.UPS_ORDER_NUMBER 
    and case when FTO.IS_INBOUND = 0 then claim_type.Source_System_Key else FTO.Source_System_Key end = claim_type.Source_System_Key
	AND claim_type.REFERENCE_TYPE = 'Claim Type'
LEFT JOIN loadReference_Claim claim_amt ON 
	Case when FTO.IS_INBOUND = 0 then FTO.UPS_TRANSPORT_ORDER_NUMBER else FTO.UPS_ORDER_NUMBER end  = claim_amt.UPS_ORDER_NUMBER 
    and case when FTO.IS_INBOUND = 0 then claim_amt.Source_System_Key else FTO.Source_System_Key end = claim_amt.Source_System_Key
		AND claim_amt.REFERENCE_TYPE = 'Claim Amount'
LEFT JOIN loadReference_Claim claim_dt ON 
	Case when FTO.IS_INBOUND = 0 then FTO.UPS_TRANSPORT_ORDER_NUMBER else FTO.UPS_ORDER_NUMBER end  = claim_dt.UPS_ORDER_NUMBER 
    and case when FTO.IS_INBOUND = 0 then claim_dt.Source_System_Key else FTO.Source_System_Key end = claim_dt.Source_System_Key
	AND claim_dt.REFERENCE_TYPE = 'Claim Date'
LEFT JOIN loadReference_Claim claim_paid ON 
	Case when FTO.IS_INBOUND = 0 then FTO.UPS_TRANSPORT_ORDER_NUMBER else FTO.UPS_ORDER_NUMBER end  = claim_paid.UPS_ORDER_NUMBER 
    and FTO.Source_System_Key = claim_paid.Source_System_Key
		AND claim_paid.REFERENCE_TYPE = 'Claim Amount Paid'
LEFT JOIN financial_total_charge ftc
       on ftc.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER  
       AND ftc.Source_System_Key = FTO.Source_System_Key
	   and case when FTO.SOURCE_SYSTEM_KEY in (1028) then FTO.client_sduk = ftc.client_sduk else true end
LEFT JOIN {map_carrier_srvclevel_ccg} CCG ON (FTO.LEVEL_OF_SERVICE_CODE = CCG.ServiceLevel OR FTO.CARRIER_CODE = CCG.Carrier)  
-------C7.0 start--------------
LEFT JOIN detailwipactivity dwa ON FTO.UPS_ORDER_NUMBER = dwa.UPSOrderNumber
    and FTO.SOURCE_SYSTEM_KEY = dwa.SourceSystemKey                          
	and case when FTO.SOURCE_SYSTEM_KEY in (1028) then 
    FTO.client_sduk = dwa.client_sduk else true end
---------c7.0 end ----------------
LEFT JOIN Optoro_warehouse_id optwid on FTO.OPTORO_SKU=optwid.OPTORO_SKU AND FTO.Source_System_Key=optwid.Source_System_Key 
--T7.0 start--
LEFT JOIN last_activity la ON FTO.UPS_ORDER_NUMBER = la.UPSOrderNumber	and FTO.client_sduk = la.client_sduk AND la.ROWNUM = 1   
--T7.0 end--
where FTO.Source_System_Key in {source_system_key} 
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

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
        ##hwm changes added c9.0 -- start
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
        ##hwm changes added c9.0 -- end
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
            delta.cache() #PS1.1
            delta.createOrReplaceTempView("delta") #PS1.1

            part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
            part_df.cache()
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return
            unique_partitions = partition_key_string(part_df,'["Source_system_key","CREATION_DATE_KEY"]')
            #unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey","CREATION_DATE_KEY"]')
            unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
            unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
            part_key = unique_partitions.replace('t.','')
        else:
            
            delta.createOrReplaceTempView("delta") #PS1.1

            part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
            part_df.cache()
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return
            unique_partitions=partition_key_string(part_df,'["Source_system_key"]')
            unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
            part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')
        ##################################################################################################
        

        porch_view = spark.sql(get_porch_view(hwm, source_system_key))      #T18.0
        porch_view.createOrReplaceTempView("smallpack_stiched_orders")      #T18.0
        porch_view.cache()                                                  #T18.0
        
        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)

        logger.info(f'Reading source data...,C2P:{porch_view.count()}')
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
       
        ## Audit success
        purge_clause = f"sourcesystemkey in {source_system_key} and DateTimeReceived < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        
        #optimize
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")  #v9.0
        
        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added c9.0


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
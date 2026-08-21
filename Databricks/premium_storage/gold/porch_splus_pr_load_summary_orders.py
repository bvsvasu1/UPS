# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC
# MAGIC  <br>v1.0  Load Splus Transport only data -- Srijina Kongatan cw000001917
# MAGIC  <br>V1.1  Added ItemNumber cte, JOIN conditions and added column in select
# MAGIC  <br>v1.2 Added orderlinevendordetails --Nikhil Dhand
# MAGIC  <br>v1.3 Updated Logic to populate data for Wip_activity - Murugesha
# MAGIC  <br>v1.4 Updated Logic to populate softeon specific columns - Ruby
# MAGIC  <br>v1.6 Added sourcesystemkey criteria for detail_milestone CTE 
# MAGIC  <br>v1.7 SmallPack and Coyote Flag --Supriyo GD000002596
# MAGIC  <br>v1.8 populating the data for Wip_activity for PS accounts
# MAGIC  <br>v1.9 added transporation data from slow lane and updated MissedDeliveredCount and deliveryStatus -- Ruby Agarwal
# MAGIC  <br>v2.0 CL695 : Added 'Deliver' Activity code in the outer case statement to populate ShipmentActualDeliveryDate --Venkata Ramayanam
# MAGIC  <br>v2.1 CL696: Added a UNION Clause to include SPLUS 1002 & Inbound = 2 data to the "OrderTrackingCTE"  -- Manimegalai.S
# MAGIC  
# MAGIC  <br>v2.3 Defect: 27820 Added 'DELIVER' Activity code in the Case Statement to populate the "ActualDeliveryDateTime_Movement" --Manimegalai.S
# MAGIC  <br>v2.4 CL:UPSGLD-28341 Defect : UPSGLD-27853 & UPSGLD-27849 Updated missing deliveryStatus & deliveryStatus_movement column logic other than softeon.
# MAGIC  <br>v2.5 CL:UPSGLD-28504 Updated missing MissedDeliveredCount column logic other than softeon source
# MAGIC  <br>v2.6 Updated Logic to populate data for TransportOrderNumber - Murugesha
# MAGIC  <br>v2.7 Updated Logic to populate data for fact_shipment - Ruby
# MAGIC  <br>v2.8 Updated Logic to populate data for itemnumber column - Sourav
# MAGIC  <br>c1.0 Updated Defect : UPSGLD-30483 Updated deliveryStatus logic
# MAGIC  <br>c1.1 Advanced Search. Bringing two cols ClientASNNumber, ReceiptNumber -- CTS
# MAGIC  <br>c2.9 Added smallpack source_system (1024) logic and ActivityCode for actualDeliveryDateTime --CTS
# MAGIC  <br>T1.0 Updated Logic to populate data for MissedDeliverycount_managed column  -- TCS
# MAGIC  <br>T1.1 Updated Logic for SOFTON DOM project -- Dipen Shah (GW000004439)
# MAGIC  <br>c3.0 : UPSGLD-27086 & UPSGLD-32520 Added ASN_RNK column.
# MAGIC  <br>version c3.16   : Added new columns UPS_PREMIER_CATEGORY AS upsPremierCategory, Nvl_upsPremierCategory
# MAGIC  <br>version c3.17    : Added temperature_log_At_Risk 
# MAGIC  <br>version c3.18    : Added tracking_mg_smallpack and logic for non standlone smallpack transaction upsPremierCategory
# MAGIC  <br>version c3.19    : Added union logic in delta for smallpack transaction
# MAGIC  <br>version c3.20   : Updated ExceptionCreatedDate column
# MAGIC  <br>version c3.21    : Added logic for packageReference column in shipunit_references cte  
# MAGIC  <br>version c3.23    : Added UTCExceptionCreatedDate,OTZExceptionCreatedDate column in max_exception2 cte and updated exception2 cte for UTCExceptionCreatedDate,OTZExceptionCreatedDate column 
# MAGIC  <br>version c4.0    : Added exceptionReason_cleansed column in exception_list cte and logic for  exceptionType , exceptionCause, exceptionStatus
# MAGIC  <br>version c4.1    :Added logic for onTimeDeliveryFLag , errorShipmentFlag, Sum_shipmenquantity
# MAGIC  <br>version c4.2    :Added logic for shipment_referenceType column 
# MAGIC  <br>version c4.3    :Added is_deleted = 0 logic for defect 33375 and 31671
# MAGIC  <br>version c5.0    :SOFTEON POSTSALES changes - Ruby
# MAGIC  <br>version c6.0    :Added OL.is_deleted=0  logic for 35378
# MAGIC  <br>version c7.0    :Added Alias name for Shipment_order_number as Shipment_order_number_FTO to fix ambigious column error
# MAGIC  <br>version c8.0    :Added handeled null values for non-managed MissedDeliveyCount Bug-35740
# MAGIC  <br>version CH1.0    :Added Smallpack ActivityCodes in milestone_activity cte, to fetch Smallpack POD details -- Sanjeev Shanmugam
# MAGIC  <br>version c9.0     : Added source system key as an additional partition
# MAGIC  <br>T2.0 Updated logic for MGate (1011) -- Dipen Shah (GW000004439)
# MAGIC  <br>C10 Added offset value timezone cw000001913
# MAGIC  <br>version CH1.1 : HLD Change - Added 'ActivityCode' and 'ActivityDate' fields in arrays - in_Activity_name_LIST_PS and Activity_name_LIST
# MAGIC  <br>T4.0 SPL change for Managed shipments to outbound shipments
# MAGIC  <br>C11.0 Added AccountRegion & AccountType for customer onboarding
# MAGIC </br> CH1.2 Added ExceptionDescription column (CW00003967- Ravi Bakthavachalam)</br>
# MAGIC CH1.3  Healthcare Smallpack-DO Integration - Added IsSmallpackFlag field in DetailMilestone Struct and isPODFlag,CurrentMilestone,POD Name/Date fields in TrackingNumber struct  - Vismay (CW000003986)</br>
# MAGIC </br> c12.0 Changing UPS Parcel in place of Small Package
# MAGIC </br> c13.0 ShipmentType and inboundType chnage from Managed Transportation to Transportation Management
# MAGIC </br> c14.0 Added normalized columns for ExceptionReason,ExceptionType,ExceptionCreatedDate
# MAGIC </br> T7.0 : Adding two new field for AI search story
# MAGIC </br> c15.0 : Added new logic changes for hwm
# MAGIC <br> T8.0 added logic for UTC_ActualpickupDatetime and TZ_OFFSET_ActualpickupDatetime ---cw000009092</br>
# MAGIC <br>T9.0 : Updated logic for columns OrderLineCount and SKUQuantity_sum --- Siddhi Sharma (cw000005575)</br>
# MAGIC <br>T10.0 : Bug 233482: Order Activity Date Not Populating GLD - CW000004444@ups.com - Chaitanya Jirge </br>
# MAGIC <br>T17.0 : L1,L2 pages count fix - Dipen
# MAGIC <br>T18.0 : click to porch change - stiching of outbound orders with smallpack orders</br>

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

##hwm changes added c15.0 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c15.0 --end 

# COMMAND ----------

#T18.0 start
def get_porch_view(hwm, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query = ("""
        select fo.SOURCE_SYSTEM_KEY as SourceSystemKey, 
            fo.UPS_ORDER_NUMBER as UPSOrderNumber,
            fo.IS_INBOUND 
            ,sort_array(collect_list(DISTINCT fs.TRACKING_NUMBER)) as TRACKING_NUMBER_list
            ,MAX(FTTR.ACTUAL_SHIPMENT_DATE) 	AS ACTUAL_SHIPMENT_DATE
            ,MAX(FTTR.ACTUAL_DELIVERY_DATE)	AS ACTUAL_DELIVERY_DATE
            ,MAX(FTTR.SCHEDULED_DELIVERY_DATE) AS SCHEDULED_DELIVERY_DATE
		    ,MAX(FTTR.ORIGINAL_SCHEDULED_DELIVERY_DATE) As  ORIGINAL_SCHEDULED_DELIVERY_DATE --c12.0
    		,MAX(FTTR.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE) AS  UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE 
            ,MAX(FTTR.UTC_SCHEDULED_DELIVERY_DATE) 			AS UTC_SCHEDULED_DELIVERY_DATE
            ,MAX(FTTR.UTC_ACTUAL_DELIVERY_DATE) 				AS UTC_ACTUAL_DELIVERY_DATE 
            ,MAX(FTTR.SCHEDULED_SHIPMENT_DATE) 				AS SCHEDULED_SHIPMENT_DATE
            ,MAX(FTTR.UTC_SCHEDULED_SHIPMENT_DATE) 			AS UTC_SCHEDULED_SHIPMENT_DATE
            ,MAX(FTTR.UTC_ACTUAL_SHIPMENT_DATE) 				AS UTC_ACTUAL_SHIPMENT_DATE
             ,cast ((MAX(FTTR.ACTUAL_SHIPMENT_DATE)-MAX(FTTR.UTC_ACTUAL_SHIPMENT_DATE))/3600 as decimal(4,2)) 		AS TZ_OFFSET_ACTUAL_SHIPMENT_DATE
            ,cast ((MAX(FTTR.ACTUAL_DELIVERY_DATE) -MAX(FTTR.UTC_ACTUAL_DELIVERY_DATE) )/3600 as decimal(4,2)) 		AS TZ_OFFSET_ACTUAL_DELIVERY_DATE  
            ,cast ((MAX(FTTR.SCHEDULED_DELIVERY_DATE)-MAX(FTTR.UTC_SCHEDULED_DELIVERY_DATE))/3600 as decimal(4,2))  	AS TZ_OFFSET_SCHEDULED_DELIVERY_DATE
            ,cast ((MAX(FTTR.SCHEDULED_SHIPMENT_DATE) -MAX(FTTR.UTC_SCHEDULED_SHIPMENT_DATE) )/3600 as decimal(4,2))  	AS TZ_OFFSET_SCHEDULED_SHIPMENT_DATE  
    		  ,cast ((MAX(FTTR.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE))/3600 as decimal(4,2)) AS   TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE
          ,cast ((MAX(FTTR.LOAD_EARLIEST_PICKUP_DATE )-MAX(FTTR.UTC_LOAD_EARLIEST_PICKUP_DATE ))/3600 as decimal(4,2)) TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE  --c19.0
          ,cast ((MAX(FTTR.LOAD_LATEST_PICKUP_DATE) -MAX(FTTR.UTC_LOAD_LATEST_PICKUP_DATE) )/3600 as decimal(4,2)) TZ_OFFSET_LOAD_LATEST_PICKUP_DATE  --c19.0
            ,MAX(FTTR.LOAD_EARLIEST_PICKUP_DATE )			 AS LOAD_EARLIEST_PICKUP_DATE
            ,MAX(FTTR.LOAD_LATEST_PICKUP_DATE) 				 AS LOAD_LATEST_PICKUP_DATE
			,MAX(FTTR.UTC_LOAD_EARLIEST_PICKUP_DATE) 		 AS UTC_LOAD_EARLIEST_PICKUP_DATE    --c19.0
            ,MAX(FTTR.UTC_LOAD_LATEST_PICKUP_DATE )			 AS UTC_LOAD_LATEST_PICKUP_DATE  --c19.0
			,MAX(Case when fo.SOURCE_SYSTEM_KEY IN (1002,1024) then null 
   			else FTTR.LOAD_LATEST_DELIVERY_DATE END) as LoadLatestDeliveryDate
			,MAX(Case when fo.SOURCE_SYSTEM_KEY IN (1002,1024) then null 
   			else FTTR.UTC_LOAD_LATEST_DELIVERY_DATE END) as UTC_LoadLatestDeliveryDate 
      ,cast ((MAX(Case when fo.SOURCE_SYSTEM_KEY IN (1002,1024) then null 
   			else FTTR.LOAD_LATEST_DELIVERY_DATE END)-MAX(Case when fo.SOURCE_SYSTEM_KEY IN (1002,1024) then null 
   			else FTTR.UTC_LOAD_LATEST_DELIVERY_DATE END))/3600 as decimal(4,2)) TZ_OFFSET_LoadLatestDeliveryDate  --c19.0
        from {fact_order} fo
        join {fact_shipment} fs 
            on fs.UPS_ORDER_NUMBER = fo.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
        join sc360_uat.sc360_gold.digital_summary_orders parcels
            on parcels.UPSORDERNUMBER = fs.TRACKING_NUMBER and parcels.SOURCESYSTEMKEY = 1024
        LEFT JOIN SC360_UAT.SC360_SILVER.fact_transportation FTTR ON (
           FS.TRACKING_NUMBER=FTTR.UPS_ORDER_NUMBER AND FTTR.is_deleted = 0
           AND fttr.SOURCE_SYSTEM_KEY in(1024)	)
        where fo.is_deleted = 0 and fs.is_deleted = 0 and parcels.is_deleted = 0
        and fo.onboarded_customer_flag = 1
        and fo.SOURCE_SYSTEM_KEY in {source_system_key}
        and fo.source_system_key != 1024
        and (fo.dl_update_timestamp > '{hwm}' or parcels.dl_update_timestamp > '{hwm}' or fs.dl_update_timestamp > '{hwm}')
        --and fo.UPS_ORDER_NUMBER in ('30157859')
        and fo.UPS_ORDER_NUMBER in (select upsordernumber from sc360_gold_ps.digital_summary_milestone_activity_ctp)
        group by fo.UPS_ORDER_NUMBER, fo.SOURCE_SYSTEM_KEY, fo.IS_INBOUND

    """.format(**source_tables,hwm=hwm, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)
#T18.0 end

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
    --CREATE OR replace TEMP VIEW delta AS
    with cte as (
                SELECT C.source_system_key
                    ,C.ups_order_Number
                FROM {fact_order} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
                
                UNION
                
                SELECT CASE 
                        WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                            THEN FTTR.UPS_WMS_SOURCE_SYSTEM_KEY
                        ELSE FTTR.SOURCE_SYSTEM_KEY
                        END AS SOURCE_SYSTEM_KEY
                    ,CASE 
                        WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                            THEN FTTR.UPS_WMS_ORDER_NUMBER
                        ELSE FTTR.UPS_ORDER_NUMBER
                        END AS UPS_ORDER_NUMBER
                FROM {fact_transportation} FTTR
                WHERE FTTR.dl_update_timestamp >= '{hwm}' 
                AND FTTR.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
                
                UNION
                
                SELECT C.SourceSystemKey source_system_key
                    ,C.upsorderNumber ups_order_Number
                FROM {digital_summary_milestone_activity} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SourceSystemKey in {source_system_key} --T3.0
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                FROM {fact_order_line} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                FROM {fact_transportation_exception} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key}--T3.0 
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                FROM {fact_order_reference} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0 
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                FROM {fact_shipment} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0 
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ASN_HEADER_NUMBER
                FROM  {fact_inbound_line} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0

                --T18.0 start
                UNION
                select SourceSystemKey as SOURCE_SYSTEM_KEY, 
                        UPSOrderNumber as UPS_ORDER_NUMBER 
                from smallpack_stiched_orders
                --T18.0 end
                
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
                
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 0,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""select distinct o.Source_system_key ,o.Source_system_key as sourcesystemkey, o.CREATION_MONTH_KEY,o.CREATION_DATE_KEY
                FROM {fact_order} o --v9.0
                join delta d on o.source_system_key = d.source_system_key and o.ups_order_Number = d.ups_order_Number
                where (o.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  o.ORDER_PLACED_DATE is null end
         )
         and  o.Source_system_key in {source_system_key} --T2.4
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""

WITH fact_order_cte AS (
		SELECT 
             FTTR.CARRIER_MODE 							AS CARRIER_MODE 
            ,FTTR.UPS_ORDER_NUMBER 						AS UPS_TRANSPORT_ORDER_NUMBER
            ,FTTR.SOURCE_SYSTEM_KEY 					AS UPS_TRANSPORT_SOURCE_SYSTEM_KEY
            ,FTTR.SOURCE_ORDER_TYPE 					AS TRANS_SOURCE_ORDER_TYPE
            ,FTTR.SOURCE_ORDER_STATE 					AS SOURCE_ORDER_STATE
            ,NVL(FTTR.ACTUAL_SHIPMENT_DATE, SPO.ACTUAL_SHIPMENT_DATE) 					AS ACTUAL_SHIPMENT_DATE
            ,NVL(FTTR.ACTUAL_DELIVERY_DATE,SPO.ACTUAL_DELIVERY_DATE)  					AS ACTUAL_DELIVERY_DATE
            ,NVL(FTTR.SCHEDULED_DELIVERY_DATE,SPO.SCHEDULED_DELIVERY_DATE) 				AS SCHEDULED_DELIVERY_DATE
			--- T2.1 start
		    ,NVL(FTTR.ORIGINAL_SCHEDULED_DELIVERY_DATE,SPO.ORIGINAL_SCHEDULED_DELIVERY_DATE) As  ORIGINAL_SCHEDULED_DELIVERY_DATE
			,FTTR.LEVEL_OF_SERVICE_CODE                 AS 	LEVEL_OF_SERVICE_CODE
			,FTTR.CARRIER_CODE                 			AS 	CARRIER_CODE
		  --- T2.1 end	  
            ,NVL(FTTR.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE,SPO.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE) 	AS UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE
			,NVL(FTTR.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE,SPO.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE) AS TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE	--C10
            ,NVL(FTTR.UTC_SCHEDULED_DELIVERY_DATE,SPO.UTC_SCHEDULED_DELIVERY_DATE) 			AS UTC_SCHEDULED_DELIVERY_DATE
			,NVL(FTTR.TZ_OFFSET_SCHEDULED_DELIVERY_DATE,SPO.TZ_OFFSET_SCHEDULED_DELIVERY_DATE) 	AS TZ_OFFSET_SCHEDULED_DELIVERY_DATE	--C10
            ,NVL(FTTR.UTC_ACTUAL_DELIVERY_DATE,SPO.UTC_ACTUAL_DELIVERY_DATE) 				AS UTC_ACTUAL_DELIVERY_DATE 
			,NVL(FTTR.TZ_OFFSET_ACTUAL_DELIVERY_DATE,SPO.TZ_OFFSET_ACTUAL_DELIVERY_DATE) 		AS TZ_OFFSET_ACTUAL_DELIVERY_DATE	--C10
            ,NVL(FTTR.SCHEDULED_SHIPMENT_DATE,SPO.SCHEDULED_SHIPMENT_DATE) 				AS SCHEDULED_SHIPMENT_DATE
            ,NVL(FTTR.UTC_SCHEDULED_SHIPMENT_DATE,SPO.UTC_SCHEDULED_SHIPMENT_DATE)  			AS UTC_SCHEDULED_SHIPMENT_DATE
			,NVL(FTTR.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE,SPO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE) 	AS TZ_OFFSET_SCHEDULED_SHIPMENT_DATE	--C10
            ,NVL(FTTR.UTC_ACTUAL_SHIPMENT_DATE,SPO.UTC_ACTUAL_SHIPMENT_DATE) 				AS UTC_ACTUAL_SHIPMENT_DATE
			,NVL(FTTR.TZ_OFFSET_ACTUAL_SHIPMENT_DATE,SPO.TZ_OFFSET_ACTUAL_SHIPMENT_DATE) 		AS TZ_OFFSET_ACTUAL_SHIPMENT_DATE	--C10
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
			,NVL(FTTR.UTC_LOAD_EARLIEST_PICKUP_DATE,SPO.UTC_LOAD_EARLIEST_PICKUP_DATE) 		AS UTC_LOAD_EARLIEST_PICKUP_DATE    --c10
            ,NVL(FTTR.UTC_LOAD_LATEST_PICKUP_DATE,SPO.UTC_LOAD_LATEST_PICKUP_DATE) 			AS UTC_LOAD_LATEST_PICKUP_DATE  --c10
            ,NVL(FTTR.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE,SPO.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE) 	AS TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE  --c10
            ,NVL(FTTR.TZ_OFFSET_LOAD_LATEST_PICKUP_DATE,SPO.TZ_OFFSET_LOAD_LATEST_PICKUP_DATE) 	AS TZ_OFFSET_LOAD_LATEST_PICKUP_DATE  --c10
            ,FTTR.COLD_CHAIN_INDICATOR 					AS COLD_CHAIN_INDICATOR
            ,FTTR.SHIPMENT_ORDER_NUMBER 				AS SHIPMENT_ORDER_NUMBER_FTO --c7.0
			,null as LoadLatestDeliveryDate
            ,FTO.SOURCE_SYSTEM_KEY
            ,FTO.UPS_ORDER_NUMBER
            ,FTO.cust_GLD_ACCOUNT_MAPPED_KEY
            ,FTO.CARRIER_CARRIER_GROUP
            ,FTO.is_deleted
            ,case when FTO.source_system_key = 1002 and FTO.is_inbound = 1 then row_number() over(partition by FTO.ups_order_number order by FTO.dl_update_timestamp desc) else 0 end rn 
            ,FTO.CREATION_DATE_KEY
            ,FTO.CREATION_MONTH_KEY
            ,FTO.warehosue_BUILDING_CODE       -- T1.1                  
            ,FTO.BILL_TO                       -- T1.1 
            ,FTO.BILL_TO_NAME                  -- T1.1      
            ,FTO.BOFLAG                        -- T1.1
            ,FTO.ENTRY_DATE                    -- T1.1    
            ,FTO.HDR_HOLD_FLAG                 -- T1.1       
            ,FTO.HOLD_REASON_CODE              -- T1.1          
            ,FTO.DOM_ORDER_NUMBER              -- T1.1          
            ,FTO.SOURCE_ORDER_SUB_TYPE         -- T1.1               
            ,FTO.CUSTOMER_ORDER_NUMBER         -- T1.1               
            ,FTO.cust_CUSTOMER_ACCOUNT_SDUK    -- T1.1                    
            ,FTO.SUGG_LOCATION                 -- T1.1
            ,FTO.BACK_ORDER_FLAG_DATE          -- T1.1   
            ,FTO.BOFLAG_REASON_CODE            -- T1.1
            ,FTO.BOFLAG_REASON_DESCRIPTION     -- T1.1
            ,FTO.HOLD_ORDER_FLAG_DATE          -- T1.1
            ,FTO.HOLD_REASON_DESCRIPTION       -- T1.1
            ,FTO.cust_CUSTOMER_ACCOUNT_NAME    -- T1.1
            ,FTO.DONOT_SHIP_BEFORE_DATE        -- T1.1
			,FTO.UTC_DONOT_SHIP_BEFORE_DATE		--C10
			,FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE	--C10
            ,FTO.ORDER_CANCELLED_DATE          -- T1.1
            ,FTO.EST_SHIP_DATE                 -- T1.1
            ,FTO.SUGG_DESCRIPTION              -- T1.1
            ,FTO.BULD_COD_DESCRIPTION          -- T1.1
            ,FTO.ORIGINAL_ORDER_NO             -- T1.1
            ,FTO.FULL_ORDER_NO                 -- T1.1
            ,FTO.UPS_PREMIER_CATEGORY
            ,FTO.IS_INBOUND
            ,FTO.IS_MANAGED
            ,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY
            ,FTO.cust_DP_SERVICELINE_KEY
            ,FTO.cust_DP_ORGENTITY_KEY
            ,FTO.service_SERVICE_NAME
            ,FTO.local_SERVICE_NAME
            ,FTO.local_CARRIERNAME
            ,FTO.CARRIER_CARRIER_CODE
            ,FTO.CARRIER_CARRIER_NAME
            ,FTO.TRANSACTION_TYPE_ID
            ,FTO.SOURCE_SYSTEM_NAME
            ,FTO.warehosue_WAREHOUSE_CODE
            ,FTO.IS_ASN
            ,FTO.OrderStatusName
            ,FTO.SOURCE_ORDER_STATUS
            ,FTO.ORDER_CANCELLED_FLAG
            ,FTO.ORIGIN_LOCATION_SDUK
            ,FTO.ORDER_SDUK
            ,FTO.REFERENCE_ORDER_NUMBER
            ,FTO.CUSTOMER_PO_NUMBER
            ,FTO.ORDER_PLACED_DATE
            ,FTO.UTC_ORDER_PLACED_DATE
			,FTO.TZ_OFFSET_ORDER_PLACED_DATE	--C10
            ,FTO.ORDER_LATEST_ACTIVITY_DATE
            ,FTO.UTC_ORDER_LATEST_ACTIVITY_DATE
			,FTO.TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE	--C10
            ,FTO.UTC_ORDER_CANCELLED_DATE
			,FTO.TZ_OFFSET_ORDER_CANCELLED_DATE  --C10
            ,FTO.ORDER_SHIPPED_DATE
            ,FTO.UTC_ORDER_SHIPPED_DATE
			,FTO.TZ_OFFSET_ORDER_SHIPPED_DATE --C10
			,FTO.UTC_ORDER_COMPLETION_TIME--c10
			,FTO.TZ_OFFSET_ORDER_COMPLETION_TIME--c10
			,FTO.UTC_ENTRY_DATE--c10
			,FTO.TZ_OFFSET_ENTRY_DATE--c10
			,FTO.UTC_BACK_ORDER_FLAG_DATE--c10
			,FTO.TZ_OFFSET_BACK_ORDER_FLAG_DATE--c10
			,FTO.UTC_HOLD_ORDER_FLAG_DATE--c10
			,FTO.TZ_OFFSET_HOLD_ORDER_FLAG_DATE--c10
   			,FTO.UTC_DONOT_SHIP_AFTER_DATE		--C10
			,FTO.TZ_OFFSET_DONOT_SHIP_AFTER_DATE	--C10
            ,FTO.local_SERVICELEVELNAME
            ,FTO.CARRIER_LEVEL_OF_SERVICE_DESC
            ,FTO.CARRIER_LEVEL_OF_SERVICE_CODE
            ,FTO.DESTINATION_LOCATION_NAME
            ,FTO.origin_ADDRESS_LINE_1
            ,FTO.warehosue_ADDRESS_LINE_1
            ,FTO.origin_ADDRESS_LINE_2
            ,FTO.warehosue_ADDRESS_LINE_2
            ,FTO.origin_CITY
            ,FTO.warehosue_CITY
            ,FTO.origin_PROVINCE
            ,FTO.warehosue_PROVINCE
            ,FTO.origin_POSTAL_CODE
            ,FTO.warehosue_POSTAL_CODE
            ,FTO.origin_COUNTRY
            ,FTO.warehosue_COUNTRY
            ,FTO.DESTINATION_ADDRESS_LINE_1
            ,FTO.DESTINATION_ADDRESS_LINE_2
            ,FTO.DESTINATION_CITY
            ,FTO.DESTINATION_PROVINCE
            ,FTO.DESTINATION_POSTAL_CODE
            ,FTO.DESTINATION_COUNTRY
            ,FTO.SHIPMENT_COUNT
            ,FTO.STO_ORDER_COUNT
            ,FTO.ttm_TransactionTypeName
            ,FTO.FREIGHT_CARRIER_CODE
            ,FTO.WAYBILL_AIRBILL_NUM
            ,FTO.ORIGIN_TIME_ZONE
            ,FTO.DESTINATION_TIME_ZONE
            ,FTO.DESTINATION_LOCATION_CODE
            ,FTO.ORIGIN_LOCATION_CODE
            ,FTO.cust_EXT_CUSTOMER_ACCOUNT_NUMBER
            ,FTO.warehosue_WAREHOUSE_TIME_ZONE
            ,FTO.client_sduk
            ,FTO.DONOT_SHIP_AFTER_DATE
			,FTO.cust_COUNTRY     ---ADDED FOR CUSTOMER_CONFIG C11.0
			,FTO.cust_ACCOUNT_TYPE ---ADDED FOR CUSTOMER_CONFIG C11.0
   			,FTO.IS_INTERNATIONAL  -- T7.0
			,CASE WHEN --FTTR.UPS_ORDER_NUMBER is null and 																		--T18.0 uncomment this line
            spo.UPSOrderNumber is not null THEN 1 ELSE 0 END as Is_Semi_Orchestrated        							--T18.0 small pack striching
            --,CASE WHEN FTTR.UPS_ORDER_NUMBER is null THEN spo.TRACKING_NUMBER_list ELSE NULL END as TRACKING_NUMBER_list		--T18.0 small pack striching
            ,spo.TRACKING_NUMBER_list as TRACKING_NUMBER_list																	--T18.0 small pack striching
		FROM {fact_order} FTO
		join delta d on FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number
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
		 --T18.0 start
        JOIN smallpack_stiched_orders SPO 
        	on FTO.source_system_key = SPO.SourceSystemKey and FTO.ups_order_Number = SPO.UPSOrderNumber
        --T18.0 end
        where FTO.onboarded_customer_flag = 1
		AND FTO.SOURCE_SYSTEM_KEY in {source_system_key}--T3.0		
            AND NOT (
            NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
            AND FTO.SOURCE_SYSTEM_KEY = 1002
            AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.0
            )
            QUALIFY ROW_NUMBER() OVER(PARTITION BY  FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
		)
    	--- Start version 1.1 ----
        ,ItemNumber AS (
			select OL.UPS_ORDER_NUMBER,OL.SOURCE_SYSTEM_KEY,0 as IS_INBOUND,named_struct('SKU',collect_set(distinct itm.PART_NUMBER)) as ItemNumber
			from {fact_order_line} OL
			INNER JOIN delta FTV ON  OL.source_system_key = FTV.source_system_key and  OL.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER
			INNER JOIN {dim_item} itm
					ON OL.ITEM_SDUK=itm.ITEM_SDUK
					AND OL.SOURCE_SYSTEM_KEY=itm.SOURCE_SYSTEM_KEY
					AND OL.is_deleted = 0                         --c6.0
			WHERE itm.SOURCE_SYSTEM_KEY in {source_system_key}--T3.0
					AND OL.SOURCE_SYSTEM_KEY in {source_system_key}--T3.0
			group by OL.UPS_ORDER_NUMBER,OL.SOURCE_SYSTEM_KEY
        
        UNION
       
			---- v2.8 starts  --
			select IL.ASN_HEADER_NUMBER as UPS_ORDER_NUMBER,IL.SOURCE_SYSTEM_KEY,1 as IS_INBOUND, --T1.1 change --v5.0
			named_struct('SKU',collect_set(distinct itm.PART_NUMBER)) as ItemNumber
			from {fact_inbound_line} IL
			INNER JOIN delta FTV ON  IL.source_system_key = FTV.source_system_key and  IL.ASN_HEADER_NUMBER = FTV.UPS_ORDER_NUMBER
			INNER JOIN {dim_item} itm
					ON IL.ITEM_SDUK=itm.ITEM_SDUK
					AND IL.SOURCE_SYSTEM_KEY=itm.SOURCE_SYSTEM_KEY
			WHERE IL.SOURCE_SYSTEM_KEY in {source_system_key}--T3.0
					AND itm.SOURCE_SYSTEM_KEY in {source_system_key}--T3.0
			group by IL.ASN_HEADER_NUMBER,IL.SOURCE_SYSTEM_KEY --T1.1 change --v5.0
			---- v2.8 ends  --
        )
--- END version 1.1 ----

	,fact_order_line AS (
		SELECT FTOL.SOURCE_SYSTEM_KEY
			,FTOL.UPS_ORDER_NUMBER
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
					END) AS UTC_ShipmentLineCanceledDate	--C10
			,try_cast(max(CASE 
					WHEN nvl(FTOL.ORDER_LINE_CANCELLED_FLAG, 'Y') = 'Y'
						THEN FTOL.TZ_OFFSET_OL_CANCELLED_DATE
					ELSE NULL
					END) AS DECIMAL(4,2)) AS TZ_OFFSET_ShipmentLineCanceledDate	--C10
			--,SUM(FTOL.ORDER_LINE_QUANTITY) SKUQuantity_sum  --T9.0 Commented
      		,SUM(nvl(FTOL.ORDER_LINE_QUANTITY,0)) SKUQuantity_sum --T9.0

		FROM {fact_order_line} FTOL
		join delta d on FTOL.source_system_key = d.source_system_key and FTOL.ups_order_Number = d.ups_order_Number and FTOL.is_deleted=0
		AND FTOL.SOURCE_SYSTEM_KEY in {source_system_key}--T3.0
		GROUP BY FTOL.SOURCE_SYSTEM_KEY
			,FTOL.UPS_ORDER_NUMBER
	)
	--T18.0 start
    ,activity_union as (
    select sma.*
    from {digital_summary_milestone_activity} sma
    join fact_order_cte fto on sma.sourcesystemkey = fto.source_system_key and sma.upsordernumber = fto.ups_order_Number and fto.is_inbound = sma.is_inbound
    where fto.Is_Semi_Orchestrated = 0
    
    union

    select sma.*
    from sc360_uat.sc360_gold_ps.digital_summary_milestone_activity_ctp sma
    join (
      select ma.sourcesystemkey, ma.is_inbound, ma.UpsOrderNumber, ma.ActivityCode, 
              Max(ma.ActivityDate) as ActivityDate
      from sc360_uat.sc360_gold_ps.digital_summary_milestone_activity_ctp ma
      join smallpack_stiched_orders mp
        on ma.sourcesystemkey = mp.sourcesystemkey and ma.UpsOrderNumber = mp.UpsOrderNumber and ma.is_inbound = mp.is_inbound
	  join fact_order_cte fto on ma.sourcesystemkey = fto.source_system_key and ma.upsordernumber = fto.ups_order_Number and fto.is_inbound = ma.is_inbound
      where ma.is_deleted = 0 and fto.Is_Semi_Orchestrated = 1
      group by ma.sourcesystemkey, ma.is_inbound, ma.UpsOrderNumber, ma.ActivityCode, mp.TRACKING_NUMBER_list
      having sort_array(collect_list(distinct ma.trackingNumber)) = mp.TRACKING_NUMBER_list
    ) spma
    on (sma.sourcesystemkey = spma.sourcesystemkey and sma.UpsOrderNumber = spma.UpsOrderNumber and sma.is_inbound = spma.is_inbound
      and sma.ActivityCode = spma.ActivityCode and sma.ActivityDate = spma.ActivityDate) 
      or NVL(sma.TrackingNumber,'') = ''
    QUALIFY ROW_NUMBER() OVER ( 
  			PARTITION BY sma.SourceSystemKey,sma.UPSOrderNumber,sma.is_inbound, sma.ActivityCode,sma.ActivityDate
     		ORDER BY  sma.trackingNumber desc) = 1
  	)
    --T18.0 end
    ,Milestone_Activity AS (
		SELECT ma.SourceSystemKey
			,ma.AccountId
			,ma.UPSOrderNumber
			,MIN(CASE 
					WHEN ma.CurrentMilestoneFlag = 'Y'
						THEN ma.MilestoneOrder
					ELSE NULL
					END) AS MilestoneOrder
			,MAX(CASE 
					WHEN ma.ActivityName = 'Booking Created'
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ShipmentBookedDate
			,MAX(CASE 
					WHEN ma.ActivityName = 'Booking Created'
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_ShipmentBookedDate		--c10
			,MAX(CASE 
					WHEN ma.ActivityName = 'Booking Created'
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentBookedDate		--c10
			,MAX(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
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
							,'071'
							)
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_ShipmentEstimatedDeliveryDate	--C10
			,MAX(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'071'
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentEstimatedDeliveryDate  --C10
			,MAX(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER'  --v2.0
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' -- c2.9
							)
																								
						THEN case when UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' -- c2.9
																			 
							) then ma.ActivityDate else null end
					ELSE NULL
					END) AS ShipmentActualDeliveryDate
			,MAX(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER'  --v2.0
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' -- c2.9
							)
																								
						THEN case when UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' -- c2.9
																			 
							) then ma.UTC_ActivityDate else null end
					ELSE NULL
					END) AS UTC_ShipmentActualDeliveryDate	--C10
			,MAX(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER'  --v2.0
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' -- c2.9
							)
																								
						THEN case when UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' -- c2.9
																			 
							) then ma.TZ_OFFSET_ActivityDate else null end
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentActualDeliveryDate	--C10
			,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ShipmentActualpickupDatetime
			,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_ShipmentActualpickupDatetime	--C10
			,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentActualpickupDatetime	--C10
			,MAX(ma.ActivityDate) AS ActivityDate
			,MAX(ma.UTC_ActivityDate) AS UTC_ActivityDate	--C10
			,MAX(ma.TZ_OFFSET_ActivityDate) AS TZ_OFFSET_ActivityDate	--C10
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							)
						THEN 1
					ELSE 0
					END) AS activity_flag
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							)
						THEN ma.ActivityDate
					ELSE NULL
					END) AS estimatedDeliveryDateTime
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							)
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_estimatedDeliveryDateTime	--C10
			,try_cast(max(CASE 
					WHEN MA.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS DECIMAL(4,2)) AS TZ_OFFSET_estimatedDeliveryDateTime	--C10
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
					END) AS UTC_claimClosureDateTime	--C10
			,try_cast(max(CASE 
					WHEN ma.ActivityCode = 'CC'
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS DECIMAL(4,2)) AS TZ_OFFSET_claimClosureDateTime	--C10
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER' --v2.3
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' -- c2.9
							)
						THEN ma.ActivityDate
					ELSE NULL
					END) AS actualDeliveryDateTime_Movement
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER' --v2.3
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' -- c2.9
							)
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_actualDeliveryDateTime_Movement	--C10
			,try_cast(max(CASE 
					WHEN UPPER(ma.ActivityCode) IN (
							'D'
							,'D1'
							,'D9'
                            ,'DELIVER' --v2.3
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN' --c2.9
                            ,'DERIVED DESTINATION SCAN'
                            ,'REGULAR DELIVERY SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN'
                            ,'ARRIVE CONSIGNEE'
                            ,'DEPART CONSIGNEE' -- c2.9
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS DECIMAL(4,2)) AS TZ_OFFSET_actualDeliveryDateTime_Movement	--C10
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							)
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
									 
							)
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
									 
							)
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_m1_ActualDeliveryDateTime	--C10
			,try_cast(max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
									 
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS DECIMAL(4,2)) AS TZ_OFFSET_m1_ActualDeliveryDateTime	--C10
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'071'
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
							)
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_ma_shipmentEstimatedDateTime	--C10
			,try_cast(max(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'071'
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS DECIMAL(4,2)) AS TZ_OFFSET_ma_shipmentEstimatedDateTime	--C10
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							)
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
					END) AS UTC_ma_shipmentReceivedDate	--C10
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'RECS'
							,'REC30'
							,'REC90'
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ma_shipmentReceivedDate	--C10
			,max(
				case when MA.MilestoneName <> 'PUTAWAY' AND  MA.CurrentMilestoneFlag = 'Y' then ma.ActivityDate else null end)
				 AS ma_ActivityDate_1
			,max(
				case when MA.MilestoneName <> 'PUTAWAY' AND  MA.CurrentMilestoneFlag = 'Y' then ma.UTC_ActivityDate else null end)
				 AS UTC_ma_ActivityDate_1	--C10
			,try_cast(max(
				case when MA.MilestoneName <> 'PUTAWAY' AND  MA.CurrentMilestoneFlag = 'Y' then ma.TZ_OFFSET_ActivityDate else null end) AS DECIMAL(4,2))
				 AS TZ_OFFSET_ma_ActivityDate_1	--C10
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90') and MA.MilestoneName <> 'PUTAWAY' AND MA.CurrentMilestoneFlag = 'Y' then ma.ActivityDate else null end ) AS ma_ActivityDate_2
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90') and MA.MilestoneName <> 'PUTAWAY' AND MA.CurrentMilestoneFlag = 'Y' then ma.UTC_ActivityDate else null end ) AS UTC_ma_ActivityDate_2	--C10
			,try_cast(max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90') and MA.MilestoneName <> 'PUTAWAY' AND MA.CurrentMilestoneFlag = 'Y' then ma.TZ_OFFSET_ActivityDate else null end ) AS DECIMAL(4,2)) AS TZ_OFFSET_ma_ActivityDate_2	--C10
			,max(
				ma.ActivityDate
				) AS ma_ActivityDate_3
			,max(
				ma.UTC_ActivityDate
				) AS UTC_ma_ActivityDate_3	--C10
			,try_cast(max(
				ma.TZ_OFFSET_ActivityDate
				) AS DECIMAL(4,2)) AS TZ_OFFSET_ma_ActivityDate_3	--C10
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90')  then ma.ActivityDate else null end 
				) AS ma_ActivityDate_4
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90')  then ma.UTC_ActivityDate else null end 
				) AS UTC_ma_ActivityDate_4	--C10
			,try_cast(max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90')  then ma.TZ_OFFSET_ActivityDate else null end 
				) AS DECIMAL(4,2)) AS TZ_OFFSET_ma_ActivityDate_4	--C10
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN ( ----CH1.0----
							'D'
							,'D1'
							,'D9'
							----CH1.0----
              ,'REGULAR DELIVERY SCAN'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN' 
							----CH1.0----
							)
						THEN ma.PROOF_OF_DELIVERY_NAME
					ELSE NULL
					END) AS proof_of_delivery_name -- change log
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN ( ----CH1.0----
							'D'
							,'D1'
							,'D9'
							----CH1.0----
              ,'REGULAR DELIVERY SCAN'
              ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
              ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
              ,'UPS DELIVERY TO ACCESS POINT SCAN'
              ,'USPS DELIVERY TO CUSTOMER SCAN' 
							----CH1.0----
							)
						THEN ma.PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS proof_of_delivery_date_time -- change log
				---c10 starts---
			,max(CASE 
					WHEN UPPER(ma.ActivityCode) IN ( ----CH1.0----
							'D'
							,'D1'
							,'D9'
							----CH1.0----
                            ,'REGULAR DELIVERY SCAN'
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN' 
							----CH1.0----
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.UTC_PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS UTC_proof_of_delivery_date_time
			,try_cast(max(CASE 
					WHEN UPPER(ma.ActivityCode) IN ( ----CH1.0----
							'D'
							,'D1'
							,'D9'
							----CH1.0----
                            ,'REGULAR DELIVERY SCAN'
                            ,'CUSTOMER PICKUP FROM ACCESS POINT SCAN'
                            ,'UPS PREMIER PACKAGE DELIVERY TO CUSTOMER SCAN'
                            ,'UPS DELIVERY TO ACCESS POINT SCAN'
                            ,'USPS DELIVERY TO CUSTOMER SCAN' 
							----CH1.0----
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS DECIMAL(4,2)) AS TZ_OFFSET_proof_of_delivery_date_time
			---c10 ends---
			,max(CASE 
					WHEN lower(ma.ActivityCode) = 'shipped'
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ActualShippedDate
			,max(CASE 
					WHEN lower(ma.ActivityCode) = 'shipped'
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_ActualShippedDate
			,max(CASE 
					WHEN lower(ma.ActivityCode) = 'shipped'
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ActualShippedDate
		/*FROM {digital_summary_milestone_activity} ma
		join delta d on ma.sourcesystemkey = d.source_system_key and ma.upsorderNumber = d.ups_order_Number*/
		FROM activity_union ma				--T18.0
		WHERE ma.is_deleted = 0
		AND ma.SOURCESYSTEMKEY in {source_system_key}--T3.0
		GROUP BY SourceSystemKey
			,AccountId
			,UPSOrderNumber
		)
    --T18.0 start
		,milestone_union as (
			select sma.*
			from {digital_summary_milestone_activity} sma
			join fact_order_cte fto on sma.sourcesystemkey = fto.source_system_key and sma.upsordernumber = fto.ups_order_Number and fto.is_inbound = sma.is_inbound
			where fto.Is_Semi_Orchestrated = 0 and  NVL(sma.MilestoneName,'') <> '' and sma.is_deleted = 0
			
			union

			select sma.*
			from sc360_uat.sc360_gold_ps.digital_summary_milestone_activity_ctp sma
			join (
			select ma.sourcesystemkey, ma.is_inbound, ma.UpsOrderNumber, ma.MilestoneName, 
					Max(ma.ActivityDate) as ActivityDate
			from sc360_uat.sc360_gold_ps.digital_summary_milestone_activity_ctp ma
			join smallpack_stiched_orders mp
				on ma.sourcesystemkey = mp.sourcesystemkey and ma.UpsOrderNumber = mp.UpsOrderNumber and ma.is_inbound = mp.is_inbound
			join fact_order_cte fto 
   			on ma.sourcesystemkey = fto.source_system_key and ma.upsordernumber = fto.ups_order_Number and fto.is_inbound = ma.is_inbound
			where ma.is_deleted = 0 and NVL(ma.MilestoneName,'') <> '' and fto.is_semi_orchestrated = 1
			group by ma.sourcesystemkey, ma.is_inbound, ma.UpsOrderNumber, ma.MilestoneName, mp.TRACKING_NUMBER_list
			) spma
			on (sma.sourcesystemkey = spma.sourcesystemkey and sma.UpsOrderNumber = spma.UpsOrderNumber and sma.is_inbound = spma.is_inbound
			and sma.MilestoneName = spma.MilestoneName and sma.ActivityDate = spma.ActivityDate) 
			or (NVL(sma.TrackingNumber,'') = '' and sma.is_deleted = 0 and NVL(sma.MilestoneName,'') <> '')
			QUALIFY ROW_NUMBER() OVER ( 
					PARTITION BY sma.SourceSystemKey,sma.UPSOrderNumber,sma.is_inbound,sma.ActivityCode,sma.MilestoneName
					ORDER BY  sma.trackingNumber desc) = 1
		)
		--T18.0 end
	--T17.0 start
	,CurrentMilestone AS (
		SELECT ma.*,(MilestoneName) CurrentMilestoneName
				,(try_cast(ActivityDate AS TIMESTAMP)) CurrentMilestoneDate
		--FROM {digital_summary_milestone_activity} ma
		FROM milestone_union ma		--T18.0
		JOIN fact_order_cte fto on ma.sourcesystemkey = fto.source_system_key 
  				and ma.upsorderNumber = fto.ups_order_Number
				and ma.AccountId = fto.cust_GLD_ACCOUNT_MAPPED_KEY
				--and FTO.TRANSACTION_TYPE_ID = ma.TransactionTypeId		--handling international to domestic conversion		--T18.0 todo:CORRECT TOMORROW
		WHERE ma.CurrentMilestoneFlag = 'Y' and NVL(ma.MilestoneName,'') <> ''
			and ma.is_deleted = 0 AND ma.SOURCESYSTEMKEY in {source_system_key}
		QUALIFY ROW_NUMBER() OVER ( 
  			PARTITION BY ma.SourceSystemKey,ma.UPSOrderNumber,ma.AccountId 
     		ORDER BY ma.MilestoneOrder desc, ma.ActivityDate DESC ) = 1
       )
	--,Milestone AS (
	--	SELECT SMA.SourceSystemKey
	--		,SMA.AccountId
	--		,SMA.UPSOrderNumber
	--		,MAX(SMA.MilestoneName) CurrentMilestoneName
	--		,MAX(try_cast(SMA.MilestoneDate AS TIMESTAMP)) CurrentMilestoneDate
	--	FROM Milestone_Activity MA
	--	INNER JOIN {digital_summary_milestone_activity} SMA ON 
  	--			MA.SourceSystemKey = SMA.SourceSystemKey
	--		AND MA.AccountId = SMA.AccountId
	--		AND MA.UPSOrderNumber = SMA.UPSOrderNumber
	--		AND MA.MilestoneOrder = SMA.MilestoneOrder
	--		AND SMA.is_deleted = 0
   	--	WHERE SMA.SOURCESYSTEMKEY in {source_system_key}
	--	GROUP BY SMA.SourceSystemKey
	--		,SMA.AccountId
	--		,SMA.UPSOrderNumber
	--	)
	--T17.0 end
 
    ,inbound_line_sil AS (
			select sil.UPSOrderNumber
				,sil.SourceSystemKey
                ,sum(sil.inbound_line_count) AS inbound_line_count
                ,SUM(sil.inbound_ShippedQuantity_sum) inbound_ShippedQuantity_sum
                ,SUM(nvl(sil.inbound_cases_sum,0)) inbound_cases_sum
				,collect_set(named_struct('UPSASNNumber' , nvl(sil.UPSASNNumber, '') , 'inbound_line_count' , nvl(sil.inbound_line_count, ''),'inbound_ShippedQuantity_sum' , nvl(sil.inbound_ShippedQuantity_sum, ''),'inbound_cases_sum' , nvl(sil.inbound_cases_sum, '') )) AS inbound_shipment_listing
				from 
			(
			SELECT  
                d.ups_order_number UPSOrderNumber
				,d.Source_System_Key SourceSystemKey
				,d.ups_order_number UPSASNNumber	 
				,COUNT(d.ups_order_number) AS inbound_line_count
                ,SUM(OL.INBND_LINE_SHIPPED_QTY) inbound_ShippedQuantity_sum
                ,SUM(nvl(null,0)) inbound_cases_sum --replace null with ol.CASES
			FROM delta d
			--v1.9
            left join {fact_inbound_line} OL on d.ups_order_number = OL.ASN_HEADER_NUMBER AND d.Source_System_Key = OL.Source_System_Key
			    AND ol.is_deleted = 0
            group by d.ups_order_number
				,d.Source_System_Key
			) sil
			group by sil.UPSOrderNumber
				,sil.SourceSystemKey
            )
	-------------------T18.0 Start----------------------------------------------------------
	,max_exception AS (
		SELECT  EX.UPS_ORDER_NUMBER carrierShipmentNumber
		,o.UPS_ORDER_NUMBER UPSOrderNumber 
		,o.UPS_TRANSPORT_ORDER_NUMBER 
		,o.SOURCE_SYSTEM_KEY SourceSystemKey 
			,EX.SOURCE_SYSTEM_KEY ExceptionSourceSystemKey
			,O.client_sduk --T2.6 
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS ExceptionCreatedDate ----version c3.20
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_ExceptionCreatedDate
            ,EX.UTC_EXCEPTION_CREATED_DATE_OTZ AS UTCExceptionCreatedDate -- version c3.23
			,EX.EXCEPTION_CREATED_DATE_OTZ OTZ_ExceptionCreatedDate
			,try_cast(EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ AS DECIMAL(4,2)) AS TZ_OFFSET_ExceptionCreatedDate  --C10
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS OTZExceptionCreatedDate -- version c3.23
			,EX.LOFST_EXCEPTION_CREATED_DATE_OTZ LOFST_ExceptionCreatedDate_OTZ
			,EX.EXCEPTION_CREATED_DATE_DTZ ExceptionCreatedDate_DTZ
			,EX.LOFST_EXCEPTION_CREATED_DATE_DTZ LOFST_ExceptionCreatedDate_DTZ
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_OTZ_ExceptionCreatedDate --C10
			,try_cast(EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ AS DECIMAL(4,2)) TZ_OFFSET_OTZ_ExceptionCreatedDate --C10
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
			,EX.EXCEPTION_TYPE, --CH1.4
  				EX.EXCEPTION_CAUSE, --CH1.4
  				EX.EXCEPTION_ERROR --CH1.4
			,row_number() over (partition by EX.SOURCE_SYSTEM_KEY,EX.UPS_ORDER_NUMBER order by EX.EXCEPTION_CREATED_DATE_OTZ desc) exception_rn --CH1.4
		FROM fact_order_cte o
		JOIN {fact_transportation_exception} EX ON O.UPS_TRANSPORT_ORDER_NUMBER = EX.UPS_ORDER_NUMBER
		AND EX.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
		and Ex.is_deleted = 0
		LEFT JOIN {map_milestone_activity} MMA ON MMA.ActivityCode = EX.EXCEPTION_EVENT
			AND MMA.SOURCE_SYSTEM_KEY = EX.SOURCE_SYSTEM_KEY 
		LEFT JOIN Milestone_Activity MA ON o.UPS_ORDER_NUMBER = MA.UPSOrderNumber
			AND o.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
   --smallpack stitching---
			UNION
			SELECT EX.UPS_ORDER_NUMBER carrierShipmentNumber
			,o.UPS_ORDER_NUMBER UPSOrderNumber 
			,o.UPS_TRANSPORT_ORDER_NUMBER
			,o.SOURCE_SYSTEM_KEY SourceSystemKey
			,EX.SOURCE_SYSTEM_KEY ExceptionSourceSystemKey
			,O.client_sduk --T2.6 
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS ExceptionCreatedDate ----version c3.20
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_ExceptionCreatedDate
            ,EX.UTC_EXCEPTION_CREATED_DATE_OTZ AS UTCExceptionCreatedDate -- version c3.23
			,EX.EXCEPTION_CREATED_DATE_OTZ OTZ_ExceptionCreatedDate
			,try_cast(EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ AS DECIMAL(4,2)) AS TZ_OFFSET_ExceptionCreatedDate  --C10
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS OTZExceptionCreatedDate -- version c3.23
			,EX.LOFST_EXCEPTION_CREATED_DATE_OTZ LOFST_ExceptionCreatedDate_OTZ
			,EX.EXCEPTION_CREATED_DATE_DTZ ExceptionCreatedDate_DTZ
			,EX.LOFST_EXCEPTION_CREATED_DATE_DTZ LOFST_ExceptionCreatedDate_DTZ
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_OTZ_ExceptionCreatedDate --C10
			,try_cast(EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ AS DECIMAL(4,2)) TZ_OFFSET_OTZ_ExceptionCreatedDate --C10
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
			,EX.EXCEPTION_TYPE, --CH1.4
  				EX.EXCEPTION_CAUSE, --CH1.4
  				EX.EXCEPTION_ERROR --CH1.4
			,row_number() over (partition by EX.SOURCE_SYSTEM_KEY,EX.UPS_ORDER_NUMBER order by EX.EXCEPTION_CREATED_DATE_OTZ desc) exception_rn --CH1.4
		
		FROM fact_order_cte o
		INNER JOIN {fact_shipment} fs on o.UPS_ORDER_NUMBER = fs.UPS_ORDER_NUMBER AND o.SOURCE_SYSTEM_KEY = fs.SOURCE_SYSTEM_KEY
		JOIN {fact_transportation_exception} EX ON fs.TRACKING_NUMBER = EX.UPS_ORDER_NUMBER 
		AND EX.SOURCE_SYSTEM_KEY in (1024)
		and Ex.is_deleted = 0
		LEFT JOIN {map_milestone_activity} MMA ON MMA.ActivityCode = EX.EXCEPTION_EVENT
		AND MMA.SOURCE_SYSTEM_KEY = EX.SOURCE_SYSTEM_KEY 
		LEFT JOIN Milestone_Activity MA ON o.UPS_ORDER_NUMBER = MA.UPSOrderNumber
		AND o.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
		)
  -------------------T18.0 End----------------------------------------------------------
	----------------- c1.1 Advance Search --------------            
            ,inbound_line_receiptNumbers AS (
                select 
                rcpt.UPSOrderNumber
				,rcpt.SourceSystemKey    
				,named_struct('ReceiptNumber',collect_set(distinct rcpt.ReceiptNumber )) as ReceiptNumber
				from 
			(
			SELECT  
                d.ups_order_number UPSOrderNumber
				,d.Source_System_Key SourceSystemKey							
                ,OL.RCPT_HEADER_NUMBER ReceiptNumber
			FROM delta d
			join {fact_inbound_line} OL on d.ups_order_number = OL.ASN_HEADER_NUMBER
				AND d.Source_System_Key = OL.Source_System_Key
			    AND ol.is_deleted = 0
			and OL.Source_System_Key in {source_system_key}--T3.0
            group by d.ups_order_number
				,d.Source_System_Key
                ,OL.RCPT_HEADER_NUMBER
                
			) rcpt
			group by rcpt.UPSOrderNumber
				,rcpt.SourceSystemKey   
			)             
            ---------------- c1.1 Advance Search ------
	,trans_missed_delivery AS (
        select o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY,
            count(*) MissedDeliveredCount 
        from fact_order_cte  o
        INNER JOIN CurrentMilestone ML ON (				--T17.0
            o.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
            AND o.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
            AND o.UPS_ORDER_NUMBER = ML.UPSOrderNumber  
			)
        where ML.CurrentMilestoneNAME in ('TRANSPORTATION PLANNING','IN TRANSIT','CUSTOMS','PICKUP READY','LOADING BEGIN','PICKED UP','BOOKED') 
            and coalesce(o.OrderStatusName, o.SOURCE_ORDER_STATUS,'') <> 'Cancelled' --c8.0
            and nvl(o.ORDER_CANCELLED_FLAG,'N') <> 'Y' AND o.SOURCE_SYSTEM_KEY in {source_system_key}
        group by o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY
            )
            -------------------T1.0---------------------------------------------------------
     ,trans_missed_delivery_managed AS (
        select o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY,
            count(*) MissedDeliveredCount_managed 
        from fact_order_cte  o
        INNER JOIN CurrentMilestone ML ON (				--T17.0
            o.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
            AND o.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
            AND o.UPS_ORDER_NUMBER = ML.UPSOrderNumber )
        where ML.CurrentMilestoneNAME in ('TRANSPORTATION PLANNING','IN TRANSIT','CUSTOMS','PICKUP READY') 
            and NVL(o.OrderStatusName, o.SOURCE_ORDER_STATUS) <> 'Cancelled' and o.IS_MANAGED=1
            and nvl(o.ORDER_CANCELLED_FLAG,'N') <> 'Y'
            and o.SOURCE_SYSTEM_KEY in {source_system_key}
        group by o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY
		)
            -------------------T1.0----------------------------------------------------------
    -------------------T18.0 Start----------------------------------------------------------
	,exception AS (
		SELECT UPSOrderNumber
			,SourceSystemKey
			,client_sduk --T2.6
			,array_sort(collect_set(CASE 
					WHEN max_exception_rn = 1
						THEN named_struct('exceptionReason', nvl(me.ExceptionReason, ''), 'exceptionType', nvl(me.exceptionType, ''), 'ExceptionCreatedDate',nvl(me.ExceptionCreatedDate, ''),'ExceptionDescription',nvl(me.ExceptionDescription,''), 'ExceptionPrimaryIndicator', nvl(ExceptionPrimaryIndicator, ''),'UTC_ExceptionCreatedDate',nvl(me.UTC_ExceptionCreatedDate,''),'TZ_OFFSET_ExceptionCreatedDate', try_cast(me.TZ_OFFSET_ExceptionCreatedDate as decimal(4,2)),'carrierShipmentNumber',nvl(carrierShipmentNumber, ''))--version c3.20  --c19.0
					ELSE NULL
					END)) AS exception_list1
			,array_sort(collect_set(CASE 
					WHEN max_exception2_rn = 1
						THEN named_struct('exceptionReason', nvl(me.ExceptionReason, ''), 'exceptionType', nvl(me.exceptionType, ''), 'ExceptionCreatedDate',nvl(me.ExceptionCreatedDate, ''),'ExceptionDescription',nvl(me.ExceptionDescription,''),'ExceptionPrimaryIndicator', nvl(ExceptionPrimaryIndicator, ''),'UTCExceptionCreatedDate',nvl(me.UTCExceptionCreatedDate, ''),'OTZExceptionCreatedDate',nvl(me.OTZExceptionCreatedDate,''),'UTC_OTZ_ExceptionCreatedDate',nvl(me.UTC_OTZ_ExceptionCreatedDate,''),'TZ_OFFSET_OTZ_ExceptionCreatedDate',try_cast(me.TZ_OFFSET_OTZ_ExceptionCreatedDate as decimal(4,2)),'TZ_OFFSET_ExceptionCreatedDate',try_cast(me.TZ_OFFSET_ExceptionCreatedDate as decimal(4,2)),'carrierShipmentNumber',nvl(carrierShipmentNumber, '') )--version c3.20 --version c3.23
					ELSE NULL
					END)) AS exception_list2  
			,array_sort(collect_set(named_struct('exceptionType', nvl(ExceptionType, ''), 'ExceptionReasonType', nvl(ExceptionReasonType, ''), 'exceptionReason', nvl(exceptionReason, ''), 'ExceptionDescription',nvl(ExceptionDescription,''),'ExceptionPrimaryIndicator', nvl(ExceptionPrimaryIndicator, ''), 'ExceptionCategory', nvl(ExceptionCategory, ''), 'OTZ_ExceptionCreatedDate', nvl(OTZ_ExceptionCreatedDate, ''),'UTC_OTZ_ExceptionCreatedDate',nvl(UTC_OTZ_ExceptionCreatedDate, ''),'UTC_ExceptionCreatedDate', nvl(UTC_ExceptionCreatedDate, ''),'ExceptionCreatedDate',nvl(ExceptionCreatedDate,''),'TZ_OFFSET_OTZ_ExceptionCreatedDate',try_cast(TZ_OFFSET_OTZ_ExceptionCreatedDate as decimal(4,2)),'TZ_OFFSET_ExceptionCreatedDate',try_cast(TZ_OFFSET_ExceptionCreatedDate as decimal(4,2)),'carrierShipmentNumber',nvl(carrierShipmentNumber, '')))) AS exception_list3
            ,lower(array_join(collect_set(trim(SUBSTRING_INDEX(nvl(exceptionReason, ''),'*',3))) ,'|')) as exceptionReason_cleansed -- version c4.0
            ,array_join(collect_set(case when me.ExceptionReason <>'' then trim(nvl(me.ExceptionReason, '')) end ),'|') as normalized_exceptionReason -- c35.0
            ,array_join(collect_set(case when me.exceptionType <>'' then me.exceptionType end ), '|') as normalized_exceptionType -- c35.0
            ,max(me.ExceptionCreatedDate) as normalized_exceptionDateTime   --c35.0
			,count(me.ExceptionCreatedDate) as total_exception --T5.0
		FROM max_exception me
		GROUP BY UPSOrderNumber
			,SourceSystemKey
			,client_sduk --T2.6
		)
  -------------------T18.0 End----------------------------------------------------------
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
		FROM sc360_uat.sc360_gold_ps.digital_summary_milestone_activity_ctp MA ---T18.0
		join delta d on ma.sourcesystemkey = d.source_system_key and ma.upsorderNumber = d.ups_order_Number
		WHERE MA.is_deleted = 0
			AND MA.SOURCESYSTEMKEY in {source_system_key}
	)
	--T7.0 end
	,last_location AS (
		SELECT MA.UPSOrderNumber
			,MA.SourceSystemKey
			,MA.ACTIVITY_NOTES
			,MA.ActivityDate
			,ROW_NUMBER() OVER (
				PARTITION BY UPSOrderNumber ORDER BY ActivityDate DESC
				) ROWNUM
		FROM last_activity MA
		WHERE MA.ACTIVITY_NOTES IS NOT NULL
   			AND MA.ACTIVITY_NOTES <> '' --v2.9
			AND MA.ActivityCode NOT IN ('AB','E')
		)
	,last_location_wn_nt_delivered AS (
		SELECT *
		FROM (
			SELECT MA.UPSOrderNumber
				,MA.SourceSystemKey
				,MA.ACTIVITY_NOTES
				,MA.ActivityDate
				,ROW_NUMBER() OVER (
					PARTITION BY UPSOrderNumber ORDER BY ActivityDate DESC
					) RN
			FROM sc360_uat.sc360_gold_ps.digital_summary_milestone_activity_ctp MA ANTI ----T18.0
			JOIN (
				SELECT DISTINCT UPSOrderNumber
				FROM sc360_uat.sc360_gold_ps.digital_summary_milestone_activity_ctp ----T18.0
				WHERE is_deleted = 0
					AND ActivityCode IN (
						'D1'
						,'DELIVER'
		
						)
								  
				) D ON MA.UPSOrderNumber = D.UPSOrderNumber
			WHERE MA.is_deleted = 0
				AND MA.SOURCESYSTEMKEY in {source_system_key}--T3.0
				AND MA.ACTIVITY_NOTES IS NOT NULL
				AND MA.ActivityCode NOT IN (
					'AB'
					,'E'
					)
			)
		WHERE RN = 1
		)

	,in_max_act_name AS (
		SELECT collect_set(named_struct('ActivityName', nvl(MMA.ActivityName, ''), 'MilestoneName', nvl(MA.MilestoneName, ''))) AS in_Activity_name_LIST
        ,collect_set(named_struct('WIP_ActivityName', nvl(MMA.ActivityName,''),
                                  'upper_WIP_ActivityName',upper(MMA.ActivityName),
                                  'Type',CASE 
                                   WHEN MA.is_inbound=0 THEN 'OUT' 
                                   WHEN MA.is_inbound=1 THEN 'IN' 
                                   WHEN MA.is_inbound=2 THEN 'MM' 
                                   WHEN MA.is_inbound=3 THEN 'DOM' --T1.1
                                   END,
                         'WIPActivityOrderId', null,'ActivityCode', nvl(MA.ActivityCode, ''), 'ActivityDate', nvl(MA.ActivityDate,''),'MilestoneName', nvl(MA.MilestoneName, ''))) AS in_Activity_name_LIST_PS --v1.8  --CH1.1 --T10.0
        ,tmpActivity.UPSOrderNumber
			,tmpActivity.SourceSystemKey
		FROM Milestone_Activity tmpActivity
		INNER JOIN milestone_union MA ON MA.is_deleted = 0		--T18.0
		--INNER JOIN {digital_summary_milestone_activity} MA ON MA.is_deleted = 0
			AND tmpActivity.UPSOrderNumber = MA.UPSOrderNumber
			AND tmpActivity.SourceSystemKey = MA.SourceSystemKey
			AND tmpActivity.ActivityDate_CurrMile = MA.ActivityDate
		INNER JOIN {map_milestone_activity} MMA ON MMA.ActivityName = MA.ActivityName
			AND MMA.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
		WHERE MMA.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
  			AND MA.SOURCESYSTEMKEY in {source_system_key}  --T3.0
		GROUP BY tmpActivity.UPSOrderNumber
			,tmpActivity.SourceSystemKey
		)
    ,max_activity_name AS (
        SELECT collect_set(named_struct('WIP_ActivityName', nvl(WA.WIP_ActivityName,''),
                                  'upper_WIP_ActivityName',upper(WA.WIP_ActivityName),
                                  'Type',nvl(WA.Type, ''),
                         'WIPActivityOrderId', nvl(WA.WIPActivityOrderId, ''),
						 'ActivityCode' ,nvl(tmpActivity.ActivityCode, ''), 
						 'ActivityDate' , nvl(tmpActivity.ActivityDate,''),
						 'MilestoneName', nvl(WA.MilestoneName, ''))) AS Activity_name_LIST --CH1.1 --T10.0
            ,tmpActivity.UPSOrderNumber
            ,tmpActivity.SourceSystemKey
        	,upper(WA.WIP_ActivityName) as CurrentWIPActivityName	--T17.0
			,upper(WA.Type) as CurrentWIPActivityType				--T17.0
        FROM CurrentMilestone tmpActivity							--T17.0
            INNER JOIN {wh_wip_mapping_activity} WA ON tmpActivity.ActivityName = WA.ActivityName
                AND tmpActivity.SourceSystemKey = WA.SOURCE_SYSTEM_KEY       
        WHERE tmpActivity.SOURCESYSTEMKEY in {source_system_key} --T3.0
        	AND WA.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
        GROUP BY tmpActivity.UPSOrderNumber
            ,tmpActivity.SourceSystemKey
            ,upper(WA.WIP_ActivityName)							--T17.0
			,upper(WA.Type)										--T17.0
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
            ,NULL ATTRIBUTE4 --version c10.0 Dechra changes									   
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
                AND FS.is_deleted = 0 --c4.3
				)
		WHERE FS.SOURCE_SYSTEM_KEY in {source_system_key}
			AND (
				COALESCE(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP, '') NOT IN (
				'LTL'
				,'TL'
				)
			OR (
				FTO.IS_INBOUND = 0
				AND FTO.IS_MANAGED = 0
				)
			OR FTO.UPS_TRANSPORT_ORDER_NUMBER IS NULL
                )
		UNION
		
		SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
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
            ,NULL ATTRIBUTE4 --version c10.0 Dechra changes										   
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
                and FS.is_deleted = 0
				)
		WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
				'LTL'
				,'TL'
				)
            AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--T3.0
                

      --Added the below UNION clause as part of CL 696 V2.1
   UNION
            SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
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
            ,NULL ATTRIBUTE4 --version c10.0 Dechra changes
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				)
		WHERE 
				(
				FTO.IS_INBOUND = 2
				AND FTO.IS_DELETED = 0
				AND FTO.SOURCE_SYSTEM_KEY = 1002
				AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--T3.0
				) 
		)
	,tracking AS (
		SELECT SOT.UPSOrderNumber as UPSOrderNumber
			,SOT.sourcesystemkey as sourcesystemkey
            ,MIN(SOT.TemperatureRange_Min) as TemperatureRange_Min  --T2.0 change
			,MAX(SOT.TemperatureRange_Max) as TemperatureRange_Max  --T2.0 change
			,COUNT(CASE 
					WHEN SOT.TRACKING_NUMBER IS NOT NULL
						THEN SOT.TRACKING_NUMBER
					ELSE NULL
					END) CarrierShipmentCount ---version 1.5
			,collect_set(nvl(SOT.TRACKING_NUMBER, "")) AS TRACKING_NUMBER_LIST
            ,Sum(nvl(try_cast(SOT.SHIPMENT_QUANTITY AS INT), 0)) as Sumshipmenquantity
			,collect_set(named_struct('ShipmentDimensions', nvl(SOT.ShipmentDimensions, ''), 
                'ShipmentWeight', nvl(SOT.ShipmentWeight, ''), 
                'Tracking_Number', CASE WHEN SOT.TRACKING_NUMBER IS NOT NULL THEN SOT.TRACKING_NUMBER ELSE NULL END, 
                'CarrierCode', nvl(SOT.CarrierCode, ''), 
                'CarrierType', nvl(SOT.CarrierType, ''), 
                'carrierName', nvl(SOT.Carrier, ''), 
                'ShipmentDimensions_UOM', nvl(SOT.ShipmentDimensions_UOM, ''), 
                'ShipmentWeight_UOM', nvl(SOT.ShipmentWeight_UOM, ''), 
                'LOAD_AREA', nvl(SOT.LOAD_AREA, ''), 
                'ShipmentDescription', nvl(SOT.SHIPMENT_DESCRIPTION, ''), 
                'ShipmentQuantity', nvl(try_cast(SOT.SHIPMENT_QUANTITY AS INT), 0), 
                'UnitOfMeasurement', nvl(SOT.UOM, ''), 
                'TempRangeMin', nvl(SOT.TemperatureRange_Min, ''), 
                'TempRangeMax', nvl(SOT.TemperatureRange_Max, ''),
                --'CurrentMilestone','',
                'CurrentMilestone', parcels.CurrentMilestone,  ----T18.0
                'isPODFlag','','ProofofDeliveryName','','ProofofDeliveryDateTime','')) tracking --CH1.3
		FROM order_tracking SOT
		--------T18.0 Start----------
		join fact_order_cte fo on sot.UPSOrderNumber = fo.UPS_ORDER_NUMBER and sot.sourcesystemkey = fo.Source_system_key 
		left join sc360_uat.sc360_gold.digital_summary_orders parcels on fo.Is_Semi_Orchestrated = 1 and parcels.SourceSystemKey = 1024 
  		and parcels.UPSOrderNumber=sot.tracking_number
		where fo.Is_Semi_Orchestrated = 0 OR (fo.Is_Semi_Orchestrated = 1 AND parcels.UPSOrderNumber IS NOT NULL)
		--------T18.0 End----------	
		GROUP BY sot.UPSOrderNumber
			,sot.sourcesystemkey
		)
	,detail_milestone AS (
		SELECT AccountId
			,UPSOrderNumber
			,DP_SERVICELINE_KEY
            ,SourceSystemKey                                 -----v1.6    
			,sort_array(collect_list(named_struct('MilestoneOrder', MilestoneOrder, 
   					'ShipmentMileStone', ShipmentMileStones, 'templateType', templateType, 
        			'MilesStoneEstimatedDateTime', MilesStoneEstimatedDateTime, 'UTC_MilesStoneEstimatedDateTime', UTC_MilesStoneEstimatedDateTime,'TZ_OFFSET_MilesStoneEstimatedDateTime', TZ_OFFSET_MilesStoneEstimatedDateTime,  'MilesStoneCompletionDateTime', MilesStoneCompletionDateTime,'UTC_MilesStoneCompletionDateTime', UTC_MilesStoneCompletionDateTime,'TZ_OFFSET_MilesStoneCompletionDateTime', TZ_OFFSET_MilesStoneCompletionDateTime, 'activityCount', activityCount,'IsSmallpackFlag','', 
           			'carrierShipmentNumber', TrackingNumber))) AS DetailMilestone--C10 --CH1.3 --T18.0
		FROM (
			SELECT TBL.MilestoneOrder
				,TBL.MilestoneName ShipmentMileStones
				,TBL.templateType AS templateType
				,MAX(TBL.TrackingNumber) as TrackingNumber			--T18.0
				,MAX(date_format(TBL.MilesStoneEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) MilesStoneEstimatedDateTime
				,MAX(date_format(TBL.UTC_MilesStoneEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) UTC_MilesStoneEstimatedDateTime	--C10
				,try_cast(MAX(TBL.TZ_OFFSET_MilesStoneEstimatedDateTime) AS DECIMAL(4,2)) TZ_OFFSET_MilesStoneEstimatedDateTime	--C10
				,MAX(date_format(TBL.MilesStoneCompletionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) AS MilesStoneCompletionDateTime
				,MAX(date_format(TBL.UTC_MilesStoneCompletionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) AS UTC_MilesStoneCompletionDateTime	--C10
				,try_cast(MAX(TBL.TZ_OFFSET_MilesStoneCompletionDateTime) AS DECIMAL(4,2)) AS TZ_OFFSET_MilesStoneCompletionDateTime	--C10
				,MAX(TBL.activityCount) AS activityCount
				,TBL.AccountId
				,TBL.UPSOrderNumber
				,TBL.DP_SERVICELINE_KEY
                ,SourceSystemKey                                 -----v1.6    
			FROM (
				SELECT FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
					,FTO.SOURCE_SYSTEM_KEY AS SourceSystemKey
					,FTO.SOURCE_SYSTEM_NAME AS SourceSystemName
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
					,MA.UTC_PlannedMilestoneDate UTC_MilesStoneEstimatedDateTime	--C10
					,try_cast(NULL AS string) TZ_OFFSET_MilesStoneEstimatedDateTime	--C10
					,MA.TrackingNumber															--T18.0
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN NVL(MA.MilestoneDate, MA.ActivityDate)
						END MilesStoneCompletionDateTime
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN NVL(MA.UTC_MilestoneDate, MA.UTC_ActivityDate)
						END UTC_MilesStoneCompletionDateTime	--C10
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN NVL(MA.TZ_OFFSET_MilestoneDate, MA.TZ_OFFSET_ActivityDate)
						END TZ_OFFSET_MilesStoneCompletionDateTime	--C10
					,sum(CASE 
							WHEN MA.MilestoneName IS NULL
								THEN 0
							ELSE 1
							END) OVER (
						PARTITION BY FTO.UPS_ORDER_NUMBER
						,FTO.SOURCE_SYSTEM_KEY
						,MA.MilestoneName
						) activityCount
				FROM fact_order_cte FTO
				/*INNER JOIN {map_transactiontype_milestone} TM ON FTO.TRANSACTION_TYPE_ID = TM.TransactionTypeId
				LEFT JOIN {digital_summary_milestone_activity} MA ON FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber*/
				INNER JOIN {map_transactiontype_milestone} TM ON (
					CASE WHEN FTO.Is_Semi_Orchestrated = 1 THEN
						CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 143 ELSE 142 END
					ELSE
        				FTO.TRANSACTION_TYPE_ID
					END = TM.TransactionTypeId)		--T18.0
				LEFT JOIN activity_union MA ON FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber						--T18.0
					AND TM.MilestoneOrder = MA.MilestoneOrder
					AND MA.is_deleted = 0
					AND FTO.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
				WHERE TM.MilestoneName <> 'ALERT'
				) TBL
			GROUP BY ShipmentMileStones
				,templateType
				,MilestoneOrder
				,AccountId
				,UPSOrderNumber
				,DP_SERVICELINE_KEY
                ,SourceSystemKey                                 -----v1.6
			)
		GROUP BY AccountId
			,UPSOrderNumber
			,DP_SERVICELINE_KEY
            ,SourceSystemKey                                 -----v1.6   
		)
        
        --- version 1.2 --Change Log Sprint 62 -------
           ,OrderVendorLineDetail AS (
			select d.UPS_Order_Number, d.Source_System_Key, 

			named_struct('VSN',array_sort(collect_set(LD.VENDOR_SERIAL_NUMBER)),
			'VCL',array_sort(collect_set(LD.VENDOR_LOT_NUMBER)),
			'LPN',array_sort(collect_set(LD.LPN_NUMBER)),
			'Designator',array_sort(collect_set(LD.DISPOSITION_VALUE)))  as OrderLineDetail
			  from {fact_order_line_details} LD
              inner join delta d on LD.UPS_Order_Number = d.UPS_Order_Number AND LD.Source_System_Key = d.Source_System_Key
			  where LD.is_deleted = 0  AND LD.SOURCE_SYSTEM_KEY in {source_system_key}--T3.0
			  group by d.UPS_Order_Number, d.Source_System_Key
			)

SELECT distinct md5(concat_ws(',', FTO.SOURCE_SYSTEM_KEY, FTO.UPS_ORDER_NUMBER, FTO.ORDER_SDUK, FTO.CLIENT_SDUK)) AS id
	,FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
	,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
	,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
	,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
	,FTO.UPS_ORDER_NUMBER UPSOrderNumber
	,FTO.UPS_ORDER_NUMBER shipmentNumber
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_NAME = 'SPLUS'
			AND FTO.IS_INBOUND = 0
			THEN FTOR.ORDER_REF_1_VALUE
		ELSE FTO.CUSTOMER_ORDER_NUMBER
		END OrderNumber_old
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_NAME = 'SPLUS'
			AND FTO.IS_INBOUND = 0
			THEN FTOR.ORDER_REF_1_VALUE
		ELSE FTO.CUSTOMER_ORDER_NUMBER
		END referenceNumber
    ,try_cast(NULL AS string) as upsPremierCategory
	,FTO.REFERENCE_ORDER_NUMBER ReferenceOrder
	,FTO.CUSTOMER_PO_NUMBER CustomerPO
	,FTO.CUSTOMER_PO_NUMBER customerPONumber
    ,nvl(FTO.UPS_PREMIER_CATEGORY,'SmallPackOnly') as Nvl_upsPremierCategory
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') DateTimeReceived
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd') ShipmentCreationDate
	,date_format(FTO.UTC_ORDER_PLACED_DATE, 'yyyy-MM-dd') UTC_ShipmentCreationDate	--C10
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE AS DECIMAL(4,2)) TZ_OFFSET_ShipmentCreationDate	--C10
	,FTO.UTC_ORDER_PLACED_DATE UTC_DateTimeReceived
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE AS DECIMAL(4,2)) TZ_OFFSET_DateTimeReceived	--C10
	,FTO.ORDER_LATEST_ACTIVITY_DATE LatestStatusDate
	,FTO.UTC_ORDER_LATEST_ACTIVITY_DATE UTC_LatestStatusDate
	,try_cast(FTO.TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE AS DECIMAL(4,2)) AS TZ_OFFSET_LatestStatusDate	--C10
	,FTO.ORDER_CANCELLED_FLAG OrderCancelledFlag
	,case when FTO.ORDER_PLACED_DATE is null or FTO.rn > 1 then 1 else FTO.is_deleted end as is_deleted 
	,FTO.ORDER_CANCELLED_DATE DateTimeCancelled_old
	,date_format(FTO.ORDER_CANCELLED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentCanceledDateTime
	,date_format(FTO.UTC_ORDER_CANCELLED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentCanceledDateTime	--C10
	,try_cast(FTO.TZ_OFFSET_ORDER_CANCELLED_DATE AS DECIMAL(4,2)) AS TZ_OFFSET_shipmentCanceledDateTime	--C10
	,FTO.UTC_ORDER_CANCELLED_DATE UTC_DateTimeCancelled
	,try_cast(FTO.TZ_OFFSET_ORDER_CANCELLED_DATE AS DECIMAL(4,2)) TZ_OFFSET_DateTimeCancelled  --C10
	,date_format(max_act.ActualShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') DateTimeShipped
	,date_format(max_act.ActualShippedDate, 'yyyy-MM-dd') AS ShipmentShippedDate
	,date_format(max_act.UTC_ActualShippedDate, 'yyyy-MM-dd') AS UTC_ShipmentShippedDate	--C10
	,try_cast(max_act.TZ_OFFSET_ActualShippedDate AS DECIMAL(4,2)) AS TZ_OFFSET_ShipmentShippedDate	--C10
	,max_act.UTC_ActualShippedDate UTC_DateTimeShipped
	,try_cast(max_act.TZ_OFFSET_ActualShippedDate AS DECIMAL(4,2)) TZ_OFFSET_DateTimeShipped --C10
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
                ,3	--T1.1
				)
			THEN FTO.origin_ADDRESS_LINE_1
		ELSE FTO.warehosue_ADDRESS_LINE_1
		END OriginAddress1
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_ADDRESS_LINE_1
		ELSE FTO.warehosue_ADDRESS_LINE_1
		END shipmentOrigin_addressLine1
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END OriginAddress2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END shipmentOrigin_addressLine2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_CITY
		ELSE FTO.warehosue_CITY
		END OriginCity
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_CITY
		ELSE FTO.warehosue_CITY
		END shipmentOrigin_city
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_PROVINCE
		ELSE FTO.warehosue_PROVINCE
		END OriginProvince
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_PROVINCE
		ELSE FTO.warehosue_PROVINCE
		END shipmentOrigin_stateProvince
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_POSTAL_CODE
		ELSE FTO.warehosue_POSTAL_CODE
		END OriginPostalCode
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_POSTAL_CODE
		ELSE FTO.warehosue_POSTAL_CODE
		END shipmentOrigin_postalCode
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_COUNTRY
		ELSE FTO.warehosue_COUNTRY
		END OriginCountry
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				)
			THEN FTO.origin_COUNTRY
		ELSE FTO.warehosue_COUNTRY
		END shipmentOrigin_country
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_ADDRESS_LINE_1
		ELSE FTO.warehosue_ADDRESS_LINE_1
		END DestinationAddress1
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_ADDRESS_LINE_1
		ELSE FTO.warehosue_ADDRESS_LINE_1
		END shipmentDestination_addressLine1
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END DestinationAddress2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END shipmentDestination_addressLine2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_CITY
		ELSE FTO.warehosue_CITY
		END DestinationCity
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_CITY
		ELSE FTO.warehosue_CITY
		END shipmentDestination_city
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_PROVINCE
		ELSE FTO.warehosue_PROVINCE
		END DestinationProvince
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_PROVINCE
		ELSE FTO.warehosue_PROVINCE
		END shipmentDestination_stateProvince
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_POSTAL_CODE
		ELSE FTO.warehosue_POSTAL_CODE
		END DestinationPostalcode
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_POSTAL_CODE
		ELSE FTO.warehosue_POSTAL_CODE
		END shipmentDestination_postalCode
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				)
			THEN FTO.DESTINATION_COUNTRY
		ELSE FTO.warehosue_COUNTRY
		END DestinationCountry
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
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
	,'' TrackingNo --   CASE
	--     WHEN date_format(LOFST_ORDER_LATEST_ACTIVITY_DATE, 'yyyyMMdd') = date_format(current_timestamp(), 'yyyyMMdd') THEN 'Y' -- need to update with tzoffset logic
	--     ELSE 'N'
	--   END TodayFlag,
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
	,FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
		As OriginalScheduledDeliveryDateTime_old
	,FTO.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE UTC_OriginalScheduledDeliveryDateTime
	,try_cast(FTO.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE AS DECIMAL(4,2)) TZ_OFFSET_OriginalScheduledDeliveryDateTime	--C10
	,FTO.SCHEDULED_DELIVERY_DATE ActualScheduledDeliveryDateTime_old
	,FTO.UTC_SCHEDULED_DELIVERY_DATE UTC_ActualScheduledDeliveryDateTime
	,try_cast(FTO.TZ_OFFSET_SCHEDULED_DELIVERY_DATE AS DECIMAL(4,2)) TZ_OFFSET_ActualScheduledDeliveryDateTime	--C10
	,FTO.ACTUAL_DELIVERY_DATE ActualDeliveryDate_old
	,FTO.UTC_ACTUAL_DELIVERY_DATE UTC_ActualDeliveryDate
	,try_cast(FTO.TZ_OFFSET_ACTUAL_DELIVERY_DATE AS DECIMAL(4,2)) TZ_OFFSET_ActualDeliveryDate	--C10
	,CASE 
		WHEN FTO.IS_INBOUND = 1
			THEN FTO.SCHEDULED_SHIPMENT_DATE
		ELSE FTO.DONOT_SHIP_BEFORE_DATE
		END AS ScheduleShipmentDate
	,FTO.UTC_SCHEDULED_SHIPMENT_DATE UTC_ScheduleShipmentDate
	,FTO.ACTUAL_SHIPMENT_DATE ActualShipmentDateTime_orders
	,FTO.UTC_ACTUAL_SHIPMENT_DATE UTC_ActualShipmentDateTime
	,try_cast(FTO.TZ_OFFSET_ACTUAL_SHIPMENT_DATE AS DECIMAL(4,2)) TZ_OFFSET_ActualShipmentDateTime	--C10
	,FTO.warehosue_WAREHOUSE_CODE AS OrderWarehouse
    ,FTO.ORIGIN_COMPANY AS OriginContactName
	,FTO.ORIGIN_COMPANY shipmentOrigin_contactName
	,FTO.LOAD_ID
	,FTO.trans_SOURCE_ORDER_STATUS SOURCE_ORDER_STATUS
	,try_cast(NULL AS string) AS TRANS_MILESTONE
	,try_cast(NULL AS string) transportationMileStone --   FTO.WAREHOUSE_KEY WAREHOUSE_KEY_WSE,
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_KEY = 1002
			THEN FTO.service_SERVICE_NAME
		ELSE FTO.CARRIER_MODE
		END AS ServiceMode
	,nvl(CASE 
			WHEN FTO.SOURCE_SYSTEM_KEY = 1002
				THEN FTO.service_SERVICE_NAME
			ELSE FTO.CARRIER_MODE
			END, 'UNASSIGNED') AS ShipmentMode
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_KEY = 1002
			THEN FTO.service_SERVICE_NAME
		ELSE FTO.CARRIER_MODE
		END shipmentService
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
	,date_format(FTO.UTC_LOAD_LATEST_PICKUP_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ScheduledPickUpDateTime  --c10
	,try_cast(FTO.TZ_OFFSET_LOAD_LATEST_PICKUP_DATE as decimal(4,2)) AS TZ_OFFSET_ScheduledPickUpDateTime  --c10
	,FTO.cust_EXT_CUSTOMER_ACCOUNT_NUMBER AS Account_number
	,FTO.cust_COUNTRY    as AccountRegion    ---ADDED FOR CUSTOMER_CONFIG C11.0
	,FTO.cust_ACCOUNT_TYPE as AccountType    ---ADDED FOR CUSTOMER_CONFIG C11.0
	,FTO.IS_MANAGED 
    ,FTO.COLD_CHAIN_INDICATOR AS COLD_CHAIN_INDICATOR
	,FTO.SHIPMENT_ORDER_NUMBER_FTO AS SHIPMENT_ORDER_NUMBER -----fact order line columns----------c7.0
	--,OL.ORDER_LINE_COUNT OrderLineCount --T9.0 Commented
 	,nvl(OL.ORDER_LINE_COUNT,0) OrderLineCount --T9.0

	,OL.SHIPPED_QUANTITY
	,CASE 
		WHEN OL.ShipmentLineCanceledFlag = 'Y'
			THEN 'Y'
		ELSE 'N'
		END AS ShipmentLineCanceledFlag
	,date_format(OL.ShipmentLineCanceledDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS ShipmentLineCanceledDate
	,date_format(OL.UTC_ShipmentLineCanceledDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ShipmentLineCanceledDate	--C10
	,try_cast(OL.TZ_OFFSET_ShipmentLineCanceledDate as decimal(4,2)) AS TZ_OFFSET_ShipmentLineCanceledDate	--C10
	--,try_cast(ol.SKUQuantity_sum AS BIGINT) AS SKUQuantity_sum ----- cte milestone columns----------  --T9.0 Commented
  	,try_cast(nvl(ol.SKUQuantity_sum, 0) AS BIGINT) AS SKUQuantity_sum  --T9.0 

	,ML.CurrentMilestoneName CurrentMilestone
	,ML.CurrentMilestoneDate ----- cte Milestone_Activity columns----------
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_KEY = 1002
			THEN FTO.SCHEDULED_DELIVERY_DATE
		ELSE max_act.ShipmentEstimatedDeliveryDate
		END AS EstimatedDeliveryDateTime_old
	,max_act.ShipmentBookedDate
	,date_format(max_act.ShipmentBookedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentBookedOnDateTime
	,date_format(max_act.UTC_ShipmentBookedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentBookedOnDateTime	--C10
	,try_cast(max_act.TZ_OFFSET_ShipmentBookedDate AS DECIMAL(4,2)) AS TZ_OFFSET_shipmentBookedOnDateTime	--C10
	,max_act.ShipmentActualDeliveryDate ActualDeliveryDateTime_old
	,date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS ActualDeliveryDateTime_date
	,date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS UTC_ActualDeliveryDateTime_date	--C10
	,try_cast(max_act.TZ_OFFSET_ShipmentActualDeliveryDate AS DECIMAL(4,2)) AS TZ_OFFSET_ActualDeliveryDateTime_date	--C10
	,max_act.ShipmentActualpickupDatetime Actualpickupdatetime
  ,date_format(max_act.UTC_ShipmentActualpickupDatetime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ActualpickupDatetime ---T8.0 newly added sprint 120
  ,try_cast(max_act.TZ_OFFSET_ShipmentActualpickupDatetime as decimal(4,2)) AS TZ_OFFSET_ActualpickupDatetime---T8.0 newly added sprint 120
	,date_format(max_act.actualDeliveryDateTime_Movement, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualDeliveryDateTime_Movement
	,date_format(max_act.UTC_actualDeliveryDateTime_Movement, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualDeliveryDateTime_Movement	--C10
	,try_cast(max_act.TZ_OFFSET_actualDeliveryDateTime_Movement as decimal(4,2)) AS  TZ_OFFSET_actualDeliveryDateTime_Movement	--C10
	,CASE 
		WHEN max_act.activity_flag = 1
			THEN date_format(max_act.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS')
		ELSE NULL
		END AS actualDeliveryDateTime_inbound
	,CASE 
		WHEN max_act.activity_flag = 1
			THEN date_format(max_act.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS')
		ELSE NULL
		END AS UTC_actualDeliveryDateTime_inbound	--C10
	,try_cast(CASE 
		WHEN max_act.activity_flag = 1
			THEN max_act.TZ_OFFSET_ActivityDate
		ELSE NULL
		END AS DECIMAL(4,2)) AS TZ_OFFSET_actualDeliveryDateTime_inbound	--C10
	,date_format(max_act.estimatedDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS estimatedDeliveryDateTime_inbound
	,date_format(max_act.UTC_estimatedDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_estimatedDeliveryDateTime_inbound --C10
	,try_cast(max_act.TZ_OFFSET_estimatedDeliveryDateTime AS DECIMAL(4,2)) AS TZ_OFFSET_estimatedDeliveryDateTime_inbound --C10
	,date_format(max_act.claimClosureDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS claimClosureDateTime
	,date_format(max_act.UTC_claimClosureDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_claimClosureDateTime	--C10
	,try_cast(max_act.TZ_OFFSET_claimClosureDateTime as decimal(4,2)) AS TZ_OFFSET_claimClosureDateTime	--C10
	,max_act.claimStatus
	,max_act.ActivityCodeDelivery_status AS ActivityCodeDelivery_status
	,date_format(max_act.m1_ActualDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS m1_ActualDeliveryDateTime
	,date_format(max_act.UTC_m1_ActualDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_m1_ActualDeliveryDateTime	--C10
	,try_cast(max_act.TZ_OFFSET_m1_ActualDeliveryDateTime as decimal(4,2)) AS TZ_OFFSET_m1_ActualDeliveryDateTime	--C10
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_KEY = 1002
			THEN date_format(CASE 
						WHEN FTO.SOURCE_SYSTEM_KEY = 1002
							THEN FTO.SCHEDULED_DELIVERY_DATE
						ELSE max_act.ShipmentEstimatedDeliveryDate
						END, 'yyyy-MM-dd HH:mm:ss.SSS')
		ELSE date_format(max_act.ma_shipmentEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')
		END AS ma_shipmentEstimatedDateTime
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_KEY = 1002
			THEN date_format(CASE 
						WHEN FTO.SOURCE_SYSTEM_KEY = 1002
							THEN FTO.UTC_SCHEDULED_DELIVERY_DATE
						ELSE max_act.UTC_ShipmentEstimatedDeliveryDate
						END, 'yyyy-MM-dd HH:mm:ss.SSS')
		ELSE date_format(max_act.UTC_ma_shipmentEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')
		END AS UTC_ma_shipmentEstimatedDateTime		--C10
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_KEY = 1002
			THEN try_cast(CASE 
						WHEN FTO.SOURCE_SYSTEM_KEY = 1002
							THEN FTO.TZ_OFFSET_SCHEDULED_DELIVERY_DATE
						ELSE max_act.TZ_OFFSET_ShipmentEstimatedDeliveryDate
						END as decimal(4,2))
		ELSE try_cast(max_act.TZ_OFFSET_ma_shipmentEstimatedDateTime as decimal(4,2))
		END AS TZ_OFFSET_ma_shipmentEstimatedDateTime
	--c19.0 ends--
	,CASE 
		WHEN ma_ShipmentDeliveryDate_flag = 1
			THEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd')
		ELSE NULL
		END AS ShipmentDeliveryDate
	,CASE 
		WHEN ma_ShipmentDeliveryDate_flag = 1
			THEN date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd')
		ELSE NULL
		END AS UTC_ShipmentDeliveryDate	--C10
	,try_cast(CASE 
		WHEN ma_ShipmentDeliveryDate_flag = 1
			THEN max_act.TZ_OFFSET_ShipmentActualDeliveryDate
		ELSE NULL
		END AS DECIMAL(4,2)) AS TZ_OFFSET_ShipmentDeliveryDate	--C10
	,date_format(max_act.ma_shipmentReceivedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentReceivedDate
	,date_format(max_act.UTC_ma_shipmentReceivedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentReceivedDate	--C10
	,try_cast(max_act.TZ_OFFSET_ma_shipmentReceivedDate AS DECIMAL(4,2)) AS TZ_OFFSET_shipmentReceivedDate	--C10
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_1
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_1 --C10
	,try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_1 --C10
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_2
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_2 --C10
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_2	--C10
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_3
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_3	--C10
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_3	--C10
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_4
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_4	--C10
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_4	--C10
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_2
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_2 --C10
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end AS DECIMAL(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_2 --C10
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_1
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_1	--C10
	,try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end AS DECIMAL(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_1	--C10
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_3
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_3	--C10
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end AS DECIMAL(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_3	--C10
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_4
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_4	--C10
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end AS DECIMAL(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_4	--C10
	,array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd'), '')) AS ma_ActivityDate_list
	,array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd'), '')) AS UTC_ma_ActivityDate_list	--C10
	,try_cast(array(nvl(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end, ''), nvl(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end, '')) AS array<decimal(4,2)> ) AS TZ_OFFSET_ma_ActivityDate_list	--C10
	,CASE 
		WHEN nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS ma_ActivityDate_list_distinct
	,CASE 
		WHEN nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS UTC_ma_ActivityDate_list_distinct	--C10
	,try_cast(CASE 
		WHEN nvl(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end, '') = nvl(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end, '')
			THEN array(nvl(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end, ''))
		ELSE array(nvl(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end, ''), nvl(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end, ''))
		END AS array<decimal(4,2)> ) AS TZ_OFFSET_ma_ActivityDate_list_distinct	--C10
	,array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd'), '')) AS in_ma_ActivityDate_list
	,array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd'), '')) AS UTC_in_ma_ActivityDate_list	--C10
	,try_cast(array(nvl(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end, ''), nvl(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end, '')) AS array<decimal(4,2)> ) AS TZ_OFFSET_in_ma_ActivityDate_list	--C10
	,CASE 
		WHEN nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS in_ma_ActivityDate_list_distinct   --   defect 
	,CASE 
		WHEN nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS UTC_in_ma_ActivityDate_list_distinct	--C10
	,try_cast(CASE 
		WHEN nvl(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end, '') = nvl(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end, '')
			THEN array(nvl(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end, ''))
		ELSE array(nvl(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end, ''), nvl(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end, ''))
		END AS array<decimal(4,2)> ) AS TZ_OFFSET_in_ma_ActivityDate_list_distinct	--C10
	,date_format(max_act.proof_of_delivery_date_time, 'yyyy-MM-dd HH:mm:ss.SSS') as proof_of_delivery_date_time -- change log -- version c3.10
	,date_format(case when fto.source_system_key = 1013 then FTO.UTC_ORDER_COMPLETION_TIME else max_act.UTC_proof_of_delivery_date_time end, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_proof_of_delivery_date_time  --c10
	,try_cast(case when fto.source_system_key = 1013 then FTO.TZ_OFFSET_ORDER_COMPLETION_TIME else max_act.TZ_OFFSET_proof_of_delivery_date_time end as decimal(4,2)) as TZ_OFFSET_proof_of_delivery_date_time  --c10
	,max_act.activity_Movement_flag
	,max_act.claimStatus_movement -------- deliveryStatus
    -------------------v1.9----------------------------------------------------------
, CASE 
		WHEN FTO.is_inbound = 0
            THEN CASE WHEN ML.CurrentMilestoneNAME in ('UNLOADING BEGIN','DELIVERED') THEN 
						CASE
							WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
							THEN 'LATE'
							WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
						OR ( try_cast(max_act.ShipmentActualDeliveryDate AS DATE) IS NULL OR try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) IS NULL )
							THEN 'ONTIME'
						END    ------v2.4------
					ELSE try_cast(NULL AS string)
					END
       else case WHEN FTO.is_inbound = 1 then try_cast(NULL as STRING)    --c1.0  
                     ELSE CASE WHEN ML.CurrentMilestoneName = 'DELIVERED' THEN 
                             CASE
                                WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(CASE WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
                                                                                                    THEN NULL --FTTR.LOAD_LATEST_DELIVERY_DATE
                                                                                             ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE END AS DATE)
                                    THEN 'LATE'
                                WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(CASE WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
                                                                                                THEN NULL 
                                                                                                ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE END AS DATE)
                                                                                   OR (
                                                                                       try_cast(max_act.ShipmentActualDeliveryDate AS DATE) IS NULL
                                                                                       OR try_cast(CASE
                                                                                                WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
                                                                                                 THEN NULL
                                                                                        ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE END AS DATE) IS NULL)
                                                                                                 THEN 'ONTIME'
                                END
                               ELSE try_cast(NULL AS string)
                            END 
                        END
        END   AS deliveryStatus
    -------------------v1.9----------------------------------------------------------
	,CASE WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.LoadLatestDeliveryDate AS DATE)
              THEN 'LATE'
              WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.LoadLatestDeliveryDate AS DATE)
              THEN 'ONTIME' 
        WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
                          THEN 'LATE'
                              WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
                          THEN 'ONTIME' 
        ELSE  try_cast(NULL AS string)
      END AS deliveryStatus_movement ------------------------------------------------------v1.4
												  
										 
	,try_cast(NULL AS string) AS deliveryStatus_inbound
	,try_cast(NULL AS string) AS deliveryStatus_managed  ---------------------------------------------------------------------------v1.4
    ----- cte last_location columns----------
	,MA.ACTIVITY_NOTES AS lastKnownLocation --CL282
	----- cte last_location_wn_nt_delivered columns----------
	,LLD.ACTIVITY_NOTES AS lastKnownLocationMovement ----- columns from digital_summary_transportation_references (shipunit_references) not for SPLUS----------
	,NULL AS shipment_referenceType ----- columns from digital_summary_transportation_references (shipitem_references) not for SPLUS----------
	,NULL AS transportation_referenceType ----- columns from digital_summary_milestone_activity (PickUpDate) not for SPLUS only for 1011----------
	,try_cast(NULL AS string) AS PickUpDate ----- columns from digital_summary_transportation_rates_charges (total_invoice_charge) not for SPLUS----------
	,try_cast(NULL AS timestamp) AS UTC_PickUpDate	--C10
	,try_cast(NULL AS decimal(4,2)) AS TZ_OFFSET_PickUpDate	--C10
	,try_cast(NULL AS string) totalInvoiceCharge
	,try_cast(NULL AS string) totalInvoiceChargeCurrency ----- columns from digital_summary_transportation_rates_charges (total_charge) not for SPLUS----------
	,0 totalCharge
	,0 totalChargeMovement
	,try_cast(NULL AS string) totalChargeCurrency ----- columns from digital_summary_transportation_rates_charges (financial_total_charge) not for SPLUS----------
	,0 TotalCustomerCharge_financial
	,'' totalcurency_financial
	,0 ShipmentQnty
	,0 financial_flag 
    --T2.0 end
    ----- columns from digital_summary_inbound_line (inbound_line2) not for SPLUS ONLY FOR 1011----------
	,NULL AS TransportOrderNumber
    
    ----- columns from digital_summary_inbound_line (inbound_line_sil) ----------
	,inb_line_sil.inbound_shipment_listing inbound_shipment_listing 
	,inb_line_sil.inbound_line_count
	,inb_line_sil.inbound_ShippedQuantity_sum
	,inb_line_sil.inbound_cases_sum
    ----- columns from cte tracking----------
	,t.TRACKING_NUMBER_LIST AS carrierShipmentNumber
	,concat_ws(',', t.TRACKING_NUMBER_LIST) AS Track_num
	,t.tracking AS TrackingNumber ----- columns from cte exception----------
	,FTO.Is_Semi_Orchestrated									--T18.0
	,e.exception_list1 AS exception
	,e.exception_list2 AS exception2
	,e.exception_list3 AS exception_list
	,array_size(e.exception_list1) AS Exception_count ----- columns from milestone_details exception----------
	,e.normalized_exceptionReason  --c14.0
    ,e.normalized_exceptionType    --c14.0
    ,date_format(e.normalized_exceptionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') normalized_exceptionDateTime  --c14.0
	,dm.DetailMilestone AS DetailMilestone ------
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.SCHEDULED_SHIPMENT_DATE
			ELSE FTO.DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualShipmentDateTime
	,date_format(FTO.ACTUAL_SHIPMENT_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualShipmentDateTime_main
	,date_format(FTO.UTC_ACTUAL_SHIPMENT_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualShipmentDateTime_main	--C10
	,try_cast(FTO.TZ_OFFSET_ACTUAL_SHIPMENT_DATE AS DECIMAL(4,2)) AS TZ_OFFSET_actualShipmentDateTime_main	--C10
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentCreateOnDateTime
	,date_format(FTO.UTC_ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentCreateOnDateTime	--C10
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE AS DECIMAL(4,2)) AS TZ_OFFSET_shipmentCreateOnDateTime	--C10
    ,date_format(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS originalScheduledDeliveryDateTime     ----v1.9    
	,date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualDeliveryDateTime
	,date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualDeliveryDateTime	--C10
	,try_cast(max_act.TZ_OFFSET_ShipmentActualDeliveryDate AS DECIMAL(4,2)) AS TZ_OFFSET_actualDeliveryDateTime	--C10
	,date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS ShipmentDeliveryDate_movement
	,date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS UTC_ShipmentDeliveryDate_movement	--C10
	,try_cast(max_act.TZ_OFFSET_ShipmentActualDeliveryDate AS DECIMAL(4,2)) AS TZ_OFFSET_ShipmentDeliveryDate_movement	--C10
	,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY warehouseId
	,FTO.warehosue_WAREHOUSE_CODE AS warehouseCode
	,ML.CurrentMilestoneName milestoneStatus
	,date_format(FTO.SCHEDULED_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS estimatedDeliveryDateTime
	,date_format(FTO.UTC_SCHEDULED_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_estimatedDeliveryDateTime	--C10
	,try_cast(FTO.TZ_OFFSET_SCHEDULED_DELIVERY_DATE as decimal(4,2)) AS TZ_OFFSET_estimatedDeliveryDateTime	--C10
	,FTO.ORIGIN_TIME_ZONE AS shipmentCreateOnDateTimeZone
	,FTO.DESTINATION_TIME_ZONE AS originalScheduledDeliveryDateTimeZone
	,date_format(max_act.ActualShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shippedDateTime
	,date_format(max_act.UTC_ActualShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shippedDateTime	--C10
	,try_cast(max_act.TZ_OFFSET_ActualShippedDate AS DECIMAL(4,2)) AS TZ_OFFSET_shippedDateTime	--C10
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
	,try_cast(NULL AS string) AS isTemperatureTracked
	,try_cast(NULL AS string) AS IS_TEMPERATURE
	,try_cast(NULL AS string) AS STATUSDETAILTYPE
	,try_cast(NULL AS string) AS latestTemperature
	,try_cast(NULL AS string) AS temperatureDateTime
	,try_cast(NULL AS string) AS temperatureCity
	,try_cast(NULL AS string) AS temperatureState
	,try_cast(NULL AS string) AS temperatureCountry
	,try_cast(NULL AS string) AS latestTemperatureInCelsius
	,try_cast(NULL AS string) AS latestTemperatureInFahrenheit
	,try_cast(NULL AS string) AS claimType
    ,'' AS claimAmountCurrency
	,try_cast(NULL AS string) AS claimAmount
	,try_cast(NULL AS string) AS claimFilingDateTime
	,try_cast(NULL AS string) AS claimAmountPaid
	,'' AS claimAmountPaidCurrency
    ,in_man.in_Activity_name_LIST_PS AS WIP_ActivityName   
    ,NVL(man.CurrentWIPActivityName, '') as CurrentWIPActivityName			--T17.0
    ,NVL(man.CurrentWIPActivityType, '') as CurrentWIPActivityType			--T17.0
	,to_date(max_act.ActualShippedDate) as ActualShippedDate								--T17.0
	,max_act.ActualShippedDate as ActualShippedDateTime									--T17.0
	,in_man.in_Activity_name_LIST AS in_WIP_ActivityName
	,'shipmentCanceledBy' shipmentCanceledBy
	,FTO.UPS_ORDER_NUMBER upsShipmentNumber
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_NAME = 'SPLUS'
			AND FTO.IS_INBOUND = 0
			THEN FTOR.ORDER_REF_1_VALUE
		ELSE FTO.CUSTOMER_ORDER_NUMBER
		END clientShipmentNumber
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_NAME = 'SPLUS'
			AND FTO.IS_INBOUND = 0
			THEN FTOR.ORDER_REF_1_VALUE
		ELSE FTO.CUSTOMER_ORDER_NUMBER
		END AS orderNumber
	,try_cast(NULL AS STRING) AS LineNumber
	,try_cast(NULL AS STRING) AS shipmentLineCanceledDateTime
	,try_cast(NULL AS STRING) AS shipmentLineCanceledBy
	,try_cast(NULL AS STRING) AS shipmentLineCanceledReason
    ----SMALLPACK----
	,CASE WHEN FTO.Source_System_Key=1024 THEN 'UPS Parcel'	--c12.0													
		WHEN FTO.IS_INBOUND = 0 
			THEN 'Outbound'
		WHEN FTO.IS_INBOUND = 1
			THEN 'Inbound'
		WHEN FTO.IS_INBOUND = 2
			THEN 'Transportation Management'  ---c13.0
        WHEN FTO.IS_INBOUND = 3  --T1.1
			THEN 'Distributed Order'  --T1.1  
		END AS shipmentType
    ----SMALLPACK----
	,date_format(FTO.ORDER_CANCELLED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS DateTimeCancelled
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentPlaceDateTime
	,date_format(FTO.UTC_ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentPlaceDateTime	--C10
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE AS DECIMAL(4,2)) AS TZ_OFFSET_shipmentPlaceDateTime	--C10
	,date_format(FTO.SCHEDULED_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualScheduledDeliveryDateTime
	,FTO.DESTINATION_LOCATION_NAME AS consignee
	,FTO.warehosue_WAREHOUSE_CODE AS originLocationCode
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
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentCreateDateTime --C10
   ,try_cast(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE
			END AS DECIMAL(4,2)) AS TZ_OFFSET_shipmentCreateDateTime	--C10
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.SCHEDULED_SHIPMENT_DATE
			ELSE FTO.DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS expectedShipByDateTime
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.UTC_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.UTC_DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_expectedShipByDateTime	--C10
	,try_cast(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE
			END AS DECIMAL(4,2)) AS TZ_OFFSET_expectedShipByDateTime --C10
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.SCHEDULED_SHIPMENT_DATE
			ELSE FTO.DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd') AS expectedShipByDate
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.UTC_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.UTC_DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd') AS UTC_expectedShipByDate	--C10
	,try_cast(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE
			END AS DECIMAL(4,2)) AS TZ_OFFSET_expectedShipByDate	--C10
	,FTO.ttm_TransactionTypeName templateType
	,FTO.DESTINATION_LOCATION_CODE AS ShipmentDestination_destinationLocationCode
	,CASE 
		WHEN FTO.IS_ASN = 1
			THEN 'ASN'
		ELSE 'Transportation Management'  --c13.0
		END AS inboundType --change log
    ,try_cast(NULL AS string) AS LoadLatestDeliveryDate
	,FTO.UPS_ORDER_NUMBER AS FTZShipmentNumber
    ,try_cast(NULL AS string) AS packageReference -- version c3.21
	,FTO.warehosue_WAREHOUSE_CODE AS LocationCode
	,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY wse_warehouseId
	,FTO.warehosue_WAREHOUSE_CODE AS wse_warehouseCode
	,FTO.warehosue_WAREHOUSE_TIME_ZONE wse_warehouseTimeZone
	,FTO.warehosue_ADDRESS_LINE_1 wse_addressLine1
	,FTO.warehosue_ADDRESS_LINE_2 wse_addressLine2
	,FTO.warehosue_CITY wse_city
	,FTO.warehosue_PROVINCE wse_stateProvince
	,FTO.warehosue_POSTAL_CODE wse_postalCode
	,FTO.warehosue_COUNTRY wse_country
	,date_format(FTO.LOAD_EARLIEST_PICKUP_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS originalPickupDateTime
	,date_format(FTO.UTC_LOAD_EARLIEST_PICKUP_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_originalPickupDateTime --c10
	,try_cast(FTO.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE as decimal(4,2)) AS TZ_OFFSET_originalPickupDateTime  --c10
	,date_format(FTO.ACTUAL_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS ActualDeliveryDate
	,FTO.SOURCE_ORDER_SUB_TYPE AS orderType -- change log
	,try_cast(NULL AS string) AS temperatureThresholdMin -- change log
	,try_cast(NULL AS string) AS temperatureThresholdMax -- change log
	,try_cast(NULL AS string) AS temperatureThresholdUOM -- change log
	,try_cast(NULL AS string) TemperatureThreshold -- change log
	,FTO.EQUIPMENT_TYPE AS equipmentType
	,try_cast(NULL AS string) MissedDeliveredCount_movement --UPSGLD-15476
    ,nvl(tmd.MissedDeliveredCount,0) as	MissedDeliveredCount
	-------------------T1.0----------------------------------------------------------
	,nvl(tmdman.MissedDeliveredCount_managed,0) as	MissedDeliveredCount_managed
    -------------------T1.0----------------------------------------------------------
	,nvl(FTO.ORDER_CANCELLED_FLAG, 'N') Nvl_OrderCancelledFlag
	,nvl(NVL(FTO.OrderStatusName, FTO.SOURCE_ORDER_STATUS), '') Nvl_OrderStatusName
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						1
						,2
                        ,3	--T1.1
						)
					THEN FTO.origin_CITY
				ELSE FTO.warehosue_CITY
				END)) Upper_OriginCity
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						0
						,2
                        ,3	--T1.1
						)
					THEN FTO.DESTINATION_CITY
				ELSE FTO.warehosue_CITY
				END)) Upper_DestinationCity
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						1
						,2
                        ,3	--T1.1
						)
					THEN FTO.origin_COUNTRY
				ELSE FTO.warehosue_COUNTRY
				END)) Upper_OriginCountry
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						0
						,2
                        ,3	--T1.1
						)
					THEN FTO.DESTINATION_COUNTRY
				ELSE FTO.warehosue_COUNTRY
				END)) Upper_DestinationCountry
	,nvl(FTO.IS_ASN, 0) AS nvl_IS_ASN
	,'N' AS Nvl_Is_Temperature
	,upper(ML.CurrentMilestoneName) AS upper_milestoneStatus
	,upper(NULL) AS Upper_TemperatureThreshold
	,CONCAT (
		upper(trim(CASE 
					WHEN FTO.IS_INBOUND IN (
							1
							,2
                            ,3	--T1.1
							)
						THEN FTO.origin_CITY
					ELSE FTO.warehosue_CITY
					END))
		,','
		,upper(trim(CASE 
					WHEN FTO.IS_INBOUND IN (
							1
							,2
                            ,3	--T1.1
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
                            ,3	--T1.1
							)
						THEN FTO.DESTINATION_CITY
					ELSE FTO.warehosue_CITY
					END))
		,','
		,upper(trim(CASE 
					WHEN FTO.IS_INBOUND IN (
							0
							,2
                            ,3	--T1.1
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
					END, 'NOSERVICE'))) AS Nvl_Servicelevel --version 3.4
	,trim(upper(nvl(CASE 
					WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
						THEN FTO.service_SERVICE_NAME
					WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
						THEN FTO.local_CARRIERNAME
					ELSE FTO.CARRIER_CARRIER_NAME
					END, 'UNASSIGNED'))) AS Nvl_Carrier --version 3.4
	,trim(upper(nvl(CASE 
					WHEN FTO.SOURCE_SYSTEM_KEY = 1002
						THEN FTO.service_SERVICE_NAME
					ELSE FTO.CARRIER_MODE
					END, 'UNASSIGNED'))) AS Nvl_ServiceMode --version 3.4
	,trim(upper(nvl(CASE 
					WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
						THEN FTO.service_SERVICE_NAME
					WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
						THEN FTO.local_CARRIERNAME
					ELSE FTO.CARRIER_CARRIER_NAME
					END, 'UNASSIGNED'))) AS Nvl_shipmentCarrier --version 3.4
	,trim(upper(nvl(FTO.SOURCE_ORDER_SUB_TYPE, ''))) AS Nvl_shipmentDescription --version 3.4
	,nvl(NULL, Array(named_struct('WIP_ActivityName', '', 'upper_WIP_ActivityName', '', 'Type', '', 'WIPActivityOrderId', '','ActivityCode','','ActivityDate','', 'MilestoneName', ''))) AS Nvl_WIP_ActivityName  --c10
	, 0 AS ISCLAIM_financial --version 1.9
        ----SMALLPACK----
	,CASE WHEN FTO.Source_System_Key=1024 THEN 'UPS Parcel' --c12.0
													   
		WHEN FTO.IS_INBOUND = 0 
			THEN 'OUTBOUND'
		WHEN FTO.IS_INBOUND = 1
			THEN 'INBOUND'
		WHEN FTO.IS_INBOUND = 2
			THEN 'MOVEMENT'
        WHEN FTO.IS_INBOUND = 3			--T1.1
			THEN 'DISTRIBUTED ORDER'		--T1.1    
		END AS upper_shipmentType
        ----SMALLPACK----
	,nvl(date_format(max_act.ActualShippedDate, 'yyyy-MM-dd'), '') AS nvl_ShipmentShippedDate
	,date_format(max_act.UTC_ActualShippedDate, 'yyyy-MM-dd') AS UTC_nvl_ShipmentShippedDate	--C10
	,try_cast(nvl(max_act.TZ_OFFSET_ActualShippedDate, '') AS decimal(4,2) ) AS TZ_OFFSET_nvl_ShipmentShippedDate	--C10
	,null AS coldchainindicator 
	,FTO.SHIPMENT_ORDER_NUMBER_FTO AS shipmentOrderNumber --version 3.0 --c7.0
	,FTO.ORIGIN_COMPANY AS shipperName --change log 58
	, 'N' AS ISCLAIM
	,CASE 
		WHEN ML.CurrentMilestoneName = 'DELIVERED'
			THEN CASE 
					WHEN fto.Source_System_Key = 1002
						THEN ftO.proof_of_delivery_name 
					WHEN fto.Source_System_Key <> 1002
						THEN max_act.proof_of_delivery_name
					ELSE NULL
					END
		END AS ProofofDelivery_Name
	,OVLD.OrderLineDetail as OrderLineVendorDetail --Version 1.2 Change Log from CTS
    
    ---partition key
    ,FTO.CREATION_DATE_KEY
    ,FTO.CREATION_MONTH_KEY
    ,itm.ItemNumber ---version 1.1
 --v1.7 SmallPack and Coyote Flag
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
               ELSE 'Other' END  as exceptionType  -- version c4.0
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
             ELSE 'Other' END as exceptionCause -- version c4.0
      ,CASE  WHEN e.exceptionReason_cleansed='' 
            THEN ''
        WHEN e.exceptionReason_cleansed rlike '\\\\b(on time|ontime)\\\\b' 
            THEN ''
        WHEN e.exceptionReason_cleansed rlike '\\\\bcontrollable\\\\b' 
            THEN 'Controllable'
             ELSE 'Uncontrollable' END  as exceptionStatus -- version c4.0     
    ,CASE WHEN (FTO.SOURCE_SYSTEM_KEY = 1024) THEN 'Y' ELSE 'N' END AS IS_STANDALONE_SMALLPACK_FLAG
    ,CASE WHEN (FTO.SOURCE_SYSTEM_KEY = 1025) THEN 'Y' ELSE 'N' END AS IS_STANDALONE_COYOTE_FLAG
    ,CASE WHEN e.exceptionReason_cleansed not rlike '\\\\blate\\\\b' Then 1 else 0 end as onTimeDeliveryFlag --version c4.1
    ,CASE When e.exception_list3 is not null then 1 else 0 end as errorShipmentFlag --version c4.1
    ,nvl(t.Sumshipmenquantity,0) as Sum_shipmenquantity --version c4.1
    ,nvl(inb_line_rcptNumber.ReceiptNumber, NULL) as ReceiptNumber --- c1.1
    ,FTO.CUSTOMER_ORDER_NUMBER ClientASNNumber --- c1.1
    ,FTO.warehosue_BUILDING_CODE      as ActualDc				  -- T1.1    
    ,FTO.BILL_TO                      as BillTo					  -- T1.1 
    ,FTO.BILL_TO_NAME                 as BillToName				  -- T1.1 
    ,CASE WHEN (FTO.BOFLAG = 'Y' OR FTO.BOFLAG = 'y') THEN 'Y' ELSE 'N' END  as BoFlag					  -- T1.1 
    ,FTO.ENTRY_DATE                   as EntryDate				  -- T1.1 
	,try_cast(FTO.UTC_ENTRY_DATE as timestamp)  as UTC_EntryDate			  --c10
	,try_cast(FTO.TZ_OFFSET_ENTRY_DATE AS DECIMAL(4,2))         as TZ_OFFSET_EntryDate	  --c10  
    ,CASE WHEN (FTO.HDR_HOLD_FLAG = 'Y' OR FTO.HDR_HOLD_FLAG = 'y') THEN 'Y' ELSE 'N' END       as HdrHoldFlag			  -- T1.1 
    ,FTO.HOLD_REASON_CODE             as HoldReasonCode			  -- T1.1 
    ,FTO.DOM_ORDER_NUMBER             as DOM_ORDER_NO			  -- T1.1 
    ,FTO.SOURCE_ORDER_SUB_TYPE        as OrderSubType			  -- T1.1  
    ,FTO.CUSTOMER_ORDER_NUMBER        as PickTicketNo			  -- T1.1  
    ,FTO.cust_CUSTOMER_ACCOUNT_SDUK   as ShipTo					  -- T1.1       
    ,FTO.SUGG_LOCATION                as SuggLocation			  -- T1.1 
	,FTO.BACK_ORDER_FLAG_DATE         as boFlagDate               -- T1.1 
    ,FTO.BOFLAG_REASON_CODE           as boFlagReasonCode         -- T1.1 
    ,FTO.BOFLAG_REASON_DESCRIPTION    as boFlagReasonDescription  -- T1.1 
    ,FTO.HOLD_ORDER_FLAG_DATE         as hdrHoldFlagDate          -- T1.1 
    ,FTO.HOLD_REASON_DESCRIPTION      as hdrHoldReasonDescription -- T1.1 
    ,try_cast(NULL as STRING)             as distributionOrderNumber  -- T1.1
    ,FTO.cust_CUSTOMER_ACCOUNT_NAME   as shipToName					--T1.1
    ,FTO.DONOT_SHIP_BEFORE_DATE       as firstShipDate				--T1.1
	,try_cast(FTO.UTC_DONOT_SHIP_BEFORE_DATE as timestamp)   as UTC_firstShipDate		--C10
    ,try_cast(FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE AS DECIMAL(4,2))  as TZ_OFFSET_firstShipDate --C10
    ,FTO.ORDER_CANCELLED_DATE         as CancelledDate				--T1.1
	,try_cast(FTO.UTC_ORDER_CANCELLED_DATE as timestamp)    as  UTC_CancelledDate			--C10
    ,try_cast(FTO.TZ_OFFSET_ORDER_CANCELLED_DATE AS DECIMAL(4,2)) as TZ_OFFSET_CancelledDate	--C10
    ,FTO.DONOT_SHIP_AFTER_DATE        as lastShipDate				--T1.1
	,try_cast(FTO.UTC_DONOT_SHIP_AFTER_DATE as timestamp)   as UTC_lastShipDate			--c10
    ,try_cast(FTO.TZ_OFFSET_DONOT_SHIP_AFTER_DATE AS DECIMAL(4,2)) as TZ_OFFSET_lastShipDate  --c10
    ,FTO.SUGG_DESCRIPTION             as suggLocationDescription	--T1.1
    ,FTO.BULD_COD_DESCRIPTION         as actualDCDescription		--T1.1
    ,FTO.ORIGINAL_ORDER_NO            as originalOrderNumber		--T1.1
    ,FTO.FULL_ORDER_NO                as fullOrderNumber			--T1.1
    ,FTO.ORIGINAL_ORDER_NO            as parentOrderNumber			--T1.1
    
    
    --T2.0 start
    ,CASE  WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) 
                and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'Weather'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y' 
                   and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'Delayed'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Short'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Damage'
              ELSE NULL END as atRiskRuleName -- version 3.17 -- version 3.22
        
       ,CASE  WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y' 
                and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'Weather'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) 
                and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'Delayed'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Short'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Damage'
              ELSE 'None' END as Nvl_atRiskRuleName -- version 3.22
       
       ,CASE  WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) 
            and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'High'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) 
               and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
           THEN 'Medium'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Medium'
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
           THEN 'Medium'
                ELSE NULL END as atRiskSeverityFlag -- version 3.17 -- version 3.22
      
        
       ,CASE  WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%WEATHER%'),true) 
            and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
            THEN True
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x)  like '%LATE%'),true) 
               and FTO.ORDER_CANCELLED_FLAG !='Y' and ML.CurrentMilestoneName !='DELIVERED'
            THEN True
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%SHORT%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
            THEN True
       WHEN array_contains(transform(e.exception_list3.exceptionReason,x-> upper(x) like '%DAMAGE%'),true) and FTO.ORDER_CANCELLED_FLAG !='Y'
            THEN True
               ELSE False END as atRiskFlag  -- version 3.17 -- version 3.22
    --T2.0 end
    ,la.ActivityName as Current_Activity			--T7.0
		,nvl(FTO.IS_INTERNATIONAL,0) as IS_INTERNATIONAL		--T7.0
FROM fact_order_cte FTO
LEFT JOIN (
	SELECT SOURCE_SYSTEM_KEY
		,UPS_ORDER_NUMBER
		,EXCEPTION_REASON
		,row_number() OVER (
			PARTITION BY SOURCE_SYSTEM_KEY
			,UPS_ORDER_NUMBER ORDER BY UTC_EXCEPTION_CREATED_DATE DESC
			) rn
	FROM {fact_transportation_exception}
	WHERE EXCEPTION_PRIMARY_INDICATOR = 1
	AND SOURCE_SYSTEM_KEY in {source_system_key}--T3.0
	) FTTE ON (
		FTTE.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
		AND FTTE.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
		)
	AND FTTE.rn = 1
LEFT JOIN {fact_order_reference} FTOR ON (
		FTOR.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
		AND FTOR.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
		AND FTOR.QUERY_SEQUENCE = 2
		)
LEFT JOIN fact_order_line OL ON OL.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
--LEFT JOIN Milestone ML ON (							--T17.0
LEFT JOIN CurrentMilestone ML ON (							--T17.0
		FTO.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
		AND FTO.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
		AND FTO.UPS_ORDER_NUMBER = ML.UPSOrderNumber
		)
LEFT JOIN Milestone_Activity max_act ON (
		FTO.SOURCE_SYSTEM_KEY = max_act.SourceSystemKey
		AND FTO.cust_GLD_ACCOUNT_MAPPED_KEY = max_act.AccountId
		AND FTO.UPS_ORDER_NUMBER = max_act.UPSOrderNumber
		)
LEFT JOIN last_location MA ON FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber	AND ROWNUM = 1
LEFT JOIN last_location_wn_nt_delivered LLD ON FTO.UPS_ORDER_NUMBER = LLD.UPSOrderNumber
LEFT JOIN tracking t ON FTO.UPS_ORDER_NUMBER = t.UPSOrderNumber
LEFT JOIN exception e ON --FTO.UPS_TRANSPORT_ORDER_NUMBER = e.UPSOrderNumber ---T18.0---
FTO.UPS_ORDER_NUMBER = e.UPSOrderNumber and FTO.SOURCE_SYSTEM_KEY = e.SourceSystemKey ---T18.0---
LEFT JOIN detail_milestone dm ON FTO.UPS_ORDER_NUMBER = dm.UPSOrderNumber
LEFT JOIN in_max_act_name in_man ON FTO.UPS_ORDER_NUMBER = in_man.UPSOrderNumber
	AND FTO.IS_INBOUND = 1
	AND FTO.IS_ASN = 1
left join inbound_line_sil inb_line_sil on inb_line_sil.UPSOrderNumber = FTO.UPS_ORDER_NUMBER
            AND FTO.IS_INBOUND = 1
LEFT JOIN ItemNumber itm ON FTO.UPS_ORDER_NUMBER=itm.UPS_ORDER_NUMBER  
    AND FTO.IS_INBOUND = itm.IS_INBOUND ---END version 1.1   
--Vesrion 1.2
LEFT JOIN OrderVendorLineDetail OVLD on OVLD.UPS_Order_Number = FTO.UPS_Order_Number  
--start v1.3            
LEFT JOIN max_activity_name man ON FTO.UPS_Order_Number = man.UPSOrderNumber
--end v1.3
LEFT JOIN trans_missed_delivery tmd on tmd.UPS_Order_Number = FTO.UPS_Order_Number  
LEFT JOIN trans_missed_delivery_managed tmdman on tmdman.UPS_Order_Number = FTO.UPS_Order_Number  
left join inbound_line_receiptNumbers inb_line_rcptNumber
    on inb_line_rcptNumber.UPSOrderNumber = FTO.UPS_ORDER_NUMBER  AND FTO.IS_INBOUND = 1 
--T7.0 start--
LEFT JOIN last_activity la ON FTO.UPS_ORDER_NUMBER = la.UPSOrderNumber AND la.ROWNUM = 1   
--T7.0 end--
where FTO.Source_System_Key in {source_system_key} --T2.4
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema= gold_db
    table_name = 'digital_summary_orders_ctp'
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
        ##hwm changes added c15.0 -- start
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
        ##hwm changes added c15.0 -- end
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################

        df = spark.createDataFrame([(1, get_delta(hwm,days_back,source_system_key)), (2, get_porch_view(hwm, source_system_key)), (3, get_query(hwm,days_back,'',source_system_key))])
        df.write.mode("overwrite").option("mergeSchema", "true").saveAsTable("formatted_query")
        
        porch_view = spark.sql(get_porch_view(hwm, source_system_key))      #T18.0
        porch_view.createOrReplaceTempView("smallpack_stiched_orders")      #T18.0
        porch_view.cache()                                                  #T18.0
        
        ############################ Get Delta ###################################################
        delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        if hwm!='1900-01-01 00:00:00':

            delta.cache() #T3.0
            delta.createOrReplaceTempView("delta") #T3.0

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

            delta.createOrReplaceTempView("delta") #T3.0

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
        

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)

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
        # display(src_df.limit(100))
                
       
        ############################ SCD1 processing #####################################################
        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        # Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        # Audit success
        purge_clause = f"DateTimeReceived < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        
        # optimize
        #optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)
        #optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")  #v9.0
        
        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added c15.0
        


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

df=main()
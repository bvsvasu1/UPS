# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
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
# MAGIC  <br>T2.1 Fixing for Mgate - Sourav Chakraborty (CW000004068)
# MAGIC  <br>T2.2 Fixing 
# MAGIC  <br>T2.3 Fixing differences for MGate -- Dipen Shah
# MAGIC  <br>version c10.0 :CR_1026 MGATE Dechra changes for Transportation only customer with MGATE Multileg loads for Cross border shipping service in Europe.
# MAGIC  <br> T2.4 Restricting SPLUS data -- Ruby
# MAGIC  <br> T2.5 Adding '10' as delivered activity code in all places -- Dipen Shah
# MAGIC  <br> T2.6 Adding client sduk for softeon postsales - Ruby
# MAGIC  <br> T3.0 SOFTEON USPZN3 changes - Kiran
# MAGIC  <br> c11.0 Added Coyote Related Conditions(Bringing Coyote Data Slowlane to Enhanced Lane) - Supratim
# MAGIC  <br>version CH1.1 : Added new column is_coldChainGround to identify Cold chain Ground service level shipments;sc360_metadata.map_carrier_srvclevel_ccg is created to maintain the mapping for this indicator at Carrier/Servicelevel level
# MAGIC  <br> c12.0 Added Coyote Related 1025 source_system_key to populate original schedule_delivery_date - Supriyo
# MAGIC  <br> version c13.0 Removed 'ARRIVE CONSIGNEE' from Milestone_activity cte
# MAGIC
# MAGIC  <br>version v2.9    :Updated for SPLUS_EC - Vybhav Uttarkar CW000002133
# MAGIC  <br>version PS1.1 : Added Source system partition where ever applicable - Ankan Mukherjee CW000001750
# MAGIC  <br>version c14.0 : Added array_sort in collect_set  
# MAGIC  <br>version CH1.2 : Order Tracking CTE - Filtering condition for Multi-Leg Shipments for Dechra from MGATE using mapping table map_multileg_customer
# MAGIC  <br>version c15.0 : Changes made for Healthcare source - GWS_HC and Softeon Helix Database
# MAGIC  <br>version c16.0 : Made changes to get the correct Tracking Number. bug-90233
# MAGIC  </br> c17.0 Nihanth Added Optoro related changes
# MAGIC  <br>version c18.0 : Kunal Bhattacharyya Added the Activitycode logic
# MAGIC  </br> version c19.0 : Nihanth Added Timezone Localization changes
# MAGIC  </br> version CH1.3 : HLD Change - Added 'ActivityCode' and 'ActivityDate' fields in arrays - in_Activity_name_LIST_PS, Activity_name_LIST, Nvl_WIP_ActivityName
# MAGIC  </br> version c20.0 : CurrentMilestoneFlag='Y' logic added as part of defect 99166 - Nandhini S
# MAGIC  </br> version c21.0 : Added TZ_OFFSET_ORIGIN, TZ_OFFSET_DESTINATION columns for localization
# MAGIC  </br> version c22.0 : Added missing logic for shipmentdestination_country for 1013 ssk - 108207
# MAGIC  </br> T4.0 : Disposition Code changes - Dipen
# MAGIC  </br> T5.0 : Bug fix - to bring data for exception_count - Murugesha
# MAGIC  </br> CH1.4 : OTP logic changes for HLD MGATE standalone shipments - Vismay
# MAGIC  </br> C23.0 : Added GWS-NHC changes - Nihanth
# MAGIC  </br> C24.0 : Added Missing UTC_MustShipBydate and TZoffset column Bug-119641 changes - Nihanth
# MAGIC  </br> T6.0  : Corrected population of UTC_OriginalScheduledDeliveryDateTime as per Bug-120952
# MAGIC  </br> CH1.5 : Added temperature_excursion_log and temp_excursion cte for alerts/notification logic implementation - Meena(CW000004217)
# MAGIC </br> CH1.6  Added ExceptionDescription column (CW00003967- Ravi Bakthavachalam)</br>
# MAGIC CH1.7  Healthcare Smallpack-DO Integration - Added IsSmallpackFlag field in DetailMilestone Struct and isPODFlag,CurrentMilestone,POD Name/Date fields in TrackingNumber struct  - Vismay (CW000003986)
# MAGIC </br> c25.0 Updated the fact_transportation in delta logic - Added inner join of fact_order to fetch WMS client_sduk -Nihanth
# MAGIC </br> c26.0 Added new field Channel as part of FG 107839 April Release
# MAGIC </br> c27.0 ShipmentType and inboundType chnage from Managed Transportation to Transportation Management
# MAGIC </br> c28.0 Changing UPS Parcel in place of Small Package
# MAGIC </br> c29.0 Updated the logic of UTC_originalscheduleddeliverydate and added 1013 in originalscheduleddeliverydate and tz_offset_originalscheduleddeliverydate
# MAGIC </br> CH1.8 : Added new POD_FLAG column and logic - Vismay (CW000003986)
# MAGIC </br> c30.0 Adding new inbound milestone name("CLOSED ASN") in the filter conditions for ma_ActivityDate_1 and ma_ActivityDate_2
# MAGIC </br> c31.0 Added 'SHIPPED' milestone
# MAGIC </br> c32.0 Added new union block in delta logic - to capture the updates from fact_shipment -Nihanth 
# MAGIC </br> c33.0 Added inbound cases logic as part of bug fix 165052
# MAGIC </br> c34.0 Added new CTE detailwipactivity as part of new story
# MAGIC </br> c35.0 Added normalized columns for ExceptionReason,ExceptionType,ExceptionCreatedDate as part of AI search user story
# MAGIC </br> T7.0 : Adding three new field for AI search story
# MAGIC </br> T8.0 : Total charge defect 177151 fix
# MAGIC </br> T9.0 : Softeon EU shipment consolidation
# MAGIC </br> c36.0 : new hwm changes
# MAGIC </br> T10.0 : Trade Direct changes
# MAGIC </br> T11.0 : Bug#216868 fix 
# MAGIC </br> T12.0 : Bug#217107 fix
# MAGIC <br> T13.0 : Added logic for UTC_ActualpickupDatetime and TZ_OFFSET_ActualpickupDatetime ---cw000009092</br>
# MAGIC <br>T14.0 : Updated logic for columns OrderLineCount and SKUQuantity_sum --- Siddhi Sharma (cw000005575)</br>
# MAGIC </br> T15.0 : POD Expansion changes - cw000005578@ups.com - Sanket
# MAGIC </br> T16.0 : Bug 233482: Order Activity Date Not Populating GLD - CW000004444@ups.com - Chaitanya Jirge
# MAGIC <br> T17.0 : L1,L2 pages count fix - Dipen
# MAGIC <br> T18.0 : Updated financial_total_charge join logic for #239204
# MAGIC <br> T19.0 : Modified fact_order_cte to select only required columns as part of latency improvement - Arnab
# MAGIC <br> T20.0 : Removed SMALLPACK CASE WHEN for OriginContactName for latency improvement - Arnab
# MAGIC <br> T21.0 : click to porch change - stiching of outbound orders with smallpack orders
# MAGIC <br> T21.1 : OrderMax temp and Order min temp field data load in threshold min and threshold max for mercurygate
# MAGIC </br> c37.0 : DBT changes 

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

##hwm changes added c36.0 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c36.0 --end

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""with cte as (
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,c.client_sduk --T2.6
                FROM {fact_order} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
                AND onboarded_customer_flag = 1 
                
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
                    ,FTO.client_sduk --T2.6  --c25.0
                FROM {fact_transportation} FTTR
				--c25.0 starts--
				inner join {fact_order} FTO on
                (
                CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN nvl(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
				ELSE FTTR.SOURCE_SYSTEM_KEY END = FTO.SOURCE_SYSTEM_KEY
			    AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN FTTR.UPS_WMS_ORDER_NUMBER
				ELSE FTTR.UPS_ORDER_NUMBER END = FTO.UPS_ORDER_NUMBER
			    )
				--c25.0 ends--
                WHERE FTTR.dl_update_timestamp >= '{hwm}'                 
				AND FTTR.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1 
                AND FTO.onboarded_customer_flag = 1
				
                --____________________________V1.9_______________________________               
                --UNION
                
                --SELECT CASE 
                --        WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                --            THEN FTTR.UPS_WMS_SOURCE_SYSTEM_KEY
                --        ELSE FTTR.SOURCE_SYSTEM_KEY
                --        END AS SOURCE_SYSTEM_KEY
                --    ,CASE 
                --        WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                --            THEN FTTR.UPS_WMS_ORDER_NUMBER
                --        ELSE FTTR.UPS_ORDER_NUMBER
                --        END AS UPS_ORDER_NUMBER
                --    ,FTTR.client_sduk --T2.6
                --FROM silver.fact_transportation FTTR
                --WHERE FTTR.dl_update_timestamp >= '{hwm}'
                
--_________________________V1.9________________________________
                UNION
                
                SELECT C.SourceSystemKey source_system_key
                    ,C.upsorderNumber ups_order_Number
                    ,C.client_sduk --T2.6
                FROM {digital_summary_milestone_activity} C
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND C.SourceSystemKey in {source_system_key} --PS1.1
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.client_sduk --T2.6
                FROM {fact_order_line} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.client_sduk --T2.6
                FROM {fact_transportation_exception} C
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND C.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.client_sduk --T2.6
                FROM {fact_order_reference} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.client_sduk --T2.6
                FROM {fact_shipment} C
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1


				--c32.0 starts--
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
                    ,FTO.client_sduk
                FROM {fact_shipment} C

				inner join {fact_transportation} FTTR ON FTTR.SOURCE_SYSTEM_KEY=C.SOURCE_SYSTEM_KEY AND 
				FTTR.UPS_ORDER_NUMBER=C.UPS_ORDER_NUMBER

				inner join {fact_order} FTO on
                (
                CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN nvl(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
				ELSE FTTR.SOURCE_SYSTEM_KEY END = FTO.SOURCE_SYSTEM_KEY
			    AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN FTTR.UPS_WMS_ORDER_NUMBER
				ELSE FTTR.UPS_ORDER_NUMBER END = FTO.UPS_ORDER_NUMBER
			    )
                WHERE C.dl_update_timestamp >= '{hwm}'                 
				AND C.SOURCE_SYSTEM_KEY in {source_system_key}
                AND FTO.onboarded_customer_flag = 1 

				--c32.0 ends--
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ASN_HEADER_NUMBER
                    ,C.client_sduk --T2.6
                FROM  {fact_inbound_line} C
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1

                ---C3.19------ 
                
                UNION 
             
                 SELECT
                 fs.source_system_key,
                 fs.UPS_Order_Number,
                 fs.client_sduk --T2.6
                 from
                 {fact_order} dso
                 inner join {fact_shipment} fs on (
                 dso.ups_order_number = fs.tracking_number
                 and  fs.source_system_key = 1011)
                 where dso.source_system_key = 1024
                 and dso.dl_update_timestamp >= '{hwm}'
                 and fs.is_deleted = 0
                 and dso.is_deleted = 0
                 AND dso.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
                 AND dso.onboarded_customer_flag = 1 
                 group by
                 fs.source_system_key,
                 fs.UPS_Order_Number,
                 fs.client_sduk --T2.6
                 
                ---C3.19------ 
                --T2.0 start
                
                --C3.18----
                --UNION 
                --
                --SELECT FTOSL.source_system_key,
                --FTOSL.UPS_ORDER_NUMBER 
                --
                --FROM 
                --silver.fact_order FTOSL
                --WHERE FTOSL.source_system_key=1011
                --C3.18----
                
                
                UNION
                SELECT SourceSystemKey AS SOURCE_SYSTEM_KEY,UPSORDERNUMBER AS UPS_ORDER_NUMBER
                ,client_sduk --T2.6
                FROM {digital_summary_transportation_callcheck}
                WHERE dl_update_timestamp >= '{hwm}'
                AND SOURCESYSTEMKEY in {source_system_key} --PS1.1
                
                UNION
                SELECT SOURCE_SYSTEM_KEY, UPS_ORDER_NUMBER
                ,client_sduk --T2.6
                FROM {fact_transportation_rates_charges}
                WHERE dl_update_timestamp >= '{hwm}'
                AND SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
                
                UNION
                SELECT SOURCE_SYSTEM_KEY, UPS_ORDER_NUMBER
                ,client_sduk --T2.6
                FROM {fact_transportation_references}
                WHERE dl_update_timestamp >= '{hwm}'
                AND SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1

                UNION      
                                                                                           --version c10.0 Dechra Changes
                SELECT SourceSystemKey AS SOURCE_SYSTEM_KEY, UPSOrderNumber AS UPS_ORDER_NUMBER
                ,null client_sduk --T2.6
                FROM {digital_summary_transportation_references}
                WHERE dl_update_timestamp >= '{hwm}'  
                AND SOURCESYSTEMKEY in {source_system_key} --PS1.1
                --T2.0 end

				----CH1.8 Start---
                UNION

                SELECT FTO.SOURCE_SYSTEM_KEY
                    ,FTO.UPS_ORDER_NUMBER
                    ,FTO.client_sduk
                FROM {fact_order} FTO
				inner join {fact_transportation} FTTR on FTTR.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY AND FTTR.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER AND FTTR.SECTOR = 'HC' AND FTO.SOURCE_SYSTEM_KEY = 1011
                inner join {fact_shipment_document_details} SD on FTTR.SOURCE_SYSTEM_KEY = SD.SOURCE_SYSTEM_KEY
			    AND FTTR.UPS_ORDER_NUMBER = SD.UPS_ORDER_NUMBER AND FTTR.SOURCE_SYSTEM_KEY = 1011
                WHERE SD.dl_update_timestamp >= '{hwm}'                 
				AND SD.SOURCE_SYSTEM_KEY = 1011
                ----CH1.8 End---

                --T21.0 start
                UNION
                select fo.SOURCE_SYSTEM_KEY, 
                        fo.UPS_ORDER_NUMBER, 
                        fo.CLIENT_SDUK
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

#T21.0 start
def get_porch_view(hwm, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query = ("""
        select fo.SOURCE_SYSTEM_KEY as SourceSystemKey, 
            fo.UPS_ORDER_NUMBER as UPSOrderNumber, 
            fo.CLIENT_SDUK, 
            fo.IS_INBOUND 
            ,sort_array(collect_list(DISTINCT fs.TRACKING_NUMBER)) as TRACKING_NUMBER_list
            ,MAX(try_cast(parcels.actualShipmentDateTime_main as timestamp)) 	AS ACTUAL_SHIPMENT_DATE
            ,MAX(try_cast(parcels.ActualDeliveryDate as timestamp))	            AS ACTUAL_DELIVERY_DATE
            ,MAX(try_cast(parcels.actualScheduledDeliveryDateTime as timestamp))  AS SCHEDULED_DELIVERY_DATE
		    ,MAX(try_cast(parcels.actualScheduledDeliveryDateTime as timestamp))  As ORIGINAL_SCHEDULED_DELIVERY_DATE --c12.0
    		,MAX(try_cast(parcels.UTC_ActualScheduledDeliveryDateTime as timestamp)) AS  UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE 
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
        from {fact_order} fo
        join delta d on fo.source_system_key = d.source_system_key and fo.ups_order_Number = d.ups_order_Number
		    and case when fo.Source_system_key in (1009,1016,1023,1028,1000,1020,1030) then d.client_sduk = fo.client_sduk else true end
        join {fact_shipment} fs 
            on fs.UPS_ORDER_NUMBER = fo.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
        join {digital_summary_orders} parcels
            on parcels.UPSORDERNUMBER = fs.TRACKING_NUMBER and parcels.SOURCESYSTEMKEY = 1024
        where fo.IS_MANAGED != 1
        and fo.is_deleted = 0 and fs.is_deleted = 0 and parcels.is_deleted = 0
        and fo.onboarded_customer_flag = 1
        and fo.SOURCE_SYSTEM_KEY in {source_system_key}
        and fo.source_system_key != 1024
        and parcels.DateTimeReceived > date(fo.ORDER_PLACED_DATE)  - 7
		and substr(parcels.UPSORDERNUMBER, 3, 6) = parcels.Account_number
        group by fo.UPS_ORDER_NUMBER, fo.CLIENT_SDUK, fo.SOURCE_SYSTEM_KEY, fo.IS_INBOUND

    """.format(**source_tables,hwm=hwm, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)
#T21.0 end

# COMMAND ----------

# DBTITLE 0,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""select distinct o.Source_system_key ,o.Source_system_key as sourcesystemkey, o.CREATION_MONTH_KEY,o.CREATION_DATE_KEY
                ,o.client_sduk --T2.6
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
		SELECT  FTO.UPS_ORDER_NUMBER AS UPS_ORDER_NUMBER
		       ,FTO.client_sduk AS client_sduk
			   ,FTO.SOURCE_SYSTEM_KEY AS SOURCE_SYSTEM_KEY
			   ,FTO.IS_INBOUND AS IS_INBOUND
			   ,FTO.cust_GLD_ACCOUNT_MAPPED_KEY AS cust_GLD_ACCOUNT_MAPPED_KEY
			   ,FTO.OrderStatusName AS OrderStatusName
			   ,FTO.SOURCE_ORDER_STATUS AS SOURCE_ORDER_STATUS
			   ,FTO.ORDER_CANCELLED_FLAG AS ORDER_CANCELLED_FLAG
			   ,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS warehosue_GLD_WAREHOUSE_MAPPED_KEY
			   ,FTO.cust_DP_SERVICELINE_KEY AS cust_DP_SERVICELINE_KEY
			   ,FTO.cust_DP_ORGENTITY_KEY AS cust_DP_ORGENTITY_KEY
			   ,FTO.service_SERVICE_NAME AS service_SERVICE_NAME
			   ,FTO.local_SERVICE_NAME AS local_SERVICE_NAME
			   ,FTO.CARRIER_CARRIER_CODE AS CARRIER_CARRIER_CODE
			   ,FTO.CARRIER_CARRIER_NAME AS CARRIER_CARRIER_NAME
			   ,FTO.IS_MANAGED AS IS_MANAGED
			   ,FTO.CARRIER_CARRIER_GROUP AS CARRIER_CARRIER_GROUP
			   ,FTO.TRANSACTION_TYPE_ID AS TRANSACTION_TYPE_ID
			   ,FTO.OPTORO_SKU AS OPTORO_SKU
			   ,FTO.ORDER_SDUK AS ORDER_SDUK
			   ,FTO.SOURCE_SYSTEM_NAME AS SOURCE_SYSTEM_NAME
			   ,FTO.UPS_PREMIER_CATEGORY AS UPS_PREMIER_CATEGORY
			   ,FTO.REFERENCE_ORDER_NUMBER AS REFERENCE_ORDER_NUMBER
			   ,FTO.ORDER_PLACED_DATE AS ORDER_PLACED_DATE
			   ,FTO.TZ_OFFSET_ORDER_PLACED_DATE AS TZ_OFFSET_ORDER_PLACED_DATE
			   ,FTO.UTC_ORDER_PLACED_DATE AS UTC_ORDER_PLACED_DATE
			   ,FTO.ORDER_LATEST_ACTIVITY_DATE AS ORDER_LATEST_ACTIVITY_DATE
			   ,FTO.UTC_ORDER_LATEST_ACTIVITY_DATE AS UTC_ORDER_LATEST_ACTIVITY_DATE
			   ,FTO.TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE AS TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE
			   ,FTO.UTC_ORDER_CANCELLED_DATE AS UTC_ORDER_CANCELLED_DATE
			   ,FTO.TZ_OFFSET_ORDER_CANCELLED_DATE AS TZ_OFFSET_ORDER_CANCELLED_DATE
			   ,FTO.CARRIER_LEVEL_OF_SERVICE_CODE AS CARRIER_LEVEL_OF_SERVICE_CODE
			   ,FTO.DESTINATION_LOCATION_NAME AS DESTINATION_LOCATION_NAME
			   ,FTO.origin_ADDRESS_LINE_1 AS origin_ADDRESS_LINE_1
			   ,FTO.warehosue_ADDRESS_LINE_1 AS warehosue_ADDRESS_LINE_1
			   ,FTO.origin_ADDRESS_LINE_2 AS origin_ADDRESS_LINE_2
			   ,FTO.warehosue_ADDRESS_LINE_2 AS warehosue_ADDRESS_LINE_2
			   ,FTO.origin_CITY AS origin_CITY
			   ,FTO.warehosue_CITY AS warehosue_CITY
			   ,FTO.origin_PROVINCE AS origin_PROVINCE
			   ,FTO.warehosue_PROVINCE AS warehosue_PROVINCE
			   ,FTO.origin_POSTAL_CODE AS origin_POSTAL_CODE
			   ,FTO.warehosue_POSTAL_CODE AS warehosue_POSTAL_CODE
			   ,FTO.origin_COUNTRY AS origin_COUNTRY
			   ,FTO.warehosue_COUNTRY AS warehosue_COUNTRY
			   ,FTO.DESTINATION_ADDRESS_LINE_1 AS DESTINATION_ADDRESS_LINE_1
			   ,FTO.DESTINATION_ADDRESS_LINE_2 AS DESTINATION_ADDRESS_LINE_2
			   ,FTO.DESTINATION_CITY AS DESTINATION_CITY
			   ,FTO.DESTINATION_PROVINCE AS DESTINATION_PROVINCE
			   ,FTO.DESTINATION_POSTAL_CODE AS DESTINATION_POSTAL_CODE
			   ,FTO.DESTINATION_COUNTRY AS DESTINATION_COUNTRY
			   ,FTO.SHIPMENT_COUNT AS SHIPMENT_COUNT
			   ,FTO.TZ_OFFSET_DONOT_SHIP_AFTER_DATE AS TZ_OFFSET_DONOT_SHIP_AFTER_DATE
			   ,FTO.warehosue_WAREHOUSE_CODE AS warehosue_WAREHOUSE_CODE
			   ,FTO.ORIGIN_TIME_ZONE AS ORIGIN_TIME_ZONE
			   ,FTO.DESTINATION_TIME_ZONE AS DESTINATION_TIME_ZONE
			   ,FTO.DESTINATION_LOCATION_CODE AS DESTINATION_LOCATION_CODE
			   ,FTO.cust_EXT_CUSTOMER_ACCOUNT_NUMBER AS cust_EXT_CUSTOMER_ACCOUNT_NUMBER
			   ,FTO.CARRIER_LEVEL_OF_SERVICE_DESC AS CARRIER_LEVEL_OF_SERVICE_DESC
			   ,FTO.local_CARRIERNAME AS local_CARRIERNAME
			   ,FTO.UTC_ENTRY_DATE AS UTC_ENTRY_DATE
			   ,FTO.TZ_OFFSET_ENTRY_DATE AS TZ_OFFSET_ENTRY_DATE
			   ,FTO.TZ_OFFSET_BACK_ORDER_FLAG_DATE AS TZ_OFFSET_BACK_ORDER_FLAG_DATE
               ,FTO.UTC_HOLD_ORDER_FLAG_DATE AS UTC_HOLD_ORDER_FLAG_DATE
			   ,FTO.TZ_OFFSET_HOLD_ORDER_FLAG_DATE AS TZ_OFFSET_HOLD_ORDER_FLAG_DATE
			   ,FTO.UTC_DONOT_SHIP_BEFORE_DATE AS UTC_DONOT_SHIP_BEFORE_DATE
			   ,FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE AS TZ_OFFSET_DONOT_SHIP_BEFORE_DATE
			   ,FTO.UTC_DONOT_SHIP_AFTER_DATE AS UTC_DONOT_SHIP_AFTER_DATE
			   ,FTO.service_ServiceType AS service_ServiceType
			   ,FTO.ORDER_COMPLETION_TIME AS ORDER_COMPLETION_TIME
			   ,FTO.UTC_ORDER_COMPLETION_TIME AS UTC_ORDER_COMPLETION_TIME
			   ,FTO.TZ_OFFSET_ORDER_COMPLETION_TIME AS TZ_OFFSET_ORDER_COMPLETION_TIME
			   ,FTO.OPTORO_QTY AS OPTORO_QTY
			   ,FTO.OPTORO_SKU_DESC AS OPTORO_SKU_DESC
			   ,FTO.UPC AS UPC
			   ,FTO.ASIN AS ASIN
			   ,FTO.INITIAL_SERIAL_NUMBER AS INITIAL_SERIAL_NUMBER
			   ,FTO.INITIAL_PROGRAM_IDENTIFIER AS INITIAL_PROGRAM_IDENTIFIER
			   ,FTO.INITIAL_SHIPMENT_IDENTIFIER AS INITIAL_SHIPMENT_IDENTIFIER
			   ,FTO.INITIAL_TRACKING_NUMBER AS INITIAL_TRACKING_NUMBER
			   ,FTO.INITIAL_CONDITION_DESC AS INITIAL_CONDITION_DESC
			   ,FTO.INITIAL_CHANNEL AS INITIAL_CHANNEL
			   ,FTO.RETURN_REASON AS RETURN_REASON
			   ,FTO.INITIAL_ASN AS INITIAL_ASN
			   ,FTO.OUTBOUND_ASN AS OUTBOUND_ASN
			   ,FTO.OUTBOUND_SHIPMENT_IDENTIFIER AS OUTBOUND_SHIPMENT_IDENTIFIER
			   ,FTO.BOL_NUMBER AS BOL_NUMBER
			   ,FTO.OPTORO_TRACKING_NUMBER AS OPTORO_TRACKING_NUMBER
			   ,FTO.OUTBOUND_CHANNEL AS OUTBOUND_CHANNEL
			   ,FTO.INITIAL_REFERENCE_TYPE AS INITIAL_REFERENCE_TYPE
			   ,FTO.OUTBOUND_CONDITION_DESC AS OUTBOUND_CONDITION_DESC
			   ,FTO.TO_DISPOSITION AS TO_DISPOSITION
			   ,FTO.TO_CONDITION_DESC AS TO_CONDITION_DESC
			   ,FTO.DISPOSTION_TIMESTAMP AS DISPOSTION_TIMESTAMP
			   ,FTO.OPTORO_COMPANY AS OPTORO_COMPANY
			   ,FTO.OPTORO_CONTACT_NAME AS OPTORO_CONTACT_NAME
			   ,FTO.OPTORO_ELIGIBILITY_FLAGS AS OPTORO_ELIGIBILITY_FLAGS
			   ,FTO.TZ_OFFSET_ORIGIN AS TZ_OFFSET_ORIGIN
			   ,FTO.TZ_OFFSET_DESTINATION AS TZ_OFFSET_DESTINATION
		       ,FTO.IS_ASN AS IS_ASN
			   ,FTO.ORIGIN_LOCATION_SDUK As ORIGIN_LOCATION_SDUK
			   ,FTO.CUSTOMER_PO_NUMBER AS CUSTOMER_PO_NUMBER
			   ,FTO.local_SERVICELEVELNAME AS local_SERVICELEVELNAME 
			   ,FTO.STO_ORDER_COUNT AS STO_ORDER_COUNT
			   ,FTO.ttm_TransactionTypeName AS ttm_TransactionTypeName
			   ,FTO.FREIGHT_CARRIER_CODE AS FREIGHT_CARRIER_CODE 
			   ,FTO.WAYBILL_AIRBILL_NUM AS WAYBILL_AIRBILL_NUM   
			   ,FTO.ORIGIN_LOCATION_CODE AS ORIGIN_LOCATION_CODE 
			   ,FTO.warehosue_WAREHOUSE_TIME_ZONE AS warehosue_WAREHOUSE_TIME_ZONE  
			   ,FTO.UTC_BACK_ORDER_FLAG_DATE AS UTC_BACK_ORDER_FLAG_DATE 
			   ,FTO.OPTORO_INITIAL_QTY AS OPTORO_INITIAL_QTY 
			   ,FTO.IS_INTERNATIONAL AS IS_INTERNATIONAL 
				,FTO.ORDER_MIN_TEMP  -- T21.1
				,FTO.ORDER_MAX_TEMP  -- T21.1
				,FTO.ORDER_TEMP_UOM  -- T21.1
			--T2.0 start
			----------------v1.9 bringing data from slow lane. Temporary changes---------------------------------------------
            ----------------c2.9 Added smallpack source_system (1024) logic -------------------------------------
            ,NVL(FTTRC.CARRIER_MODE, FTTR.CARRIER_MODE)		AS CARRIER_MODE 
            ,NVL(FTTRC.UPS_ORDER_NUMBER, FTTR.UPS_ORDER_NUMBER 	)	AS UPS_TRANSPORT_ORDER_NUMBER
            ,NVL(FTTRC.SOURCE_SYSTEM_KEY, FTTR.SOURCE_SYSTEM_KEY 	)		AS UPS_TRANSPORT_SOURCE_SYSTEM_KEY
            ,NVL(FTTRC.SOURCE_ORDER_TYPE, FTTR.SOURCE_ORDER_TYPE 	)		AS TRANS_SOURCE_ORDER_TYPE
            ,NVL(FTTRC.SOURCE_ORDER_STATE, FTTR.SOURCE_ORDER_STATE )	AS SOURCE_ORDER_STATE
            ,NVL2(FTTRC.ACTUAL_SHIPMENT_DATE, FTTR.ACTUAL_SHIPMENT_DATE, SPO.ACTUAL_SHIPMENT_DATE )	AS ACTUAL_SHIPMENT_DATE
            ,NVL2(FTTRC.ACTUAL_DELIVERY_DATE, FTTR.ACTUAL_DELIVERY_DATE, SPO.ACTUAL_DELIVERY_DATE )	AS ACTUAL_DELIVERY_DATE
            ,NVL2(FTTRC.SCHEDULED_DELIVERY_DATE, FTTR.SCHEDULED_DELIVERY_DATE, SPO.SCHEDULED_DELIVERY_DATE)AS SCHEDULED_DELIVERY_DATE
         --- T2.1 start
		    		,Case when FTO.SOURCE_SYSTEM_KEY IN (1002,1024,1025,1013) 
      				then NVL(FTTR.ORIGINAL_SCHEDULED_DELIVERY_DATE, SPO.ORIGINAL_SCHEDULED_DELIVERY_DATE) --v2.9
					else 
							case when spo.UPSOrderNumber is not null then SPO.ORIGINAL_SCHEDULED_DELIVERY_DATE 
			 				else NVL(FTTRC.LOAD_LATEST_DELIVERY_DATE,FTTR.LOAD_LATEST_DELIVERY_DATE) END end As  ORIGINAL_SCHEDULED_DELIVERY_DATE --c12.0
			,NVL(FTTRC.LEVEL_OF_SERVICE_CODE, FTTR.LEVEL_OF_SERVICE_CODE)                 AS 	LEVEL_OF_SERVICE_CODE
			,NVL(FTTRC.CARRIER_CODE,FTTR.CARRIER_CODE)                 			AS 	CARRIER_CODE
		  --- T2.1 end
		  --- T6.0 start
    		,case when FTO.SOURCE_SYSTEM_KEY IN (1002,1024,1025,1013) 
      				then NVL2(FTTRC.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE, FTTR.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE, SPO.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE)
					else 
							case when spo.UPSOrderNumber is not null then SPO.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE 
							else NVL(FTTRC.UTC_LOAD_LATEST_DELIVERY_DATE, FTTR.UTC_LOAD_LATEST_DELIVERY_DATE) end end AS  UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE 
       
      --- T6.0 end
            ,NVL2(FTTRC.UTC_SCHEDULED_DELIVERY_DATE 		,FTTR.UTC_SCHEDULED_DELIVERY_DATE 	, SPO.UTC_SCHEDULED_DELIVERY_DATE)	AS UTC_SCHEDULED_DELIVERY_DATE
            ,NVL2(FTTRC.UTC_ACTUAL_DELIVERY_DATE 			,FTTR.UTC_ACTUAL_DELIVERY_DATE 				, SPO.UTC_ACTUAL_DELIVERY_DATE)	AS UTC_ACTUAL_DELIVERY_DATE 
            ,NVL2(FTTRC.SCHEDULED_SHIPMENT_DATE 				,FTTR.SCHEDULED_SHIPMENT_DATE 			, SPO.SCHEDULED_SHIPMENT_DATE)	AS SCHEDULED_SHIPMENT_DATE
            ,NVL2(FTTRC.UTC_SCHEDULED_SHIPMENT_DATE 		,FTTR.UTC_SCHEDULED_SHIPMENT_DATE 	, SPO.UTC_SCHEDULED_SHIPMENT_DATE	)	AS UTC_SCHEDULED_SHIPMENT_DATE
            ,NVL2(FTTRC.UTC_ACTUAL_SHIPMENT_DATE 			,FTTR.UTC_ACTUAL_SHIPMENT_DATE 				, SPO.UTC_ACTUAL_SHIPMENT_DATE)	AS UTC_ACTUAL_SHIPMENT_DATE
			,NVL2(FTTRC.TZ_OFFSET_ACTUAL_SHIPMENT_DATE ,FTTR.TZ_OFFSET_ACTUAL_SHIPMENT_DATE , SPO.TZ_OFFSET_ACTUAL_SHIPMENT_DATE)	AS TZ_OFFSET_ACTUAL_SHIPMENT_DATE  --c19.0
            ,NVL2(FTTRC.TZ_OFFSET_ACTUAL_DELIVERY_DATE 	,FTTR.TZ_OFFSET_ACTUAL_DELIVERY_DATE, SPO.TZ_OFFSET_ACTUAL_DELIVERY_DATE 	)	AS TZ_OFFSET_ACTUAL_DELIVERY_DATE  --c19.0
            ,NVL2(FTTRC.TZ_OFFSET_SCHEDULED_DELIVERY_DATE ,FTTR.TZ_OFFSET_SCHEDULED_DELIVERY_DATE, SPO.TZ_OFFSET_SCHEDULED_DELIVERY_DATE )	AS TZ_OFFSET_SCHEDULED_DELIVERY_DATE  --c19.0
            ,NVL2(FTTRC.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE ,FTTR.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE, SPO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE )	AS TZ_OFFSET_SCHEDULED_SHIPMENT_DATE  --c19.0
		  --- T6.0 start
    		,case when FTO.SOURCE_SYSTEM_KEY IN (1002,1024,1025,1013) 
      				then NVL2(FTTRC.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE, FTTR.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE, SPO.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE)
          			else case when spo.UPSOrderNumber is not null then SPO.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE
			 		else NVL(FTTRC.TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE, FTTR.TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE) end end  AS  TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE          
      --- T6.0 end            
        	,NVL(FTTRC.ORIGIN_COMPANY 						,FTTR.ORIGIN_COMPANY 						) AS ORIGIN_COMPANY
            ,NVL(FTTRC.LOAD_ID 								,FTTR.LOAD_ID 								) AS LOAD_ID
            ,NVL(FTTRC.SOURCE_ORDER_STATUS 					,FTTR.SOURCE_ORDER_STATUS 					) AS trans_SOURCE_ORDER_STATUS 
            ,NVL(FTTRC.SHIPMENT_NOTES 						,FTTR.SHIPMENT_NOTES 						) AS SHIPMENT_NOTES
            ,NVL(FTTRC.GFF_SHIPMENT_NUMBER 					,FTTR.GFF_SHIPMENT_NUMBER 					) AS GFF_SHIPMENT_NUMBER
            ,NVL(FTTRC.GFF_SHIPMENT_INSTANCE_NUMBER 		,FTTR.GFF_SHIPMENT_INSTANCE_NUMBER 			) AS GFF_SHIPMENT_INSTANCE_NUMBER
            ,NVL(FTTRC.PROOF_OF_DELIVERY_NAME 				,FTTR.PROOF_OF_DELIVERY_NAME 				) AS PROOF_OF_DELIVERY_NAME
            ,NVL(FTTRC.EQUIPMENT_TYPE 						,FTTR.EQUIPMENT_TYPE 						) AS EQUIPMENT_TYPE
            ,NVL(FTTRC.AUTHORIZER_NAME 						,FTTR.AUTHORIZER_NAME 						) AS AUTHORIZER_NAME
            ,NVL(FTTRC.DELIVERY_INSTRUCTIONS 				,FTTR.DELIVERY_INSTRUCTIONS 				) AS DELIVERY_INSTRUCTIONS
            ,NVL(FTTRC.DESTINATION_CONTACT 					,FTTR.DESTINATION_CONTACT 					) AS DESTINATION_CONTACT
            ,NVL2(FTTRC.LOAD_EARLIEST_PICKUP_DATE 			,FTTR.LOAD_EARLIEST_PICKUP_DATE 		,SPO.LOAD_EARLIEST_PICKUP_DATE	) AS LOAD_EARLIEST_PICKUP_DATE
            ,NVL2(FTTRC.LOAD_LATEST_PICKUP_DATE 				,FTTR.LOAD_LATEST_PICKUP_DATE 			,SPO.LOAD_LATEST_PICKUP_DATE	) AS LOAD_LATEST_PICKUP_DATE
			,NVL2(FTTRC.UTC_LOAD_EARLIEST_PICKUP_DATE 		,FTTR.UTC_LOAD_EARLIEST_PICKUP_DATE, SPO.UTC_LOAD_EARLIEST_PICKUP_DATE) AS UTC_LOAD_EARLIEST_PICKUP_DATE    --c19.0
            ,NVL2(FTTRC.UTC_LOAD_LATEST_PICKUP_DATE 			,FTTR.UTC_LOAD_LATEST_PICKUP_DATE , SPO.UTC_LOAD_LATEST_PICKUP_DATE) AS UTC_LOAD_LATEST_PICKUP_DATE  --c19.0
            ,NVL2(FTTRC.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE 	,FTTR.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE, SPO.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE 	) AS TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE  --c19.0
            ,NVL2(FTTRC.TZ_OFFSET_LOAD_LATEST_PICKUP_DATE 	,FTTR.TZ_OFFSET_LOAD_LATEST_PICKUP_DATE, SPO.TZ_OFFSET_LOAD_LATEST_PICKUP_DATE	) AS TZ_OFFSET_LOAD_LATEST_PICKUP_DATE  --c19.0
            ,NVL(FTTRC.COLD_CHAIN_INDICATOR 				,FTTR.COLD_CHAIN_INDICATOR 					) AS COLD_CHAIN_INDICATOR
            ,NVL(FTTRC.SHIPMENT_ORDER_NUMBER 				,FTTR.SHIPMENT_ORDER_NUMBER 				) AS SHIPMENT_ORDER_NUMBER_FTO --c7.0
			,NVL(FTTRC.PROOF_DELIVERY_DEPT 					,FTTR.PROOF_DELIVERY_DEPT                   ) AS PROOF_DELIVERY_DEPT
			,NVL(FTTRC.POD_DETAILS 							,FTTR.POD_DETAILS                           ) AS POD_DETAILS
			,NVL(FTTRC.LOAD_LATEST_DELIVERY_DATE, FTTR.LOAD_LATEST_DELIVERY_DATE) as LoadLatestDeliveryDate
			,NVL(FTTRC.UTC_LOAD_LATEST_DELIVERY_DATE, FTTR.UTC_LOAD_LATEST_DELIVERY_DATE) as UTC_LoadLatestDeliveryDate --c19.0
			,NVL(FTTRC.TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE, FTTR.TZ_OFFSET_LOAD_LATEST_DELIVERY_DATE) as TZ_OFFSET_LoadLatestDeliveryDate  --c19.0 
            ----------------v1.9 bringing data from slow lane. Temporary changes---------------------------------------------
			--T2.0 end
			,FTO.is_deleted
            ,case when FTO.source_system_key = 1002 and FTO.is_inbound = 1 then row_number() over(partition by FTO.ups_order_number order by FTO.dl_update_timestamp desc) else 0 end rn --UPSGLD-21822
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
			,FTO.SOURCE_ORDER_TYPE             -- T2.1          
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
            ,FTO.DONOT_SHIP_AFTER_DATE         -- UPSIT_GLDv1.0
            ,FTO.ORDER_CANCELLED_DATE          -- T1.1
            ,FTO.EST_SHIP_DATE                 -- T1.1
            ,FTO.SUGG_DESCRIPTION              -- T1.1
            ,FTO.BULD_COD_DESCRIPTION          -- T1.1
            ,FTO.ORIGINAL_ORDER_NO             -- T1.1
            ,FTO.FULL_ORDER_NO                 -- T1.1
            ,FTO.ORIGINAL_ORDER_NO             -- T1.1
            ,NVL(FTTRC.SECTOR , FTTR.SECTOR) AS SECTOR --CH1.4
            ,FTO.CUST_ID --C26.0
            ,FTO.PICKUP_NO as TruckNo          --T9.0
			,NVL(FTTRC.CLIENT_SDUK, FTTR.CLIENT_SDUK) as TRANSPORT_CLIENT_SDUK	 -- c37.0
            ,date_format(FTO.ORDER_REC_CREATED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') as invoiceDateTime   -- c37.0
            ,date_format(FTO.UTC_ORDER_REC_CREATED_dATE, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_invoiceDateTime   -- c37.0
            ,FTO.TZ_OFFSET_ORDER_REC_CREATED_dATE as TZ_OFFSET_InvoiceDateTime   -- c37.0
            ,CASE WHEN --FTTR.UPS_ORDER_NUMBER is null and 																		--T21.0 uncomment this line
            		spo.UPSOrderNumber is not null THEN 1 ELSE 0 END as Is_Semi_Orchestrated        							--T21.0 small pack striching
            --,CASE WHEN FTTR.UPS_ORDER_NUMBER is null THEN spo.TRACKING_NUMBER_list ELSE NULL END as TRACKING_NUMBER_list		--T21.0 small pack striching
            ,spo.TRACKING_NUMBER_list as TRACKING_NUMBER_list																	--T21.0 small pack striching
            
		FROM {fact_order} FTO
		join delta d on FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number
		and case when FTO.Source_system_key in (1009, 1016, 1023, 1028,1000,1020,1030) then d.client_sduk = fto.client_sduk else true end-- T2.6 --c15.0 -- UPSIT_MIv1.0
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
        --T9.0 start
		LEFT JOIN {fact_transportation} FTTRC ON (FTTRC.SOURCE_SYSTEM_KEY in (1011,1022)
			AND FTTRC.CNSLDTD_SHIPMENT_FLAG = 'TRUE'
  			AND FTTRC.UPS_WMS_ORDER_NUMBER = FTO.PICKUP_NO
			AND FTO.SOURCE_SYSTEM_KEY = 1016 and length(FTO.PICKUP_NO) > 1
     		)
    	--T9.0 end
        --T21.0 start
        LEFT JOIN smallpack_stiched_orders SPO 
        	on FTO.source_system_key = SPO.SourceSystemKey and FTO.ups_order_Number = SPO.UPSOrderNumber 
			and case when FTO.Source_system_key in (1009, 1016, 1023, 1028,1000,1020,1030) then SPO.client_sduk = fto.client_sduk else true end
        --T21.0 end
        where FTO.onboarded_customer_flag = 1
        AND FTO.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
        AND NOT (
            NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
            AND FTO.SOURCE_SYSTEM_KEY = 1002
            AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.0
            )
			QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.client_sduk, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
		)
    ,dom_fact_order_cte AS (select UPS_ORDER_NUMBER, DOM_ORDER_NUMBER,
	client_sduk --T2.6
	from fact_order_cte where NVL(TRIM(DOM_ORDER_NUMBER),'') != '' and SOURCE_SYSTEM_KEY != 1027)   --T1.1
	,fact_order_line AS (
		SELECT FTOL.SOURCE_SYSTEM_KEY
			,FTOL.UPS_ORDER_NUMBER
			,FTOL.client_sduk --T2.6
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
			--c19.0 starts--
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
			--c19.0 ends--
			--,SUM(FTOL.ORDER_LINE_QUANTITY) SKUQuantity_sum --T14.0 commented
   			,SUM(nvl(FTOL.ORDER_LINE_QUANTITY,0)) SKUQuantity_sum --T14.0
   			,array_sort(collect_set(FTOL.DISPOSITION_CODE)) as DISPOSITION_CODE_LIST		--T4.0
		FROM {fact_order_line} FTOL
		join delta d on FTOL.source_system_key = d.source_system_key and FTOL.ups_order_Number = d.ups_order_Number and FTOL.is_deleted=0
		and case when FTOL.Source_system_key in (1009, 1016, 1023, 1028,1000,1020,1030) then d.client_sduk = ftol.client_sduk else true end -- T2.6 -- c15.0 -- UPSIT_MIv1.0
		AND FTOL.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
		GROUP BY FTOL.SOURCE_SYSTEM_KEY
			,FTOL.UPS_ORDER_NUMBER
			,FTOL.client_sduk --T2.6
		),  ---------startv2.6-----
        inbound_line2 as (select 
                    FTO.SOURCE_SYSTEM_KEY,
                    FTO.UPS_ORDER_NUMBER,
					FTO.client_sduk, --T2.6
                    CASE WHEN FTO.Source_System_key = 1002 THEN NULL  ELSE array_sort(collect_set(nvl(TD.UPS_ORDER_NUMBER,""))) END AS TransportOrderNumber --c14.0
                    from {fact_order} FTO
                    inner join {fact_transport_details} TD on  TD.CLIENT_ASN = FTO.CUSTOMER_ORDER_NUMBER   --T2.0 change
                    where 
                    FTO.IS_INBOUND = 1 and FTO.IS_ASN = 1  and NVL(FTO.CUSTOMER_ORDER_NUMBER,'') <> '' 
                    and FTO.IS_MANAGED = 0 AND TD.source_system_key = 1011 and FTO.is_deleted = 0 
                    AND FTO.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
                    GROUP BY
                    FTO.Source_System_key,
                    FTO.UPS_ORDER_NUMBER,
					FTO.client_sduk --T2.6
                    ), ---------endv2.6-----
    inbound_line_sil AS (
			select sil.UPSOrderNumber
				,sil.SourceSystemKey
				,sil.client_sduk --T2.6
                ,sum(sil.inbound_line_count) AS inbound_line_count
                ,SUM(sil.inbound_ShippedQuantity_sum) inbound_ShippedQuantity_sum
                ,SUM(nvl(sil.inbound_cases_sum,0)) inbound_cases_sum
				,array_sort(collect_set(named_struct('UPSASNNumber' , nvl(sil.UPSASNNumber, '') , 'inbound_line_count' , nvl(sil.inbound_line_count, ''),'inbound_ShippedQuantity_sum' , nvl(sil.inbound_ShippedQuantity_sum, 0),'inbound_cases_sum' , nvl(sil.inbound_cases_sum, '') ))) AS inbound_shipment_listing --c14.0
				,array_sort(flatten(collect_set(sil.DISPOSITION_CODE_LIST)))	as DISPOSITION_CODE_LIST	--T4.0
				from 
			(
			SELECT  
                d.ups_order_number UPSOrderNumber
				,d.Source_System_Key SourceSystemKey
				,d.ups_order_number UPSASNNumber
				,d.client_sduk --T2.6
				,COUNT(d.ups_order_number) AS inbound_line_count
                ,SUM(OL.INBND_LINE_SHIPPED_QTY) inbound_ShippedQuantity_sum
                --,SUM(nvl(OL.CASES,0)) inbound_cases_sum --replace null with ol.CASES --c23.0 --Commented as part of Bug fix 165052 --c33.0
                ,case when d.Source_System_Key in (1009,1012,1014, 1032,1016,1017,1020,1023,1028,1029) then 
				sum(nvl(OL.INBND_LINE_RECEIVED_CASES,0)) else SUM(NVL(OL.CASES,0)) end as inbound_cases_sum -- Added as part of bug fix 165052 --c33.0
				,array_sort(collect_set(OL.DISPOSITION_CODE)) as DISPOSITION_CODE_LIST		--T4.0
			FROM delta d
			--v1.9
            left join {fact_inbound_line} OL on d.ups_order_number = (case when OL.source_system_key  in (1009, 1012,1014, 1032,1016,1017, 1023,1027, 1028,1029) then OL.SOURCE_INBOUND_HEADER_NUMBER  --T1.1 Change --v5.0 -- T3.0 change add 1029
                                                                      else OL.ASN_HEADER_NUMBER end)
                                                                      --V1.9 
				AND d.Source_System_Key = OL.Source_System_Key
				and case when d.Source_system_key in (1009, 1016, 1023, 1028,1000,1020,1030) then d.client_sduk = ol.client_sduk else true end-- T2.6 -- c15.0 -- UPSIT_MIv1.0
			    AND ol.is_deleted = 0
				AND OL.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
            group by d.ups_order_number
				,d.Source_System_Key
				,d.client_sduk --T2.6
			) sil
			group by sil.UPSOrderNumber
				,sil.SourceSystemKey
				,sil.client_sduk --T2.6
			) 
            ----------------- c1.1 Advance Search --------------            
            ,inbound_line_receiptNumbers AS (
                select 
                rcpt.UPSOrderNumber
				,rcpt.SourceSystemKey   
				,rcpt.client_sduk --T2.6             
				,named_struct('ReceiptNumber',array_sort(collect_set(distinct rcpt.ReceiptNumber ))) as ReceiptNumber  --c14.0
				from 
			(
			SELECT  
                d.ups_order_number UPSOrderNumber
				,d.Source_System_Key SourceSystemKey							
                ,OL.RCPT_HEADER_NUMBER ReceiptNumber
				,d.client_sduk --T2.6
			FROM delta d
			left join {fact_inbound_line} OL on d.ups_order_number = OL.ASN_HEADER_NUMBER
				AND d.Source_System_Key = OL.Source_System_Key
				and case when d.Source_system_key in (1009, 1016, 1023, 1028,1000,1020,1030) then d.client_sduk = ol.client_sduk else true end-- T2.6 --c15.0 -- UPSIT_MIv1.0 
			    AND ol.is_deleted = 0
				AND OL.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
            group by d.ups_order_number
				,d.Source_System_Key
                ,OL.RCPT_HEADER_NUMBER
				,d.client_sduk --T2.6
                
			) rcpt
			group by rcpt.UPSOrderNumber
				,rcpt.SourceSystemKey   
				,rcpt.client_sduk --T2.6         
			)             
            ---------------- c1.1 Advance Search ------
                       ----c3.18---
        ,tracking_mg_smallpack as
        (
        SELECT 
            t.UPS_Order_Number
            ,t.source_system_key
			,t.client_sduk --T2.6
            ,max(O.UPS_PREMIER_CATEGORY) as UPS_PREMIER_CATEGORY
            from delta dso
            inner join {fact_shipment} t  on (dso.ups_order_number = t.ups_order_number  --T2.0 change
                                                               and dso.source_system_key=t.source_system_key
                                                               and dso.source_system_key=1011
                                                               and t.is_deleted=0 
															   and case when dso.Source_system_key in (1009, 1016, 1023, 1028,1000,1020,1030) then dso.client_sduk = t.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
                                                               --and dso.is_deleted=0
                                                               AND t.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1 -- c15.0
                                                               )
            inner join {fact_order} O  on (t.tracking_number = O.ups_order_number
                                                       and O.source_system_key=1024
                                                       and O.is_deleted=0
													   and case when dso.Source_system_key in (1009, 1016, 1023, 1028,1000,1020,1030) then dso.client_sduk = O.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
													   AND O.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1 -- c15.0
                                                       )                                         
            group by t.ups_order_number,t.source_system_key
			,t.client_sduk --T2.6
         )
           ----c3.18---
           ---c3.17----
           --T2.0 start
    ,temperature_log_At_Risk AS (
			SELECT  
                CC.UPSOrderNumber as UPS_Order_Number
				,CC.SourceSystemKey as Source_System_Key
				,cc.client_sduk --T2.6
				,max(CC.TemperatureInCelsius) as maxtemplog
                ,min(CC.TemperatureInCelsius) as mintemplog  
                ,MAX(CC.COMPLETE_DATE) AS COMPLETE_DATE
			FROM fact_order_cte O
			LEFT JOIN {digital_summary_transportation_callcheck} CC ON O.UPS_TRANSPORT_ORDER_NUMBER = CC.UPSOrderNumber --T2.0 change
		AND CC.STATUSDETAILTYPE = 'TemperatureTracking' AND CC.SOURCESYSTEMKEY in {source_system_key}--PS1.1
		and case when o.Source_system_key in (1009, 1016, 1023, 1028, 1030) then o.client_sduk = cc.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0 
            group by CC.UPSOrderNumber
                    ,CC.SourceSystemKey
					,cc.client_sduk --T2.6
			) 
			--T2.0 end
   
		--T3.0 start
		    ,CALLCHECK AS (
			SELECT  
							CC.*
			FROM fact_order_cte FTO
			LEFT JOIN {digital_summary_transportation_callcheck}  CC   ON CC.STATUSDETAILTYPE = 'TemperatureTracking'
			AND CC.SOURCESYSTEMKEY in {source_system_key}--PS1.1
		--AND templog_atrisk.COMPLETE_DATE = CC.COMPLETE_DATE 
		AND CC.IS_LATEST_TEMPERATURE = 'Y'
		AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER  ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = CC.UPSOrderNumber 
		AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = CC.SourceSystemKey
		-- and case when CC.Source_System_Key in (1009, 1016, 1023, 1028, 1030) then templog_atrisk.client_sduk = CC.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0 
		QUALIFY ROW_NUMBER() OVER( PARTITION BY CC.CLIENT_SDUK, CC.UPSOrderNumber, CC.SourceSystemKey ORDER BY CC.COMPLETE_DATE DESC ) = 1
			) 

  		--T3.0 end
    --T17.0 start
	,CurrentMilestone AS (
		SELECT ma.*,(MilestoneName) CurrentMilestoneName
				,(try_cast(ActivityDate AS TIMESTAMP)) CurrentMilestoneDate
				,fto.Is_Semi_Orchestrated as Is_Semi_Orchestrated
		FROM {digital_summary_milestone_activity} ma
		JOIN fact_order_cte fto on ma.sourcesystemkey = fto.source_system_key 
  				and ma.upsorderNumber = fto.ups_order_Number
				and ma.AccountId = fto.cust_GLD_ACCOUNT_MAPPED_KEY
				---and FTO.TRANSACTION_TYPE_ID = ma.TransactionTypeId		--handling international to domestic conversion
				and case when ma.sourcesystemkey in (1009, 1016, 1023, 1028, 1030) then fto.client_sduk = ma.client_sduk  else true end 
		WHERE ma.CurrentMilestoneFlag = 'Y' and NVL(ma.MilestoneName,'') <> ''
			and ma.is_deleted = 0 AND ma.SOURCESYSTEMKEY in {source_system_key}
		QUALIFY ROW_NUMBER() OVER ( 
  			PARTITION BY ma.SourceSystemKey,ma.UPSOrderNumber,ma.AccountId, ma.client_sduk
     		ORDER BY ma.MilestoneOrder desc, ma.ActivityDate DESC ) = 1
		)
	--T17.0 end
    --T21.0 start
    ,activity_union as (
    select sma.*
    from {digital_summary_milestone_activity} sma
    join fact_order_cte fto on sma.sourcesystemkey = fto.source_system_key and sma.upsordernumber = fto.ups_order_Number 
		and case when sma.sourcesystemkey in (1009, 1016, 1023, 1028, 1000, 1020, 1030) then fto.client_sduk = sma.client_sduk else true end and fto.is_inbound = sma.is_inbound
    where fto.Is_Semi_Orchestrated = 0
    
    union

    select sma.*
    from {digital_summary_milestone_activity} sma
    join CurrentMilestone cm on 
		sma.sourcesystemkey = cm.sourcesystemkey and sma.client_sduk = cm.client_sduk 
      and sma.UpsOrderNumber = cm.UpsOrderNumber and sma.is_inbound = cm.is_inbound
      and sma.MilestoneOrder <= cm.MilestoneOrder
    where cm.Is_Semi_Orchestrated = 1
    
    /*join (
      select ma.sourcesystemkey, ma.client_sduk, ma.is_inbound, ma.UpsOrderNumber, ma.ActivityCode, 
              Max(ma.ActivityDate) as ActivityDate
      from {digital_summary_milestone_activity} ma
      --join smallpack_stiched_orders mp
      --  on ma.sourcesystemkey = mp.sourcesystemkey and ma.client_sduk = mp.client_sduk 
      --  and ma.UpsOrderNumber = mp.UpsOrderNumber and ma.is_inbound = mp.is_inbound
	  join fact_order_cte fto on ma.sourcesystemkey = fto.source_system_key and ma.upsordernumber = fto.ups_order_Number 
		and case when ma.sourcesystemkey in (1009, 1016, 1023, 1028, 1000, 1020, 1030) then fto.client_sduk = ma.client_sduk else true end and fto.is_inbound = ma.is_inbound
      where ma.is_deleted = 0 and fto.Is_Semi_Orchestrated = 1
      group by ma.sourcesystemkey, ma.client_sduk, ma.is_inbound, ma.UpsOrderNumber, ma.ActivityCode, fto.TRACKING_NUMBER_list
      having sort_array(collect_list(distinct ma.trackingNumber)) = fto.TRACKING_NUMBER_list
    ) spma
    on (sma.sourcesystemkey = spma.sourcesystemkey and sma.client_sduk = spma.client_sduk 
      and sma.UpsOrderNumber = spma.UpsOrderNumber and sma.is_inbound = spma.is_inbound
      and sma.ActivityCode = spma.ActivityCode and sma.ActivityDate = spma.ActivityDate) 
      or NVL(sma.TrackingNumber,'') = ''
    QUALIFY ROW_NUMBER() OVER ( 
  			PARTITION BY sma.SourceSystemKey,sma.UPSOrderNumber,sma.is_inbound, sma.client_sduk,sma.ActivityCode,sma.ActivityDate
     		ORDER BY  sma.trackingNumber desc) = 1*/
  	)
    --T21.0 end
          ---c3.17----           
	,Milestone_Activity AS (
		SELECT ma.SourceSystemKey
			,ma.AccountId
			,ma.UPSOrderNumber
			,ma.client_sduk --T2.6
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
			--c19.0 starts--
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
			--c19.0 ends--
			,MAX(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' --C18.0
							,'071'
							)
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ShipmentEstimatedDeliveryDate
			--c19.0 starts--
			,MAX(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' --C18.0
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
							,'AC' --C18.0
							,'071'
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentEstimatedDeliveryDate
			--c19.0 ends--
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)
                            OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
                             OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    -- UPSIT_MIv1.0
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )                                -- UPSIT_MIv1.0
                            then ma.ActivityDate else null end
					ELSE NULL
					END) AS ShipmentActualDeliveryDate
			---c19.0 starts----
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)
                            OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
                             OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    -- UPSIT_MIv1.0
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
							OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )                                -- UPSIT_MIv1.0
                            then ma.UTC_ActivityDate else null end
					ELSE NULL
					END) AS UTC_ShipmentActualDeliveryDate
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)
                            OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
                             OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    -- UPSIT_MIv1.0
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
							OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )                                -- UPSIT_MIv1.0
                            then ma.TZ_OFFSET_ActivityDate else null end
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentActualDeliveryDate
			--c19.0 ends----
			,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ShipmentActualpickupDatetime
      ,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_ShipmentActualpickupDatetime	--T13.0
			,MAX(CASE 
					WHEN ma.ActivityCode IN ('AF')
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ShipmentActualpickupDatetime	--T13.0
			,MAX(ma.ActivityDate) AS ActivityDate
			,MAX(ma.UTC_ActivityDate) AS UTC_ActivityDate  --c19.0
			,MAX(ma.TZ_OFFSET_ActivityDate) AS TZ_OFFSET_ActivityDate  --c19.0
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
                            OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )   -- UPSIT_MIv1.0
						THEN 1
					ELSE 0
					END) AS activity_flag
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' --C18.0
							)
						THEN ma.ActivityDate
					ELSE NULL
					END) AS estimatedDeliveryDateTime
			---c19.0 starts----
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' --C18.0
							)
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_estimatedDeliveryDateTime
			,max(CASE 
					WHEN MA.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'AC' --C18.0
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_estimatedDeliveryDateTime
			---c19.0 ends-----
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
			--c19.0 starts---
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
			--c19.0 ends----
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
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
							OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    -- UPSIT_MIv1.0
						THEN ma.ActivityDate
					ELSE NULL
					END) AS actualDeliveryDateTime_Movement
			--c19.0 starts---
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
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
							OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    -- UPSIT_MIv1.0
						THEN ma.UTC_ActivityDate
					ELSE NULL
					END) AS UTC_actualDeliveryDateTime_Movement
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
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
							OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    -- UPSIT_MIv1.0
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_actualDeliveryDateTime_Movement
			--c19.0 ends---
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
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
							--,'10'	--c10.0 change CR_1026
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
							OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    -- UPSIT_MIv1.0
						THEN ma.ActivityDate
					ELSE NULL
					END) AS m1_ActualDeliveryDateTime
			--c19.0 starts---
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							,'DELIVER'
							,'155'
							--,'10'	--c10.0 change CR_1026
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
							OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    -- UPSIT_MIv1.0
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
							--,'10'	--c10.0 change CR_1026
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
							OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    -- UPSIT_MIv1.0
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_m1_ActualDeliveryDateTime
			--c19.0 ends---
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'071'
							,'AC' --C18.0
							)
						THEN ma.ActivityDate
					ELSE NULL
					END) AS ma_shipmentEstimatedDateTime
			--c19.0 starts--
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'AG'
							,'AB'
							,'AA'
							,'071'
							,'AC' --C18.0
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
							,'AC' --C18.0
							)
						THEN ma.TZ_OFFSET_ActivityDate
					ELSE NULL
					END) AS TZ_OFFSET_ma_shipmentEstimatedDateTime
			--c19.0 ends--
			,max(CASE 
					WHEN ma.ActivityCode IN (
							'D'
							,'D1'
							,'D9'
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
							OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )    -- UPSIT_MIv1.0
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
			--c19.0 starts--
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
			--c19.0 ends--
			,max(
				case when MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND  MA.CurrentMilestoneFlag = 'Y' then ma.ActivityDate else null end)
				 AS ma_ActivityDate_1  --c30.0
			--c19.0 starts--
			,max(
				case when MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND  MA.CurrentMilestoneFlag = 'Y' then ma.UTC_ActivityDate else null end)
				 AS UTC_ma_ActivityDate_1  --c30.0
			,max(
				case when MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND  MA.CurrentMilestoneFlag = 'Y' then ma.TZ_OFFSET_ActivityDate else null end)
				 AS TZ_OFFSET_ma_ActivityDate_1  --c30.0
			--c19.0 ends--
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90') and MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND MA.CurrentMilestoneFlag = 'Y' then ma.ActivityDate else null end ) AS ma_ActivityDate_2   --c30.0
			--c19.0 starts--
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90') and MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND MA.CurrentMilestoneFlag = 'Y' then ma.UTC_ActivityDate else null end ) AS UTC_ma_ActivityDate_2   --c30.0
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90') and MA.MilestoneName not in ('PUTAWAY','CLOSED ASN') AND MA.CurrentMilestoneFlag = 'Y' then ma.TZ_OFFSET_ActivityDate else null end ) AS TZ_OFFSET_ma_ActivityDate_2   --c30.0
			--c19.0 ends--
			,max(
				ma.ActivityDate
				) AS ma_ActivityDate_3
			--c19.0 starts--
			,max(
				ma.UTC_ActivityDate
				) AS UTC_ma_ActivityDate_3
			,max(
				ma.TZ_OFFSET_ActivityDate
				) AS TZ_OFFSET_ma_ActivityDate_3
			--c19.0 ends--
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90')  then ma.ActivityDate else null end 
				) AS ma_ActivityDate_4
			--c19.0 ends--
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90')  then ma.UTC_ActivityDate else null end 
				) AS UTC_ma_ActivityDate_4
			,max(
				case when  MA.ActivityCode in ('RECS' , 'REC30' , 'REC90')  then ma.TZ_OFFSET_ActivityDate else null end 
				) AS TZ_OFFSET_ma_ActivityDate_4
			--c19.0 ends--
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
							) OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
						THEN ma.PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS proof_of_delivery_date_time -- change log
			---c19.0 starts---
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
						THEN ma.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME
					ELSE NULL
					END) AS TZ_OFFSET_proof_of_delivery_date_time
                    --------------------------------T15.0 POD changes start------------------------------------------------------
    
     ,max(case when UPPER(ma.ActivityCode) IN (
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )                                -- UPSIT_MIv1.0
                            then ma.LEFT_AT else null end
					) AS LEFT_AT
     ,max(case when UPPER(ma.ActivityCode) IN (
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )                                -- UPSIT_MIv1.0
                            then ma.SIGNATURE_REQUIRED_IND else null end
					) AS SIGNATURE_REQUIRED_IND
     ,max(case when UPPER(ma.ActivityCode) IN (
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )                                -- UPSIT_MIv1.0
                            then ma.PHOTO_CAPTURE_IR else null end
					) AS PHOTO_CAPTURE_IR
     ,max(case when UPPER(ma.ActivityCode) IN (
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )                                -- UPSIT_MIv1.0
                            then ma.PHOTO_DISPOSITION_CD else null end
					) AS PHOTO_DISPOSITION_CD
      ,max(case when UPPER(ma.ActivityCode) IN (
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )                                -- UPSIT_MIv1.0
                            then ma.LATITUDE else null end
					) AS LATITUDE
      ,max(case when UPPER(ma.ActivityCode) IN (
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )                                -- UPSIT_MIv1.0
                            then ma.LONGITUDE else null end
					) AS LONGITUDE
     ,max(case when UPPER(ma.ActivityCode) IN (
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
                            ,'DEPART CONSIGNEE' -- c2.9
                            ,'FR' --v2.9
							)OR (ma.SourceSystemKey IN (1011) AND ma.ActivityCode = '10') -- T2.5
OR (ma.SourceSystemKey IN (1030) AND ma.ActivityCode IN ('YC','DL','1E','F4') )                                -- UPSIT_MIv1.0
                            then ma.pod_signature_image else null end
					) AS pod_signature_image
      
     
     -------------------------------------------------T15.0 POD changes end-----------------------------------------------
			---c19.0 ends---
		FROM activity_union ma				--T21.0
		WHERE ma.is_deleted = 0
		AND ma.SOURCESYSTEMKEY in {source_system_key}--PS1.1
		GROUP BY SourceSystemKey
			,AccountId
			,UPSOrderNumber
			,ma.client_sduk --T2.6
		)

             -------------------v1.9----------------------------------------------------------
    ,trans_missed_delivery AS (
            select o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY, 
			o.client_sduk, --T2.6
            count(*) MissedDeliveredCount 
            from fact_order_cte  o
            LEFT JOIN CurrentMilestone ML ON (						--T17.0
            o.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
            AND o.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
            AND o.UPS_ORDER_NUMBER = ML.UPSOrderNumber  
			and case when o.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then o.client_sduk = ML.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
			)
            where ML.CurrentMilestoneNAME in ('TRANSPORTATION PLANNING','IN TRANSIT','CUSTOMS','PICKUP READY','SHIPPED','LOADING BEGIN','PICKED UP','BOOKED') --31.0
            and coalesce(o.OrderStatusName, o.SOURCE_ORDER_STATUS,'') <> 'Cancelled' --c8.0
            and nvl(o.ORDER_CANCELLED_FLAG,'N') <> 'Y'
            group by o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY,o.client_sduk --T2.6
            )
            -------------------v1.9----------------------------------------------------------
            -------------------T1.0---------------------------------------------------------
     ,trans_missed_delivery_managed AS (
            select o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY,
			o.client_sduk, --T2.6
            count(*) MissedDeliveredCount_managed 
            from fact_order_cte  o
            LEFT JOIN CurrentMilestone ML ON (					--T17.0
            o.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
            AND o.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
            AND o.UPS_ORDER_NUMBER = ML.UPSOrderNumber 
			and case when o.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then o.client_sduk = ML.client_sduk else true end )-- T2.6 -- UPSIT_MIv1.0
            where ML.CurrentMilestoneNAME in ('TRANSPORTATION PLANNING','IN TRANSIT','CUSTOMS','PICKUP READY','SHIPPED') --31.0
            and NVL(o.OrderStatusName, o.SOURCE_ORDER_STATUS) <> 'Cancelled' and o.IS_MANAGED=1
            and nvl(o.ORDER_CANCELLED_FLAG,'N') <> 'Y'
            group by o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY
			,o.client_sduk --T2.6
            )
            -------------------T1.0----------------------------------------------------------
		    -------------------T2.5 Start----------------------------------------------------------
	    ,trans_missed_delivery_movement AS (                       --UPSGLD-15476                     
			      select o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY,
				  o.client_sduk, --T2.6
            count(*) MissedDeliveredCount_movement 
            from fact_order_cte  o
            LEFT JOIN CurrentMilestone ML ON (					--T17.0
            o.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
            AND o.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
            AND o.UPS_ORDER_NUMBER = ML.UPSOrderNumber  
			and case when o.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then o.client_sduk = ML.client_sduk else true end )       -- T2.6      -- UPSIT_MIv1.0
            inner join {fact_transportation} t
            on o.UPS_ORDER_NUMBER= t.Ups_Order_Number and o.SOURCE_SYSTEM_KEY =t.SOURCE_SYSTEM_KEY
			and case when o.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then o.client_sduk = t.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
            and ML.CurrentMilestoneNAME in ('TRANSPORTATION PLANNING','IN TRANSIT','CUSTOMS','PICKUP READY','LOADING BEGIN','PICKED UP','BOOKED','SHIPPED')--31.0 
            --- version 3.3 ---- version 3.7
            and nvl(o.OrderStatusName,'') <> 'Cancelled'
            and nvl(o.ORDER_CANCELLED_FLAG,'N') <> 'Y'
            group by o.UPS_ORDER_NUMBER,o.SOURCE_SYSTEM_KEY, 
			o.client_sduk --T2.6
			) 
			-------------------T2.5 End----------------------------------------------------------
	
	-------------------T21.0 Start----------------------------------------------------------
	,max_exception AS (
		SELECT  EX.UPS_ORDER_NUMBER carrierShipmentNumber
		,o.UPS_ORDER_NUMBER UPSOrderNumber 
		,o.UPS_TRANSPORT_ORDER_NUMBER 
		,o.SOURCE_SYSTEM_KEY SourceSystemKey 
			,EX.SOURCE_SYSTEM_KEY ExceptionSourceSystemKey
			,O.client_sduk --T2.6
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS ExceptionCreatedDate ----version c3.20
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_ExceptionCreatedDate
			,EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ TZ_OFFSET_ExceptionCreatedDate  --c19.0
            ,CASE WHEN EX.SOURCE_SYSTEM_KEY = 1011 THEN EX.UTC_EXCEPTION_CREATED_DATE_OTZ ELSE EX.UTC_EXCEPTION_CREATED_DATE_OTZ END AS UTCExceptionCreatedDate -- version c3.23  --T0.6
			,EX.EXCEPTION_CREATED_DATE_OTZ OTZ_ExceptionCreatedDate
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_OTZ_ExceptionCreatedDate --c19.0
			,EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ TZ_OFFSET_OTZ_ExceptionCreatedDate --c19.0
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS OTZExceptionCreatedDate -- version c3.23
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
		where o.Is_Semi_Orchestrated = 0						--T21.0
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
			,EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ TZ_OFFSET_ExceptionCreatedDate  --c19.0
            --,EX.UTC_EXCEPTION_CREATED_DATE AS UTCExceptionCreatedDate -- version c3.23
            ,CASE WHEN EX.SOURCE_SYSTEM_KEY = 1011 THEN EX.UTC_EXCEPTION_CREATED_DATE_OTZ ELSE EX.UTC_EXCEPTION_CREATED_DATE_OTZ END AS UTCExceptionCreatedDate  --T6.0          
			,EX.EXCEPTION_CREATED_DATE_OTZ OTZ_ExceptionCreatedDate
			,EX.UTC_EXCEPTION_CREATED_DATE_OTZ UTC_OTZ_ExceptionCreatedDate --c19.0
			,EX.TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ TZ_OFFSET_OTZ_ExceptionCreatedDate --c19.0
            ,EX.EXCEPTION_CREATED_DATE_OTZ AS OTZExceptionCreatedDate -- version c3.23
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
			,EX.EXCEPTION_TYPE, --CH1.4
  				EX.EXCEPTION_CAUSE, --CH1.4
  				EX.EXCEPTION_ERROR --CH1.4
			,row_number() over (partition by EX.SOURCE_SYSTEM_KEY,EX.UPS_ORDER_NUMBER order by EX.EXCEPTION_CREATED_DATE_OTZ desc) exception_rn --CH1.4
		
		FROM fact_order_cte o
		--INNER JOIN {fact_shipment} fs on o.UPS_ORDER_NUMBER = fs.UPS_ORDER_NUMBER AND o.SOURCE_SYSTEM_KEY = fs.SOURCE_SYSTEM_KEY
		--and case when o.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028,1030) then o.client_sduk = fs.client_sduk else true end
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
  -------------------T21.0 End----------------------------------------------------------
		-- UPSIT_MIv1.0 START
        ,origin_location AS 
	(
			SELECT MA.UPSOrderNumber
				,MA.SourceSystemKey
				,MA.client_sduk --T2.6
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
	) -- UPSIT_MIv1.0 END 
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
		and case when MA.SourceSystemKey in (1009, 1016, 1023, 1028,1000,1020,1030) then MA.client_sduk = d.client_sduk  else true end
		WHERE MA.is_deleted = 0
			AND MA.SOURCESYSTEMKEY in {source_system_key}
	)
	--T7.0 end
	,last_location AS (
		SELECT MA.UPSOrderNumber
			,MA.SourceSystemKey
			,MA.client_sduk --T2.6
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
				,MA.client_sduk --T2.6
				,MA.ACTIVITY_NOTES
				,MA.ActivityDate
				,ROW_NUMBER() OVER (
					PARTITION BY MA.UPSOrderNumber ORDER BY ActivityDate DESC
					) RN
			FROM {digital_summary_milestone_activity} MA ANTI
			JOIN (
				SELECT DISTINCT UPSOrderNumber
                ,client_sduk --T2.6
					FROM {digital_summary_milestone_activity}
					WHERE is_deleted = 0
						AND ActivityCode IN (
							'D1'
							,'DELIVER'
							)
						AND SourceSystemKey <> '1011'
				UNION
					SELECT DISTINCT UPSOrderNumber,client_sduk --T2.6
					FROM {digital_summary_milestone_activity}
					WHERE is_deleted = 0
						AND ActivityCode IN (
							'D1'
							,'DELIVER'
							,'10'
							)
						AND SourceSystemKey = '1011'
				) D ON MA.UPSOrderNumber = D.UPSOrderNumber
			 and case when MA.SourceSystemKey in (1009, 1016, 1023, 1028, 1030) then MA.client_sduk = d.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
			WHERE MA.is_deleted = 0
				AND MA.SOURCESYSTEMKEY in {source_system_key}--PS1.1
				AND MA.ACTIVITY_NOTES IS NOT NULL
				AND MA.ActivityCode NOT IN (
					'AB'
					,'E'
					)
			)
		WHERE RN = 1
		)
   --c3.21---
    , shipunit_references	 AS (
			SELECT UPSOrderNumber
					,SourceSystemKey
                        
                    ,Max(CASE WHEN TR.ReferenceType = 'PACKAGE REFERENCE' THEN  TR.ReferenceValue ELSE NULL END ) AS packageReference -- version 3.21
					,array_sort(collect_set(named_struct('referenceType', nvl(TR.ReferenceType, ''), 'referenceValue', nvl(TR.ReferenceValue, '')))) AS shipunit_reference --version c4.2
			FROM {digital_summary_transportation_references} TR        -- version c10.0 Dechra changes (Querying gold table instead of silver table)
			WHERE ReferenceLevel in ('SHIPMENT_REFERENCE','shipunit_reference') and TR.is_deleted = 0
			AND TR.SOURCESYSTEMKEY in {source_system_key}--PS1.1
			GROUP BY UPSOrderNumber
					,SourceSystemKey
     --v2.9 start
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
     --v2.9 end
			)
--c3.21---     
    --T2.0 start
    ,shipitem_references AS (
			SELECT UPSOrderNumber
					,SourceSystemKey
 
					,array_sort(collect_set(named_struct('referenceType', nvl(TR.ReferenceType, ''), 'referenceValue', nvl(TR.ReferenceValue, '')))) AS shipitem_reference
			FROM {digital_summary_transportation_references} TR      -- version c10.0 Dechra changes (Querying gold table instead of silver table)
			WHERE ReferenceLevel = 'shipitem_reference' and TR.is_deleted = 0
   			AND TR.SOURCESYSTEMKEY in {source_system_key}--PS1.1
			GROUP BY UPSOrderNumber
					,SourceSystemKey

			)
    ,loadReference_Claim AS (
        select d.UPS_Order_Number	,d.Source_System_Key 
		,d.client_sduk --T2.6
        ,REFERENCE_TYPE 
        ,REFERENCE_VALUE 
        ,REFERENCE_LEVEL
        from {fact_transportation_references} TR
        join delta d ON TR.source_system_key = d.source_system_key and TR.ups_order_Number = d.ups_order_Number
		and case when d.Source_System_Key in (1009, 1016, 1023, 1028,1000,1020,1030) then TR.client_sduk = d.client_sduk else true end-- T2.6 -- c15.0 -- UPSIT_MIv1.0
        where TR.REFERENCE_LEVEL = 'LoadReference_Claim' and TR.is_deleted = 0
        AND TR.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
    )
    --T2.0 end
    
    -----T10.0 start 
    ,freight_num AS (
	select d.UPS_Order_Number,d.Source_System_Key 
	,d.client_sduk 
	,case when reference_code in ('TDA', 'TDO', 'TDCB') then reference_code else null end as Trade_Direct_Type
	,case when reference_code in ('TDA', 'TDO', 'TDCB') then reference_value else null end as freight_number
	from {fact_transportation_references} TR
	join delta d ON TR.source_system_key = d.source_system_key and TR.ups_order_Number = d.ups_order_Number
	and TR.client_sduk = d.client_sduk -- T2.6 
	where TR.is_deleted = 0 AND TR.SOURCE_SYSTEM_KEY in (1024)
	and reference_code in ('TDA', 'TDO', 'TDCB') 
	-- qualify row_number() over(partition by d.UPS_Order_Number,d.Source_System_Key,d.client_sduk order by TR.dl_update_timestamp desc)
	)
    ----T10.0 end
    
    
	,in_max_act_name AS (
		SELECT array_sort(collect_set(named_struct('ActivityName', nvl(MMA.ActivityName, ''), 'MilestoneName', nvl(MA.MilestoneName, '')))) AS in_Activity_name_LIST
        ,array_sort(collect_set(named_struct('WIP_ActivityName', nvl(MMA.ActivityName,''),
                                  'upper_WIP_ActivityName',upper(MMA.ActivityName),
                                  'Type',CASE 
                                   WHEN MA.is_inbound=0 THEN 'OUT' 
                                   WHEN MA.is_inbound=1 THEN 'IN' 
                                   WHEN MA.is_inbound=2 THEN 'MM' 
                                   WHEN MA.is_inbound=3 THEN 'DOM' --T1.1
                                   END,
                         'WIPActivityOrderId', null,'ActivityCode' , nvl(MA.ActivityCode, ''), 'ActivityDate' , nvl(MA.ActivityDate, ''),'MilestoneName', nvl(MA.MilestoneName, '')))) AS in_Activity_name_LIST_PS --v1.8 --CH1.3 --T16.0
        	,MA.UPSOrderNumber
			,MA.SourceSystemKey
			,MA.client_sduk --T2.6
		FROM CurrentMilestone MA
		/*FROM Milestone_Activity tmpActivity
		INNER JOIN Curren MA ON MA.is_deleted = 0		--T21.0
			AND MA.SOURCESYSTEMKEY in {source_system_key}--PS1.1
			AND tmpActivity.UPSOrderNumber = MA.UPSOrderNumber
			AND tmpActivity.SourceSystemKey = MA.SourceSystemKey
			AND tmpActivity.ActivityDate_CurrMile = MA.ActivityDate
		and case when tmpActivity.SourceSystemKey in (1009, 1016, 1023, 1028, 1030) then tmpActivity.client_sduk = MA.client_sduk else true end-- T2.6  -- UPSIT_MIv1.0
		*/
		INNER JOIN {map_milestone_activity} MMA ON MMA.ActivityName = MA.ActivityName AND MMA.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
		GROUP BY MA.UPSOrderNumber
			,MA.SourceSystemKey
			,MA.client_sduk --T2.6
		)
    ,max_activity_name AS (   ------------------v1.3 start
        SELECT array_sort(collect_set(named_struct('WIP_ActivityName', nvl(WA.WIP_ActivityName,''),
                                  'upper_WIP_ActivityName',upper(WA.WIP_ActivityName),
                                  'Type',nvl(WA.Type, ''),
                         'WIPActivityOrderId', nvl(WA.WIPActivityOrderId, ''),
                         'ActivityCode' , nvl(tmpActivity.ActivityCode, ''), 
                         'ActivityDate' , nvl(tmpActivity.ActivityDate, ''),
                         'MilestoneName', nvl(WA.MilestoneName, '')))) AS Activity_name_LIST ----CH1.3 --T16.0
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
			,tmpActivity.client_sduk								--T17.0
			,upper(WA.WIP_ActivityName)								--T17.0
			,upper(WA.Type)											--T17.0
        )   -----------------------------------------v1.3 end        
	,order_tracking AS (
		SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c37.0
            ,case when lower(nvl(FST.Actual_Weight_UOM,FS.Actual_Weight_UOM))='kg' 
			        then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
			    when (FST.Actual_Weight_UOM is null or FST.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
				    Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
				else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c37.0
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
			,FTO.client_sduk --T2.6
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,NULL ATTRIBUTE4 --version c10.0 Dechra changes
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = FS.client_sduk else true end -- T2.6 -- UPSIT_MIv1.0
                AND FS.is_deleted = 0 --c4.3
                --AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1  		--T21.0
				)
		Left JOIN {fact_shipment} FST ON (
                FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FST.SOURCE_SYSTEM_KEY
                AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FST.UPS_ORDER_NUMBER
                and FS.TRACKING_NUMBER=fst.tracking_number
                AND FST.is_deleted = 0 
                AND FST.SOURCE_SYSTEM_KEY in {source_system_key}
                )   --c37.0
		WHERE (COALESCE(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP, '') NOT IN (
				'LTL'
				,'TL'
				)
			OR (
				FTO.IS_INBOUND = 0
				AND FTO.IS_MANAGED = 0
				)
			OR FTO.UPS_TRANSPORT_ORDER_NUMBER IS NULL)
			AND FS.SOURCE_SYSTEM_KEY <> 1011   --version c10.0 Dechra changes
            
                    ---------------------------V2.7 temporary changes------------------------------------------------   
        UNION
        
        SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
            ,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
            ,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
            ,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
            ,FTO.UPS_ORDER_NUMBER UPSOrderNumber
            ,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
            ,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
            ,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c37.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c37.0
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
			,FTO.client_sduk -- T2.6
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,NULL ATTRIBUTE4 --version c10.0 Dechra changes
        FROM fact_order_cte FTO
        INNER JOIN {fact_shipment} FS ON (
                FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
                AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				and case when FS.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028) then FTO.order_sduk = FS.order_sduk else true end -- T2.6
                and FS.is_deleted = 0
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
                )
        WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
                'LTL'
                ,'TL'
                ) 
                and FTO.source_system_key in (1009, 1012,1014, 1032, 1016,1017, 1023,1027, 1028,1029)  --T1.1 --v5.0 -- T3.0 change add 1029
        ----------------------- end of v2.7 temporary changes-------------------------------------------        
		
		UNION
		
		SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c37.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c37.0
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
			,FTO.client_sduk -- T2.6
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,NULL ATTRIBUTE4 --version c10.0 Dechra changes
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = FS.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
                and FS.is_deleted = 0
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
				)
		WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
				'LTL'
				,'TL'
				)
            AND FS.SOURCE_SYSTEM_KEY <> 1011   --version c10.0 Dechra changes        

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
			,'LB' as BilledWeightUOM  -- c37.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c37.0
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
			,FTO.client_sduk -- T2.6
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,NULL ATTRIBUTE4 --version c10.0 Dechra changes
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = FS.client_sduk else true  end-- T2.6 -- UPSIT_MIv1.0
				AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
				)
		WHERE 
				(
				FTO.IS_INBOUND = 2
				AND FTO.IS_DELETED = 0
				AND FTO.SOURCE_SYSTEM_KEY = 1002
				)
     --Added the below UNION clause as part of CL 696 V2.1 End 

	  ------------------------------------START version c10.0 Order Tracking for Mercury gate ----------------------------------------------------------- 
      
	UNION

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c37.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c37.0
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
			,FS.TRACKING_NUMBER --c16.0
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
			,FTO.client_sduk -- T2.6
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,NULL ATTRIBUTE4 --version c10.0 Dechra changes                               
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID   --version CH1.2
                AND FS.is_deleted = 0 --c4.3
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         --version CH1.2
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           --version CH1.2
		WHERE (COALESCE(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP, '') NOT IN (
				'LTL'
				,'TL'
				)
			OR (
				FTO.IS_INBOUND = 0
				AND FTO.IS_MANAGED = 0
				)
			OR FTO.UPS_TRANSPORT_ORDER_NUMBER IS NULL)
			AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg is NULL  --version CH1.2
	  
	  UNION 

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c37.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c37.0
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
			,FS.TRACKING_NUMBER --c16.0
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
			,FTO.client_sduk -- T2.6
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,NULL ATTRIBUTE4 --version c10.0 Dechra changes                               
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID  --version CH1.2
                and FS.is_deleted = 0
				AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
    				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         --version CH1.2
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           --version CH1.2
		WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
				'LTL'
				,'TL'
				) 
			   AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg is NULL  --version CH1.2

      UNION

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c37.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c37.0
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
			,FTO.client_sduk -- T2.6
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,FS.ATTRIBUTE4 --version CH1.2 Dechra changes                               
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID  --version CH1.2
                AND FS.is_deleted = 0 --c4.3
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         --version CH1.2
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           --version CH1.2
		WHERE (COALESCE(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP, '') NOT IN (
				'LTL'
				,'TL'
				)
			OR (
				FTO.IS_INBOUND = 0
				AND FTO.IS_MANAGED = 0
				)
			OR FTO.UPS_TRANSPORT_ORDER_NUMBER IS NULL)
			AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg = 'Y' AND FS.ATTRIBUTE4 IS NOT NULL AND FS.UPS_ORDER_NUMBER = FS.ATTRIBUTE4  --version CH1.2
	  
	  UNION 

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c37.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c37.0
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
			,FTO.client_sduk -- T2.6
			,FTO.Is_Semi_Orchestrated				--T21.0
            ,FS.ATTRIBUTE4 --version CH1.2 Dechra changes                               
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID  --version CH1.2
                and FS.is_deleted = 0
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         --version CH1.2
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           --version CH1.2
		WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
				'LTL'
				,'TL'
				) 
 AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg = 'Y' AND FS.ATTRIBUTE4 IS NOT NULL AND FS.UPS_ORDER_NUMBER = FS.ATTRIBUTE4  --version CH1.2

	  UNION

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c37.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c37.0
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
			,FTO.client_sduk -- T2.6
			,FTO.Is_Semi_Orchestrated				--T21.0
			,NULL ATTRIBUTE4 --version c10.0 Dechra changes
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID  --version CH1.2
                AND FS.is_deleted = 0 --c4.3
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         --version CH1.2
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           --version CH1.2
		WHERE (COALESCE(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP, '') NOT IN (
				'LTL'
				,'TL'
				)
			OR (
				FTO.IS_INBOUND = 0
				AND FTO.IS_MANAGED = 0
				)
			OR FTO.UPS_TRANSPORT_ORDER_NUMBER IS NULL)
			AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg = 'Y' AND FS.ATTRIBUTE4 IS NULL  --version CH1.2
	  
	  UNION 

	  SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
			,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
			,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
			,FTO.cust_DP_ORGENTITY_KEY AS DP_ORGENTITY_KEY
			,FTO.UPS_ORDER_NUMBER UPSOrderNumber
			,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
			,concat_ws('*', try_cast(FS.SHIPMENT_LENGTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_WIDTH AS VARCHAR(1000)), try_cast(FS.SHIPMENT_HEIGHT AS VARCHAR(1000))) ShipmentDimensions
			,try_cast(FS.SHIPMENT_WEIGHT AS VARCHAR(1000)) ShipmentWeight
			,'LB' as BilledWeightUOM  -- c37.0
            ,case when lower(nvl(FS.Actual_Weight_UOM,''))='kg' then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2)) 
            when (FS.Actual_Weight_UOM is null or FS.Actual_Weight_UOM ='') and FTO.SOURCE_SYSTEM_KEY =1016 
            Then try_cast(round(FS.SHIPMENT_WEIGHT*2.2,2) AS DECIMAL(10,2))  
            else TRY_CAST(round(FS.SHIPMENT_WEIGHT,2) AS DECIMAL(10,2)) end as BilledWeight  -- c37.0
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
			,FTO.client_sduk -- T2.6
			,FTO.Is_Semi_Orchestrated				--T21.0
			,NULL ATTRIBUTE4 --version c10.0 Dechra changes
		FROM fact_order_cte FTO
		INNER JOIN {fact_shipment} FS ON (
				FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
				AND FTO.UPS_TRANSPORT_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
				AND FTO.LOAD_ID = FS.LOAD_ID  --version CH1.2
                and FS.is_deleted = 0
                AND FS.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
				)
		LEFT JOIN {map_multileg_customer} MLC                                                                         --version CH1.2
             ON FS.SOURCE_SYSTEM_KEY = MLC.SOURCE_SYSTEM_KEY AND FS.CLIENT_SDUK = MLC.CustomerAccountNumber           --version CH1.2
		WHERE NVL(FTO.CARRIER_MODE, FTO.CARRIER_CARRIER_GROUP) IN (
				'LTL'
				,'TL'
				)     
			   AND FS.SOURCE_SYSTEM_KEY = 1011 AND MLC.is_Multileg = 'Y' AND FS.ATTRIBUTE4 IS NULL    --version CH1.2     
	------------------------------------END CR_1026 Order Tracking for Mercury gate -----------------------------------------------------------
		)
	,tracking AS (
		SELECT SOT.UPSOrderNumber as UPSOrderNumber
			,SOT.sourcesystemkey as sourcesystemkey
			,SOT.client_sduk --T2.6
            ,MIN(SOT.TemperatureRange_Min) as TemperatureRange_Min  --T2.0 change
			,MAX(SOT.TemperatureRange_Max) as TemperatureRange_Max  --T2.0 change
			,MAX(SOT.BilledWeightUOM) as BilledWeightUOM  --  c37.0
			,SUM(SOT.BilledWeight) as BilledWeight  -- c37.0
			,COUNT(CASE 
					WHEN SOT.TRACKING_NUMBER IS NOT NULL
						THEN SOT.TRACKING_NUMBER
					ELSE NULL
					END) CarrierShipmentCount ---version 1.5
			,array_sort(collect_set(nvl(SOT.TRACKING_NUMBER, ""))) AS TRACKING_NUMBER_LIST
            ,Sum(nvl(try_cast(SOT.SHIPMENT_QUANTITY AS INT), 0)) as Sumshipmenquantity
			,array_sort(collect_set(named_struct('ShipmentDimensions', nvl(SOT.ShipmentDimensions, ''), 
                'ShipmentWeight', nvl(SOT.ShipmentWeight, ''), 
                'Tracking_Number', CASE WHEN SOT.TRACKING_NUMBER IS NOT NULL THEN SOT.TRACKING_NUMBER ELSE NULL END, 
                'CarrierCode', nvl(SOT.CarrierCode, ''), 
                'CarrierType', nvl(SOT.CarrierType, ''), 
                'carrierName', CASE WHEN SOT.sourcesystemkey = '1011' THEN nvl(SOT.CarrierCode, '') ELSE nvl(SOT.Carrier, '') END, --T2.3
                'ShipmentDimensions_UOM', nvl(SOT.ShipmentDimensions_UOM, ''), 
                'ShipmentWeight_UOM', nvl(SOT.ShipmentWeight_UOM, ''), 
                'LOAD_AREA', nvl(SOT.LOAD_AREA, ''), 
                'ShipmentDescription', nvl(SOT.SHIPMENT_DESCRIPTION, ''), 
                'ShipmentQuantity', nvl(try_cast(SOT.SHIPMENT_QUANTITY AS INT), 0), 
                'UnitOfMeasurement', nvl(SOT.UOM, ''), 
                'TempRangeMin', nvl(SOT.TemperatureRange_Min, ''), 
                'TempRangeMax', nvl(SOT.TemperatureRange_Max, ''),
                'CurrentMilestone', SMA.CurrentMilestoneName, --parcels.CurrentMilestone,  ----T21.0
                'isPODFlag', case when (upper(SMA.CurrentMilestoneName) = 'DELIVERED') and (SMA.PROOF_OF_DELIVERY_DATE_TIME is not null OR SMA.PROOF_OF_DELIVERY_NAME is not null) then 'true' else 'false' end, --CH9.0  ----T7.0
				'ProofofDeliveryName',nvl(SMA.PROOF_OF_DELIVERY_NAME,''), --CH9.0
                'ProofofDeliveryDateTime',nvl(SMA.PROOF_OF_DELIVERY_DATE_TIME,'') --CH9.0
                ))) tracking
		FROM (
      		SELECT * 
         	FROM order_tracking ot
           	QUALIFY DENSE_RANK() OVER(PARTITION BY client_sduk ,UPSOrderNumber,sourcesystemkey ORDER BY ATTRIBUTE4 NULLS LAST)=1) SOT --c10.0 Dechra changes
		
  		--------T21.0 Start----------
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
		--------T21.0 End----------	
		GROUP BY sot.UPSOrderNumber
			,sot.sourcesystemkey
			,sot.client_sduk --T2.6
		)
	--------------------CH1.5 Adding temperature excursion start---------------
    ,temperature_excursion_log AS (
                SELECT CC.UPSOrderNumber as UPS_Order_Number
                ,CC.SourceSystemKey as Source_System_Key
                ,CC.client_sduk
            ,max(CASE 
                    WHEN upper(CC.SourceName) ="FOURKITES"
                        THEN cast(regexp_extract(CC.TemperatureValue,'(\-?[0-9]+(?:\\.[0-9]+)?)',1) as DECIMAL(18,2))
                    ELSE (CC.TemperatureInCelsius)
                    END) AS maxtemperaturelog
            ,min(CASE 
                    WHEN upper(CC.SourceName) ="FOURKITES"
                        THEN cast(regexp_extract(CC.TemperatureValue,'(\-?[0-9]+(?:\\.[0-9]+)?)',1) as DECIMAL(18,2))
                    ELSE (CC.TemperatureInCelsius)
                    END) AS mintemperaturelog
             ,MAX(CC.COMPLETE_DATE) AS COMPLETE_DATE
        FROM fact_order_cte O
            LEFT JOIN {digital_summary_transportation_callcheck} CC ON O.UPS_ORDER_NUMBER = CC.UPSOrderNumber 
        AND CC.STATUSDETAILTYPE = 'TemperatureTracking' AND CC.SOURCESYSTEMKEY in (1011)
        GROUP BY CC.UPSOrderNumber
            ,CC.SourceSystemKey
            ,CC.client_sduk 
        )
    ,temp_excursion AS (
                SELECT FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId
            ,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
            ,FTO.cust_DP_SERVICELINE_KEY AS DP_SERVICELINE_KEY
            ,FTO.UPS_ORDER_NUMBER UPSOrderNumber
            ,FTO.SOURCE_SYSTEM_KEY SourceSystemKey
            ,FS.TemperatureRange_Min
            ,FS.TemperatureRange_Max
            ,FS.TemperatureRange_UOM
            ,FS.TemperatureRange_Code
            ,FTO.client_sduk
        FROM fact_order_cte FTO
        INNER JOIN {fact_shipment}  FS ON (
                FTO.SOURCE_SYSTEM_KEY = FS.SOURCE_SYSTEM_KEY
                AND FTO.UPS_ORDER_NUMBER = FS.UPS_ORDER_NUMBER
                AND FTO.client_sduk = FS.client_sduk                       
                and FS.is_deleted = 0
                AND FS.SOURCE_SYSTEM_KEY in (1011)
                )
                )
	--------------------CH1.5 Adding temperature excursion end---------------
	,detail_milestone AS (
		SELECT AccountId
			,UPSOrderNumber
			,DP_SERVICELINE_KEY
            ,SourceSystemKey                                 -----v1.6 
			,client_sduk --T2.6   
			,sort_array(collect_list(named_struct('MilestoneOrder', MilestoneOrder, 
   					'ShipmentMileStone', ShipmentMileStones, 'templateType', templateType, 
        			'MilesStoneEstimatedDateTime', MilesStoneEstimatedDateTime, 'UTC_MilesStoneEstimatedDateTime', UTC_MilesStoneEstimatedDateTime,'TZ_OFFSET_MilesStoneEstimatedDateTime', TZ_OFFSET_MilesStoneEstimatedDateTime,  'MilesStoneCompletionDateTime', MilesStoneCompletionDateTime,'UTC_MilesStoneCompletionDateTime', UTC_MilesStoneCompletionDateTime,'TZ_OFFSET_MilesStoneCompletionDateTime', TZ_OFFSET_MilesStoneCompletionDateTime, 'activityCount', activityCount,'IsSmallpackFlag','', 
           			'carrierShipmentNumber', TrackingNumber))) AS DetailMilestone  --c19.0 --CH1.7	--T21.0
		FROM (
			SELECT TBL.MilestoneOrder
				,TBL.MilestoneName ShipmentMileStones
				,TBL.templateType AS templateType
				,MAX(TBL.TrackingNumber) as TrackingNumber			--T21.0
				,MAX(date_format(TBL.MilesStoneEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) MilesStoneEstimatedDateTime
				,MAX(date_format(TBL.UTC_MilesStoneEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) UTC_MilesStoneEstimatedDateTime --c19.0
				,MAX(try_cast(TBL.TZ_OFFSET_MilesStoneEstimatedDateTime as decimal(4,2))) TZ_OFFSET_MilesStoneEstimatedDateTime  --c19.0
				,MAX(date_format(TBL.MilesStoneCompletionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) AS MilesStoneCompletionDateTime
				,MAX(date_format(TBL.UTC_MilesStoneCompletionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')) AS UTC_MilesStoneCompletionDateTime --c19.0
				,MAX(try_cast(TBL.TZ_OFFSET_MilesStoneCompletionDateTime as decimal(4,2))) AS TZ_OFFSET_MilesStoneCompletionDateTime --c19.0
				,MAX(TBL.activityCount) AS activityCount
				,TBL.AccountId
				,TBL.UPSOrderNumber
				,TBL.DP_SERVICELINE_KEY
                ,SourceSystemKey                                 -----v1.6   
				,client_sduk --T2.6 
			FROM (
				SELECT FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
					,FTO.SOURCE_SYSTEM_KEY AS SourceSystemKey
					,FTO.SOURCE_SYSTEM_NAME AS SourceSystemName
					,FTO.client_sduk --T2.6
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
					,MA.UTC_PlannedMilestoneDate UTC_MilesStoneEstimatedDateTime  --c19.0
					,MA.TZ_OFFSET_PlannedMilestoneDate TZ_OFFSET_MilesStoneEstimatedDateTime--c19.0
					,MA.TrackingNumber															--T21.0
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN NVL(MA.MilestoneDate, MA.ActivityDate)
						END MilesStoneCompletionDateTime
					--c19.0 starts---
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN NVL(MA.UTC_MilestoneDate, MA.UTC_ActivityDate)
						END UTC_MilesStoneCompletionDateTime
					,CASE 
						WHEN MA.MilestoneCompletionFlag = 'Y'
							THEN NVL(MA.TZ_OFFSET_MilestoneDate, MA.TZ_OFFSET_ActivityDate)
						END TZ_OFFSET_MilesStoneCompletionDateTime
					--c19.0 ends----
					,sum(CASE 
							WHEN MA.MilestoneName IS NULL
								THEN 0
							ELSE 1
							END) OVER (
						PARTITION BY FTO.UPS_ORDER_NUMBER
						,FTO.SOURCE_SYSTEM_KEY
						,MA.CLIENT_SDUK --T2.6
						,MA.MilestoneName
						) activityCount
				FROM fact_order_cte FTO
				INNER JOIN {map_transactiontype_milestone} TM ON (
					CASE WHEN FTO.Is_Semi_Orchestrated = 1 THEN
						CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 141 ELSE 140 END
					ELSE
        				FTO.TRANSACTION_TYPE_ID
					END = TM.TransactionTypeId)		--T21.0
				LEFT JOIN activity_union MA ON FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber						--T21.0
					AND MA.SOURCESYSTEMKEY in {source_system_key}--PS1.1
					AND TM.MilestoneOrder = MA.MilestoneOrder
					AND MA.is_deleted = 0
					AND FTO.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
				    and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = MA.client_sduk else true end -- T2.6 -- UPSIT_MIv1.0
				WHERE TM.MilestoneName <> 'ALERT'
				) TBL
			GROUP BY ShipmentMileStones
				,templateType
				,MilestoneOrder
				,AccountId
				,UPSOrderNumber
				,DP_SERVICELINE_KEY
                ,SourceSystemKey                                 -----v1.6   
				,client_sduk --T2.6 
			)
		GROUP BY AccountId
			,UPSOrderNumber
			,DP_SERVICELINE_KEY
            ,SourceSystemKey                                 -----v1.6   
			,client_sduk --T2.6 
		)
        --- Start version 1.1 ----
        ,ItemNumber AS (
        select OL.UPS_ORDER_NUMBER,OL.SOURCE_SYSTEM_KEY,0 as IS_INBOUND,named_struct('SKU',array_sort(collect_set(distinct itm.PART_NUMBER))) as ItemNumber
        from {fact_order_line} OL
        INNER JOIN {dim_item} itm
                ON OL.ITEM_SDUK=itm.ITEM_SDUK
                AND OL.SOURCE_SYSTEM_KEY=itm.SOURCE_SYSTEM_KEY
                AND OL.is_deleted = 0                         --c6.0
                AND itm.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
                AND OL.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
        group by OL.UPS_ORDER_NUMBER,OL.SOURCE_SYSTEM_KEY
        
        UNION
       
        ---- v2.8 starts  --
        select (case when IL.source_system_key  in (1009, 1012,1014, 1032, 1016,1017, 1023,1027, 1028, 1029) then IL.SOURCE_INBOUND_HEADER_NUMBER else IL.ASN_HEADER_NUMBER end) as UPS_ORDER_NUMBER,IL.SOURCE_SYSTEM_KEY,1 as IS_INBOUND, --T1.1 change --v5.0 -- T3.0 change add 1029
        named_struct('SKU',array_sort(collect_set(distinct itm.PART_NUMBER))) as ItemNumber
        from {fact_inbound_line} IL
        INNER JOIN {dim_item} itm
                ON IL.ITEM_SDUK=itm.ITEM_SDUK
                AND IL.SOURCE_SYSTEM_KEY=itm.SOURCE_SYSTEM_KEY
                AND IL.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
                AND itm.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
        group by (case when IL.source_system_key  in (1009, 1012,1014, 1032, 1016,1017, 1023,1027, 1028, 1029) then IL.SOURCE_INBOUND_HEADER_NUMBER else IL.ASN_HEADER_NUMBER end),IL.SOURCE_SYSTEM_KEY --T1.1 change --v5.0 -- T3.0 change add 1029
        ---- v2.8 ends  --
        )
--- END version 1.1 ----
        --- version 1.2 --Change Log Sprint 62 -------
           ,OrderVendorLineDetail AS (
			select d.UPS_Order_Number, d.Source_System_Key, 
			d.client_sduk, --T2.6	
			named_struct('VSN',array_sort(collect_set(LD.VENDOR_SERIAL_NUMBER)),
			'VCL',array_sort(collect_set(LD.VENDOR_LOT_NUMBER)),
			'LPN',array_sort(collect_set(LD.LPN_NUMBER)),
			'Designator',array_sort(collect_set(LD.DISPOSITION_VALUE)))  as OrderLineDetail
			  from {fact_order_line_details} LD
              inner join delta d on LD.UPS_Order_Number = d.UPS_Order_Number AND LD.Source_System_Key = d.Source_System_Key
			  and case when LD.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028,1000,1020,1030) then LD.client_sduk = d.client_sduk else true end -- T2.6 -- c15.0 -- UPSIT_MIv1.0
			  where LD.is_deleted = 0
			  --and LD.LineNumber = O.LineNUmber
			AND LD.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
			  group by d.UPS_Order_Number, d.Source_System_Key,
			   d.client_sduk --T2.6
			)
            ----SMALLPACK----
            ,PickUpDate AS (
			SELECT ma.UPSOrderNumber
			,MAX(ma.ActivityDate)  as PickUpDate
			,MAX(ma.UTC_ActivityDate)  as UTC_PickUpDate  --c19.0
			,MAX(ma.TZ_OFFSET_ActivityDate)  as TZ_OFFSET_PickUpDate  --c19.0
			FROM activity_union MA										--T21.0
            JOIN fact_order_cte fto ON fto.UPS_Order_Number = ma.UPSOrderNumber --T2.0 change for improving performance
            WHERE MA.SourceSystemKey in (1011,1024,1025)  --T2.0 change --c11.0 include 1025
            AND MA.SOURCESYSTEMKEY in {source_system_key}--PS1.1
            and MA.is_deleted = 0 and MA.ActivityDate between case when date('{hwm}') = '1900-01-01' then current_date else date('{hwm}') end - {days_back}
            and case when date('{hwm}') = '1900-01-01' then current_date else date('{hwm}') end + {days_back} 
			and MA.ActivityCode in('AM','AF','CP','Pickup Scan','Arrive Shipper','Depart Shipper')
			group by ma.UPSOrderNumber
			)
			----SMALLPACK----
            --T2.0 start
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
                --AND RC.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1 --T8.0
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
            max(try_cast(T.SHIPMENT_QUANTITY AS DECIMAL(10,2))) ShipmentQnty ,  -- c37.0
            collect_list(NAMED_STRUCT(
                'ChargeDescription', ChargeDetails.ChargeDescription,
                'NetCharge', ChargeDetails.NetCharge,
                'ChargeCurrency', ChargeDetails.ChargeCurrency,
                'InvoiceDateTime', ChargeDetails.InvoiceDateTime,
                'BilledWeight', T.BilledWeight
            )) as ChargeDetails,    -- c37.0
            max(FTO.invoiceDateTime) as invoiceDateTime,  -- c37.0
            max(FTO.UTC_invoiceDateTime) as UTC_invoiceDateTime,   -- c37.0
            max(FTO.TZ_OFFSET_InvoiceDateTime) as TZ_OFFSET_InvoiceDateTime   -- c37.0
            FROM
            (
              SELECT O.UPS_ORDER_NUMBER
              ,O.SOURCE_SYSTEM_KEY
              ,O.client_sduk --T2.6
              ,SUM(try_cast(P.CHARGE AS DECIMAL(10, 2))) as TotalCustomerCharge 
              ,max(P.CURRENCY_CODE) AS totalcurrency
              ,named_struct('ChargeDescription',upper(P.CHARGE_DESCRIPTION),
				                    'NetCharge',sum(try_cast(P.CHARGE as decimal(20,2))),
                            'ChargeCurrency' ,upper(P.CURRENCY_CODE),
                            'InvoiceDateTime',o.invoiceDateTime
                           ) as ChargeDetails       -- c37.0
              ,o.invoiceDateTime   -- c37.0
              ,o.UTC_invoiceDateTime   -- c37.0
              ,o.TZ_OFFSET_InvoiceDateTime   -- c37.0
			        FROM fact_order_cte O
              JOIN {fact_transportation} ST ON ST.is_deleted = 0
              AND CASE WHEN IS_INBOUND in (2,1) THEN O.UPS_ORDER_NUMBER ELSE O.UPS_TRANSPORT_ORDER_NUMBER END = ST.UPS_ORDER_NUMBER   
              AND CASE WHEN IS_INBOUND IN (2,1) THEN O.SOURCE_SYSTEM_KEY ELSE O.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = ST.SOURCE_SYSTEM_KEY	--T8.0
			  and case when O.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then O.TRANSPORT_CLIENT_SDUK = ST.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0 -- c37.0
			  --AND ST.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1	--T8.0
              JOIN {fact_transportation_rates_charges} P on 
                    P.UPS_ORDER_NUMBER = ST.UPS_ORDER_NUMBER and P.SOURCE_SYSTEM_KEY=ST.SOURCE_SYSTEM_KEY AND P.CHARGE_LEVEL = 'CUSTOMER_RATES'  
					    and case when P.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then P.client_sduk = ST.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
				      --AND P.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1		--T8.0
			        WHERE O.SOURCE_ORDER_STATUS<>'Cancelled'  and p.is_deleted = 0 
			        GROUP BY O.UPS_ORDER_NUMBER
                    ,O.SOURCE_SYSTEM_KEY
					,O.client_sduk --T2.6
					,upper(P.CHARGE_DESCRIPTION)  -- c37.0
                    ,upper(P.CURRENCY_CODE)  -- c37.0
                    ,O.invoiceDateTime   -- c37.0
                    ,O.UTC_invoiceDateTime   -- c37.0
                    ,O.TZ_OFFSET_InvoiceDateTime   -- c37.0
			        ) FTO
           
                    JOIN 
                    (
                        select UPSORderNumber, SourceSystemKey,client_sduk,
                        SUM(TRY_CAST(SHIPMENT_QUANTITY AS DECIMAL(10,2))) AS SHIPMENT_QUANTITY, 
                        SUM(TRY_CAST(BilledWeight AS DECIMAL(10,2))) AS BilledWeight              
                        from order_tracking
                        group by UPSORderNumber, SourceSystemKey, client_sduk
                    ) T
			        ON FTO.UPS_ORDER_NUMBER=T.UPSORDERNUMBER and FTO.SOURCE_SYSTEM_KEY=T.SourceSystemKey  --and T.is_deleted = 0   -- c37.0
			        and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = T.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
              group by
              FTO.UPS_ORDER_NUMBER,
              FTO.SOURCE_SYSTEM_KEY,
              FTO.client_sduk
            )
            --T2.0 end
            			--c17.0 optoro change start--
            ,Optoro_warehouse_id as
			(
			select FTO.Source_System_Key,FTO.OPTORO_SKU,collect_set(FTO.warehosue_WAREHOUSE_CODE) as Optoro_warehouseidArray 
   			from fact_order_cte FTO 
			where FTO.SOURCE_SYSTEM_KEY=1031 
			group by FTO.Source_System_Key,FTO.OPTORO_SKU
			)         ---c17.0 optoro change end
            ------------CH1.8 Start-----------------
            ,POD_check AS (
		                   SELECT
		                   FSD.UPS_ORDER_NUMBER,
		                   FSD.SOURCE_SYSTEM_KEY,
		                   CREATION_DATE
		                   from fact_order_cte FTO
		                   inner join {fact_shipment_document_details} FSD on FSD.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER 
						   and DISPLAY_TYPE = 'POD' and FSD.SOURCE_SYSTEM_KEY = 1011
		                   QUALIFY row_number() OVER (PARTITION BY FSD.UPS_ORDER_NUMBER,FSD.SOURCE_SYSTEM_KEY ORDER BY CREATION_DATE desc) = 1
                        )
            ------------CH1.8 End-----------------

			----------c34.0 start--------------
            ,detailwipactivity as 
            (select AccountId, UPSOrderNumber,DP_SERVICELINE_KEY,SourceSystemKey,client_sduk
            ,sort_array(collect_list(named_struct('MilestoneName',MilestoneName,
            									'wip_activityName', wip_activityName,
                     							'ActivityCode',ActivityCode,
            									'ActivityName',ActivityName,
                     							'ActivityDate',ActivityDate,
                            					'UTCActivityDate',UTC_ActivityDate))) 
            	AS DetailWipActivity
            ,MAX(CASE WHEN lower(wip_activityName) = 'shipped' THEN ActivityDate ELSE NULL END) AS ShippedDate						--T17.0
            ,MAX(CASE WHEN lower(wip_activityName) = 'shipped' THEN UTC_ActivityDate ELSE NULL END) AS UTC_ShippedDate			  --T17.0
            ,MAX(CASE WHEN lower(wip_activityName) = 'shipped' THEN TZ_OFFSET_ActivityDate ELSE NULL END) AS TZ_OFFSET_ShippedDate			  --T17.0
            From 
            (select FTO.cust_GLD_ACCOUNT_MAPPED_KEY AccountId, FTO.UPS_Order_Number UPSOrderNumber, FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY, FTO.Source_System_Key sourcesystemkey,FTO.client_sduk,WA.MilestoneName, WA.wip_activityName, mA.ActivityCode,MA.ActivityName, MA.ActivityDate, MA.UTC_ActivityDate, MA.TZ_OFFSET_ActivityDate			--T17.0
            FROM fact_order_cte FTO 
            inner join activity_union MA on FTO.UPS_ORDER_NUMBER = MA.UPSORDERNUMBER and FTO.SOURCE_SYSTEM_KEY=MA.SOURCESYSTEMKEY --T21.0
            inner join {wh_wip_mapping_activity} WA ON MA.ActivityName = WA.ActivityName         
            where
                case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = MA.client_sduk else true end 
                AND FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber AND FTO.SOURCE_SYSTEM_KEY = MA.SourceSystemKey
                AND  ma.ActivityName = wa.ActivityName AND  WA.ActivityCode = MA.ActivityCode          
                AND WA.SOURCE_SYSTEM_KEY = MA.SourceSystemKey         
                AND WA.MilestoneName = MA.MilestoneName  AND MA.is_deleted = 0 AND FTO.IS_INBOUND = 0 AND MA.IS_INBOUND = 0 AND FTO.is_deleted = 0
                )  
            Group by AccountId, UPSOrderNumber, DP_SERVICELINE_KEY, SourceSystemKey,client_sduk
			)
            ----------c34.0 End--------------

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
    ,CASE WHEN  FTO.UPS_PREMIER_CATEGORY = 'PRG' then 'GOLD' 
          when  FTO.UPS_PREMIER_CATEGORY = 'PRS' then 'SILVER'
          when  FTO.UPS_PREMIER_CATEGORY = 'PRP' then 'PLATINUM'          
          when (FTO.Source_System_Key=1011 and (concat_ws(',',t.TRACKING_NUMBER_LIST) like '%1Z%')) then tspack.UPS_PREMIER_CATEGORY END as upsPremierCategory  --version c3.16 --version c3.18
	,FTO.REFERENCE_ORDER_NUMBER ReferenceOrder
	,FTO.CUSTOMER_PO_NUMBER CustomerPO
	,FTO.CUSTOMER_PO_NUMBER customerPONumber
    ,nvl(case when (FTO.Source_System_Key=1011 and (concat_ws(',',t.TRACKING_NUMBER_LIST) like '%1Z%')) then tspack.UPS_PREMIER_CATEGORY else FTO.UPS_PREMIER_CATEGORY END ,'SmallPackOnly') as Nvl_upsPremierCategory --version c3.16 --version c3.18
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') DateTimeReceived
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE as decimal(4,2)) TZ_OFFSET_DateTimeReceived --c19.0
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd') ShipmentCreationDate
	,date_format(FTO.UTC_ORDER_PLACED_DATE, 'yyyy-MM-dd') UTC_ShipmentCreationDate  --c19.0
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE as decimal(4,2)) TZ_OFFSET_ShipmentCreationDate  --c19.0
	,try_cast(FTO.UTC_ORDER_PLACED_DATE as timestamp) as UTC_DateTimeReceived
	,FTO.ORDER_LATEST_ACTIVITY_DATE LatestStatusDate
	,try_cast(FTO.UTC_ORDER_LATEST_ACTIVITY_DATE as timestamp) as UTC_LatestStatusDate
	,try_cast(FTO.TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE as decimal(4,2)) TZ_OFFSET_LatestStatusDate  --c19.0
	,FTO.ORDER_CANCELLED_FLAG OrderCancelledFlag
	,case when FTO.ORDER_PLACED_DATE is null or FTO.rn > 1 then 1 else FTO.is_deleted end as is_deleted 
	,FTO.ORDER_CANCELLED_DATE DateTimeCancelled_old
	,date_format(FTO.ORDER_CANCELLED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentCanceledDateTime
	,date_format(FTO.UTC_ORDER_CANCELLED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentCanceledDateTime --c19.0
	,try_cast(FTO.TZ_OFFSET_ORDER_CANCELLED_DATE as decimal(4,2)) AS TZ_OFFSET_shipmentCanceledDateTime --c19.0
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
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.LEVEL_OF_SERVICE_CODE    
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
		ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
		END ServiceLevel
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.LEVEL_OF_SERVICE_CODE   
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
		ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
		END shipmentServiceLevel
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.CARRIER_CODE  
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN FTO.local_CARRIERNAME
		ELSE FTO.CARRIER_CARRIER_NAME
		END Carrier
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.CARRIER_CODE     --T2.3 -- T2.4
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
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.CARRIER_CODE     --T2.3 -- T2.4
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
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.CARRIER_CODE -- T2.4  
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
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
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
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
			THEN FTO.origin_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END shipmentOrigin_addressLine2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
			THEN FTO.origin_CITY
		ELSE FTO.warehosue_CITY
		END OriginCity
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				1
				,2
                ,3	--T1.1
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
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
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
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
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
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
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
			THEN FTO.origin_COUNTRY
		ELSE FTO.warehosue_COUNTRY
		END shipmentOrigin_country
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				) OR FTO.SOURCE_SYSTEM_KEY = 1013    -- c22.0
			THEN FTO.DESTINATION_ADDRESS_LINE_1
		ELSE FTO.warehosue_ADDRESS_LINE_1
		END DestinationAddress1
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				,5  --c17.0
				) OR FTO.SOURCE_SYSTEM_KEY = 1013  --c22.0
			THEN FTO.DESTINATION_ADDRESS_LINE_1
		ELSE FTO.warehosue_ADDRESS_LINE_1
		END shipmentDestination_addressLine1
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --c22.0
			THEN FTO.DESTINATION_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END DestinationAddress2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				,5  --c17.0
				) OR FTO.SOURCE_SYSTEM_KEY = 1013  --c22.0
			THEN FTO.DESTINATION_ADDRESS_LINE_2
		ELSE FTO.warehosue_ADDRESS_LINE_2
		END shipmentDestination_addressLine2
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
			THEN FTO.DESTINATION_CITY
		ELSE FTO.warehosue_CITY
		END DestinationCity
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				,5  --c17.0
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
			THEN FTO.DESTINATION_CITY
		ELSE FTO.warehosue_CITY
		END shipmentDestination_city
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --c22.0
			THEN FTO.DESTINATION_PROVINCE
		ELSE FTO.warehosue_PROVINCE
		END DestinationProvince
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				,5  --c17.0
				) OR FTO.SOURCE_SYSTEM_KEY = 1013  --c22.0
			THEN FTO.DESTINATION_PROVINCE
		ELSE FTO.warehosue_PROVINCE
		END shipmentDestination_stateProvince
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --c22.0
			THEN FTO.DESTINATION_POSTAL_CODE
		ELSE FTO.warehosue_POSTAL_CODE
		END DestinationPostalcode
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				,5  --c17.0
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --c22.0
			THEN FTO.DESTINATION_POSTAL_CODE
		ELSE FTO.warehosue_POSTAL_CODE
		END shipmentDestination_postalCode
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				) OR FTO.SOURCE_SYSTEM_KEY = 1013 --c22.0
			THEN FTO.DESTINATION_COUNTRY
		ELSE FTO.warehosue_COUNTRY
		END DestinationCountry
	,CASE 
		WHEN FTO.IS_INBOUND IN (
				0
				,2
                ,3	--T1.1
				,5  --c17.0
				) OR FTO.SOURCE_SYSTEM_KEY = 1013  --c22.0
			THEN FTO.DESTINATION_COUNTRY
		ELSE FTO.warehosue_COUNTRY
		END shipmentDestination_country
	,FTO.SOURCE_ORDER_SUB_TYPE OrderType_old
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY in ('1000','1011','1001') THEN FTO.SOURCE_ORDER_TYPE ELSE FTO.SOURCE_ORDER_SUB_TYPE END shipmentDescription  --T2.3 -- c15.0  --c23.0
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
	,CASE 
		WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
			THEN NULL --FTTR.LOAD_LATEST_DELIVERY_DATE
		ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
		END OriginalScheduledDeliveryDateTime_old
	--c29.0 starts--
	,date_format(CASE 
        WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' OR FTO.SOURCE_SYSTEM_KEY in (1011,1013)
            THEN FTO.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE
        ELSE CASE when FTO.SOURCE_SYSTEM_KEY = 1002 then 
             CASE 
                WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
                THEN NULL
                ELSE FTO.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE
             END
             END
        END, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_OriginalScheduledDeliveryDateTime
	--c29.0 ends--
	,FTO.SCHEDULED_DELIVERY_DATE ActualScheduledDeliveryDateTime_old
	,try_cast(FTO.UTC_SCHEDULED_DELIVERY_DATE as timestamp) as UTC_ActualScheduledDeliveryDateTime
	,FTO.ACTUAL_DELIVERY_DATE ActualDeliveryDate_old
	,try_cast(FTO.UTC_ACTUAL_DELIVERY_DATE as timestamp) as UTC_ActualDeliveryDate
	,CASE 
		WHEN FTO.IS_INBOUND = 1
			THEN FTO.SCHEDULED_SHIPMENT_DATE
		ELSE FTO.DONOT_SHIP_BEFORE_DATE
		END AS ScheduleShipmentDate
	,nvl(date_format(try_cast(FTO.DONOT_SHIP_AFTER_DATE AS DATE), 'yyyy-MM-dd'),'') AS MustShipByDate -- UPSIT_GLDv1.0
	,date_format(try_cast(FTO.UTC_DONOT_SHIP_AFTER_DATE AS DATE), 'yyyy-MM-dd') AS UTC_MustShipByDate  --C24.0
	,try_cast(FTO.TZ_OFFSET_DONOT_SHIP_AFTER_DATE as decimal(4,2)) AS TZ_OFFSET_MustShipByDate  --C24.0
 	,try_cast(FTO.UTC_SCHEDULED_SHIPMENT_DATE as timestamp) as UTC_ScheduleShipmentDate
	,FTO.ACTUAL_SHIPMENT_DATE ActualShipmentDateTime_orders
	,try_cast(FTO.UTC_ACTUAL_SHIPMENT_DATE as timestamp) as UTC_ActualShipmentDateTime
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%'
			THEN FTO.warehosue_BUILDING_CODE
		ELSE FTO.warehosue_WAREHOUSE_CODE
		END AS OrderWarehouse
    --T20.0 Start 
	,FTO.ORIGIN_COMPANY AS OriginContactName
    ----SMALLPACK----
    --,CASE WHEN (FTO.SOURCE_SYSTEM_KEY=1024 and FTO.ORIGIN_COMPANY IS NOT NULL) THEN FTO.ORIGIN_COMPANY 
          --WHEN (FTO.SOURCE_SYSTEM_KEY=1024 and GLO.LOCATION_NAME IS NOT NULL) THEN GLO.LOCATION_NAME
          --WHEN FTO.SOURCE_SYSTEM_KEY=1024 THEN (SELECT MAX(CL.CUSTOMER_ACCOUNT_NAME) FROM {dim_customer} CL,{fact_order} fo
          --WHERE fo.SOURCE_SYSTEM_KEY = CL.SOURCE_SYSTEM_KEY and fo.SOURCE_SYSTEM_KEY=1024) 
          --ELSE FTO.ORIGIN_COMPANY END AS OriginContactName
    ----SMALLPACK----
    --T20.0 End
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
	,date_format(FTO.UTC_LOAD_LATEST_PICKUP_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ScheduledPickUpDateTime  --c19.0
	,try_cast(FTO.TZ_OFFSET_LOAD_LATEST_PICKUP_DATE as decimal(4,2)) AS TZ_OFFSET_ScheduledPickUpDateTime  --c19.0
	,FTO.cust_EXT_CUSTOMER_ACCOUNT_NUMBER AS Account_number
	,FTO.IS_MANAGED 
    ,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%'
     THEN nvl(FTO.COLD_CHAIN_INDICATOR, 'N')
     ELSE FTO.COLD_CHAIN_INDICATOR 
     END     AS COLD_CHAIN_INDICATOR -----------------------------------------------------------v1.4
    --,FTO.COLD_CHAIN_INDICATOR AS COLD_CHAIN_INDICATOR
	,FTO.SHIPMENT_ORDER_NUMBER_FTO AS SHIPMENT_ORDER_NUMBER -----fact order line columns------------c7.0
	--,OL.ORDER_LINE_COUNT OrderLineCount	 --T14.0 commented
	,nvl(OL.ORDER_LINE_COUNT,0) OrderLineCount --T14.0
	,OL.SHIPPED_QUANTITY
	,CASE 
		WHEN OL.ShipmentLineCanceledFlag = 'Y'
			THEN 'Y'
		ELSE 'N'
		END AS ShipmentLineCanceledFlag
	,date_format(OL.ShipmentLineCanceledDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS ShipmentLineCanceledDate
	,date_format(OL.UTC_ShipmentLineCanceledDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ShipmentLineCanceledDate  --c19.0
	,try_cast(OL.TZ_OFFSET_ShipmentLineCanceledDate as decimal(4,2)) AS TZ_OFFSET_ShipmentLineCanceledDate  --c19.0
	--,try_cast(ol.SKUQuantity_sum AS BIGINT) AS SKUQuantity_sum ----- cte milestone columns------ --T14.0 commented
 	,try_cast(nvl(ol.SKUQuantity_sum, 0) AS BIGINT) AS SKUQuantity_sum  --T14.0 
	,ML.CurrentMilestoneName CurrentMilestone
	,ML.CurrentMilestoneDate ----- cte Milestone_Activity columns----------
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_KEY = 1002
			THEN FTO.SCHEDULED_DELIVERY_DATE
		ELSE max_act.ShipmentEstimatedDeliveryDate
		END AS EstimatedDeliveryDateTime_old
	,max_act.ShipmentBookedDate
	,date_format(max_act.ShipmentBookedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentBookedOnDateTime
	,date_format(max_act.UTC_ShipmentBookedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentBookedOnDateTime --c19.0
	,try_cast(max_act.TZ_OFFSET_ShipmentBookedDate as decimal(4,2)) AS TZ_OFFSET_shipmentBookedOnDateTime --c19.0
	,max_act.ShipmentActualDeliveryDate ActualDeliveryDateTime_old
	,date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS ActualDeliveryDateTime_date
	,date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS UTC_ActualDeliveryDateTime_date  --c19.0
	,try_cast(max_act.TZ_OFFSET_ShipmentActualDeliveryDate as decimal(4,2)) AS TZ_OFFSET_ActualDeliveryDateTime_date  --c19.0
	,max_act.ShipmentActualpickupDatetime Actualpickupdatetime
  ,date_format(max_act.UTC_ShipmentActualpickupDatetime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ActualpickupDatetime---T13.0 newly added sprint 120
  ,try_cast(max_act.TZ_OFFSET_ShipmentActualpickupDatetime as decimal(4,2)) AS TZ_OFFSET_ActualpickupDatetime---T13.0 newly added sprint 120
	,date_format(max_act.actualDeliveryDateTime_Movement, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualDeliveryDateTime_Movement
	,date_format(max_act.UTC_actualDeliveryDateTime_Movement, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualDeliveryDateTime_Movement  --c19.0
	,try_cast(max_act.TZ_OFFSET_actualDeliveryDateTime_Movement as decimal(4,2)) AS TZ_OFFSET_actualDeliveryDateTime_Movement  --c19.0
	,CASE 
		WHEN max_act.activity_flag = 1
			THEN date_format(max_act.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS')
		ELSE NULL
		END AS actualDeliveryDateTime_inbound
	--c19.0 starts---
	,CASE 
		WHEN max_act.activity_flag = 1
			THEN date_format(max_act.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS')
		ELSE NULL
		END AS UTC_actualDeliveryDateTime_inbound
	,CASE 
		WHEN max_act.activity_flag = 1
			THEN try_cast(max_act.TZ_OFFSET_ActivityDate as decimal(4,2))
		ELSE NULL
		END AS TZ_OFFSET_actualDeliveryDateTime_inbound
  --c19.0 ends----
	,date_format(max_act.estimatedDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS estimatedDeliveryDateTime_inbound
	,date_format(max_act.UTC_estimatedDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_estimatedDeliveryDateTime_inbound --c19.0
	,try_cast(max_act.TZ_OFFSET_estimatedDeliveryDateTime as decimal(4,2)) AS TZ_OFFSET_estimatedDeliveryDateTime_inbound --c19.0
	,date_format(max_act.claimClosureDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS claimClosureDateTime
	,date_format(max_act.UTC_claimClosureDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_claimClosureDateTime  --c19.0
	,try_cast(max_act.TZ_OFFSET_claimClosureDateTime as decimal(4,2)) AS TZ_OFFSET_claimClosureDateTime  --c19.0
	,max_act.claimStatus
	,max_act.ActivityCodeDelivery_status AS ActivityCodeDelivery_status
	,date_format(max_act.m1_ActualDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS m1_ActualDeliveryDateTime
	,date_format(max_act.UTC_m1_ActualDeliveryDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_m1_ActualDeliveryDateTime  --c19.0
	,try_cast(max_act.TZ_OFFSET_m1_ActualDeliveryDateTime as decimal(4,2)) AS TZ_OFFSET_m1_ActualDeliveryDateTime  --c19.0
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_KEY = 1002
			THEN date_format(CASE 
						WHEN FTO.SOURCE_SYSTEM_KEY = 1002
							THEN FTO.SCHEDULED_DELIVERY_DATE
						ELSE max_act.ShipmentEstimatedDeliveryDate
						END, 'yyyy-MM-dd HH:mm:ss.SSS')
		ELSE date_format(max_act.ma_shipmentEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')
		END AS ma_shipmentEstimatedDateTime
	--c19.0 starts--
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_KEY = 1002
			THEN date_format(CASE 
						WHEN FTO.SOURCE_SYSTEM_KEY = 1002
							THEN FTO.UTC_SCHEDULED_DELIVERY_DATE
						ELSE max_act.UTC_ShipmentEstimatedDeliveryDate
						END, 'yyyy-MM-dd HH:mm:ss.SSS')
		ELSE date_format(max_act.UTC_ma_shipmentEstimatedDateTime, 'yyyy-MM-dd HH:mm:ss.SSS')
		END AS UTC_ma_shipmentEstimatedDateTime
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
	--c19.0 starts--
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
	--c19.0 ends--
	,date_format(max_act.ma_shipmentReceivedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentReceivedDate
	,date_format(max_act.UTC_ma_shipmentReceivedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentReceivedDate  --c19.0 
	,try_cast(max_act.TZ_OFFSET_ma_shipmentReceivedDate as decimal(4,2)) AS TZ_OFFSET_shipmentReceivedDate  --c19.0
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_1
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_1 --c19.0
	,try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_1 --c19.0	
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_2
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_2  --c19.0
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_2  --c19.0
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_3
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_3  --c19.0
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_3  --c19.0
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS ma_ActivityDate_4
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_ma_ActivityDate_4  --c19.0
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_4  --c19.0
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_2
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_2  --c19.0
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_2  --c19.0
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_1
	,date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_1  --c19.0
	,try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_1  --c19.0
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_3
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_3  --c19.0
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_3  --c19.0
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd') AS ma_ActivityDate_part_4
	,date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd') AS UTC_ma_ActivityDate_part_4  --c19.0
	,try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2)) AS TZ_OFFSET_ma_ActivityDate_part_4  --c19.0
	,array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd'), '')) AS ma_ActivityDate_list
	--c19.0 starts--
	,array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_1 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_2 else null end, 'yyyy-MM-dd'), '')) AS UTC_ma_ActivityDate_list
	,array(try_cast(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_1 else null end as decimal(4,2)), 
 	try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_2 else null end as decimal(4,2))) AS TZ_OFFSET_ma_ActivityDate_list
	--c19.0 ends--
	,CASE 
		WHEN nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_1 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_2 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS ma_ActivityDate_list_distinct
	--c19.0 starts---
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
	--c19.0 ends---
	,array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd'), '')) AS in_ma_ActivityDate_list
	--c19.0 starts--
	,array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd'), '')) AS UTC_in_ma_ActivityDate_list
	,array(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)), 
 	try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2))) AS TZ_OFFSET_in_ma_ActivityDate_list
	--c19.0 ends--
	,CASE 
		WHEN nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS in_ma_ActivityDate_list_distinct   --   defect
	--c19.0 starts--
	,CASE 
		WHEN nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '') = nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), '')
			THEN array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		ELSE array(nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_3 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''), nvl(date_format(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.UTC_ma_ActivityDate_4 else null end, 'yyyy-MM-dd HH:mm:ss.SSS'), ''))
		END AS UTC_in_ma_ActivityDate_list_distinct
	,CASE 
		WHEN nvl(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)), '') = nvl(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2)), '')
			THEN array(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)))
		ELSE array(try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_3 else null end as decimal(4,2)), 
  		try_cast(case when  FTO.IS_INBOUND = 1 AND FTO.IS_ASN = 1 AND nvl(FTO.ORDER_CANCELLED_FLAG,'N') = 'N' then max_act.TZ_OFFSET_ma_ActivityDate_4 else null end as decimal(4,2)))
		END AS TZ_OFFSET_in_ma_ActivityDate_list_distinct
	--c19.0 ends-- 
	,date_format(case when fto.source_system_key = 1013 then FTO.ORDER_COMPLETION_TIME else max_act.proof_of_delivery_date_time end, 'yyyy-MM-dd HH:mm:ss.SSS') as proof_of_delivery_date_time -- change log -- version c3.10 --v2.9
	,date_format(case when fto.source_system_key = 1013 then FTO.UTC_ORDER_COMPLETION_TIME else max_act.UTC_proof_of_delivery_date_time end, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_proof_of_delivery_date_time  --c19.0
	,try_cast(case when fto.source_system_key = 1013 then FTO.TZ_OFFSET_ORDER_COMPLETION_TIME else max_act.TZ_OFFSET_proof_of_delivery_date_time end as decimal(4,2)) as TZ_OFFSET_proof_of_delivery_date_time  --c19.0
    ------------------------------------------ T15.0 POD changes start-------------------------------------
	,max_act.LATITUDE as LATITUDE
	,max_act.LONGITUDE as LONGITUDE
 	,max_act.LEFT_AT as leftAT
 	,max_act.SIGNATURE_REQUIRED_IND as additionalInformation
    ,CASE 
    WHEN (nvl(max_act.LATITUDE,'N') <> 'N' AND nvl(max_act.LONGITUDE,'N') <> 'N') THEN 'Y' 
    WHEN (nvl(max_act.POD_SIGNATURE_IMAGE,'N') <> 'N') THEN 'Y'
    WHEN (upper(max_act.PHOTO_CAPTURE_IR)='Y' AND upper(max_act.PHOTO_DISPOSITION_CD)='V') THEN 'Y'
    ELSE 'N' 
END AS L2_INDICATOR_FLAG
    ,CASE 
    when (upper(max_act.SIGNATURE_REQUIRED_IND)='A') then 'Adult signature required'
    when (upper(max_act.SIGNATURE_REQUIRED_IND)='S') then 'Signature required'   
    Else null 
    end as additionalInformation_Desc
    
    -------------------------------------- T15.0 POD changes end --------------------------------------
	,max_act.activity_Movement_flag
	,max_act.claimStatus_movement -------- deliveryStatus
    -------------------v1.9----------------------------------------------------------
, CASE WHEN (FTO.SECTOR <> 'HC' OR FTO.SECTOR IS NULL) THEN --CH1.4
CASE 
		WHEN FTO.is_inbound = 0
            THEN CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%' then 
                   CASE WHEN ML.CurrentMilestoneNAME in ('UNLOADING BEGIN','DELIVERED') THEN 
						CASE
							WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
							THEN 'LATE'
							WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
						OR ( try_cast(max_act.ShipmentActualDeliveryDate AS DATE) IS NULL OR try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) IS NULL )
							THEN 'ONTIME'
						END
					ELSE try_cast(NULL AS string)
					END     -----v2.4 --------
                 ELSE CASE WHEN FTO.SOURCE_SYSTEM_NAME NOT like '%SOFTEON%' and (FTO.is_inbound = 0 OR FTO.SOURCE_SYSTEM_KEY = 1013) then    --PS1.2
                   CASE WHEN ML.CurrentMilestoneNAME in ('UNLOADING BEGIN','DELIVERED') THEN 
						CASE
							WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
							THEN 'LATE'
							WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
						OR ( try_cast(max_act.ShipmentActualDeliveryDate AS DATE) IS NULL OR try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) IS NULL )
							THEN 'ONTIME'
						END    ------v2.4------
					ELSE try_cast(NULL AS string)
					END
                    end END
       else case WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%' and FTO.is_inbound = 1 then 
					CASE
					WHEN try_cast(CASE WHEN ma_ShipmentDeliveryDate_flag = 1 THEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd')
                              ELSE NULL
                              END  AS DATE)  > try_cast(FTO.LoadLatestDeliveryDate AS DATE)  
					THEN 'LATE'
					WHEN try_cast(CASE WHEN ma_ShipmentDeliveryDate_flag = 1 THEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd')
                              ELSE NULL
                              END  AS DATE) <= try_cast(FTO.LoadLatestDeliveryDate AS DATE)
					THEN 'ONTIME' 
					WHEN try_cast(FTO.LoadLatestDeliveryDate AS DATE) IS NULL or try_cast(FTO.SCHEDULED_DELIVERY_DATE AS DATE) IS NULL
					THEN 'ONTIME'
					end          ------v2.4------
                    ELSE case WHEN FTO.SOURCE_SYSTEM_NAME NOT like '%SOFTEON%'  AND FTO.source_system_key != 1011 and FTO.is_inbound = 1 then try_cast(NULL as STRING)    --c1.0  --T2.6
								WHEN FTO.source_system_key = 1011 THEN  ---T2.5
								--CASE
									--WHEN ML.CurrentMilestoneName = 'DELIVERED' THEN 
									CASE
									WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) THEN 'LATE'
									WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) THEN 'ONTIME'
									--END
									ELSE try_cast(NULL AS string)
								END										---T2.5
                       /* CASE
                        WHEN try_cast(CASE WHEN ma_ShipmentDeliveryDate_flag = 1 THEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd')
                              ELSE NULL END  AS DATE)  > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)  
                             THEN 'LATE'
                        WHEN try_cast(CASE WHEN ma_ShipmentDeliveryDate_flag = 1 THEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd')
                              ELSE NULL END  AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
                             THEN 'ONTIME' 
                        WHEN try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) IS NULL or try_cast(max_act.ShipmentActualDeliveryDate AS DATE) IS NULL
                             THEN 'ONTIME'
                                end      -----v2.4------*/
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
             END   
        END
        ELSE --CH1.4
			CASE WHEN FTO.SECTOR = 'HC' AND ML.CurrentMilestoneName = 'DELIVERED'  THEN 
   				CASE WHEN OTP.UPSOrderNumber is null THEN 'ONTIME'
				WHEN (OTP.EXCEPTION_TYPE IS NULL) OR (OTP.EXCEPTION_TYPE == "") THEN 'ONTIME' 
				WHEN (OTP.EXCEPTION_TYPE = 'Late' and OTP.EXCEPTION_ERROR = 'Controllable') THEN 'LATE'
				WHEN (OTP.EXCEPTION_TYPE = 'Damage') THEN 'ONTIME'
				WHEN (OTP.EXCEPTION_TYPE = 'Short') THEN 'ONTIME'
				END
			ELSE try_cast(NULL AS string)
			END
		END 
        AS deliveryStatus
    -------------------v1.9----------------------------------------------------------
	,CASE WHEN (FTO.SECTOR <> 'HC' OR FTO.SECTOR IS NULL) THEN --CH1.4
CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%' OR FTO.SOURCE_SYSTEM_KEY=1011 --- T2.1 
    THEN CASE WHEN nvl(FTO.LoadLatestDeliveryDate,FTO.SCHEDULED_DELIVERY_DATE) IS NULL 
         THEN 'ONTIME'
         ELSE CASE WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.LoadLatestDeliveryDate AS DATE)
              THEN 'LATE'
              WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.LoadLatestDeliveryDate AS DATE)
              THEN 'ONTIME' 
              END
        END
	-------------------v1.9----------------------------------------------------------
    ----SMALLPACK----
	WHEN FTO.SOURCE_SYSTEM_KEY = 1024
		THEN CASE WHEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') > try_cast(nvl(FTO.LoadLatestDeliveryDate,date_format(FTO.SCHEDULED_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS')) AS DATE) THEN 'LATE'
				  WHEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') <= try_cast(nvl(FTO.LoadLatestDeliveryDate,date_format(FTO.SCHEDULED_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS')) AS DATE) THEN 'ONTIME'
			 END
	----SMALLPACK----
  	----Coyote Change c11.0----
	WHEN FTO.SOURCE_SYSTEM_KEY = 1025
		THEN CASE WHEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') > try_cast(date_format(FTO.SCHEDULED_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS DATE) THEN 'LATE'
				  WHEN date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') <= try_cast(date_format(FTO.SCHEDULED_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS DATE) THEN 'ONTIME'
			 END
	----Coyote Change c11.0----
            -----v2.4-----
    ELSE CASE WHEN FTO.SOURCE_SYSTEM_NAME NOT like '%SOFTEON%'
                THEN CASE WHEN nvl(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE,max_act.ShipmentActualDeliveryDate) IS NULL 
                         THEN 'ONTIME'
                     ELSE CASE WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
                          THEN 'LATE'
                              WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
                          THEN 'ONTIME' 
                      END
                    END    ------v2.4------
        ELSE  try_cast(NULL AS string)
        END
      END 
       ELSE ----CH1.4
			CASE WHEN FTO.SECTOR = 'HC' AND ML.CurrentMilestoneName = 'DELIVERED'  THEN 
   				CASE WHEN OTP.UPSOrderNumber is null THEN 'ONTIME'
				WHEN (OTP.Exception_Type IS NULL) OR (OTP.Exception_Type == "") THEN 'ONTIME' 
				WHEN (OTP.Exception_Type = 'Late' and OTP.Exception_Error = 'Controllable') THEN 'LATE'
				WHEN (OTP.EXCEPTION_TYPE = 'Damage') THEN 'ONTIME'
				WHEN (OTP.EXCEPTION_TYPE = 'Short') THEN 'ONTIME'
				END
			ELSE try_cast(NULL AS string)
			END
		END
      AS deliveryStatus_movement ------------------------------------------------------v1.4
	--,try_cast(NULL AS string) AS deliveryStatus_inbound
	--- T2.1 starts
	,
	CASE WHEN FTO.SOURCE_SYSTEM_KEY=1011 
		THEN 
			CASE 
			WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) --- version 3.0
				THEN 'LATE'
			WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
				THEN 'ONTIME'
			END 
		ELSE try_cast(NULL AS string) 	
	END as deliveryStatus_inbound
	--- T2.1 end
	,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%' 
    THEN CASE WHEN FTO.IS_INBOUND in (0,2,3)  --T1.1
         THEN CASE WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast((CASE WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
																							THEN NULL
																							ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
																							END) AS DATE)
              THEN 'LATE'
              WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast((CASE WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
																							THEN NULL
																							ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
																							END) AS DATE) OR
                        ( try_cast(max_act.ShipmentActualDeliveryDate AS DATE) IS NULL OR try_cast((CASE WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
																							THEN NULL
																							ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
																							END) AS DATE) IS NULL )
              THEN 'ONTIME'
              END
         WHEN FTO.IS_INBOUND = 1
         THEN CASE WHEN try_cast(CASE WHEN ma_ShipmentDeliveryDate_flag = 1
              THEN max_act.ShipmentActualDeliveryDate
              ELSE NULL
              END AS DATE) > try_cast((CASE WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
							   THEN NULL
							   ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
							   END) AS DATE)
              THEN 'LATE'
              WHEN try_cast(CASE WHEN ma_ShipmentDeliveryDate_flag = 1
					THEN max_act.ShipmentActualDeliveryDate
					ELSE NULL
					END AS DATE) <= try_cast((CASE WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
										  THEN NULL
										  ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
										  END) AS DATE)
										  OR 
										 (try_cast(CASE WHEN ma_ShipmentDeliveryDate_flag = 1
											   THEN max_act.ShipmentActualDeliveryDate
											   ELSE NULL
											   END AS DATE) IS NULL
											   OR 
											   try_cast((CASE WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
														  THEN NULL
														  ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
														  END) AS DATE) IS NULL )
              THEN 'ONTIME'
              END 
        END
		---- T2.1 starts
		WHEN FTO.SOURCE_SYSTEM_KEY=1011 
          THEN 
            case 
              when FTO.is_inbound in (0,2) -- Version 3.12
                  then
                    CASE 
	                      WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)  --- version 3.0
		                    THEN 'LATE'
	                      WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
	                      OR ( try_cast(max_act.ShipmentActualDeliveryDate AS DATE) IS NULL OR try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) IS NULL )
		                    THEN 'ONTIME'
                      END
                  when FTO.is_inbound=1
                    then 
                      CASE 
	                      WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) > try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)  --- version 3.0
		                    THEN 'LATE'
	                      WHEN try_cast(max_act.ShipmentActualDeliveryDate AS DATE) <= try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE)
                        OR ( try_cast(max_act.ShipmentActualDeliveryDate AS DATE) IS NULL OR try_cast(FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE AS DATE) IS NULL )
		                  THEN 'ONTIME'
	                  END 
	               END
               ---- T2.1 end
    ELSE try_cast(NULL AS string)
    END AS deliveryStatus_managed  ---------------------------------------------------------------------------v1.4
    --,try_cast(NULL AS string) AS deliveryStatus_movement
    --,try_cast(NULL AS string) AS deliveryStatus_inbound
    --,try_cast(NULL AS string) AS deliveryStatus_managed 
,origin_location.ACTIVITY_NOTES originScanLocation    -- UPSIT_MIv1.0 

    ----- cte last_location columns----------
	,MA.ACTIVITY_NOTES AS lastKnownLocation --CL282
	----- cte last_location_wn_nt_delivered columns----------
	,LLD.ACTIVITY_NOTES AS lastKnownLocationMovement 
	,SUR.shipunit_reference AS shipment_referenceType 
	,sir.shipitem_reference AS transportation_referenceType --T2.0 change
	----SMALLPACK----
    ---,try_cast(NULL AS string) AS PickUpDate ----- columns from digital_summary_transportation_rates_charges (total_invoice_charge) not for SPLUS----------
    ,date_format(pdate.PickUpDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS PickUpDate
	,date_format(pdate.UTC_PickUpDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_PickUpDate --c19.0
	,try_cast(pdate.TZ_OFFSET_PickUpDate as decimal(4,2)) AS TZ_OFFSET_PickUpDate --c19.0
    ----SMALLPACK----
    --T2.0 start
	,tic.totalCharge  totalInvoiceCharge 
	,tic.CURRENCY_CODE totalInvoiceChargeCurrency 
	,CASE WHEN FTO.IS_INBOUND = 0 and (cg.totalCharge is null or cg.totalCharge = 0) THEN nvl(ftc.TotalCustomerCharge,0) ELSE nvl(cg.totalCharge,0) END totalCharge
    ,CASE WHEN FTO.IS_INBOUND = 0 and (cg.totalCharge is null or cg.totalCharge = 0) THEN nvl(ftc.TotalCustomerCharge,0) ELSE nvl(cg.totalCharge,0) END * GREATEST(nvl(t.CarrierShipmentCount,1),1)  totalChargeMovement  --T12.0
    ,CASE WHEN FTO.IS_INBOUND = 0 and (cg.totalCharge is null or cg.totalCharge = 0) THEN nvl(ftc.totalcurrency,'') ELSE cg.CURRENCY_CODE END  totalChargeCurrency
    ,nvl(ftc.TotalCustomerCharge,0) TotalCustomerCharge_financial
    ,nvl(ftc.totalcurrency,'') totalcurency_financial
    ,nvl(ftc.ShipmentQnty,0) ShipmentQnty
	,ftc.ChargeDetails   -- c37.0 
    ,ftc.invoiceDateTime   -- c37.0 
    ,ftc.UTC_invoiceDateTime   -- c37.0 
    ,ftc.TZ_OFFSET_InvoiceDateTime    -- c37.0 
    ,t.BilledWeightUOM  -- c37.0
    ,TRY_CAST(t.BilledWeight AS DECIMAL(10,2)) as  BilledWeight -- c37.0
    ,case when ftc.UPS_ORDER_NUMBER is null then 0 else 1 end financial_flag
    --T2.0 end
    ----- columns from digital_summary_inbound_line (inbound_line2) not for SPLUS ONLY FOR 1011----------
	,inb_line.TransportOrderNumber as TransportOrderNumber   --v2.6--
    
    ----- columns from digital_summary_inbound_line (inbound_line_sil) ----------
	,inb_line_sil.inbound_shipment_listing inbound_shipment_listing 
	,inb_line_sil.inbound_line_count
	,inb_line_sil.inbound_ShippedQuantity_sum
	,inb_line_sil.inbound_cases_sum
    ----- columns from cte tracking----------
	,t.TRACKING_NUMBER_LIST AS carrierShipmentNumber
	,concat_ws(',', array_remove(t.TRACKING_NUMBER_LIST,'')) AS Track_num -- v2.9
	,t.tracking AS TrackingNumber ----- columns from cte exception----------
	,FTO.Is_Semi_Orchestrated									--T21.0
	,e.exception_list1 AS exception
	,e.exception_list2 AS exception2
	,e.exception_list3 AS exception_list
	,array_size(e.exception_list1) AS Exception_count ----- columns from milestone_details exception----------T5.0
	,e.normalized_exceptionReason  --c35.0
    ,e.normalized_exceptionType    --c35.0
    ,date_format(e.normalized_exceptionDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') as normalized_exceptionDateTime  --c35.0
	,dm.DetailMilestone AS DetailMilestone ------
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.SCHEDULED_SHIPMENT_DATE
			ELSE FTO.DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualShipmentDateTime
	--c19.0 starts--
	,try_cast(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE
			ELSE FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE
			END as decimal(4,2)) AS TZ_OFFSET_actualShipmentDateTime
   --c19.0 ends--
	,date_format(FTO.ACTUAL_SHIPMENT_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualShipmentDateTime_main
	,date_format(FTO.UTC_ACTUAL_SHIPMENT_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualShipmentDateTime_main  --c19.0
	,try_cast(FTO.TZ_OFFSET_ACTUAL_SHIPMENT_DATE as decimal(4,2)) AS TZ_OFFSET_actualShipmentDateTime_main  --c19.0
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentCreateOnDateTime
	,date_format(FTO.UTC_ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentCreateOnDateTime  --c19.0
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE as decimal(4,2)) AS TZ_OFFSET_shipmentCreateOnDateTime  --c19.0
    ,date_format(CASE 
        WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' OR FTO.SOURCE_SYSTEM_KEY in (1011,1013) -- T2.1 --c29.0
            THEN FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
        ELSE CASE when FTO.SOURCE_SYSTEM_KEY = 1002 then 
             CASE 
                WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
                THEN NULL
                ELSE FTO.ORIGINAL_SCHEDULED_DELIVERY_DATE
             END
             END
        END, 'yyyy-MM-dd HH:mm:ss.SSS') originalScheduledDeliveryDateTime     ----v1.9
	---c19.0 starts---  
    ,try_cast(CASE 
        WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' OR FTO.SOURCE_SYSTEM_KEY in (1011,1013) -- T2.1  --c29.0
            THEN FTO.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE
        ELSE CASE when FTO.SOURCE_SYSTEM_KEY = 1002 then 
             CASE 
                WHEN FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY IN (1011)
                THEN NULL
                ELSE FTO.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE
             END
             END
        END as decimal(4,2)) TZ_OFFSET_originalScheduledDeliveryDateTime
    ---c19.0 ends---    
	,date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualDeliveryDateTime
	,date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_actualDeliveryDateTime --c19.0
	,try_cast(max_act.TZ_OFFSET_ShipmentActualDeliveryDate as decimal(4,2)) AS TZ_OFFSET_actualDeliveryDateTime  --c19.0
	,date_format(max_act.ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS ShipmentDeliveryDate_movement
	,date_format(max_act.UTC_ShipmentActualDeliveryDate, 'yyyy-MM-dd') AS UTC_ShipmentDeliveryDate_movement  --c19.0
	,try_cast(max_act.TZ_OFFSET_ShipmentActualDeliveryDate as decimal(4,2)) AS TZ_OFFSET_ShipmentDeliveryDate_movement  --c19.0
	,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY warehouseId
	,CASE 
		WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%'
			THEN FTO.warehosue_BUILDING_CODE
		ELSE FTO.warehosue_WAREHOUSE_CODE
		END warehouseCode
	,ML.CurrentMilestoneName milestoneStatus
	,date_format(CASE 
			WHEN FTO.SOURCE_SYSTEM_KEY in (1002,1013) --v2.9
				THEN FTO.SCHEDULED_DELIVERY_DATE
			ELSE max_act.ShipmentEstimatedDeliveryDate
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS estimatedDeliveryDateTime
	---c19.0 starts---
	,date_format(CASE 
			WHEN FTO.SOURCE_SYSTEM_KEY in (1002,1013) --v2.9
				THEN FTO.UTC_SCHEDULED_DELIVERY_DATE
			ELSE max_act.UTC_ShipmentEstimatedDeliveryDate
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_estimatedDeliveryDateTime
	,try_cast(CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1002,1013) --v2.9
				THEN FTO.TZ_OFFSET_SCHEDULED_DELIVERY_DATE
			ELSE max_act.TZ_OFFSET_ShipmentEstimatedDeliveryDate
			END as decimal(4,2)) AS TZ_OFFSET_estimatedDeliveryDateTime
   ---c19.0 ends----
	,FTO.ORIGIN_TIME_ZONE AS shipmentCreateOnDateTimeZone
	,FTO.DESTINATION_TIME_ZONE AS originalScheduledDeliveryDateTimeZone
	,date_format(dwa.ShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS shippedDateTime	--T17.0
	,date_format(dwa.UTC_ShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shippedDateTime  --c19.0	--T17.0
	,try_cast(dwa.TZ_OFFSET_ShippedDate as decimal(4,2)) AS TZ_OFFSET_shippedDateTime  --c19.0
	,FTO.LOAD_ID AS LoadID
	,FTO.DESTINATION_LOCATION_CODE AS shipmentDestination_locationCode
	,FTO.cust_GLD_ACCOUNT_MAPPED_KEY AS dpProductLineKey
	,FTO.cust_EXT_CUSTOMER_ACCOUNT_NUMBER AS Accountnumber
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.LEVEL_OF_SERVICE_CODE  --T2.1 
		WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
			THEN FTO.service_SERVICE_NAME
		WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
			THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
		ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
		END AS isShipmentServiceLevelResultSet
    --T2.0 start
	,CC.IS_TEMPERATURE AS isTemperatureTracked
	,CC.IS_TEMPERATURE
	,CC.STATUSDETAILTYPE
    ,NVL(CC.TemperatureValue, CC.TemperatureInCelsius) AS latestTemperature
	,CC.TemperatureDateTime AS temperatureDateTime
	,try_cast(CC.UTC_TemperatureDateTime as timestamp) AS UTC_temperatureDateTime  --c19.0
	,try_cast(CC.TZ_OFFSET_TemperatureDateTime as decimal(4,2)) AS TZ_OFFSET_temperatureDateTime  --c19.0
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
    --T2.0 end
	,'' AS claimAmountPaidCurrency
    ,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%' or FTO.SOURCE_SYSTEM_KEY=1001 THEN man.Activity_name_LIST  --v1.3
          WHEN FTO.SOURCE_SYSTEM_KEY=1002 THEN in_man.in_Activity_name_LIST_PS   --v1.8
     ELSE null END AS WIP_ActivityName   --c22.0
    ,NVL(man.CurrentWIPActivityName, '') as CurrentWIPActivityName			--T17.0
    ,NVL(man.CurrentWIPActivityType, '') as CurrentWIPActivityType			--T17.0
	,to_date(dwa.ShippedDate) as ActualShippedDate								--T17.0
	,dwa.ShippedDate as ActualShippedDateTime									--T17.0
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
	,try_cast(NULL AS TIMESTAMP) AS UTC_shipmentLineCanceledDateTime  --c19.0
	,try_cast(NULL AS decimal(4,2)) AS TZ_OFFSET_shipmentLineCanceledDateTime  --c19.0 
	,try_cast(NULL AS STRING) AS shipmentLineCanceledBy
	,try_cast(NULL AS STRING) AS shipmentLineCanceledReason
    ----SMALLPACK----
	,CASE WHEN FTO.Source_System_Key=1024 THEN 'UPS Parcel' --c28.0
        WHEN FTO.Source_System_Key=1030 THEN 'Mail Innovations' -- UPSIT_MIv1.0
        WHEN FTO.Source_System_Key=1013 THEN 'Express Critical' --v2.9
 		WHEN FTO.Source_System_Key=1025 THEN 'Coyote' --c11.0
		WHEN FTO.Source_System_Key=1031 THEN 'Optoro' --c17.0
		WHEN FTO.IS_INBOUND = 0
			THEN 'Outbound'
		WHEN FTO.IS_INBOUND = 1
			THEN 'Inbound'
		WHEN FTO.IS_INBOUND = 2
			THEN 'Transportation Management'  --c27.0
        WHEN FTO.IS_INBOUND = 3  --T1.1
			THEN 'Distributed Order'  --T1.1
		WHEN FTO.IS_INBOUND = 5  --c17.0
			THEN 'Return'
		END AS shipmentType
    ----SMALLPACK----
	,date_format(FTO.ORDER_CANCELLED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS DateTimeCancelled
	,try_cast(FTO.TZ_OFFSET_ORDER_CANCELLED_DATE as decimal(4,2)) AS TZ_OFFSET_DateTimeCancelled --c19.0
	,date_format(FTO.ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS shipmentPlaceDateTime
	,date_format(FTO.UTC_ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_shipmentPlaceDateTime --c19.0
	,try_cast(FTO.TZ_OFFSET_ORDER_PLACED_DATE as decimal(4,2)) AS TZ_OFFSET_shipmentPlaceDateTime --c19.0
	,date_format(FTO.SCHEDULED_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS actualScheduledDeliveryDateTime
	,try_cast(FTO.TZ_OFFSET_SCHEDULED_DELIVERY_DATE as decimal(4,2)) AS TZ_OFFSET_actualScheduledDeliveryDateTime  --c19.0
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
	--c19.0 starts--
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
	--c19.0 ends--
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.SCHEDULED_SHIPMENT_DATE
			ELSE FTO.DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd HH:mm:ss.SSS') AS expectedShipByDateTime
	---c19.0 starts---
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
   ---c19.0 ends----
	,date_format(CASE 
			WHEN FTO.IS_INBOUND = 1
				THEN FTO.SCHEDULED_SHIPMENT_DATE
			ELSE FTO.DONOT_SHIP_BEFORE_DATE
			END, 'yyyy-MM-dd') AS expectedShipByDate
	--c19.0 starts---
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
   ---c19.0 ends---
	,FTO.ttm_TransactionTypeName templateType
	,FTO.DESTINATION_LOCATION_CODE AS ShipmentDestination_destinationLocationCode
	,CASE 
		WHEN FTO.IS_ASN = 1
			THEN 'ASN'
		ELSE 'Transportation Management'  --c27.0
		END AS inboundType --change log
 --,try_cast(NULL AS string) AS LoadLatestDeliveryDate --FTTR.LOAD_LATEST_DELIVERY_DATE
    ,CASE 
        WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' OR FTO.SOURCE_SYSTEM_KEY=1011 -- T2.1
            THEN FTO.LoadLatestDeliveryDate
    ELSE try_cast(NULL AS string)
    END  as LoadLatestDeliveryDate --v1.9
	--c19.0 starts--
    ,CASE 
        WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' OR FTO.SOURCE_SYSTEM_KEY=1011 -- T2.1
            THEN try_cast(FTO.UTC_LoadLatestDeliveryDate as timestamp)
    ELSE try_cast(NULL AS timestamp)
    END  as UTC_LoadLatestDeliveryDate
    ,CASE 
        WHEN FTO.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' OR FTO.SOURCE_SYSTEM_KEY=1011 -- T2.1
            THEN try_cast(FTO.TZ_OFFSET_LoadLatestDeliveryDate as decimal(4,2))
    ELSE try_cast(NULL AS decimal(4,2))
    END  as TZ_OFFSET_LoadLatestDeliveryDate
    --c19.0 ends---
	,FTO.UPS_ORDER_NUMBER AS FTZShipmentNumber
    ,SUR.packageReference AS packageReference -- version c3.21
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
	,date_format(FTO.UTC_LOAD_EARLIEST_PICKUP_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_originalPickupDateTime --c19.0
	,try_cast(FTO.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE as decimal(4,2)) AS TZ_OFFSET_originalPickupDateTime  --c19.0
	,date_format(FTO.ACTUAL_DELIVERY_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') AS ActualDeliveryDate
	,try_cast(FTO.TZ_OFFSET_ACTUAL_DELIVERY_DATE as decimal(4,2)) AS TZ_OFFSET_ActualDeliveryDate --c19.0
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1011,1001) THEN FTO.SOURCE_ORDER_TYPE ELSE FTO.SOURCE_ORDER_SUB_TYPE END AS orderType -- change log - T2.1  --c22.0
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY =1011 THEN FTO.ORDER_MIN_TEMP ELSE try_cast(NULL AS string) END AS temperatureThresholdMin -- change log -- T21.1
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY =1011 THEN FTO.ORDER_MAX_TEMP ELSE try_cast(NULL AS string) END AS temperatureThresholdMax -- change log -- T21.1
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY =1011 THEN FTO.ORDER_TEMP_UOM ELSE try_cast(NULL AS string) END AS temperatureThresholdUOM -- change log -- T21.1
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY =1011 
 	AND FTO.ORDER_MIN_TEMP IS NOT NULL 
    AND FTO.ORDER_MAX_TEMP IS NOT NULL 
    AND FTO.ORDER_TEMP_UOM IS NOT NULL 
    then concat(FTO.ORDER_MIN_TEMP,'-',FTO.ORDER_MAX_TEMP,' ',FTO.ORDER_TEMP_UOM) ELSE try_cast(NULL AS string) END AS TemperatureThreshold -- change log -- T21.1
	,FTO.EQUIPMENT_TYPE AS equipmentType
	--,try_cast(NULL AS string) MissedDeliveredCount_movement --UPSGLD-15476
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY=1011 THEN tmdm.MissedDeliveredCount_movement ELSE try_cast(NULL AS string) END AS MissedDeliveredCount_movement 
	 -------------------v1.9----------------------------------------------------------
    ,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%'
	then nvl(tmd.MissedDeliveredCount,0)
    ----v2.5------
	else (CASE WHEN FTO.SOURCE_SYSTEM_NAME NOT like '%SOFTEON%' then nvl(tmd.MissedDeliveredCount,0)
          ELSE try_cast(null as STRING) END)
    -----v2.5------
	end as	MissedDeliveredCount
    -------------------v1.9----------------------------------------------------------
	-------------------T1.0----------------------------------------------------------
	,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%'
	then nvl(tmdman.MissedDeliveredCount_managed
    ,0)
	else (CASE WHEN FTO.SOURCE_SYSTEM_NAME NOT like '%SOFTEON%' then nvl(tmdman.MissedDeliveredCount_managed,0)
          ELSE try_cast(null as STRING) END)
    end as	MissedDeliveredCount_managed
    -------------------T1.0----------------------------------------------------------
	,nvl(FTO.ORDER_CANCELLED_FLAG, 'N') Nvl_OrderCancelledFlag
	,nvl(NVL(FTO.OrderStatusName, FTO.SOURCE_ORDER_STATUS), '') Nvl_OrderStatusName
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						1
						,2
                        ,3	--T1.1
						) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
					THEN FTO.origin_CITY
				ELSE FTO.warehosue_CITY
				END)) Upper_OriginCity
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						0
						,2
                        ,3	--T1.1
						) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
					THEN FTO.DESTINATION_CITY
				ELSE FTO.warehosue_CITY
				END)) Upper_DestinationCity
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						1
						,2
                        ,3	--T1.1
						) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
					THEN FTO.origin_COUNTRY
				ELSE FTO.warehosue_COUNTRY
				END)) Upper_OriginCountry
	,upper(trim(CASE 
				WHEN FTO.IS_INBOUND IN (
						0
						,2
                        ,3	--T1.1
						) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
					THEN FTO.DESTINATION_COUNTRY
				ELSE FTO.warehosue_COUNTRY
				END)) Upper_DestinationCountry
	,nvl(FTO.IS_ASN, 0) AS nvl_IS_ASN
	,CASE WHEN NVL(try_cast(CC.COMPLETE_DATE as string),'') = '' THEN 'N' ELSE 'Y' END AS Nvl_Is_Temperature   --T2.0 change
	,upper(ML.CurrentMilestoneName) AS upper_milestoneStatus
	,upper(NULL) AS Upper_TemperatureThreshold
	,CONCAT (
		upper(trim(CASE 
					WHEN FTO.IS_INBOUND IN (
							1
							,2
                            ,3	--T1.1
							) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
						THEN FTO.origin_CITY
					ELSE FTO.warehosue_CITY
					END))
		,','
		,upper(trim(CASE 
					WHEN FTO.IS_INBOUND IN (
							1
							,2
                            ,3	--T1.1
							) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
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
							) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
						THEN FTO.DESTINATION_CITY
					ELSE FTO.warehosue_CITY
					END))
		,','
		,upper(trim(CASE 
					WHEN FTO.IS_INBOUND IN (
							0
							,2
                            ,3	--T1.1
							) OR FTO.SOURCE_SYSTEM_KEY = 1013 --v2.9
						THEN FTO.DESTINATION_COUNTRY
					ELSE FTO.warehosue_COUNTRY
					END))
		) Concat_destination_City_Country
	,trim(upper(nvl(CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1011 THEN FTO.LEVEL_OF_SERVICE_CODE -- T2.1
					WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
						THEN FTO.service_SERVICE_NAME
					WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
						THEN concat_ws('-', RIGHT(FTO.local_SERVICELEVELNAME, 7), FTO.service_SERVICE_NAME)
					ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
					END, 'NOSERVICE'))) AS Nvl_Servicelevel --version 3.4
	,trim(upper(nvl(CASE WHEN FTO.SOURCE_SYSTEM_KEY=1011 THEN FTO.CARRIER_CODE --- T2.4 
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
	,trim(upper(nvl(CASE WHEN FTO.SOURCE_SYSTEM_KEY=1011 THEN FTO.CARRIER_CODE --- T2.4 
					WHEN FTO.service_SERVICE_NAME = 'Customer Pickup'
						THEN FTO.service_SERVICE_NAME
					WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME
						THEN FTO.local_CARRIERNAME
					ELSE FTO.CARRIER_CARRIER_NAME
					END, 'UNASSIGNED'))) AS Nvl_shipmentCarrier --version 3.4
	,case when FTO.SOURCE_SYSTEM_KEY=1001 then trim(upper(nvl(FTO.SOURCE_ORDER_TYPE, ''))) else trim(upper(nvl(FTO.SOURCE_ORDER_SUB_TYPE, ''))) END AS Nvl_shipmentDescription --version 3.4  --c23.0
	,nvl(NULL, Array(named_struct('WIP_ActivityName', '', 'upper_WIP_ActivityName', '', 'Type', '', 'WIPActivityOrderId', '','ActivityCode' , '', 'ActivityDate' , '','MilestoneName', ''))) AS Nvl_WIP_ActivityName --CH1.3
	,CASE 
		WHEN DSTR.UPS_ORDER_NUMBER IS NULL   --T2.0 change
			THEN 0
		ELSE 1
		END AS ISCLAIM_financial --version 1.9
        ----SMALLPACK----
	,CASE WHEN FTO.Source_System_Key=1024 THEN 'UPS Parcel'  -- c28.0
		WHEN FTO.Source_System_Key=1030 THEN 'MAIL INNOVATIONS' -- UPSIT_MIv1.0
        WHEN FTO.Source_System_Key=1013 THEN 'Express Critical' --v2.9
		WHEN FTO.Source_System_Key=1025 THEN 'COYOTE' --c11.0
		WHEN FTO.Source_System_Key=1031 THEN 'OPTORO' --c17.0
		WHEN FTO.IS_INBOUND = 0
			THEN 'OUTBOUND'
		WHEN FTO.IS_INBOUND = 1
			THEN 'INBOUND'
		WHEN FTO.IS_INBOUND = 2
			THEN 'MOVEMENT'
        WHEN FTO.IS_INBOUND = 3			--T1.1
			THEN 'DISTRIBUTED ORDER'		--T1.1
		WHEN FTO.IS_INBOUND = 5  --c17.0
			THEN 'RETURN'
		END AS upper_shipmentType
        ----SMALLPACK----
	,nvl(date_format(dwa.ShippedDate, 'yyyy-MM-dd'), '') AS nvl_ShipmentShippedDate	--T17.0
	,date_format(dwa.UTC_ShippedDate, 'yyyy-MM-dd') AS UTC_nvl_ShipmentShippedDate  --c19.0	--T17.0
	,try_cast(dwa.TZ_OFFSET_ShippedDate as decimal(4,2)) AS TZ_OFFSET_nvl_ShipmentShippedDate  --c19.0
	,CASE WHEN FTO.SOURCE_SYSTEM_NAME like '%SOFTEON%' OR FTO.SOURCE_SYSTEM_KEY in (1011,1024,1013) --T2.2 --v2.9 ----T11.0
     THEN nvl(FTO.COLD_CHAIN_INDICATOR, 'N')
     ELSE null
     END	 AS coldchainindicator -----------------------------------------------------------v1.4
	--NULL AS coldchainindicator --- version 3.0  -- CHANGED IT AS PART OF DEFECT
	,FTO.SHIPMENT_ORDER_NUMBER_FTO AS shipmentOrderNumber --version 3.0 --c7.0
	,FTO.ORIGIN_COMPANY AS shipperName --change log 58
	,CASE 
		WHEN DSTR.UPS_ORDER_NUMBER IS NULL  --T2.0 change
			THEN 'N'
		ELSE 'Y'
		END AS ISCLAIM
	,CASE 
		WHEN ML.CurrentMilestoneName = 'DELIVERED'
			THEN CASE 
					WHEN fto.Source_System_Key in (1002,1013) --v2.9
						THEN ftO.proof_of_delivery_name 
					WHEN fto.Source_System_Key not in (1002,1013) --v2.9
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
    ,inb_line_rcptNumber.ReceiptNumber --- c1.1
    ,FTO.CUSTOMER_ORDER_NUMBER ClientASNNumber --- c1.1
    ,FTO.warehosue_BUILDING_CODE      as ActualDc				  -- T1.1    
    ,FTO.BILL_TO                      as BillTo					  -- T1.1 
    ,FTO.BILL_TO_NAME                 as BillToName				  -- T1.1 
    ,CASE WHEN (FTO.BOFLAG = 'Y' OR FTO.BOFLAG = 'y') THEN 'Y' ELSE 'N' END  as BoFlag					  -- T1.1 
    ,FTO.ENTRY_DATE                   as EntryDate				  -- T1.1
	,try_cast(FTO.UTC_ENTRY_DATE as timestamp)              as UTC_EntryDate			  --c19.0
	,try_cast(FTO.TZ_OFFSET_ENTRY_DATE as decimal(4,2))        as TZ_OFFSET_EntryDate	  --c19.0 
    ,CASE WHEN (FTO.HDR_HOLD_FLAG = 'Y' OR FTO.HDR_HOLD_FLAG = 'y') THEN 'Y' ELSE 'N' END       as HdrHoldFlag			  -- T1.1 
    ,FTO.HOLD_REASON_CODE             as HoldReasonCode			  -- T1.1 
    ,FTO.DOM_ORDER_NUMBER             as DOM_ORDER_NO			  -- T1.1 
    ,FTO.SOURCE_ORDER_SUB_TYPE        as OrderSubType			  -- T1.1  
    ,FTO.CUSTOMER_ORDER_NUMBER        as PickTicketNo			  -- T1.1  
    ,FTO.cust_CUSTOMER_ACCOUNT_SDUK   as ShipTo					  -- T1.1       
    ,FTO.SUGG_LOCATION                as SuggLocation			  -- T1.1 
	,FTO.BACK_ORDER_FLAG_DATE         as boFlagDate               -- T1.1
	,try_cast(FTO.UTC_BACK_ORDER_FLAG_DATE as timestamp)    as UTC_boFlagDate   		  --c19.0
	,try_cast(FTO.TZ_OFFSET_BACK_ORDER_FLAG_DATE as decimal(4,2)) as TZ_OFFSET_boFlagDate   --c19.0 
    ,FTO.BOFLAG_REASON_CODE           as boFlagReasonCode         -- T1.1 
    ,FTO.BOFLAG_REASON_DESCRIPTION    as boFlagReasonDescription  -- T1.1 
    ,FTO.HOLD_ORDER_FLAG_DATE         as hdrHoldFlagDate          -- T1.1
	,try_cast(FTO.UTC_HOLD_ORDER_FLAG_DATE  as timestamp)   as UTC_hdrHoldFlagDate      --c19.0
    ,try_cast(FTO.TZ_OFFSET_HOLD_ORDER_FLAG_DATE as decimal(4,2)) as TZ_OFFSET_hdrHoldFlagDate  --c19.0  
    ,FTO.HOLD_REASON_DESCRIPTION      as hdrHoldReasonDescription -- T1.1 
    ,DFTO.UPS_ORDER_NUMBER            as distributionOrderNumber  -- T1.1
    ,FTO.cust_CUSTOMER_ACCOUNT_NAME   as shipToName					--T1.1
    ,FTO.DONOT_SHIP_BEFORE_DATE       as firstShipDate				--T1.1
	,try_cast(FTO.UTC_DONOT_SHIP_BEFORE_DATE as timestamp)   as UTC_firstShipDate			--c19.0
    ,try_cast(FTO.TZ_OFFSET_DONOT_SHIP_BEFORE_DATE as decimal(4,2)) as TZ_OFFSET_firstShipDate
    ,FTO.ORDER_CANCELLED_DATE         as CancelledDate				--T1.1
	,try_cast(FTO.UTC_ORDER_CANCELLED_DATE as timestamp)    as UTC_CancelledDate			--c19.0
    ,try_cast(FTO.TZ_OFFSET_ORDER_CANCELLED_DATE as decimal(4,2)) as TZ_OFFSET_CancelledDate	--c19.0
    ,FTO.DONOT_SHIP_AFTER_DATE        as lastShipDate				--T1.1
	,try_cast(FTO.UTC_DONOT_SHIP_AFTER_DATE as timestamp)   as UTC_lastShipDate			--c19.0
    ,try_cast(FTO.TZ_OFFSET_DONOT_SHIP_AFTER_DATE as decimal(4,2)) as TZ_OFFSET_lastShipDate  --c19.0
    ,FTO.SUGG_DESCRIPTION             as suggLocationDescription	--T1.1
    ,FTO.BULD_COD_DESCRIPTION         as actualDCDescription		--T1.1
    ,FTO.ORIGINAL_ORDER_NO            as originalOrderNumber		--T1.1
    ,FTO.FULL_ORDER_NO                as fullOrderNumber			--T1.1
    ,FTO.ORIGINAL_ORDER_NO            as parentOrderNumber			--T1.1
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1013 THEN 1 ELSE 0 END IS_EC_FLAG --v2.9
    
    
    --T2.0 start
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
              ELSE NULL END as atRiskRuleName -- version 3.17 -- version 3.22
        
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
              ELSE 'None' END as Nvl_atRiskRuleName -- version 3.22
       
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
                ELSE NULL END as atRiskSeverityFlag -- version 3.17 -- version 3.22
      
        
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
               ELSE False END as atRiskFlag  -- version 3.17 -- version 3.22
    --T2.0 end
	,FTO.service_ServiceType serviceType --v2.9     
	,FTO.PROOF_DELIVERY_DEPT as proofDeliveryDept --v2.9
	,FTO.POD_DETAILS as podDetails --v2.9
	,FTO.ORDER_COMPLETION_TIME as orderCompletionTime --v2.9
	,try_cast(FTO.UTC_ORDER_COMPLETION_TIME as timestamp) as UTC_orderCompletionTime  --c19.0
	,try_cast(FTO.TZ_OFFSET_ORDER_COMPLETION_TIME as decimal(4,2)) as TZ_OFFSET_orderCompletionTime  --c19.0
    
   -- ,ROW_NUMBER() OVER (PARTITION BY FTO.CLIENT_SDUK, FTO.SOURCE_SYSTEM_KEY,FTO.UPS_ORDER_NUMBER ORDER BY ML.CurrentMilestoneDate DESC,FTO.ORDER_PLACED_DATE DESC,max_act.ma_shipmentReceivedDate DESC,(CASE 
	--	WHEN FTO.SOURCE_SYSTEM_NAME = 'SPLUS'
	--		AND FTO.IS_INBOUND = 0
	--		THEN FTOR.ORDER_REF_1_VALUE
	--	ELSE FTO.CUSTOMER_ORDER_NUMBER
	--	END) DESC  ) ASN_RNK -- c3.0
--    ,FTO.CLIENT_SDUK --T2.6
,case when CCG.is_ColdChainGround = 'Y' then 'true' else 'false' END as is_coldChainGround  --version CH1.1
    -- UPSIT_MIv1.0 START
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1030 THEN 1 ELSE 0 END AS IS_MAILINNOVATIONS_FLAG
	,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1030 AND Substring(FTO.UPS_ORDER_NUMBER,3,3) = '023' THEN 1 ELSE 0 END AS IS_RETURNS_FLAG
	-- UPSIT_MIv1.0 END
--c17.0 optoro change start--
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

 --c17.0 optoro change end--
	,try_cast(FTO.TZ_OFFSET_ORIGIN as decimal(4,2)) as TZ_OFFSET_ORIGIN  --c21.0
	,try_cast(FTO.TZ_OFFSET_DESTINATION as decimal(4,2)) as TZ_OFFSET_DESTINATION  --c21.0
	,CASE WHEN FTO.IS_INBOUND = 1 THEN inb_line_sil.DISPOSITION_CODE_LIST
		ELSE OL.DISPOSITION_CODE_LIST END as DISPOSITION_CODE_LIST		--T4.0
		--------------CH1.5 start------
	,CASE WHEN temp_exc_log.maxtemperaturelog  > tex.TemperatureRange_Max and FTO.ORDER_CANCELLED_FLAG !='Y' 
	THEN 'temperatureExcursion' 
	WHEN temp_exc_log.mintemperaturelog < tex.TemperatureRange_Min and FTO.ORDER_CANCELLED_FLAG !='Y' 
	THEN 'temperatureExcursion' 
	ELSE NULL END as temperatureExcursion 
	--------------CH1.5 end------
    ,FTO.CUST_ID AS CHANNEL --C26.0
	,case when (POD_CTE.UPS_ORDER_NUMBER is not null AND FTO.SECTOR = 'HC') then 'Y' else 'N' end as POD_FLAG ---CH1.8
	,dwa.DetailWipActivity --c34.0
	,la.ActivityName as Current_Activity			--T7.0
	,nvl(FTO.IS_INTERNATIONAL,0) as IS_INTERNATIONAL		--T7.0
    ,FTO.TruckNo                                    --T9.0
    ,td.Trade_Direct_Type as TradeDirectType     --T10.0
    ,td.freight_number as FreightNo       --T10.0
FROM fact_order_cte FTO
LEFT JOIN max_exception OTP on --CH1.4
OTP.UPSOrderNumber = FTO.UPS_ORDER_NUMBER
and FTO.client_sduk = OTP.client_sduk 
AND OTP.exception_rn = 1
LEFT JOIN POD_check POD_CTE on FTO.UPS_ORDER_NUMBER = POD_CTE.UPS_ORDER_NUMBER AND FTO.SOURCE_SYSTEM_KEY = POD_CTE.SOURCE_SYSTEM_KEY AND FTO.SECTOR = 'HC' AND FTO.SOURCE_SYSTEM_KEY = 1011 ---CH1.8
LEFT JOIN (
	SELECT SOURCE_SYSTEM_KEY
		,UPS_ORDER_NUMBER
		,client_Sduk --T2.6
		,EXCEPTION_REASON
		,row_number() OVER (
			PARTITION BY SOURCE_SYSTEM_KEY
			,UPS_ORDER_NUMBER ORDER BY UTC_EXCEPTION_CREATED_DATE DESC
			) rn
	FROM {fact_transportation_exception}
	WHERE EXCEPTION_PRIMARY_INDICATOR = 1
 	AND SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
	) FTTE ON (
		FTTE.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
		AND FTTE.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
		and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = FTTE.client_sduk else true end -- T2.6 -- UPSIT_MIv1.0
		)
	AND FTTE.rn = 1
LEFT JOIN {fact_order_reference} FTOR ON (
		FTOR.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
		AND FTOR.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
		and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = FTOR.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
		AND FTOR.QUERY_SEQUENCE = 2
		AND FTOR.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
		)
LEFT JOIN fact_order_line OL ON OL.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
	AND OL.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
	and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = OL.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
--T17.0 start
--LEFT JOIN Milestone ML ON (
--		FTO.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
--		AND FTO.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
--		AND FTO.UPS_ORDER_NUMBER = ML.UPSOrderNumber
--		and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = ML.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
--		)
LEFT JOIN CurrentMilestone ML ON (
    	FTO.SOURCE_SYSTEM_KEY = ML.SourceSystemKey
		AND FTO.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId
		AND FTO.UPS_ORDER_NUMBER = ML.UPSOrderNumber
		and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = ML.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
		)
--T17.0 end
LEFT JOIN Milestone_Activity max_act ON (
		FTO.SOURCE_SYSTEM_KEY = max_act.SourceSystemKey
		AND FTO.cust_GLD_ACCOUNT_MAPPED_KEY = max_act.AccountId
		AND FTO.UPS_ORDER_NUMBER = max_act.UPSOrderNumber
		and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = max_act.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
		)
        LEFT JOIN origin_location ON FTO.UPS_ORDER_NUMBER = origin_location.UPSOrderNumber -- UPSIT_MIv1.0
		and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = origin_location.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
	AND origin_location.ROWNUM = 1
LEFT JOIN last_location MA ON FTO.UPS_ORDER_NUMBER = MA.UPSOrderNumber
		and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = MA.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
	AND MA.ROWNUM = 1   -- UPSIT_MIv1.0
LEFT JOIN last_location_wn_nt_delivered LLD ON FTO.UPS_ORDER_NUMBER = LLD.UPSOrderNumber
		and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = LLD.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
LEFT JOIN tracking t ON FTO.UPS_ORDER_NUMBER = t.UPSOrderNumber
	AND FTO.SOURCE_SYSTEM_KEY = t.SourceSystemKey
	and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = t.client_sduk else true  end-- T2.6 -- UPSIT_MIv1.0
LEFT JOIN exception e ON --FTO.UPS_TRANSPORT_ORDER_NUMBER = e.UPSOrderNumber ---T21.0---
FTO.UPS_ORDER_NUMBER = e.UPSOrderNumber and FTO.SOURCE_SYSTEM_KEY = e.SourceSystemKey ---T21.0---
	and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = e.client_sduk else true  end-- T2.6 -- UPSIT_MIv1.0
LEFT JOIN detail_milestone dm ON FTO.UPS_ORDER_NUMBER = dm.UPSOrderNumber
                                and FTO.SOURCE_SYSTEM_KEY = dm.SourceSystemKey                           -----v1.6
								and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = dm.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
LEFT JOIN in_max_act_name in_man ON FTO.UPS_ORDER_NUMBER = in_man.UPSOrderNumber
	AND FTO.SOURCE_SYSTEM_KEY = in_man.SourceSystemKey
	and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = in_man.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
	AND FTO.IS_INBOUND = 1
	AND FTO.IS_ASN = 1
    ----startv2.6-----
    left join inbound_line2 inb_line
    on inb_line.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER  
            AND inb_line.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
			and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = inb_line.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
    ----endv2.6-----
left join inbound_line_sil inb_line_sil
    on inb_line_sil.UPSOrderNumber = FTO.UPS_ORDER_NUMBER
            AND inb_line_sil.SourceSystemKey = FTO.SOURCE_SYSTEM_KEY
			and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = inb_line_sil.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
            AND FTO.IS_INBOUND = 1
    --- Start c1.1
left join inbound_line_receiptNumbers inb_line_rcptNumber
    on inb_line_rcptNumber.UPSOrderNumber = FTO.UPS_ORDER_NUMBER
            AND inb_line_rcptNumber.SourceSystemKey = FTO.SOURCE_SYSTEM_KEY
			and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = inb_line_rcptNumber.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
            AND FTO.IS_INBOUND = 1  
    --- End c1.1
---Start version 1.1
LEFT JOIN ItemNumber itm ON FTO.UPS_ORDER_NUMBER=itm.UPS_ORDER_NUMBER  
    AND FTO.SOURCE_SYSTEM_KEY=itm.SOURCE_SYSTEM_KEY
    AND FTO.IS_INBOUND = itm.IS_INBOUND ---END version 1.1 
--Vesrion 1.2
LEFT JOIN OrderVendorLineDetail OVLD
			on OVLD.UPS_Order_Number = FTO.UPS_Order_Number  
            AND OVLD.Source_System_Key = FTO.Source_System_Key
			and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = OVLD.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
--start v1.3            
LEFT JOIN max_activity_name man ON FTO.UPS_Order_Number = man.UPSOrderNumber
        AND FTO.Source_System_Key = man.SourceSystemKey
        and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = man.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
--end v1.3
---c3.21
LEFT JOIN shipunit_references SUR on SUR.UPSOrderNumber = FTO.UPS_Order_Number  -- version c10.0 Dechra changes
            AND SUR.SourceSystemKey = FTO.Source_System_Key                     -- version c10.0 Dechra changes
			--and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = SUR.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
---c3.21
--start v1.9
LEFT JOIN trans_missed_delivery tmd on tmd.UPS_Order_Number = FTO.UPS_Order_Number  
           AND tmd.SOURCE_SYSTEM_KEY = FTO.Source_System_Key 
		   and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = tmd.client_sduk else true end-- T2.6  -- UPSIT_MIv1.0
    
--end v1.9
----SMALLPACK----
LEFT JOIN {dim_geo_location} GLO ON FTO.ORIGIN_LOCATION_SDUK = GLO.GEO_LOCATION_SDUK AND GLO.SOURCE_SYSTEM_KEY = 1024 and FTO.SOURCE_SYSTEM_KEY = GLO.SOURCE_SYSTEM_KEY
AND GLO.SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
LEFT JOIN PickUpDate pdate ON FTO.UPS_Order_Number = pdate.UPSOrderNumber 
----SMALLPACK----
-------------------T1.0----------------------------------------------------------
LEFT JOIN trans_missed_delivery_managed tmdman on tmdman.UPS_Order_Number = FTO.UPS_Order_Number  
           AND tmdman.SOURCE_SYSTEM_KEY = FTO.Source_System_Key  
		   and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = tmdman.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
-------------------T1.0---------------------------------------------------------- 
-------------------T2.5----------------------------------------------------------
LEFT JOIN trans_missed_delivery_movement tmdm on tmdm.UPS_Order_Number = FTO.UPS_Order_Number  
           AND tmdm.SOURCE_SYSTEM_KEY = FTO.Source_System_Key  
-------------------T2.5---------------------------------------------------------- 
LEFT JOIN dom_fact_order_cte DFTO ON DFTO.DOM_ORDER_NUMBER = FTO.UPS_Order_Number and FTO.Source_System_Key = 1027
--T1.1 DOM changes
---------c3.17----------
--T2.0 start

   LEFT JOIN temperature_log_At_Risk templog_atrisk 
            ON FTO.UPS_TRANSPORT_ORDER_NUMBER  = templog_atrisk.UPS_ORDER_NUMBER
            AND FTO.Source_System_Key=templog_atrisk.Source_System_Key
			and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = templog_atrisk.client_sduk else true  end-- T2.6 -- UPSIT_MIv1.0
   --T3.0 start
   --LEFT JOIN {digital_summary_transportation_callcheck} CC ON CC.STATUSDETAILTYPE = 'TemperatureTracking'
	--	--AND templog_atrisk.COMPLETE_DATE = CC.COMPLETE_DATE 
	--	AND CC.IS_LATEST_TEMPERATURE = 'Y'
	--	AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER  ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = CC.UPSOrderNumber 
	--	AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = CC.SourceSystemKey
	--	and case when templog_atrisk.Source_System_Key in (1009, 1016, 1023, 1028, 1030) then templog_atrisk.client_sduk = CC.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
 
	LEFT JOIN CALLCHECK CC ON CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER  ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = CC.UPSOrderNumber 
	AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = CC.SourceSystemKey
	--T3.0 end
--T2.0 end
----------c3.17-------------
---c3.18-----
LEFT JOIN tracking_mg_smallpack tspack
            ON FTO.UPS_ORDER_NUMBER = tspack.UPS_ORDER_NUMBER
            AND FTO.Source_System_Key=tspack.Source_System_Key
			and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = tspack.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
----c3.18----
--T2.0 start
--T8.0 start
LEFT JOIN total_charge tic ON 
                CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = tic.UPS_ORDER_NUMBER				 
                AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = tic.SOURCE_SYSTEM_KEY
                        --FTO.Source_System_Key = tic.Source_System_Key 
                        --and FTO.UPS_TRANSPORT_ORDER_NUMBER = tic.UPS_ORDER_NUMBER 
                        and tic.Charge_Level = 'CUSTOMER_INVOICE'
LEFT JOIN total_charge cg ON 
                CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = cg.UPS_ORDER_NUMBER				 
                AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = cg.SOURCE_SYSTEM_KEY
                        --FTO.Source_System_Key = cg.Source_System_Key 
                        --and FTO.UPS_TRANSPORT_ORDER_NUMBER = cg.UPS_ORDER_NUMBER 
                        and cg.Charge_Level = 'CUSTOMER_RATES'
--T8.0 end
LEFT JOIN shipitem_references sir
    ON sir.UPSORDERNUMBER = FTO.UPS_ORDER_NUMBER AND sir.SourceSystemKey = FTO.Source_System_Key --version c10.0 Dechra changes
	--and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = sir.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
LEFT JOIN (select distinct UPS_ORDER_NUMBER,SOURCE_SYSTEM_KEY   
			,client_sduk --T2.6
            from {fact_transportation_references} 
            where  REFERENCE_LEVEL = 'LoadReference_Claim' and is_deleted = 0
            AND SOURCE_SYSTEM_KEY in {source_system_key}--PS1.1
            AND REFERENCE_TYPE in ('Claim Type','Claim Amount')) DSTR ON FTO.UPS_ORDER_NUMBER = DSTR.UPS_ORDER_NUMBER
		AND FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY = DSTR.SOURCE_SYSTEM_KEY
		and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = DSTR.client_sduk else true end -- T2.6 -- UPSIT_MIv1.0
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
LEFT JOIN freight_num td on 
    td.UPS_Order_Number = FTO.UPS_ORDER_NUMBER AND td.Source_System_Key = FTO.Source_System_Key and td.client_sduk=FTO.client_sduk    --T10.0
LEFT JOIN financial_total_charge ftc
		--T8.0 start
       --T18.0 start---
       on ftc.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER  
       AND ftc.Source_System_Key = FTO.Source_System_Key
      --CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = ftc.UPS_ORDER_NUMBER				 
      --AND CASE WHEN FTO.IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = ftc.SOURCE_SYSTEM_KEY
      --T18.0 end---
      --T8.0 end
	   and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then FTO.client_sduk = ftc.client_sduk else true end-- T2.6 -- UPSIT_MIv1.0
--T2.0 end
LEFT JOIN {map_carrier_srvclevel_ccg} CCG ON (FTO.LEVEL_OF_SERVICE_CODE = CCG.ServiceLevel OR FTO.CARRIER_CODE = CCG.Carrier)  --version CH1.1
---------CH1.5 start---------------
LEFT JOIN temperature_excursion_log temp_exc_log
            ON FTO.UPS_ORDER_NUMBER = temp_exc_log.UPS_ORDER_NUMBER
            AND FTO.Source_System_Key=temp_exc_log.Source_System_Key
LEFT JOIN temp_excursion tex ON FTO.UPS_ORDER_NUMBER = tex.UPSOrderNumber
	AND FTO.SOURCE_SYSTEM_KEY = tex.SourceSystemKey
	and FTO.client_sduk = tex.client_sduk
---------CH1.5 end---------------
-------C34.0 start--------------
LEFT JOIN detailwipactivity dwa ON FTO.UPS_ORDER_NUMBER = dwa.UPSOrderNumber
   and FTO.SOURCE_SYSTEM_KEY = dwa.SourceSystemKey                          
   and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1030) then 
   FTO.client_sduk = dwa.client_sduk else true end
---------c34.0 end ----------------
--T7.0 start--
LEFT JOIN last_activity la ON FTO.UPS_ORDER_NUMBER = la.UPSOrderNumber	and FTO.client_sduk = la.client_sduk AND la.ROWNUM = 1   
--T7.0 end--
LEFT JOIN Optoro_warehouse_id optwid on FTO.OPTORO_SKU=optwid.OPTORO_SKU AND FTO.Source_System_Key=optwid.Source_System_Key --c17.0
where FTO.Source_System_Key in {source_system_key} --T2.4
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
        ##hwm changes added c36.0  -- start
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
        ##hwm changes added c36.0  -- end 

        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################
        
        # df = spark.createDataFrame([(1, get_delta(hwm,days_back,source_system_key)), (2, get_porch_view(hwm, source_system_key)), (3, get_query(hwm,days_back,'',source_system_key))])
        # df.write.mode("overwrite").option("mergeSchema", "true").saveAsTable("formatted_query")
        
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
        
        porch_view = spark.sql(get_porch_view(hwm, source_system_key))      #T21.0
        porch_view.createOrReplaceTempView("smallpack_stiched_orders")      #T21.0
        porch_view.cache()                                                  #T21.0
        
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

        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added updating is_processed flag c36.0
		    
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
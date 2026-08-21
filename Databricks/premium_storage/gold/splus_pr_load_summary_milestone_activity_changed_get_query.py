# Databricks notebook source
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 31457280)

# COMMAND ----------

# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC <br>v1.0  Load splus Transport only data -- Srijina Kongatan cw000001917</b>
# MAGIC <br>v1.1  Added Source System from Fact Order and Carried partitions from transportation -- Ankan Mukherjee CW000001750
# MAGIC <br>v1.2  Temporary workaround to add managed transport Mercurygate activities for softeon -- Sanjiv CW000003530
# MAGIC <br>T1.0  DOM changes -- Dipen GW000004439
# MAGIC <br>v2.0  SOFTEON Postsales -- Ruby
# MAGIC <br>CH1.0  Added logic to fetch Smallpack POD details -- Sanjeev Shanmugam -- CW000004049
# MAGIC <br>v3.0  Adding partition key source system key
# MAGIC <br>T2.0  MGate changes -- Dipen GW000004439
# MAGIC <br>T3.2 Adding Pickup field for Acitivity location information for Partner API project
# MAGIC <br>C1.0 Added offset column cw000001913
# MAGIC <br>C1.1 Added new fields AccountRegion,AccountType &AccountName for customer onboarding
# MAGIC <br> C1.2 Added new logic for hwm
# MAGIC <br>T4.0 Added new logic to stitch smallpack for CTP project - Sanket
# MAGIC <br>T4.1 - Changes for two pipeline approach - Sanket 

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "/Workspace/Users/cw000010903@ups.com/Databricks/premium_storage/includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "/Workspace/svs-main/ups-scs-sail/Databricks/sc360_uc/premium_storage/includes/common_udfs"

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

dbutils.widgets.text("summary_milestone_activity_override_hwm", "","")
dbutils.widgets.get("summary_milestone_activity_override_hwm")
override_hwm = getArgument("summary_milestone_activity_override_hwm").strip()
logger.debug("summary_milestone_activity_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

#start T2.2
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("hwm_reference", "","")
dbutils.widgets.get("hwm_reference")
hwm_reference = getArgument("hwm_reference").strip()
logger.debug("hwm_reference: " + hwm_reference)
#end T2.2

##hwm changes added c1.2 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c1.2 --end 

# COMMAND ----------

#T4.0
def get_semi_stitched_orders(hwm, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query = ("""
         --CREATE OR REPLACE TEMP VIEW semi_stitched_orders as
         select distinct  fo.SourceSystemKey,
            fo.UPSOrderNumber,
            fo.CLIENT_SDUK,
            fo.IS_INBOUND
            --,fo.IS_INTERNATIONAL
            --,fo.IS_MANAGED
            ,fo.TransactionTypeId as TransactionTypeId
            ,fo.TransactionTypeName
        from delta d
        inner join {digital_summary_smallpack_orch} fo 
            on fo.SourceSystemKey = d.source_system_key and fo.upsorderNumber = d.ups_order_Number
            and case when fo.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028) then fo.CLIENT_SDUK = d.CLIENT_SDUK  ELSE TRUE end  
        where fo.is_deleted = 0
    """.format(**source_tables,hwm=hwm, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)
#T4.0 end

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back, source_system_key):
#def get_delta(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =(""" --CREATE
                    --OR replace TEMP VIEW delta AS
            with cte as (     
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.CLIENT_SDUK --T2.3                                         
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
                ,CLIENT_SDUK --T2.3                                    
                FROM {fact_transportation} FTTR
                WHERE FTTR.dl_update_timestamp >= '{hwm}' 
                AND FTTR.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
                
                UNION --version 1.1
                
                SELECT FTO.source_system_key                                            
                    ,FTTR.ups_order_Number
                    ,FTO.CLIENT_SDUK --T2.3                                       
                FROM {fact_order} FTO
             LEFT JOIN {fact_transportation} FTTR ON (
			CASE 
				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN nvl(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
				ELSE FTTR.SOURCE_SYSTEM_KEY
				END = FTO.SOURCE_SYSTEM_KEY
			AND CASE 
				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN FTTR.UPS_WMS_ORDER_NUMBER
				ELSE FTTR.UPS_ORDER_NUMBER
				END = FTO.UPS_ORDER_NUMBER
			) WHERE FTO.dl_update_timestamp >= '{hwm}' 
              AND FTO.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0 
    
            --T4.0
               --union 
               --     SELECT C.SourceSystemKey source_system_key
               --         ,C.upsorderNumber ups_order_Number
               --         ,C.client_sduk 
               --     FROM {digital_summary_smallpack_orch} C
               --    WHERE C.dl_update_timestamp >= '{hwm}'
               --    AND C.SourceSystemKey in {source_system_key}     
                --T4.0 end
                
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.CLIENT_SDUK --T2.3                                  
                FROM {fact_milestone_activity} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0 
                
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

 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
#def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""
    select distinct m.Source_system_key ,m.Source_system_key as sourcesystemkey,m.CREATION_DATE_KEY
                FROM {fact_milestone_activity} m
                join delta d on m.source_system_key = d.source_system_key and m.ups_order_Number = d.ups_order_Number
                where  
(m.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  m.ACTIVITY_DATE is null end
         )
         AND m.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key)) #T2.2
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

def get_query_prod(hwm,days_back,part_key,source_system_key):#T2.2
    logger.debug("hwm: " + str(hwm))
    query =("""
WITH fact_order
AS (
	SELECT  FTO.UPS_ORDER_NUMBER
        ,FTO.CLIENT_SDUK AS CLIENT_SDUK  --T2.3 			 
		,FTO.cust_GLD_ACCOUNT_MAPPED_KEY GLD_ACCOUNT_MAPPED_KEY
		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY 
		,fto.warehosue_GLD_WAREHOUSE_MAPPED_KEY GLD_WAREHOUSE_MAPPED_KEY
		,FTO.SOURCE_SYSTEM_KEY 
		,FTO.SOURCE_SYSTEM_NAME --version 1.1
        ,FTTR.UPS_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER --T2.0 change
		,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
		--,FTO.TRANSACTION_TYPE_ID AS TransactionTypeId
        ,CASE WHEN dst.upsOrderNumber is not null THEN dst.TransactionTypeId ELSE FTO.TRANSACTION_TYPE_ID END AS TransactionTypeId --T4.0
		,FTO.IS_MANAGED
        ,fto.is_inbound
        ,fto.CARRIER_CARRIER_CODE
        ,FTO.service_SERVICE_NAME
        ,FTO.local_SERVICE_NAME
        ,FTO.local_CARRIERNAME
        ,FTO.CARRIER_CARRIER_NAME
        ,FTO.local_SERVICELEVELNAME
        ,FTO.CARRIER_LEVEL_OF_SERVICE_DESC
        ,FTO.CARRIER_LEVEL_OF_SERVICE_CODE
        ,fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER as AccountNumber   --C1.1
		,fto.is_deleted is_deleted
		,FTTR.LEVEL_OF_SERVICE_CODE                 AS 	LEVEL_OF_SERVICE_CODE
        ,FTTR.CARRIER_CODE                 			AS 	CARRIER_CODE
        ,FTO.cust_COUNTRY as AccountRegion     ---C1.1
		,FTO.cust_ACCOUNT_TYPE as AccountType ---C1.1
  		,FTO.cust_CUSTOMER_ACCOUNT_NAME as AccountName     ---C1.1
        ,case when dst.upsOrderNumber  is not null then 1 else 0 end as is_semi_orchestrated    --T4.0
        ,FTO.IS_INTERNATIONAL    --T4.0    
	FROM {fact_order} FTO
	join delta d on FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number
    AND FTO.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0  
		 LEFT JOIN {fact_transportation} FTTR ON (
			CASE 
				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN nvl(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
				ELSE FTTR.SOURCE_SYSTEM_KEY
				END = FTO.SOURCE_SYSTEM_KEY
			AND CASE 
				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN FTTR.UPS_WMS_ORDER_NUMBER
				ELSE FTTR.UPS_ORDER_NUMBER
				END = FTO.UPS_ORDER_NUMBER
			)
		left join semi_stitched_orders dst on FTO.source_system_key = dst.SourceSystemKey and FTO.ups_order_Number = dst.upsOrderNumber  --T4.0
		--and case when FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then FTO.CLIENT_SDUK = dst.CLIENT_SDUK  ELSE TRUE end  --T4.0    
	where FTO.onboarded_customer_flag = 1
	AND NOT (
	NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
	AND FTO.SOURCE_SYSTEM_KEY = 1002
    AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.0
	) 
    --QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
	)
	
,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
AS (	
SELECT /*+ HASH_AGGREGATE */ 
TBL.SOURCE_SYSTEM_KEY AS SourceSystemKey
	,TBL.SOURCE_SYSTEM_NAME AS SourceSystemName
	,TBL.GLD_ACCOUNT_MAPPED_KEY AS AccountId
	,TBL.GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
    ,TBL.CLIENT_SDUK --T2.3 							
	,TBL.UPSOrderNumber
	,TBL.UPSASNNumber
	,TBL.TRACKING_NUMBER AS TrackingNumber
	,TBL.TransactionTypeId
	,cast(null as string) AS MilestoneId
	,TM.MilestoneName AS MilestoneName
    ,TM.TransactionTypeName
	,cast(null as string) AS ActivityId
	,TBL.ActivityName AS ActivityName
	,TBL.ACTIVITY_DATE AS ActivityDate
    ,TBL.UTC_ACTIVITY_DATE AS UTC_ActivityDate --C1.0
	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_ActivityDate --C1.0
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END AS ActivityCompletionFlag
	,TBL.PLANNED_MILESTONE_DATE AS PlannedMilestoneDate
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.ACTIVITY_DATE
		END AS MilestoneDate
    ,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.UTC_ACTIVITY_DATE
		END AS UTC_MilestoneDate --C1.0
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.TZ_OFFSET_ACTIVITY_DATE
		END AS TZ_OFFSET_MilestoneDate	--C1.0
	,CASE 
		WHEN TBL.Milestone_Completion_Flag <> 'Y'
			THEN 'N'
		ELSE TBL.Milestone_Completion_Flag
		END AS MilestoneCompletionFlag
	,TM.MilestoneOrder
	,'' AS CurrentMilestoneFlag
	,TBL.SEGMENT_ID
	,TBL.ACTIVITY_NOTES
	,TBL.VENDOR_NAME
	,TBL.PROOF_OF_DELIVERY_NAME
	,TBL.CARRIER_TYPE
	,0 AS P_Flag
	,TBL.LOAD_TRACK_SDUK
	,TBL.ActivityCode
	,TBL.FTZ_STATUS
	,TBL.TIME_ZONE TimeZone
	,TBL.LOGI_NEXT_FLAG
	,TBL.PROOF_OF_DELIVERY_LOCATION
	,TBL.PROOF_OF_DELIVERY_DATE_TIME
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,TBL.CREATION_MONTH_KEY
    ,TBL.PICKUP_CITY		--T3.2
	,TBL.PICKUP_PROVINCE	--T3.2
	,TBL.PICKUP_POSTAL		--T3.2
	,TBL.PICKUP_COUNTRY		--T3.2
    ,TBL.AccountRegion  ---C1.1
    ,TBL.AccountType   --C1.1
    ,TBL.AccountName   --C1.1
    ,TBL.AccountNumber  --C1.1
    ,TBL.is_semi_orchestrated      --T4.0
FROM (
	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
		,FTO.GLD_WAREHOUSE_MAPPED_KEY
		,FTO.CLIENT_SDUK		--T2.2 					 
		,FTO.SOURCE_SYSTEM_KEY
		,FTO.SOURCE_SYSTEM_NAME
		,FTO.TransactionTypeId
		,MA.MilestoneName
		,MA.ActivityCode
		,MA.ActivityName
		,MA.Milestone_Completion_Flag
		,nvl(FTO.UPS_TRANSPORT_INBOUND_ORDER_NUMBER, FTO.UPS_ORDER_NUMBER) AS UPSOrderNumber
		,CASE 
			WHEN FTO.IS_MANAGED = 0
				THEN FTO.UPS_ORDER_NUMBER
			ELSE NULL
			END UPSASNNumber
		,FA.ACTIVITY_DATE
        ,FA.UTC_ACTIVITY_DATE --C1.0
		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
																										 
		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
		,FA.TRACKING_NUMBER
		,FA.SEGMENT_ID
		,FA.ACTIVITY_NOTES
		,FA.VENDOR_NAME
		,FA.PROOF_OF_DELIVERY_NAME
		,FA.CARRIER_TYPE
		,FA.LOAD_TRACK_SDUK
		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
		,FA.TIME_ZONE
		,FA.LOGI_NEXT_FLAG
		,FA.PROOF_OF_DELIVERY_LOCATION
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0----
		,cast(null as string) as LATITUDE --,FA.LATITUDE
		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,FA.CREATION_DATE_KEY
        ,FA.CREATION_MONTH_KEY
        ,FA.PICKUP_CITY			--T3.2
		,FA.PICKUP_PROVINCE		--T3.2
		,FA.PICKUP_POSTAL		--T3.2
		,FA.PICKUP_COUNTRY		--T3.2
        ,FTO.AccountRegion  ---C1.1
		,FTO.AccountType   ---C1.1
		,FTO.AccountName   ---C1.1
		,FTO.AccountNumber  ---C1.1
  		,FTO.is_semi_orchestrated   --T4.0
	FROM fact_order FTO
	INNER JOIN {fact_milestone_activity} FA ON FA.{part_key} FA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
        AND FA.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
        

    ----- -------------- T4.0 CLICK TO PORCH STICHING STARTS-------------------------------------------
  --   union all 
  --   SELECT
	-- 	FTO.GLD_ACCOUNT_MAPPED_KEY,  
	-- 	FTO.GLD_WAREHOUSE_MAPPED_KEY,
	-- 	FTO.CLIENT_SDUK, -- T2.2
	-- 	FTO.SOURCE_SYSTEM_KEY,
	-- 	FTO.SOURCE_SYSTEM_NAME,
	-- 	FTO.TransactionTypeId,
	-- 	--CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 143 ELSE 142 END AS TransactionTypeId,
	-- 	MA.MilestoneName,    
	-- 	MA.ActivityCode,  
	-- 	MA.ActivityName,
	-- 	MA.Milestone_Completion_Flag,
	-- 	FTO.UPS_ORDER_NUMBER AS UPSOrderNumber,
	-- 	CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER ELSE  NULL END UPSASNNumber,
	-- 	FA.ACTIVITY_DATE,  
	-- 	FA.UTC_ACTIVITY_DATE,  -- T3.3  
	-- 	FA.TZ_OFFSET_ACTIVITY_DATE,    -- T3.3
	-- 	FA.ACTIVITY_COMPLETION_FLAG,
	-- 	FA.PLANNED_MILESTONE_DATE,  
	-- 	--FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,    -- T3.3
	-- 	--FA.UTC_PLANNED_MILESTONE_DATE, -- T3.3
	-- 	FS.TRACKING_NUMBER,  
	-- 	FA.SEGMENT_ID,  
	-- 	FA.ACTIVITY_NOTES,  
	-- 	FA.VENDOR_NAME,  
	-- 	FA.PROOF_OF_DELIVERY_NAME,  
	-- 	FA.CARRIER_TYPE,
	-- 	FA.LOAD_TRACK_SDUK,
	-- 	FA.FTZ_STATUS,
	-- 	FA.TIME_ZONE,
	-- 	FA.LOGI_NEXT_FLAG,
	-- 	FA.PROOF_OF_DELIVERY_LOCATION, --UPSGLD-14945
	-- 	FA.PROOF_OF_DELIVERY_DATE_TIME, --UPSGLD-14945
	-- 	--FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,  -- T3.3
	-- 	--FA.UTC_PROOF_OF_DELIVERY_DATE_TIME, -- T3.3
	-- 	CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE,  --T3.5
	-- 	CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE,  --T3.5
	-- 	greatest(fto.is_deleted,FA.is_deleted) is_deleted
	-- 	,FA.CREATION_DATE_KEY --T2.2
	-- 	,FA.CREATION_MONTH_KEY --T2.2
	-- 	/*
	-- 	,FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER --T1.0
	-- 	,FA.SCH_PICKUP_DTM   --v3.1
	-- 	,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
	-- 	,FA.UTC_SCH_PICKUP_DTM -- T3.3
	-- 	,FA.ACT_PICKUP_DTM   --v3.1
	-- 	,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
	-- 	,FA.UTC_ACT_PICKUP_DTM  -- T3.3
	-- 	,FA.DEPARTURE_STATUS --v3.1
	-- 	,FA.SCH_DROPOFF_DTM  --v3.1
	-- 	,FA.TZ_OFFSET_SCH_DROPOFF_DTM   -- T3.3
	-- 	,FA.UTC_SCH_DROPOFF_DTM   -- T3.3
	-- 	,FA.ACT_DROPOFF_DTM  --v3.1
	-- 	,FA.TZ_OFFSET_ACT_DROPOFF_DTM-- T3.3
	-- 	,FA.UTC_ACT_DROPOFF_DTM-- T3.3
	-- 	,FA.ARRIVAL_STATUS   --v3.1
	-- 	,FA.VENDOR_SERVICE_NM--v3.1
	-- 	,FA.PICKUP_TIMEZONE_NM --v3.1
	-- 	,FA.DROPOFF_TIMEZONE_NM--v3.1
	-- 	,FA.PICKUP_LOCATION_ID --v3.1
	-- 	,FA.DROPOFF_LOCATION_ID--v3.1
	-- 	,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE --v3.1
	-- 	,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN  --v3.1
	-- 	,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
	-- 	,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER --v3.1
	-- 	,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER
	-- 	,FA.LATEST_SCAN_DATE_TIME LatestScanDateTime  --v3.1
	-- 	,FTO.TZ_OFFSET_Origin --T3.4
	-- 	,FTO.TZ_OFFSET_Destination  --T3.4
	-- 	*/
	-- 	,FA.PICKUP_CITY	--T3.2
	-- 	,FA.PICKUP_PROVINCE--T3.2
	-- 	,FA.PICKUP_POSTAL--T3.2
	-- 	,FA.PICKUP_COUNTRY--T3.2
	-- 	,FTO.AccountRegion  ---C1.1
	-- 	,FTO.AccountType   ---C1.1
	-- 	,FTO.AccountName   ---C1.1
	-- 	,FTO.AccountNumber  ---C1.1
	-- 	,FTO.is_semi_orchestrated--T4.0
  --   FROM FACT_ORDER FTO
  --   INNER JOIN {fact_shipment} fs
  --     on fs.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
  --   INNER JOIN {fact_order_standard} parcels
  --     on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
  --   INNER JOIN {fact_milestone_activity_standard} FA
  --     on parcels.UPS_ORDER_NUMBER=FA.UPS_ORDER_NUMBER AND FA.SOURCE_SYSTEM_KEY=1024
  --   left join {dim_customer_standard} c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1024    --T2.2                   
  --   LEFT JOIN {map_milestone_activity_standard} MA on FA.ACTIVITY_CODE = MA.ActivityCode AND 
  --   FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY --and 
  --   --MA.SOURCE_SYSTEM_KEY =1024
  --   where FA.SOURCE_SYSTEM_KEY = 1024 AND FTO.SOURCE_SYSTEM_KEY not in (1024,1011)  AND FTO.is_semi_orchestrated  = 1
  --   and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - 90 and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + 90
  --   or
  --   FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
  --  -- and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in ((1009), 1016, 1023, 1028)  THEN  FTO.GLD_ACCOUNT_MAPPED_KEY = c.--GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   -- T2.2
    
  --   ----- -------------- T4.1 CLICK TO PORCH STICHING ENDS-------------------------------------------    
    
	
	UNION ALL
	
	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
		,FTO.GLD_WAREHOUSE_MAPPED_KEY
		,FTO.CLIENT_SDUK		--T2.2				 
		,FTO.SOURCE_SYSTEM_KEY
		,FTO.SOURCE_SYSTEM_NAME
		,FTO.TransactionTypeId
		,MA.MilestoneName
		,MA.ActivityCode
		,MA.ActivityName
		,MA.Milestone_Completion_Flag
		,FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
		,CASE 
			WHEN FTO.IS_MANAGED = 0
				THEN FTO.UPS_ORDER_NUMBER
			ELSE NULL
			END UPSASNNumber
		,FA.ACTIVITY_DATE
        ,FA.UTC_ACTIVITY_DATE 	--C1.0
		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
																										 
		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
		,FA.TRACKING_NUMBER
		,FA.SEGMENT_ID
		,FA.ACTIVITY_NOTES
		,FA.VENDOR_NAME
		,FA.PROOF_OF_DELIVERY_NAME
		,FA.CARRIER_TYPE
		,FA.LOAD_TRACK_SDUK
		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
		,FA.TIME_ZONE
		,FA.LOGI_NEXT_FLAG
		,FA.PROOF_OF_DELIVERY_LOCATION
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0---- 
		--,FA.PROOF_OF_DELIVERY_DATE_TIME
		,cast(null as string) as LATITUDE --,FA.LATITUDE
		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,fa.CREATION_DATE_KEY
        ,fa.CREATION_MONTH_KEY
        ,FA.PICKUP_CITY			--T3.2
		,FA.PICKUP_PROVINCE		--T3.2
		,FA.PICKUP_POSTAL		--T3.2
		,FA.PICKUP_COUNTRY		--T3.2
        ,FTO.AccountRegion  ---C1.1
		,FTO.AccountType   ---C1.1
		,FTO.AccountName   ---C1.1
		,FTO.AccountNumber  ---C1.1
  		,FTO.is_semi_orchestrated  --T4.0
	FROM fact_order FTO
	INNER JOIN {fact_milestone_activity} FA ON FA.{part_key} FA.UPS_ORDER_NUMBER = FTO.UPS_TRANSPORT_ORDER_NUMBER
        AND FA.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY 
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
	) TBL
LEFT JOIN {map_transactiontype_milestone} TM ON TBL.TransactionTypeId = TM.TransactionTypeId
	AND TBL.MilestoneName = TM.MilestoneName
GROUP BY TBL.SOURCE_SYSTEM_KEY
	,TBL.SOURCE_SYSTEM_NAME
	,TBL.GLD_ACCOUNT_MAPPED_KEY
	,TBL.GLD_WAREHOUSE_MAPPED_KEY
	,TBL.CLIENT_SDUK -- T2.2 	 
	,TBL.UPSOrderNumber
	,TBL.UPSASNNumber
	,TBL.TRACKING_NUMBER
	,TBL.TransactionTypeId
	,TM.MilestoneName
    ,TM.TransactionTypeName
	,TBL.ActivityName
	,TBL.ACTIVITY_DATE
    ,TBL.UTC_ACTIVITY_DATE	--C1.0
 	,TBL.TZ_OFFSET_ACTIVITY_DATE	--C1.0
    ,TBL.Milestone_Completion_Flag	--C1.0
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END
	,TBL.PLANNED_MILESTONE_DATE
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN ACTIVITY_DATE
		END
	,CASE 
		WHEN TBL.Milestone_Completion_Flag <> 'Y'
			THEN 'N'
		ELSE TBL.Milestone_Completion_Flag
		END
	,TM.MilestoneOrder
	,TBL.SEGMENT_ID
	,TBL.ACTIVITY_NOTES
	,TBL.VENDOR_NAME
	,TBL.PROOF_OF_DELIVERY_NAME
	,TBL.CARRIER_TYPE
	,TBL.LOAD_TRACK_SDUK
	,TBL.ActivityCode
	,TBL.FTZ_STATUS
	,TBL.TIME_ZONE
	,TBL.LOGI_NEXT_FLAG
	,TBL.PROOF_OF_DELIVERY_LOCATION
	,TBL.PROOF_OF_DELIVERY_DATE_TIME
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,TBL.CREATION_MONTH_KEY
    ,TBL.PICKUP_CITY		--T3.2
	,TBL.PICKUP_PROVINCE	--T3.2
	,TBL.PICKUP_POSTAL		--T3.2
	,TBL.PICKUP_COUNTRY		--T3.2
    ,TBL.AccountRegion  ---C1.1
    ,TBL.AccountType   ---C1.1
    ,TBL.AccountName   ---C1.1
    ,TBL.AccountNumber  ---C1.1
    ,TBL.is_semi_orchestrated    --T4.0
)

,MAX_Milestone_tv
AS
(
SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MAX(MilestoneOrder) AS MilestoneOrder          
FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG   
where ActivityDate is not null and ActivityDate >=current_date - 90
and is_semi_orchestrated = 0   --T4.0
GROUP BY UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK

--union  --T4.0
--select UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MaxMilestoneOrder  
--from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
--where MilestoneOrder is not null and ActivityDate is not null and ActivityDate >=current_date - 90
--and is_semi_orchestrated = 1
--group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
--qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1

)

,Current_MAX_Milestone as
(
SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,MIN(UTC_ActivityDate) AS UTC_ActivityDate,MAX(MilestoneOrder) AS MilestoneOrder      
FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG         
WHERE MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
and is_semi_orchestrated = 0  --T4.0
GROUP BY UPSOrderNumber, SourceSystemKey, AccountId ,CLIENT_SDUK   

--union  --T4.0
--select UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,
--MIN(UTC_ActivityDate) AS UTC_ActivityDate  
--,MAX(MilestoneOrder) AS MaxMilestoneOrder   
--from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
--where MilestoneOrder is not null and MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
--and is_semi_orchestrated = 1
--group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
--qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1
),
Current_Milestone as
(    
SELECT    
NVL(CMA.UPSOrderNumber,MM.UPSOrderNumber) UPSOrderNumber, MM.SourceSystemKey,MM.AccountId,  MM.CLIENT_SDUK, 
ActivityDate,  
CASE WHEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder) = MM.MilestoneOrder   
	 THEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder)   
	 ELSE CMA.MilestoneOrder+1 END MilestoneOrder        
FROM MAX_Milestone_tv MM       
LEFT JOIN Current_MAX_Milestone CMA      
ON MM.UPSOrderNumber = CMA.UPSOrderNumber AND MM.SourceSystemKey = CMA.SourceSystemKey AND MM.AccountId = CMA.AccountId   ) 

,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1
AS 
(
select SO.SourceSystemKey
        ,SO.SourceSystemName
        ,SO.AccountId
		,SO.CLIENT_SDUK 	
        ,SO.FacilityId
        ,SO.UPSOrderNumber
        ,SO.UPSASNNumber
        ,SO.TrackingNumber
        ,SO.TransactionTypeId
        ,SO.MilestoneId
        ,SO.TransactionTypeName
        ,SO.MilestoneName
        ,SO.ActivityId
        ,SO.ActivityName
        --,SO.ACTIVITY_STATUS
        ,SO.ActivityDate
        ,SO.UTC_ActivityDate	--C1.0
        ,SO.TZ_OFFSET_ActivityDate	--C1.0
        ,SO.ActivityCompletionFlag
        ,SO.PlannedMilestoneDate
        ,SO.MilestoneDate
        ,SO.UTC_MilestoneDate	--C1.0
        ,SO.TZ_OFFSET_MilestoneDate	--C1.0
        ,SO.MilestoneCompletionFlag
        ,SO.MilestoneOrder
        ,case WHEN CM.UPSOrderNumber is not null THEN 'Y' END as CurrentMilestoneFlag
        ,SO.SEGMENT_ID
        ,SO.ACTIVITY_NOTES
        ,SO.VENDOR_NAME
        ,SO.PROOF_OF_DELIVERY_NAME
        ,SO.CARRIER_TYPE
        ,SO.P_Flag
        ,SO.LOAD_TRACK_SDUK
        ,SO.ActivityCode
        ,SO.FTZ_STATUS
        ,SO.TimeZone
        ,SO.LOGI_NEXT_FLAG
        ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
        ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
        ,SO.LATITUDE --UPSGLD-14945
        ,SO.LONGITUDE --UPSGLD-14945
        ,SO.is_deleted
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.PICKUP_CITY			--T3.2
		,SO.PICKUP_PROVINCE		--T3.2
		,SO.PICKUP_POSTAL		--T3.2
		,SO.PICKUP_COUNTRY		--T3.2
        ,SO.AccountRegion  ---C1.1
		,SO.AccountType   ---C1.1
		,SO.AccountName   ---C1.1
		,SO.AccountNumber  ---C1.1
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG SO        
        LEFT JOIN Current_Milestone CM      
            ON SO.UPSOrderNumber = CM.UPSOrderNumber    
            AND SO.MilestoneOrder = CM.MilestoneOrder
            AND SO.SourceSystemKey = CM.SourceSystemKey
            AND SO.AccountId = CM.AccountId
			 ) --T2.2 
,exclude_temp 
as
( 
SELECT distinct UPSOrderNumber,SourceSystemKey, AccountId,CLIENT_SDUK
  FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 
  WHERE  CurrentMilestoneFlag = 'Y' and ActivityDate is null
)
, carrier
as
(
select
  fto.Ups_Order_Number UPSOrderNumber,
  fto.Source_System_Key SourceSystemKey,
  fto.is_inbound,
  FTO.CLIENT_SDUK, -- T2.2  							
  max(fto.DP_SERVICELINE_KEY) as DP_SERVICELINE_KEY,
  array_sort(collect_set(
    named_struct(
      'carrierCode',
																									   
      fto.CARRIER_CARRIER_CODE,
      'CarrierName',
      CASE
																									
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN FTO.local_CARRIERNAME
        ELSE FTO.CARRIER_CARRIER_NAME
      END,
      'shipmentServiceLevel',CASE
																																							 
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
          '-',
          RIGHT(FTO.local_SERVICELEVELNAME, 7),
          FTO.service_SERVICE_NAME
        )
        ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
      END,
      'shipmentServiceLevelCode',
      CASE
																																							 
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
          '-',
          RIGHT(FTO.local_SERVICELEVELNAME, 7),
          FTO.service_SERVICE_NAME
        )
        ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
      END,
      'Account_number',
       fto.AccountNumber  ---C1.1
    )
  )) AS CarrierServiceDetails
from
  fact_order fto
group by
  fto.UPS_Order_Number,
  fto.Source_System_Key,
  fto.is_inbound,
  fto.CLIENT_SDUK	 
)
 select 
     md5(concat_ws(',',SO.SourceSystemKey,SO.UPSOrderNumber,SO.TransactionTypeId,SO.LOAD_TRACK_SDUK,SO.CLIENT_SDUK)) AS id
         ,SO.UPSOrderNumber as UpsOrderNumber
         ,SO.SourceSystemKey
         ,SO.SourceSystemName
        ,ca.is_inbound
        ,ca.DP_SERVICELINE_KEY
        ,SO.AccountId
        ,SO.FacilityId
        ,SO.MilestoneOrder
        ,SO.MilestoneName
        ,SO.MilestoneCompletionFlag
        ,date_format(SO.MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') MilestoneDate
        ,date_format(SO.UTC_MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_MilestoneDate --C1.0
        ,SO.TZ_OFFSET_MilestoneDate TZ_OFFSET_MilestoneDate	--C1.0
        ,SO.ActivityCode
        ,SO.ActivityName
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') ActivityDate
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_ActivityDate --C1.0
        ,SO.TZ_OFFSET_ActivityDate TZ_OFFSET_ActivityDate		--C1.0
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd') ActivityDateShort
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd') UTC_ActivityDateShort	--C1.0
        ,SO.TZ_OFFSET_ActivityDate TZ_OFFSET_ActivityDateShort		--C1.0
        ,SO.ACTIVITY_NOTES
        ,SO.ActivityCompletionFlag
        ,SO.CARRIER_TYPE
        ,SO.FTZ_STATUS as FTZStatus
        ,SO.LOGI_NEXT_FLAG
        ,SO.PROOF_OF_DELIVERY_NAME
        ,date_format(SO.PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') PlannedMilestoneDate
        ,SO.SEGMENT_ID
        ,SO.TimeZone
        ,SO.TrackingNumber
        ,SO.UPSASNNumber
        ,SO.VENDOR_NAME
        ,SO.TransactionTypeId
        ,SO.TransactionTypeName
        ,SO.LOAD_TRACK_SDUK
        ,ca.CarrierServiceDetails
        ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
        ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
        ,SO.LATITUDE --UPSGLD-14945
        ,SO.LONGITUDE --UPSGLD-14945
        -----cosmos columns ends here---------------------
        ,cast(null as string) Source_Activity_Code
        ,cast(null as string) Source_Activity_Name
        ,SO.MilestoneId
        ,SO.ActivityId
        ,case WHEN (EX.UPSOrderNumber is null and MM.UPSOrderNumber is not null) THEN 'Y' 
              ELSE SO.CurrentMilestoneFlag 
         END as CurrentMilestoneFlag
        ,SO.P_Flag
        ,case when SO.ActivityDate is null then 1 else so.is_deleted end as is_deleted
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.PICKUP_CITY			--T3.2
		,SO.PICKUP_PROVINCE		--T3.2
		,SO.PICKUP_POSTAL		--T3.2
		,SO.PICKUP_COUNTRY		--T3.2
        ,SO.AccountRegion  ---C1.1
		,SO.AccountType   ---C1.1
		,SO.AccountName   ---C1.1
		,SO.AccountNumber  ---C1.1
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 SO
        LEFT JOIN exclude_temp EX
            ON (  SO.UPSOrderNumber = EX.UPSOrderNumber    
                 AND SO.SourceSystemKey = EX.SourceSystemKey
                 AND SO.AccountId = EX.AccountId
                 ) -- T2.2
        LEFT JOIN MAX_Milestone_tv MM      
            ON
          ( SO.UPSOrderNumber = MM.UPSOrderNumber    
            AND SO.MilestoneOrder = MM.MilestoneOrder
            AND SO.SourceSystemKey = MM.SourceSystemKey
            AND SO.AccountId = MM.AccountId
           ) 
         left join carrier ca
         ON so.UPSOrderNumber = ca.UPSOrderNumber 
  AND so.SourceSystemKey = ca.SourceSystemKey
									  
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key)) #T2.2
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query_old(hwm,days_back,part_key,source_system_key):#T2.2
    logger.debug("hwm: " + str(hwm))
    query =("""
WITH fact_order
AS (
	SELECT  FTO.UPS_ORDER_NUMBER
        ,FTO.CLIENT_SDUK AS CLIENT_SDUK  --T2.3 			 
		,FTO.cust_GLD_ACCOUNT_MAPPED_KEY GLD_ACCOUNT_MAPPED_KEY
		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY 
		,fto.warehosue_GLD_WAREHOUSE_MAPPED_KEY GLD_WAREHOUSE_MAPPED_KEY
		,FTO.SOURCE_SYSTEM_KEY 
		,FTO.SOURCE_SYSTEM_NAME --version 1.1
        ,FTTR.UPS_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER --T2.0 change
		,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
		--,FTO.TRANSACTION_TYPE_ID AS TransactionTypeId
        ,CASE WHEN dst.upsOrderNumber is not null THEN dst.TransactionTypeId ELSE FTO.TRANSACTION_TYPE_ID END AS TransactionTypeId --T4.0
		,FTO.IS_MANAGED
        ,fto.is_inbound
        ,fto.CARRIER_CARRIER_CODE
        ,FTO.service_SERVICE_NAME
        ,FTO.local_SERVICE_NAME
        ,FTO.local_CARRIERNAME
        ,FTO.CARRIER_CARRIER_NAME
        ,FTO.local_SERVICELEVELNAME
        ,FTO.CARRIER_LEVEL_OF_SERVICE_DESC
        ,FTO.CARRIER_LEVEL_OF_SERVICE_CODE
        ,fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER as AccountNumber   --C1.1
		,fto.is_deleted is_deleted
		,FTTR.LEVEL_OF_SERVICE_CODE                 AS 	LEVEL_OF_SERVICE_CODE
        ,FTTR.CARRIER_CODE                 			AS 	CARRIER_CODE
        ,FTO.cust_COUNTRY as AccountRegion     ---C1.1
		,FTO.cust_ACCOUNT_TYPE as AccountType ---C1.1
  		,FTO.cust_CUSTOMER_ACCOUNT_NAME as AccountName     ---C1.1
        ,case when dst.upsOrderNumber  is not null then 1 else 0 end as is_semi_orchestrated    --T4.0
        ,FTO.IS_INTERNATIONAL    --T4.0    
	FROM {fact_order} FTO
	join delta d on FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number
    AND FTO.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0  
		 LEFT JOIN {fact_transportation} FTTR ON (
			CASE 
				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN nvl(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
				ELSE FTTR.SOURCE_SYSTEM_KEY
				END = FTO.SOURCE_SYSTEM_KEY
			AND CASE 
				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN FTTR.UPS_WMS_ORDER_NUMBER
				ELSE FTTR.UPS_ORDER_NUMBER
				END = FTO.UPS_ORDER_NUMBER
			)
		left join semi_stitched_orders dst on FTO.source_system_key = dst.SourceSystemKey and FTO.ups_order_Number = dst.upsOrderNumber  --T4.0
		--and case when FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then FTO.CLIENT_SDUK = dst.CLIENT_SDUK  ELSE TRUE end  --T4.0    
	where FTO.onboarded_customer_flag = 1
	AND NOT (
	NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
	AND FTO.SOURCE_SYSTEM_KEY = 1002
    AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.0
	) 
    --QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
	)
	
,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
AS (	
SELECT TBL.SOURCE_SYSTEM_KEY AS SourceSystemKey
	,TBL.SOURCE_SYSTEM_NAME AS SourceSystemName
	,TBL.GLD_ACCOUNT_MAPPED_KEY AS AccountId
	,TBL.GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
    ,TBL.CLIENT_SDUK --T2.3 							
	,TBL.UPSOrderNumber
	,TBL.UPSASNNumber
	,TBL.TRACKING_NUMBER AS TrackingNumber
	,TBL.TransactionTypeId
	,cast(null as string) AS MilestoneId
	,TM.MilestoneName AS MilestoneName
    ,TM.TransactionTypeName
	,cast(null as string) AS ActivityId
	,TBL.ActivityName AS ActivityName
	,TBL.ACTIVITY_DATE AS ActivityDate
    ,TBL.UTC_ACTIVITY_DATE AS UTC_ActivityDate --C1.0
	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_ActivityDate --C1.0
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END AS ActivityCompletionFlag
	,TBL.PLANNED_MILESTONE_DATE AS PlannedMilestoneDate
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.ACTIVITY_DATE
		END AS MilestoneDate
    ,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.UTC_ACTIVITY_DATE
		END AS UTC_MilestoneDate --C1.0
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.TZ_OFFSET_ACTIVITY_DATE
		END AS TZ_OFFSET_MilestoneDate	--C1.0
	,CASE 
		WHEN TBL.Milestone_Completion_Flag <> 'Y'
			THEN 'N'
		ELSE TBL.Milestone_Completion_Flag
		END AS MilestoneCompletionFlag
	,TM.MilestoneOrder
	,'' AS CurrentMilestoneFlag
	,TBL.SEGMENT_ID
	,TBL.ACTIVITY_NOTES
	,TBL.VENDOR_NAME
	,TBL.PROOF_OF_DELIVERY_NAME
	,TBL.CARRIER_TYPE
	,0 AS P_Flag
	,TBL.LOAD_TRACK_SDUK
	,TBL.ActivityCode
	,TBL.FTZ_STATUS
	,TBL.TIME_ZONE TimeZone
	,TBL.LOGI_NEXT_FLAG
	,TBL.PROOF_OF_DELIVERY_LOCATION
	,TBL.PROOF_OF_DELIVERY_DATE_TIME
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,TBL.CREATION_MONTH_KEY
    ,TBL.PICKUP_CITY		--T3.2
	,TBL.PICKUP_PROVINCE	--T3.2
	,TBL.PICKUP_POSTAL		--T3.2
	,TBL.PICKUP_COUNTRY		--T3.2
    ,TBL.AccountRegion  ---C1.1
    ,TBL.AccountType   --C1.1
    ,TBL.AccountName   --C1.1
    ,TBL.AccountNumber  --C1.1
    ,TBL.is_semi_orchestrated      --T4.0
FROM (
		select * from 
  	(select *, row_number() over(partition by SOURCE_SYSTEM_KEY
	,SOURCE_SYSTEM_NAME
	,GLD_ACCOUNT_MAPPED_KEY
	,GLD_WAREHOUSE_MAPPED_KEY
	,CLIENT_SDUK 
	,UPSOrderNumber
	,UPSASNNumber
	,TRACKING_NUMBER
	,TransactionTypeId
	,ActivityName
	,ACTIVITY_DATE
    ,UTC_ACTIVITY_DATE
 	,TZ_OFFSET_ACTIVITY_DATE
    ,Milestone_Completion_Flag
	,SEGMENT_ID
	,ACTIVITY_NOTES
	,VENDOR_NAME
	,PROOF_OF_DELIVERY_NAME
	,CARRIER_TYPE
	,LOAD_TRACK_SDUK
	,ActivityCode
	,FTZ_STATUS
	,TIME_ZONE
	,LOGI_NEXT_FLAG
	,PROOF_OF_DELIVERY_LOCATION
	,PROOF_OF_DELIVERY_DATE_TIME
	,LATITUDE
	,LONGITUDE
    ,is_deleted
    ,CREATION_DATE_KEY
    ,CREATION_MONTH_KEY
    ,PICKUP_CITY
	,PICKUP_PROVINCE
	,PICKUP_POSTAL
	,PICKUP_COUNTRY
    ,AccountRegion
    ,AccountType
    ,AccountName 
    ,AccountNumber
    ,is_semi_orchestrated
    ORDER BY (SELECT NULL)) as rn
 from
	(
	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
		,FTO.GLD_WAREHOUSE_MAPPED_KEY
		,FTO.CLIENT_SDUK		--T2.2 					 
		,FTO.SOURCE_SYSTEM_KEY
		,FTO.SOURCE_SYSTEM_NAME
		,FTO.TransactionTypeId
		,MA.MilestoneName
		,MA.ActivityCode
		,MA.ActivityName
		,MA.Milestone_Completion_Flag
		,nvl(FTO.UPS_TRANSPORT_INBOUND_ORDER_NUMBER, FTO.UPS_ORDER_NUMBER) AS UPSOrderNumber
		,CASE 
			WHEN FTO.IS_MANAGED = 0
				THEN FTO.UPS_ORDER_NUMBER
			ELSE NULL
			END UPSASNNumber
		,FA.ACTIVITY_DATE
        ,FA.UTC_ACTIVITY_DATE --C1.0
		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
																										 
		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
		,FA.TRACKING_NUMBER
		,FA.SEGMENT_ID
		,FA.ACTIVITY_NOTES
		,FA.VENDOR_NAME
		,FA.PROOF_OF_DELIVERY_NAME
		,FA.CARRIER_TYPE
		,FA.LOAD_TRACK_SDUK
		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
		,FA.TIME_ZONE
		,FA.LOGI_NEXT_FLAG
		,FA.PROOF_OF_DELIVERY_LOCATION
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0----
		,cast(null as string) as LATITUDE --,FA.LATITUDE
		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,FA.CREATION_DATE_KEY
        ,FA.CREATION_MONTH_KEY
        ,FA.PICKUP_CITY			--T3.2
		,FA.PICKUP_PROVINCE		--T3.2
		,FA.PICKUP_POSTAL		--T3.2
		,FA.PICKUP_COUNTRY		--T3.2
        ,FTO.AccountRegion  ---C1.1
		,FTO.AccountType   ---C1.1
		,FTO.AccountName   ---C1.1
		,FTO.AccountNumber  ---C1.1
  		,FTO.is_semi_orchestrated   --T4.0
	FROM fact_order FTO
	INNER JOIN {fact_milestone_activity} FA ON FA.{part_key} FA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
        AND FA.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
        

    ----- -------------- T4.0 CLICK TO PORCH STICHING STARTS-------------------------------------------
  --   union all 
  --   SELECT
	-- 	FTO.GLD_ACCOUNT_MAPPED_KEY,  
	-- 	FTO.GLD_WAREHOUSE_MAPPED_KEY,
	-- 	FTO.CLIENT_SDUK, -- T2.2
	-- 	FTO.SOURCE_SYSTEM_KEY,
	-- 	FTO.SOURCE_SYSTEM_NAME,
	-- 	FTO.TransactionTypeId,
	-- 	--CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 143 ELSE 142 END AS TransactionTypeId,
	-- 	MA.MilestoneName,    
	-- 	MA.ActivityCode,  
	-- 	MA.ActivityName,
	-- 	MA.Milestone_Completion_Flag,
	-- 	FTO.UPS_ORDER_NUMBER AS UPSOrderNumber,
	-- 	CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER ELSE  NULL END UPSASNNumber,
	-- 	FA.ACTIVITY_DATE,  
	-- 	FA.UTC_ACTIVITY_DATE,  -- T3.3  
	-- 	FA.TZ_OFFSET_ACTIVITY_DATE,    -- T3.3
	-- 	FA.ACTIVITY_COMPLETION_FLAG,
	-- 	FA.PLANNED_MILESTONE_DATE,  
	-- 	--FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,    -- T3.3
	-- 	--FA.UTC_PLANNED_MILESTONE_DATE, -- T3.3
	-- 	FS.TRACKING_NUMBER,  
	-- 	FA.SEGMENT_ID,  
	-- 	FA.ACTIVITY_NOTES,  
	-- 	FA.VENDOR_NAME,  
	-- 	FA.PROOF_OF_DELIVERY_NAME,  
	-- 	FA.CARRIER_TYPE,
	-- 	FA.LOAD_TRACK_SDUK,
	-- 	FA.FTZ_STATUS,
	-- 	FA.TIME_ZONE,
	-- 	FA.LOGI_NEXT_FLAG,
	-- 	FA.PROOF_OF_DELIVERY_LOCATION, --UPSGLD-14945
	-- 	FA.PROOF_OF_DELIVERY_DATE_TIME, --UPSGLD-14945
	-- 	--FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,  -- T3.3
	-- 	--FA.UTC_PROOF_OF_DELIVERY_DATE_TIME, -- T3.3
	-- 	CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE,  --T3.5
	-- 	CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE,  --T3.5
	-- 	greatest(fto.is_deleted,FA.is_deleted) is_deleted
	-- 	,FA.CREATION_DATE_KEY --T2.2
	-- 	,FA.CREATION_MONTH_KEY --T2.2
	-- 	/*
	-- 	,FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER --T1.0
	-- 	,FA.SCH_PICKUP_DTM   --v3.1
	-- 	,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
	-- 	,FA.UTC_SCH_PICKUP_DTM -- T3.3
	-- 	,FA.ACT_PICKUP_DTM   --v3.1
	-- 	,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
	-- 	,FA.UTC_ACT_PICKUP_DTM  -- T3.3
	-- 	,FA.DEPARTURE_STATUS --v3.1
	-- 	,FA.SCH_DROPOFF_DTM  --v3.1
	-- 	,FA.TZ_OFFSET_SCH_DROPOFF_DTM   -- T3.3
	-- 	,FA.UTC_SCH_DROPOFF_DTM   -- T3.3
	-- 	,FA.ACT_DROPOFF_DTM  --v3.1
	-- 	,FA.TZ_OFFSET_ACT_DROPOFF_DTM-- T3.3
	-- 	,FA.UTC_ACT_DROPOFF_DTM-- T3.3
	-- 	,FA.ARRIVAL_STATUS   --v3.1
	-- 	,FA.VENDOR_SERVICE_NM--v3.1
	-- 	,FA.PICKUP_TIMEZONE_NM --v3.1
	-- 	,FA.DROPOFF_TIMEZONE_NM--v3.1
	-- 	,FA.PICKUP_LOCATION_ID --v3.1
	-- 	,FA.DROPOFF_LOCATION_ID--v3.1
	-- 	,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE --v3.1
	-- 	,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN  --v3.1
	-- 	,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
	-- 	,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER --v3.1
	-- 	,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER
	-- 	,FA.LATEST_SCAN_DATE_TIME LatestScanDateTime  --v3.1
	-- 	,FTO.TZ_OFFSET_Origin --T3.4
	-- 	,FTO.TZ_OFFSET_Destination  --T3.4
	-- 	*/
	-- 	,FA.PICKUP_CITY	--T3.2
	-- 	,FA.PICKUP_PROVINCE--T3.2
	-- 	,FA.PICKUP_POSTAL--T3.2
	-- 	,FA.PICKUP_COUNTRY--T3.2
	-- 	,FTO.AccountRegion  ---C1.1
	-- 	,FTO.AccountType   ---C1.1
	-- 	,FTO.AccountName   ---C1.1
	-- 	,FTO.AccountNumber  ---C1.1
	-- 	,FTO.is_semi_orchestrated--T4.0
  --   FROM FACT_ORDER FTO
  --   INNER JOIN {fact_shipment} fs
  --     on fs.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
  --   INNER JOIN {fact_order_standard} parcels
  --     on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
  --   INNER JOIN {fact_milestone_activity_standard} FA
  --     on parcels.UPS_ORDER_NUMBER=FA.UPS_ORDER_NUMBER AND FA.SOURCE_SYSTEM_KEY=1024
  --   left join {dim_customer_standard} c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1024    --T2.2                   
  --   LEFT JOIN {map_milestone_activity_standard} MA on FA.ACTIVITY_CODE = MA.ActivityCode AND 
  --   FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY --and 
  --   --MA.SOURCE_SYSTEM_KEY =1024
  --   where FA.SOURCE_SYSTEM_KEY = 1024 AND FTO.SOURCE_SYSTEM_KEY not in (1024,1011)  AND FTO.is_semi_orchestrated  = 1
  --   and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - 90 and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + 90
  --   or
  --   FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
  --  -- and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in ((1009), 1016, 1023, 1028)  THEN  FTO.GLD_ACCOUNT_MAPPED_KEY = c.--GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   -- T2.2
    
  --   ----- -------------- T4.1 CLICK TO PORCH STICHING ENDS-------------------------------------------    
    
	
	UNION ALL
	
	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
		,FTO.GLD_WAREHOUSE_MAPPED_KEY
		,FTO.CLIENT_SDUK		--T2.2				 
		,FTO.SOURCE_SYSTEM_KEY
		,FTO.SOURCE_SYSTEM_NAME
		,FTO.TransactionTypeId
		,MA.MilestoneName
		,MA.ActivityCode
		,MA.ActivityName
		,MA.Milestone_Completion_Flag
		,FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
		,CASE 
			WHEN FTO.IS_MANAGED = 0
				THEN FTO.UPS_ORDER_NUMBER
			ELSE NULL
			END UPSASNNumber
		,FA.ACTIVITY_DATE
        ,FA.UTC_ACTIVITY_DATE 	--C1.0
		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
																										 
		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
		,FA.TRACKING_NUMBER
		,FA.SEGMENT_ID
		,FA.ACTIVITY_NOTES
		,FA.VENDOR_NAME
		,FA.PROOF_OF_DELIVERY_NAME
		,FA.CARRIER_TYPE
		,FA.LOAD_TRACK_SDUK
		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
		,FA.TIME_ZONE
		,FA.LOGI_NEXT_FLAG
		,FA.PROOF_OF_DELIVERY_LOCATION
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0---- 
		--,FA.PROOF_OF_DELIVERY_DATE_TIME
		,cast(null as string) as LATITUDE --,FA.LATITUDE
		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,fa.CREATION_DATE_KEY
        ,fa.CREATION_MONTH_KEY
        ,FA.PICKUP_CITY			--T3.2
		,FA.PICKUP_PROVINCE		--T3.2
		,FA.PICKUP_POSTAL		--T3.2
		,FA.PICKUP_COUNTRY		--T3.2
        ,FTO.AccountRegion  ---C1.1
		,FTO.AccountType   ---C1.1
		,FTO.AccountName   ---C1.1
		,FTO.AccountNumber  ---C1.1
  		,FTO.is_semi_orchestrated  --T4.0
	FROM fact_order FTO
	INNER JOIN {fact_milestone_activity} FA ON FA.{part_key} FA.UPS_ORDER_NUMBER = FTO.UPS_TRANSPORT_ORDER_NUMBER
        AND FA.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY 
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
			)
  	) as temp
		where rn = 1
	) TBL
LEFT JOIN {map_transactiontype_milestone} TM ON TBL.TransactionTypeId = TM.TransactionTypeId
	AND TBL.MilestoneName = TM.MilestoneName
-- GROUP BY TBL.SOURCE_SYSTEM_KEY
-- 	,TBL.SOURCE_SYSTEM_NAME
-- 	,TBL.GLD_ACCOUNT_MAPPED_KEY
-- 	,TBL.GLD_WAREHOUSE_MAPPED_KEY
-- 	,TBL.CLIENT_SDUK -- T2.2 	 
-- 	,TBL.UPSOrderNumber
-- 	,TBL.UPSASNNumber
-- 	,TBL.TRACKING_NUMBER
-- 	,TBL.TransactionTypeId
-- 	,TM.MilestoneName
--     ,TM.TransactionTypeName
-- 	,TBL.ActivityName
-- 	,TBL.ACTIVITY_DATE
--     ,TBL.UTC_ACTIVITY_DATE	--C1.0
--  	,TBL.TZ_OFFSET_ACTIVITY_DATE	--C1.0
--     ,TBL.Milestone_Completion_Flag	--C1.0
-- 	,CASE 
-- 		WHEN TBL.ACTIVITY_DATE IS NULL
-- 			THEN 'N'
-- 		ELSE 'Y'
-- 		END
-- 	,TBL.PLANNED_MILESTONE_DATE
-- 	,CASE 
-- 		WHEN TBL.Milestone_Completion_Flag = 'Y'
-- 			THEN ACTIVITY_DATE
-- 		END
-- 	,CASE 
-- 		WHEN TBL.Milestone_Completion_Flag <> 'Y'
-- 			THEN 'N'
-- 		ELSE TBL.Milestone_Completion_Flag
-- 		END
-- 	,TM.MilestoneOrder
-- 	,TBL.SEGMENT_ID
-- 	,TBL.ACTIVITY_NOTES
-- 	,TBL.VENDOR_NAME
-- 	,TBL.PROOF_OF_DELIVERY_NAME
-- 	,TBL.CARRIER_TYPE
-- 	,TBL.LOAD_TRACK_SDUK
-- 	,TBL.ActivityCode
-- 	,TBL.FTZ_STATUS
-- 	,TBL.TIME_ZONE
-- 	,TBL.LOGI_NEXT_FLAG
-- 	,TBL.PROOF_OF_DELIVERY_LOCATION
-- 	,TBL.PROOF_OF_DELIVERY_DATE_TIME
-- 	,TBL.LATITUDE
-- 	,TBL.LONGITUDE
--     ,TBL.is_deleted
--     ,TBL.CREATION_DATE_KEY
--     ,TBL.CREATION_MONTH_KEY
--     ,TBL.PICKUP_CITY		--T3.2
-- 	,TBL.PICKUP_PROVINCE	--T3.2
-- 	,TBL.PICKUP_POSTAL		--T3.2
-- 	,TBL.PICKUP_COUNTRY		--T3.2
--     ,TBL.AccountRegion  ---C1.1
--     ,TBL.AccountType   ---C1.1
--     ,TBL.AccountName   ---C1.1
--     ,TBL.AccountNumber  ---C1.1
--     ,TBL.is_semi_orchestrated    --T4.0
)

,MAX_Milestone_tv
AS
(
SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MAX(MilestoneOrder) AS MilestoneOrder          
FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG   
where ActivityDate is not null and ActivityDate >=current_date - 90
and is_semi_orchestrated = 0   --T4.0
GROUP BY UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK

--union  --T4.0
--select UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MaxMilestoneOrder  
--from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
--where MilestoneOrder is not null and ActivityDate is not null and ActivityDate >=current_date - 90
--and is_semi_orchestrated = 1
--group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
--qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1

)

,Current_MAX_Milestone as
(
SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,MIN(UTC_ActivityDate) AS UTC_ActivityDate,MAX(MilestoneOrder) AS MilestoneOrder      
FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG         
WHERE MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
and is_semi_orchestrated = 0  --T4.0
GROUP BY UPSOrderNumber, SourceSystemKey, AccountId ,CLIENT_SDUK   

--union  --T4.0
--select UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,
--MIN(UTC_ActivityDate) AS UTC_ActivityDate  
--,MAX(MilestoneOrder) AS MaxMilestoneOrder   
--from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
--where MilestoneOrder is not null and MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
--and is_semi_orchestrated = 1
--group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
--qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1
),
Current_Milestone as
(    
SELECT    
NVL(CMA.UPSOrderNumber,MM.UPSOrderNumber) UPSOrderNumber, MM.SourceSystemKey,MM.AccountId,  MM.CLIENT_SDUK, 
ActivityDate,  
CASE WHEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder) = MM.MilestoneOrder   
	 THEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder)   
	 ELSE CMA.MilestoneOrder+1 END MilestoneOrder        
FROM MAX_Milestone_tv MM       
LEFT JOIN Current_MAX_Milestone CMA      
ON MM.UPSOrderNumber = CMA.UPSOrderNumber AND MM.SourceSystemKey = CMA.SourceSystemKey AND MM.AccountId = CMA.AccountId   ) 

,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1
AS 
(
select SO.SourceSystemKey
        ,SO.SourceSystemName
        ,SO.AccountId
		,SO.CLIENT_SDUK 	
        ,SO.FacilityId
        ,SO.UPSOrderNumber
        ,SO.UPSASNNumber
        ,SO.TrackingNumber
        ,SO.TransactionTypeId
        ,SO.MilestoneId
        ,SO.TransactionTypeName
        ,SO.MilestoneName
        ,SO.ActivityId
        ,SO.ActivityName
        --,SO.ACTIVITY_STATUS
        ,SO.ActivityDate
        ,SO.UTC_ActivityDate	--C1.0
        ,SO.TZ_OFFSET_ActivityDate	--C1.0
        ,SO.ActivityCompletionFlag
        ,SO.PlannedMilestoneDate
        ,SO.MilestoneDate
        ,SO.UTC_MilestoneDate	--C1.0
        ,SO.TZ_OFFSET_MilestoneDate	--C1.0
        ,SO.MilestoneCompletionFlag
        ,SO.MilestoneOrder
        ,case WHEN CM.UPSOrderNumber is not null THEN 'Y' END as CurrentMilestoneFlag
        ,SO.SEGMENT_ID
        ,SO.ACTIVITY_NOTES
        ,SO.VENDOR_NAME
        ,SO.PROOF_OF_DELIVERY_NAME
        ,SO.CARRIER_TYPE
        ,SO.P_Flag
        ,SO.LOAD_TRACK_SDUK
        ,SO.ActivityCode
        ,SO.FTZ_STATUS
        ,SO.TimeZone
        ,SO.LOGI_NEXT_FLAG
        ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
        ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
        ,SO.LATITUDE --UPSGLD-14945
        ,SO.LONGITUDE --UPSGLD-14945
        ,SO.is_deleted
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.PICKUP_CITY			--T3.2
		,SO.PICKUP_PROVINCE		--T3.2
		,SO.PICKUP_POSTAL		--T3.2
		,SO.PICKUP_COUNTRY		--T3.2
        ,SO.AccountRegion  ---C1.1
		,SO.AccountType   ---C1.1
		,SO.AccountName   ---C1.1
		,SO.AccountNumber  ---C1.1
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG SO        
        LEFT JOIN Current_Milestone CM      
            ON SO.UPSOrderNumber = CM.UPSOrderNumber    
            AND SO.MilestoneOrder = CM.MilestoneOrder
            AND SO.SourceSystemKey = CM.SourceSystemKey
            AND SO.AccountId = CM.AccountId
			 ) --T2.2 
,exclude_temp 
as
( 
SELECT distinct UPSOrderNumber,SourceSystemKey, AccountId,CLIENT_SDUK
  FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 
  WHERE  CurrentMilestoneFlag = 'Y' and ActivityDate is null
)
, carrier
as
(
select
  fto.Ups_Order_Number UPSOrderNumber,
  fto.Source_System_Key SourceSystemKey,
  fto.is_inbound,
  FTO.CLIENT_SDUK, -- T2.2  							
  max(fto.DP_SERVICELINE_KEY) as DP_SERVICELINE_KEY,
  array_sort(collect_set(
    named_struct(
      'carrierCode',
																									   
      fto.CARRIER_CARRIER_CODE,
      'CarrierName',
      CASE
																									
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN FTO.local_CARRIERNAME
        ELSE FTO.CARRIER_CARRIER_NAME
      END,
      'shipmentServiceLevel',CASE
																																							 
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
          '-',
          RIGHT(FTO.local_SERVICELEVELNAME, 7),
          FTO.service_SERVICE_NAME
        )
        ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
      END,
      'shipmentServiceLevelCode',
      CASE
																																							 
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
          '-',
          RIGHT(FTO.local_SERVICELEVELNAME, 7),
          FTO.service_SERVICE_NAME
        )
        ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
      END,
      'Account_number',
       fto.AccountNumber  ---C1.1
    )
  )) AS CarrierServiceDetails
from
  fact_order fto
group by
  fto.UPS_Order_Number,
  fto.Source_System_Key,
  fto.is_inbound,
  fto.CLIENT_SDUK	 
)
 select 
     md5(concat_ws(',',SO.SourceSystemKey,SO.UPSOrderNumber,SO.TransactionTypeId,SO.LOAD_TRACK_SDUK,SO.CLIENT_SDUK)) AS id
         ,SO.UPSOrderNumber as UpsOrderNumber
         ,SO.SourceSystemKey
         ,SO.SourceSystemName
        ,ca.is_inbound
        ,ca.DP_SERVICELINE_KEY
        ,SO.AccountId
        ,SO.FacilityId
        ,SO.MilestoneOrder
        ,SO.MilestoneName
        ,SO.MilestoneCompletionFlag
        ,date_format(SO.MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') MilestoneDate
        ,date_format(SO.UTC_MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_MilestoneDate --C1.0
        ,SO.TZ_OFFSET_MilestoneDate TZ_OFFSET_MilestoneDate	--C1.0
        ,SO.ActivityCode
        ,SO.ActivityName
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') ActivityDate
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_ActivityDate --C1.0
        ,SO.TZ_OFFSET_ActivityDate TZ_OFFSET_ActivityDate		--C1.0
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd') ActivityDateShort
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd') UTC_ActivityDateShort	--C1.0
        ,SO.TZ_OFFSET_ActivityDate TZ_OFFSET_ActivityDateShort		--C1.0
        ,SO.ACTIVITY_NOTES
        ,SO.ActivityCompletionFlag
        ,SO.CARRIER_TYPE
        ,SO.FTZ_STATUS as FTZStatus
        ,SO.LOGI_NEXT_FLAG
        ,SO.PROOF_OF_DELIVERY_NAME
        ,date_format(SO.PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') PlannedMilestoneDate
        ,SO.SEGMENT_ID
        ,SO.TimeZone
        ,SO.TrackingNumber
        ,SO.UPSASNNumber
        ,SO.VENDOR_NAME
        ,SO.TransactionTypeId
        ,SO.TransactionTypeName
        ,SO.LOAD_TRACK_SDUK
        ,ca.CarrierServiceDetails
        ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
        ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
        ,SO.LATITUDE --UPSGLD-14945
        ,SO.LONGITUDE --UPSGLD-14945
        -----cosmos columns ends here---------------------
        ,cast(null as string) Source_Activity_Code
        ,cast(null as string) Source_Activity_Name
        ,SO.MilestoneId
        ,SO.ActivityId
        ,case WHEN (EX.UPSOrderNumber is null and MM.UPSOrderNumber is not null) THEN 'Y' 
              ELSE SO.CurrentMilestoneFlag 
         END as CurrentMilestoneFlag
        ,SO.P_Flag
        ,case when SO.ActivityDate is null then 1 else so.is_deleted end as is_deleted
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.PICKUP_CITY			--T3.2
		,SO.PICKUP_PROVINCE		--T3.2
		,SO.PICKUP_POSTAL		--T3.2
		,SO.PICKUP_COUNTRY		--T3.2
        ,SO.AccountRegion  ---C1.1
		,SO.AccountType   ---C1.1
		,SO.AccountName   ---C1.1
		,SO.AccountNumber  ---C1.1
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 SO
        LEFT JOIN exclude_temp EX
            ON (  SO.UPSOrderNumber = EX.UPSOrderNumber    
                 AND SO.SourceSystemKey = EX.SourceSystemKey
                 AND SO.AccountId = EX.AccountId
                 ) -- T2.2
        LEFT JOIN MAX_Milestone_tv MM      
            ON
          ( SO.UPSOrderNumber = MM.UPSOrderNumber    
            AND SO.MilestoneOrder = MM.MilestoneOrder
            AND SO.SourceSystemKey = MM.SourceSystemKey
            AND SO.AccountId = MM.AccountId
           ) 
         left join carrier ca
         ON so.UPSOrderNumber = ca.UPSOrderNumber 
  AND so.SourceSystemKey = ca.SourceSystemKey
									  
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key)) #T2.2
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

def get_query(hwm,days_back,part_key,source_system_key):#T2.2
    logger.debug("hwm: " + str(hwm))
    query =("""
WITH fact_order
AS (
	SELECT  FTO.UPS_ORDER_NUMBER
        ,FTO.CLIENT_SDUK AS CLIENT_SDUK  --T2.3 			 
		,FTO.cust_GLD_ACCOUNT_MAPPED_KEY GLD_ACCOUNT_MAPPED_KEY
		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY 
		,fto.warehosue_GLD_WAREHOUSE_MAPPED_KEY GLD_WAREHOUSE_MAPPED_KEY
		,FTO.SOURCE_SYSTEM_KEY 
		,FTO.SOURCE_SYSTEM_NAME --version 1.1
        ,FTTR.UPS_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER --T2.0 change
		,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
		--,FTO.TRANSACTION_TYPE_ID AS TransactionTypeId
        ,CASE WHEN dst.upsOrderNumber is not null THEN dst.TransactionTypeId ELSE FTO.TRANSACTION_TYPE_ID END AS TransactionTypeId --T4.0
		,FTO.IS_MANAGED
        ,fto.is_inbound
        ,fto.CARRIER_CARRIER_CODE
        ,FTO.service_SERVICE_NAME
        ,FTO.local_SERVICE_NAME
        ,FTO.local_CARRIERNAME
        ,FTO.CARRIER_CARRIER_NAME
        ,FTO.local_SERVICELEVELNAME
        ,FTO.CARRIER_LEVEL_OF_SERVICE_DESC
        ,FTO.CARRIER_LEVEL_OF_SERVICE_CODE
        ,fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER as AccountNumber   --C1.1
		,fto.is_deleted is_deleted
		,FTTR.LEVEL_OF_SERVICE_CODE                 AS 	LEVEL_OF_SERVICE_CODE
        ,FTTR.CARRIER_CODE                 			AS 	CARRIER_CODE
        ,FTO.cust_COUNTRY as AccountRegion     ---C1.1
		,FTO.cust_ACCOUNT_TYPE as AccountType ---C1.1
  		,FTO.cust_CUSTOMER_ACCOUNT_NAME as AccountName     ---C1.1
        ,case when dst.upsOrderNumber  is not null then 1 else 0 end as is_semi_orchestrated    --T4.0
        ,FTO.IS_INTERNATIONAL    --T4.0    
	FROM {fact_order} FTO
	join delta d on FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number
    AND FTO.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0  
		 LEFT JOIN {fact_transportation} FTTR ON (
			CASE 
				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN nvl(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
				ELSE FTTR.SOURCE_SYSTEM_KEY
				END = FTO.SOURCE_SYSTEM_KEY
			AND CASE 
				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
					THEN FTTR.UPS_WMS_ORDER_NUMBER
				ELSE FTTR.UPS_ORDER_NUMBER
				END = FTO.UPS_ORDER_NUMBER
			)
		left join semi_stitched_orders dst on FTO.source_system_key = dst.SourceSystemKey and FTO.ups_order_Number = dst.upsOrderNumber  --T4.0
		--and case when FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then FTO.CLIENT_SDUK = dst.CLIENT_SDUK  ELSE TRUE end  --T4.0    
	where FTO.onboarded_customer_flag = 1
	AND NOT (
	NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
	AND FTO.SOURCE_SYSTEM_KEY = 1002
    AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.0
	) 
    --QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
	)
	
,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
AS (	
SELECT distinct TBL.SOURCE_SYSTEM_KEY AS SourceSystemKey
	,TBL.SOURCE_SYSTEM_NAME AS SourceSystemName
	,TBL.GLD_ACCOUNT_MAPPED_KEY AS AccountId
	,TBL.GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
    ,TBL.CLIENT_SDUK --T2.3 							
	,TBL.UPSOrderNumber
	,TBL.UPSASNNumber
	,TBL.TRACKING_NUMBER AS TrackingNumber
	,TBL.TransactionTypeId
	,cast(null as string) AS MilestoneId
	,TM.MilestoneName AS MilestoneName
    ,TM.TransactionTypeName
	,cast(null as string) AS ActivityId
	,TBL.ActivityName AS ActivityName
	,TBL.ACTIVITY_DATE AS ActivityDate
    ,TBL.UTC_ACTIVITY_DATE AS UTC_ActivityDate --C1.0
	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_ActivityDate --C1.0
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END AS ActivityCompletionFlag
	,TBL.PLANNED_MILESTONE_DATE AS PlannedMilestoneDate
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.ACTIVITY_DATE
		END AS MilestoneDate
    ,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.UTC_ACTIVITY_DATE
		END AS UTC_MilestoneDate --C1.0
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.TZ_OFFSET_ACTIVITY_DATE
		END AS TZ_OFFSET_MilestoneDate	--C1.0
	,CASE 
		WHEN TBL.Milestone_Completion_Flag <> 'Y'
			THEN 'N'
		ELSE TBL.Milestone_Completion_Flag
		END AS MilestoneCompletionFlag
	,TM.MilestoneOrder
	,'' AS CurrentMilestoneFlag
	,TBL.SEGMENT_ID
	,TBL.ACTIVITY_NOTES
	,TBL.VENDOR_NAME
	,TBL.PROOF_OF_DELIVERY_NAME
	,TBL.CARRIER_TYPE
	,0 AS P_Flag
	,TBL.LOAD_TRACK_SDUK
	,TBL.ActivityCode
	,TBL.FTZ_STATUS
	,TBL.TIME_ZONE TimeZone
	,TBL.LOGI_NEXT_FLAG
	,TBL.PROOF_OF_DELIVERY_LOCATION
	,TBL.PROOF_OF_DELIVERY_DATE_TIME
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,TBL.CREATION_MONTH_KEY
    ,TBL.PICKUP_CITY		--T3.2
	,TBL.PICKUP_PROVINCE	--T3.2
	,TBL.PICKUP_POSTAL		--T3.2
	,TBL.PICKUP_COUNTRY		--T3.2
    ,TBL.AccountRegion  ---C1.1
    ,TBL.AccountType   --C1.1
    ,TBL.AccountName   --C1.1
    ,TBL.AccountNumber  --C1.1
    ,TBL.is_semi_orchestrated      --T4.0
FROM (
	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
		,FTO.GLD_WAREHOUSE_MAPPED_KEY
		,FTO.CLIENT_SDUK		--T2.2 					 
		,FTO.SOURCE_SYSTEM_KEY
		,FTO.SOURCE_SYSTEM_NAME
		,FTO.TransactionTypeId
		,MA.MilestoneName
		,MA.ActivityCode
		,MA.ActivityName
		,MA.Milestone_Completion_Flag
		,nvl(FTO.UPS_TRANSPORT_INBOUND_ORDER_NUMBER, FTO.UPS_ORDER_NUMBER) AS UPSOrderNumber
		,CASE 
			WHEN FTO.IS_MANAGED = 0
				THEN FTO.UPS_ORDER_NUMBER
			ELSE NULL
			END UPSASNNumber
		,FA.ACTIVITY_DATE
        ,FA.UTC_ACTIVITY_DATE --C1.0
		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
																										 
		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
		,FA.TRACKING_NUMBER
		,FA.SEGMENT_ID
		,FA.ACTIVITY_NOTES
		,FA.VENDOR_NAME
		,FA.PROOF_OF_DELIVERY_NAME
		,FA.CARRIER_TYPE
		,FA.LOAD_TRACK_SDUK
		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
		,FA.TIME_ZONE
		,FA.LOGI_NEXT_FLAG
		,FA.PROOF_OF_DELIVERY_LOCATION
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0----
		,cast(null as string) as LATITUDE --,FA.LATITUDE
		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,FA.CREATION_DATE_KEY
        ,FA.CREATION_MONTH_KEY
        ,FA.PICKUP_CITY			--T3.2
		,FA.PICKUP_PROVINCE		--T3.2
		,FA.PICKUP_POSTAL		--T3.2
		,FA.PICKUP_COUNTRY		--T3.2
        ,FTO.AccountRegion  ---C1.1
		,FTO.AccountType   ---C1.1
		,FTO.AccountName   ---C1.1
		,FTO.AccountNumber  ---C1.1
  		,FTO.is_semi_orchestrated   --T4.0
	FROM fact_order FTO
	INNER JOIN {fact_milestone_activity} FA ON FA.{part_key} FA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
        AND FA.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
        

    ----- -------------- T4.0 CLICK TO PORCH STICHING STARTS-------------------------------------------
  --   union all 
  --   SELECT
	-- 	FTO.GLD_ACCOUNT_MAPPED_KEY,  
	-- 	FTO.GLD_WAREHOUSE_MAPPED_KEY,
	-- 	FTO.CLIENT_SDUK, -- T2.2
	-- 	FTO.SOURCE_SYSTEM_KEY,
	-- 	FTO.SOURCE_SYSTEM_NAME,
	-- 	FTO.TransactionTypeId,
	-- 	--CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 143 ELSE 142 END AS TransactionTypeId,
	-- 	MA.MilestoneName,    
	-- 	MA.ActivityCode,  
	-- 	MA.ActivityName,
	-- 	MA.Milestone_Completion_Flag,
	-- 	FTO.UPS_ORDER_NUMBER AS UPSOrderNumber,
	-- 	CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER ELSE  NULL END UPSASNNumber,
	-- 	FA.ACTIVITY_DATE,  
	-- 	FA.UTC_ACTIVITY_DATE,  -- T3.3  
	-- 	FA.TZ_OFFSET_ACTIVITY_DATE,    -- T3.3
	-- 	FA.ACTIVITY_COMPLETION_FLAG,
	-- 	FA.PLANNED_MILESTONE_DATE,  
	-- 	--FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,    -- T3.3
	-- 	--FA.UTC_PLANNED_MILESTONE_DATE, -- T3.3
	-- 	FS.TRACKING_NUMBER,  
	-- 	FA.SEGMENT_ID,  
	-- 	FA.ACTIVITY_NOTES,  
	-- 	FA.VENDOR_NAME,  
	-- 	FA.PROOF_OF_DELIVERY_NAME,  
	-- 	FA.CARRIER_TYPE,
	-- 	FA.LOAD_TRACK_SDUK,
	-- 	FA.FTZ_STATUS,
	-- 	FA.TIME_ZONE,
	-- 	FA.LOGI_NEXT_FLAG,
	-- 	FA.PROOF_OF_DELIVERY_LOCATION, --UPSGLD-14945
	-- 	FA.PROOF_OF_DELIVERY_DATE_TIME, --UPSGLD-14945
	-- 	--FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,  -- T3.3
	-- 	--FA.UTC_PROOF_OF_DELIVERY_DATE_TIME, -- T3.3
	-- 	CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE,  --T3.5
	-- 	CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE,  --T3.5
	-- 	greatest(fto.is_deleted,FA.is_deleted) is_deleted
	-- 	,FA.CREATION_DATE_KEY --T2.2
	-- 	,FA.CREATION_MONTH_KEY --T2.2
	-- 	/*
	-- 	,FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER --T1.0
	-- 	,FA.SCH_PICKUP_DTM   --v3.1
	-- 	,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
	-- 	,FA.UTC_SCH_PICKUP_DTM -- T3.3
	-- 	,FA.ACT_PICKUP_DTM   --v3.1
	-- 	,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
	-- 	,FA.UTC_ACT_PICKUP_DTM  -- T3.3
	-- 	,FA.DEPARTURE_STATUS --v3.1
	-- 	,FA.SCH_DROPOFF_DTM  --v3.1
	-- 	,FA.TZ_OFFSET_SCH_DROPOFF_DTM   -- T3.3
	-- 	,FA.UTC_SCH_DROPOFF_DTM   -- T3.3
	-- 	,FA.ACT_DROPOFF_DTM  --v3.1
	-- 	,FA.TZ_OFFSET_ACT_DROPOFF_DTM-- T3.3
	-- 	,FA.UTC_ACT_DROPOFF_DTM-- T3.3
	-- 	,FA.ARRIVAL_STATUS   --v3.1
	-- 	,FA.VENDOR_SERVICE_NM--v3.1
	-- 	,FA.PICKUP_TIMEZONE_NM --v3.1
	-- 	,FA.DROPOFF_TIMEZONE_NM--v3.1
	-- 	,FA.PICKUP_LOCATION_ID --v3.1
	-- 	,FA.DROPOFF_LOCATION_ID--v3.1
	-- 	,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE --v3.1
	-- 	,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN  --v3.1
	-- 	,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
	-- 	,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER --v3.1
	-- 	,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER
	-- 	,FA.LATEST_SCAN_DATE_TIME LatestScanDateTime  --v3.1
	-- 	,FTO.TZ_OFFSET_Origin --T3.4
	-- 	,FTO.TZ_OFFSET_Destination  --T3.4
	-- 	*/
	-- 	,FA.PICKUP_CITY	--T3.2
	-- 	,FA.PICKUP_PROVINCE--T3.2
	-- 	,FA.PICKUP_POSTAL--T3.2
	-- 	,FA.PICKUP_COUNTRY--T3.2
	-- 	,FTO.AccountRegion  ---C1.1
	-- 	,FTO.AccountType   ---C1.1
	-- 	,FTO.AccountName   ---C1.1
	-- 	,FTO.AccountNumber  ---C1.1
	-- 	,FTO.is_semi_orchestrated--T4.0
  --   FROM FACT_ORDER FTO
  --   INNER JOIN {fact_shipment} fs
  --     on fs.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
  --   INNER JOIN {fact_order_standard} parcels
  --     on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
  --   INNER JOIN {fact_milestone_activity_standard} FA
  --     on parcels.UPS_ORDER_NUMBER=FA.UPS_ORDER_NUMBER AND FA.SOURCE_SYSTEM_KEY=1024
  --   left join {dim_customer_standard} c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1024    --T2.2                   
  --   LEFT JOIN {map_milestone_activity_standard} MA on FA.ACTIVITY_CODE = MA.ActivityCode AND 
  --   FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY --and 
  --   --MA.SOURCE_SYSTEM_KEY =1024
  --   where FA.SOURCE_SYSTEM_KEY = 1024 AND FTO.SOURCE_SYSTEM_KEY not in (1024,1011)  AND FTO.is_semi_orchestrated  = 1
  --   and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - 90 and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + 90
  --   or
  --   FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
  --  -- and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in ((1009), 1016, 1023, 1028)  THEN  FTO.GLD_ACCOUNT_MAPPED_KEY = c.--GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   -- T2.2
    
  --   ----- -------------- T4.1 CLICK TO PORCH STICHING ENDS-------------------------------------------    
    
	
	UNION ALL
	
	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
		,FTO.GLD_WAREHOUSE_MAPPED_KEY
		,FTO.CLIENT_SDUK		--T2.2				 
		,FTO.SOURCE_SYSTEM_KEY
		,FTO.SOURCE_SYSTEM_NAME
		,FTO.TransactionTypeId
		,MA.MilestoneName
		,MA.ActivityCode
		,MA.ActivityName
		,MA.Milestone_Completion_Flag
		,FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
		,CASE 
			WHEN FTO.IS_MANAGED = 0
				THEN FTO.UPS_ORDER_NUMBER
			ELSE NULL
			END UPSASNNumber
		,FA.ACTIVITY_DATE
        ,FA.UTC_ACTIVITY_DATE 	--C1.0
		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
																										 
		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
		,FA.TRACKING_NUMBER
		,FA.SEGMENT_ID
		,FA.ACTIVITY_NOTES
		,FA.VENDOR_NAME
		,FA.PROOF_OF_DELIVERY_NAME
		,FA.CARRIER_TYPE
		,FA.LOAD_TRACK_SDUK
		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
		,FA.TIME_ZONE
		,FA.LOGI_NEXT_FLAG
		,FA.PROOF_OF_DELIVERY_LOCATION
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0---- 
		--,FA.PROOF_OF_DELIVERY_DATE_TIME
		,cast(null as string) as LATITUDE --,FA.LATITUDE
		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,fa.CREATION_DATE_KEY
        ,fa.CREATION_MONTH_KEY
        ,FA.PICKUP_CITY			--T3.2
		,FA.PICKUP_PROVINCE		--T3.2
		,FA.PICKUP_POSTAL		--T3.2
		,FA.PICKUP_COUNTRY		--T3.2
        ,FTO.AccountRegion  ---C1.1
		,FTO.AccountType   ---C1.1
		,FTO.AccountName   ---C1.1
		,FTO.AccountNumber  ---C1.1
  		,FTO.is_semi_orchestrated  --T4.0
	FROM fact_order FTO
	INNER JOIN {fact_milestone_activity} FA ON FA.{part_key} FA.UPS_ORDER_NUMBER = FTO.UPS_TRANSPORT_ORDER_NUMBER
        AND FA.SOURCE_SYSTEM_KEY in {source_system_key} --T3.0
		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY 
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
	) TBL
LEFT JOIN {map_transactiontype_milestone} TM ON TBL.TransactionTypeId = TM.TransactionTypeId
	AND TBL.MilestoneName = TM.MilestoneName
GROUP BY TBL.SOURCE_SYSTEM_KEY
	,TBL.SOURCE_SYSTEM_NAME
	,TBL.GLD_ACCOUNT_MAPPED_KEY
	,TBL.GLD_WAREHOUSE_MAPPED_KEY
	,TBL.CLIENT_SDUK -- T2.2 	 
	,TBL.UPSOrderNumber
	,TBL.UPSASNNumber
	,TBL.TRACKING_NUMBER
	,TBL.TransactionTypeId
	,TM.MilestoneName
    ,TM.TransactionTypeName
	,TBL.ActivityName
	,TBL.ACTIVITY_DATE
    ,TBL.UTC_ACTIVITY_DATE	--C1.0
 	,TBL.TZ_OFFSET_ACTIVITY_DATE	--C1.0
    ,TBL.Milestone_Completion_Flag	--C1.0
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END
	,TBL.PLANNED_MILESTONE_DATE
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN ACTIVITY_DATE
		END
	,CASE 
		WHEN TBL.Milestone_Completion_Flag <> 'Y'
			THEN 'N'
		ELSE TBL.Milestone_Completion_Flag
		END
	,TM.MilestoneOrder
	,TBL.SEGMENT_ID
	,TBL.ACTIVITY_NOTES
	,TBL.VENDOR_NAME
	,TBL.PROOF_OF_DELIVERY_NAME
	,TBL.CARRIER_TYPE
	,TBL.LOAD_TRACK_SDUK
	,TBL.ActivityCode
	,TBL.FTZ_STATUS
	,TBL.TIME_ZONE
	,TBL.LOGI_NEXT_FLAG
	,TBL.PROOF_OF_DELIVERY_LOCATION
	,TBL.PROOF_OF_DELIVERY_DATE_TIME
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,TBL.CREATION_MONTH_KEY
    ,TBL.PICKUP_CITY		--T3.2
	,TBL.PICKUP_PROVINCE	--T3.2
	,TBL.PICKUP_POSTAL		--T3.2
	,TBL.PICKUP_COUNTRY		--T3.2
    ,TBL.AccountRegion  ---C1.1
    ,TBL.AccountType   ---C1.1
    ,TBL.AccountName   ---C1.1
    ,TBL.AccountNumber  ---C1.1
    ,TBL.is_semi_orchestrated    --T4.0
)

,MAX_Milestone_tv
AS
(
SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MAX(MilestoneOrder) AS MilestoneOrder          
FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG   
where ActivityDate is not null and ActivityDate >=current_date - 90
and is_semi_orchestrated = 0   --T4.0
GROUP BY UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK

--union  --T4.0
--select UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MaxMilestoneOrder  
--from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
--where MilestoneOrder is not null and ActivityDate is not null and ActivityDate >=current_date - 90
--and is_semi_orchestrated = 1
--group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
--qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1

)

,Current_MAX_Milestone as
(
SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,MIN(UTC_ActivityDate) AS UTC_ActivityDate,MAX(MilestoneOrder) AS MilestoneOrder      
FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG         
WHERE MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
and is_semi_orchestrated = 0  --T4.0
GROUP BY UPSOrderNumber, SourceSystemKey, AccountId ,CLIENT_SDUK   

--union  --T4.0
--select UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,
--MIN(UTC_ActivityDate) AS UTC_ActivityDate  
--,MAX(MilestoneOrder) AS MaxMilestoneOrder   
--from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
--where MilestoneOrder is not null and MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
--and is_semi_orchestrated = 1
--group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
--qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1
),
Current_Milestone as
(    
SELECT    
NVL(CMA.UPSOrderNumber,MM.UPSOrderNumber) UPSOrderNumber, MM.SourceSystemKey,MM.AccountId,  MM.CLIENT_SDUK, 
ActivityDate,  
CASE WHEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder) = MM.MilestoneOrder   
	 THEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder)   
	 ELSE CMA.MilestoneOrder+1 END MilestoneOrder        
FROM MAX_Milestone_tv MM       
LEFT JOIN Current_MAX_Milestone CMA      
ON MM.UPSOrderNumber = CMA.UPSOrderNumber AND MM.SourceSystemKey = CMA.SourceSystemKey AND MM.AccountId = CMA.AccountId   ) 

,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1
AS 
(
select SO.SourceSystemKey
        ,SO.SourceSystemName
        ,SO.AccountId
		,SO.CLIENT_SDUK 	
        ,SO.FacilityId
        ,SO.UPSOrderNumber
        ,SO.UPSASNNumber
        ,SO.TrackingNumber
        ,SO.TransactionTypeId
        ,SO.MilestoneId
        ,SO.TransactionTypeName
        ,SO.MilestoneName
        ,SO.ActivityId
        ,SO.ActivityName
        --,SO.ACTIVITY_STATUS
        ,SO.ActivityDate
        ,SO.UTC_ActivityDate	--C1.0
        ,SO.TZ_OFFSET_ActivityDate	--C1.0
        ,SO.ActivityCompletionFlag
        ,SO.PlannedMilestoneDate
        ,SO.MilestoneDate
        ,SO.UTC_MilestoneDate	--C1.0
        ,SO.TZ_OFFSET_MilestoneDate	--C1.0
        ,SO.MilestoneCompletionFlag
        ,SO.MilestoneOrder
        ,case WHEN CM.UPSOrderNumber is not null THEN 'Y' END as CurrentMilestoneFlag
        ,SO.SEGMENT_ID
        ,SO.ACTIVITY_NOTES
        ,SO.VENDOR_NAME
        ,SO.PROOF_OF_DELIVERY_NAME
        ,SO.CARRIER_TYPE
        ,SO.P_Flag
        ,SO.LOAD_TRACK_SDUK
        ,SO.ActivityCode
        ,SO.FTZ_STATUS
        ,SO.TimeZone
        ,SO.LOGI_NEXT_FLAG
        ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
        ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
        ,SO.LATITUDE --UPSGLD-14945
        ,SO.LONGITUDE --UPSGLD-14945
        ,SO.is_deleted
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.PICKUP_CITY			--T3.2
		,SO.PICKUP_PROVINCE		--T3.2
		,SO.PICKUP_POSTAL		--T3.2
		,SO.PICKUP_COUNTRY		--T3.2
        ,SO.AccountRegion  ---C1.1
		,SO.AccountType   ---C1.1
		,SO.AccountName   ---C1.1
		,SO.AccountNumber  ---C1.1
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG SO        
        LEFT JOIN Current_Milestone CM      
            ON SO.UPSOrderNumber = CM.UPSOrderNumber    
            AND SO.MilestoneOrder = CM.MilestoneOrder
            AND SO.SourceSystemKey = CM.SourceSystemKey
            AND SO.AccountId = CM.AccountId
			 ) --T2.2 
,exclude_temp 
as
( 
SELECT distinct UPSOrderNumber,SourceSystemKey, AccountId,CLIENT_SDUK
  FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 
  WHERE  CurrentMilestoneFlag = 'Y' and ActivityDate is null
)
, carrier
as
(
select
  fto.Ups_Order_Number UPSOrderNumber,
  fto.Source_System_Key SourceSystemKey,
  fto.is_inbound,
  FTO.CLIENT_SDUK, -- T2.2  							
  max(fto.DP_SERVICELINE_KEY) as DP_SERVICELINE_KEY,
  array_sort(collect_set(
    named_struct(
      'carrierCode',
																									   
      fto.CARRIER_CARRIER_CODE,
      'CarrierName',
      CASE
																									
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN FTO.local_CARRIERNAME
        ELSE FTO.CARRIER_CARRIER_NAME
      END,
      'shipmentServiceLevel',CASE
																																							 
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
          '-',
          RIGHT(FTO.local_SERVICELEVELNAME, 7),
          FTO.service_SERVICE_NAME
        )
        ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
      END,
      'shipmentServiceLevelCode',
      CASE
																																							 
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
          '-',
          RIGHT(FTO.local_SERVICELEVELNAME, 7),
          FTO.service_SERVICE_NAME
        )
        ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
      END,
      'Account_number',
       fto.AccountNumber  ---C1.1
    )
  )) AS CarrierServiceDetails
from
  fact_order fto
group by
  fto.UPS_Order_Number,
  fto.Source_System_Key,
  fto.is_inbound,
  fto.CLIENT_SDUK	 
)
 select 
     md5(concat_ws(',',SO.SourceSystemKey,SO.UPSOrderNumber,SO.TransactionTypeId,SO.LOAD_TRACK_SDUK,SO.CLIENT_SDUK)) AS id
         ,SO.UPSOrderNumber as UpsOrderNumber
         ,SO.SourceSystemKey
         ,SO.SourceSystemName
        ,ca.is_inbound
        ,ca.DP_SERVICELINE_KEY
        ,SO.AccountId
        ,SO.FacilityId
        ,SO.MilestoneOrder
        ,SO.MilestoneName
        ,SO.MilestoneCompletionFlag
        ,date_format(SO.MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') MilestoneDate
        ,date_format(SO.UTC_MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_MilestoneDate --C1.0
        ,SO.TZ_OFFSET_MilestoneDate TZ_OFFSET_MilestoneDate	--C1.0
        ,SO.ActivityCode
        ,SO.ActivityName
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') ActivityDate
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_ActivityDate --C1.0
        ,SO.TZ_OFFSET_ActivityDate TZ_OFFSET_ActivityDate		--C1.0
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd') ActivityDateShort
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd') UTC_ActivityDateShort	--C1.0
        ,SO.TZ_OFFSET_ActivityDate TZ_OFFSET_ActivityDateShort		--C1.0
        ,SO.ACTIVITY_NOTES
        ,SO.ActivityCompletionFlag
        ,SO.CARRIER_TYPE
        ,SO.FTZ_STATUS as FTZStatus
        ,SO.LOGI_NEXT_FLAG
        ,SO.PROOF_OF_DELIVERY_NAME
        ,date_format(SO.PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') PlannedMilestoneDate
        ,SO.SEGMENT_ID
        ,SO.TimeZone
        ,SO.TrackingNumber
        ,SO.UPSASNNumber
        ,SO.VENDOR_NAME
        ,SO.TransactionTypeId
        ,SO.TransactionTypeName
        ,SO.LOAD_TRACK_SDUK
        ,ca.CarrierServiceDetails
        ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
        ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
        ,SO.LATITUDE --UPSGLD-14945
        ,SO.LONGITUDE --UPSGLD-14945
        -----cosmos columns ends here---------------------
        ,cast(null as string) Source_Activity_Code
        ,cast(null as string) Source_Activity_Name
        ,SO.MilestoneId
        ,SO.ActivityId
        ,case WHEN (EX.UPSOrderNumber is null and MM.UPSOrderNumber is not null) THEN 'Y' 
              ELSE SO.CurrentMilestoneFlag 
         END as CurrentMilestoneFlag
        ,SO.P_Flag
        ,case when SO.ActivityDate is null then 1 else so.is_deleted end as is_deleted
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.PICKUP_CITY			--T3.2
		,SO.PICKUP_PROVINCE		--T3.2
		,SO.PICKUP_POSTAL		--T3.2
		,SO.PICKUP_COUNTRY		--T3.2
        ,SO.AccountRegion  ---C1.1
		,SO.AccountType   ---C1.1
		,SO.AccountName   ---C1.1
		,SO.AccountNumber  ---C1.1
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 SO
        LEFT JOIN exclude_temp EX
            ON (  SO.UPSOrderNumber = EX.UPSOrderNumber    
                 AND SO.SourceSystemKey = EX.SourceSystemKey
                 AND SO.AccountId = EX.AccountId
                 ) -- T2.2
        LEFT JOIN MAX_Milestone_tv MM      
            ON
          ( SO.UPSOrderNumber = MM.UPSOrderNumber    
            AND SO.MilestoneOrder = MM.MilestoneOrder
            AND SO.SourceSystemKey = MM.SourceSystemKey
            AND SO.AccountId = MM.AccountId
           ) 
         left join carrier ca
         ON so.UPSOrderNumber = ca.UPSOrderNumber 
  AND so.SourceSystemKey = ca.SourceSystemKey
									  
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key)) #T2.2
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

def soft_delete_query(source_system_key,hwm,days_back): #T4.0
    query="""
WITH TEMP
AS (
        SELECT
        DISTINCT ma.id,
        ma.SourceSystemKey SourceSystemKey
        from {digital_summary_milestone_activity} ma
        inner join {map_transactiontype_milestone} ttm on ttm.TransactionTypeId = ma.TransactionTypeId and ttm.Is_Inbound = 0
        inner join {fact_order} fto on ma.UpsOrderNumber = fto.UPS_ORDER_NUMBER
        and ma.SourceSystemKey = fto.SOURCE_SYSTEM_KEY        
        and ma.Is_Inbound = fto.Is_Inbound 
        and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1020, 1000) then FTO.CLIENT_SDUK = ma.CLIENT_SDUK  ELSE TRUE end
        where fto.dl_update_timestamp > '{hwm}'
        and ma.TransactionTypeId != FTO.transaction_type_id
        and fto.is_deleted = 0
        and ma.is_deleted = 0
        and fto.source_system_key in {source_system_key}
        and fto.source_system_key not in (1011)
        and ttm.is_semi_orchestrated != 1
        and fto.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}

        union 

        SELECT
        DISTINCT ma.id,
        ma.SourceSystemKey SourceSystemKey
        from {digital_summary_milestone_activity} ma
        inner join {map_transactiontype_milestone} ttm on ttm.TransactionTypeId = ma.TransactionTypeId and ttm.Is_Inbound = 0
        inner join orch_orders so on so.UPSORDERNUMBER = ma.UPSORDERNUMBER and so.SOURCESYSTEMKEY = ma.SOURCESYSTEMKEY and so.IS_INBOUND = ma.IS_INBOUND 
        where ma.SOURCESYSTEMKEY not in (1011)
        and ttm.is_semi_orchestrated != 1
        and ma.is_deleted = 0
        and ma.SOURCESYSTEMKEY in {source_system_key}
	)
MERGE INTO {digital_summary_milestone_activity} t
USING TEMP S
	ON (
			t.id = s.id
			AND t.SourceSystemKey = s.SourceSystemKey
			AND t.SourceSystemKey in {source_system_key}
			)
WHEN MATCHED
	THEN
		UPDATE
		SET t.is_deleted = 1
			,t.dl_update_timestamp = current_timestamp
			,t.dl_hash = 'NULL'
      """.format(**source_tables, source_system_key = source_system_key,hwm=hwm,days_back=days_back)
    logger.debug("query :"+query)
    return (query)

# COMMAND ----------

def get_query_part_orch(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
            select  distinct sourcesystemkey as sourcesystemkey from  {digital_summary_milestone_activity_orch}  where sourcesystemkey in {source_system_key} 
            and dl_update_timestamp > '{hwm}'
 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key)) 
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

def get_query_orch_orders(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
            select  distinct sourcesystemkey,UPSORDERNUMBER,IS_INBOUND,CLIENT_SDUK from {digital_summary_milestone_activity_orch}  where sourcesystemkey in {source_system_key} 
            and dl_update_timestamp > '{hwm}'
 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key)) 
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

def get_query_orch(hwm,days_back,part_key,source_system_key):#T2.2
    logger.debug("hwm: " + str(hwm))
    query =("""
            select * from  {digital_summary_milestone_activity_orch}  where sourcesystemkey in {source_system_key} 
            and dl_update_timestamp > '{hwm}'
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key)) #T2.2
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema= gold_db
    table_name = 'digital_summary_milestone_activity_test'
    target_table = f'{schema}.{table_name}'
    #source=schema
    source=  f'{hwm_reference}' #T2.2
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_milestone_activity_test' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        ##hwm changes added c1.2 -- start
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
        ##hwm changes added c1.2 -- end
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################
        
        
        
        ############################ Get Delta ###################################################
        #spark.sql(get_delta_silver(hwm,days_back))   #v1.2
        delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        if hwm!='1900-01-01 00:00:00':

            delta.cache() #T3.0
            delta.createOrReplaceTempView("delta") #T3.0
            logger.info('get_semi_stitched_orders')      #T4.0
            semi_stitched_orders = spark.sql(get_semi_stitched_orders(hwm,source_system_key))   #T7.0 
            semi_stitched_orders.cache()  #T4.0
            logger.info('get_semi_stitched_orders completed')      #T4.0            
            semi_stitched_orders.createOrReplaceTempView("semi_stitched_orders")  #T7.0
            part_df =spark.sql(get_query_part(hwm,days_back,source_system_key)) #T2.2
            part_df.cache()
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return
            unique_partitions = partition_key_string(part_df,'["Source_system_key","CREATION_DATE_KEY"]')
            #unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey","CREATION_DATE_KEY"]')
            unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
            # unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
            part_key = unique_partitions.replace('t.','')
        else:
            delta.createOrReplaceTempView("delta") #T3.0
            logger.info('get_semi_stitched_orders')      #T4.0
            semi_stitched_orders = spark.sql(get_semi_stitched_orders(hwm,source_system_key))   #T4.0
            logger.info('get_semi_stitched_orders completed')      #T4.0            
            semi_stitched_orders.createOrReplaceTempView("semi_stitched_orders")  #T4.0
            part_df =spark.sql(get_query_part(hwm,days_back,source_system_key)) #T2.2
            part_df.cache()
            check = part_df.first()
            if check == None:
                logger.info(f'Processed Skipped as no data to process.')
                return
            unique_partitions=partition_key_string(part_df,'["Source_system_key"]')
            unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
            part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')   #v3.0
        ##################################################################################################
        

        logger.info('Getting source query')
        source_query = get_query_prod(hwm,days_back,part_key,source_system_key )
        logger.info('Soft Delete start ...')            #T1.0
        df_orch_orders =spark.sql(get_query_orch_orders(hwm,days_back,source_system_key))
        df_orch_orders.createOrReplaceTempView("orch_orders")              
        spark.sql(soft_delete_query(source_system_key,hwm,days_back)) #T1.0
        logger.info('Soft Delete completed ...')        #T1.0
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
        logger.info(f'partition_key_string: {partition_keys_value_string}')  #v3.0
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')
        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        ## Audit success
        audit_result['status'] = 'success'
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)        

        ############################ orch merge processing #####################################################
        audit_result['process_name'] = 'pr_load_summary_milestone_activity_orch_merge' ####Notebook name
        part_df_orch =spark.sql(get_query_part_orch(hwm,days_back,source_system_key)) 
        unique_partitions_target_orch=partition_key_string(part_df_orch,'["SourceSystemKey"]')
        source_system_key_part_orch = ''
        partition_keys_value_string_orch = unique_partitions_target_orch
        partition_keys_value_string_orch = source_system_key_part_orch + partition_keys_value_string_orch
        logger.info(f'partition_key_string_orch: {partition_keys_value_string_orch}')  #v3.0        
        orch_df = spark.sql(get_query_orch(hwm,days_back,part_key,source_system_key))
        logger.info(f'Merging to delta table : {target_table}')
        mergeToPartitionedDelta(orch_df,target_table,primary_keys,partition_keys_value_string_orch)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##########################################################################################################


        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
        purge_clause = f"ActivityDate < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)  
                      
        logger.info('Process finished successfully.')
        
        #optimize
        # optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)

        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")  #v9.0  #v9.0
        
        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added c1.2
        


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

# print(source_query)

# COMMAND ----------

# %sql
# CREATE TABLE sc360_uat.sc360_gold_ps.digital_summary_milestone_activity_test CLONE sc360_uat.sc360_gold_ps.digital_summary_milestone_activity;

# COMMAND ----------


    # logger.info('Main function is running')
    
    # ############################ notebook Variable #################################################
    # schema= gold_db
    # table_name = 'digital_summary_milestone_activity_test'
    # target_table = f'{schema}.{table_name}'
    # #source=schema
    # source=  f'{hwm_reference}' #T2.2
    # ################################################################################################
    
    
    # ############################ ETL AUDIT #########################################################
    # pid = get_pid()
    # logger.info(f"pid: {pid}")
    # audit_result['process_id'] = pid
    # audit_result['process_name'] = 'pr_load_summary_milestone_activity_test' ####Notebook name
    # audit_result['process_type'] = source
    # audit_result['layer'] = schema
    # audit_result['table_name'] = table_name
    # audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    # audit_result['start_time'] = start_time
    # ##################################################################################################

# COMMAND ----------

        # logger.info('getting hwm')
        # ##hwm changes added c1.2 -- start
        # new_silver_hwm = get_silver_highwatermark(v_job_name,v_task_name,source_system_key)
        # if override_hwm == '' and overall_override_hwm == '':
        #     existing_gold_hwm = get_hwm(source,table_name)
        #     if(not new_silver_hwm):
        #       logger.info('getting hwm from delta control table')
        #       hwm = existing_gold_hwm
        #     elif(existing_gold_hwm < new_silver_hwm):
        #       logger.info('getting hwm from delta control table')
        #       hwm = existing_gold_hwm
        #     else:
        #       logger.info('getting new hwm from tbl_highwatermark_control table')
        #       hwm = new_silver_hwm
        # ##hwm changes added c1.2 -- end
        # else:
        #     logger.info('getting override hwm')
        #     if override_hwm == '':
        #         hwm = overall_override_hwm
        #     else:
        #         hwm = override_hwm
        # logger.info('hwm: {hwm}'.format(hwm=hwm))

# COMMAND ----------

# delta =spark.sql(get_delta(hwm,days_back,source_system_key))

# COMMAND ----------

        # if hwm!='1900-01-01 00:00:00':

        #     delta.cache() #T3.0
        #     delta.createOrReplaceTempView("delta") #T3.0
        #     logger.info('get_semi_stitched_orders')      #T4.0
        #     semi_stitched_orders = spark.sql(get_semi_stitched_orders(hwm,source_system_key))   #T7.0 
        #     semi_stitched_orders.cache()  #T4.0
        #     logger.info('get_semi_stitched_orders completed')      #T4.0            
        #     semi_stitched_orders.createOrReplaceTempView("semi_stitched_orders")  #T7.0
        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key)) #T2.2
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
                
        #     unique_partitions = partition_key_string(part_df,'["Source_system_key","CREATION_DATE_KEY"]')
        #     #unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey","CREATION_DATE_KEY"]')
        #     unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
        #     unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        #     part_key = unique_partitions.replace('t.','')
        # else:
        #     delta.createOrReplaceTempView("delta") #T3.0
        #     logger.info('get_semi_stitched_orders')      #T4.0
        #     semi_stitched_orders = spark.sql(get_semi_stitched_orders(hwm,source_system_key))   #T4.0
        #     logger.info('get_semi_stitched_orders completed')      #T4.0            
        #     semi_stitched_orders.createOrReplaceTempView("semi_stitched_orders")  #T4.0
        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key)) #T2.2
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
                
        #     unique_partitions=partition_key_string(part_df,'["Source_system_key"]')
        #     unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
        #     part_key = unique_partitions.replace('t.','')
        # logger.info(f'part_key: {part_key}')   #v3.0


# COMMAND ----------

# %sql
# select *, row_number() over(partition by SOURCE_SYSTEM_KEY
# 	,SOURCE_SYSTEM_NAME
# 	,GLD_ACCOUNT_MAPPED_KEY
# 	,GLD_WAREHOUSE_MAPPED_KEY
# 	,CLIENT_SDUK 
# 	,UPSOrderNumber
# 	,UPSASNNumber
# 	,TRACKING_NUMBER
# 	,TransactionTypeId
# 	,ActivityName
# 	,ACTIVITY_DATE
#     ,UTC_ACTIVITY_DATE
#  	,TZ_OFFSET_ACTIVITY_DATE
#     ,Milestone_Completion_Flag
# 	,CASE 
# 		WHEN ACTIVITY_DATE IS NULL
# 			THEN 'N'
# 		ELSE 'Y'
# 		END
# 	,PLANNED_MILESTONE_DATE
# 	,CASE 
# 		WHEN Milestone_Completion_Flag = 'Y'
# 			THEN ACTIVITY_DATE
# 		END
# 	,CASE 
# 		WHEN Milestone_Completion_Flag <> 'Y'
# 			THEN 'N'
# 		ELSE Milestone_Completion_Flag
# 		END
# 	,SEGMENT_ID
# 	,ACTIVITY_NOTES
# 	,VENDOR_NAME
# 	,PROOF_OF_DELIVERY_NAME
# 	,CARRIER_TYPE
# 	,LOAD_TRACK_SDUK
# 	,ActivityCode
# 	,FTZ_STATUS
# 	,TIME_ZONE
# 	,LOGI_NEXT_FLAG
# 	,PROOF_OF_DELIVERY_LOCATION
# 	,PROOF_OF_DELIVERY_DATE_TIME
# 	,LATITUDE
# 	,LONGITUDE
#     ,is_deleted
#     ,CREATION_DATE_KEY
#     ,CREATION_MONTH_KEY
#     ,PICKUP_CITY
# 	,PICKUP_PROVINCE
# 	,PICKUP_POSTAL
# 	,PICKUP_COUNTRY
#     ,AccountRegion
#     ,AccountType
#     ,AccountName 
#     ,AccountNumber
#     ,is_semi_orchestrated
#     ORDER BY (SELECT NULL)) as rn
#  from
# 	(
# 	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
# 		,FTO.GLD_WAREHOUSE_MAPPED_KEY
# 		,FTO.CLIENT_SDUK		--T2.2 					 
# 		,FTO.SOURCE_SYSTEM_KEY
# 		,FTO.SOURCE_SYSTEM_NAME
# 		,FTO.TransactionTypeId
# 		,MA.MilestoneName
# 		,MA.ActivityCode
# 		,MA.ActivityName
# 		,MA.Milestone_Completion_Flag
# 		,nvl(FTO.UPS_TRANSPORT_INBOUND_ORDER_NUMBER, FTO.UPS_ORDER_NUMBER) AS UPSOrderNumber
# 		,CASE 
# 			WHEN FTO.IS_MANAGED = 0
# 				THEN FTO.UPS_ORDER_NUMBER
# 			ELSE NULL
# 			END UPSASNNumber
# 		,FA.ACTIVITY_DATE
#         ,FA.UTC_ACTIVITY_DATE --C1.0
# 		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
# 		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
																										 
# 		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
# 		,FA.TRACKING_NUMBER
# 		,FA.SEGMENT_ID
# 		,FA.ACTIVITY_NOTES
# 		,FA.VENDOR_NAME
# 		,FA.PROOF_OF_DELIVERY_NAME
# 		,FA.CARRIER_TYPE
# 		,FA.LOAD_TRACK_SDUK
# 		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
# 		,FA.TIME_ZONE
# 		,FA.LOGI_NEXT_FLAG
# 		,FA.PROOF_OF_DELIVERY_LOCATION
# 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0----
# 		,cast(null as string) as LATITUDE --,FA.LATITUDE
# 		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
# 		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
#         ,FA.CREATION_DATE_KEY
#         ,FA.CREATION_MONTH_KEY
#         ,FA.PICKUP_CITY			--T3.2
# 		,FA.PICKUP_PROVINCE		--T3.2
# 		,FA.PICKUP_POSTAL		--T3.2
# 		,FA.PICKUP_COUNTRY		--T3.2
#         ,FTO.AccountRegion  ---C1.1
# 		,FTO.AccountType   ---C1.1
# 		,FTO.AccountName   ---C1.1
# 		,FTO.AccountNumber  ---C1.1
#   		,FTO.is_semi_orchestrated   --T4.0
# 	FROM fact_order FTO
# 	INNER JOIN sc360_uat.sc360_silver_ps.fact_milestone_activity FA ON FA.Source_system_key in ('') and CREATION_DATE_KEY in ('') and  FA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
#         AND FA.SOURCE_SYSTEM_KEY in (1002) --T3.0
#     and (FA.ACTIVITY_DATE between case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end - 90 and case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end + 90
#          or
#          case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
#          )
# 	LEFT JOIN sc360_uat.sc360_metadata_ps.map_milestone_activity MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
# 		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
	
# 	UNION ALL
	
# 	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
# 		,FTO.GLD_WAREHOUSE_MAPPED_KEY
# 		,FTO.CLIENT_SDUK		--T2.2				 
# 		,FTO.SOURCE_SYSTEM_KEY
# 		,FTO.SOURCE_SYSTEM_NAME
# 		,FTO.TransactionTypeId
# 		,MA.MilestoneName
# 		,MA.ActivityCode
# 		,MA.ActivityName
# 		,MA.Milestone_Completion_Flag
# 		,FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
# 		,CASE 
# 			WHEN FTO.IS_MANAGED = 0
# 				THEN FTO.UPS_ORDER_NUMBER
# 			ELSE NULL
# 			END UPSASNNumber
# 		,FA.ACTIVITY_DATE
#         ,FA.UTC_ACTIVITY_DATE 	--C1.0
# 		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
# 		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
																										 
# 		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
# 		,FA.TRACKING_NUMBER
# 		,FA.SEGMENT_ID
# 		,FA.ACTIVITY_NOTES
# 		,FA.VENDOR_NAME
# 		,FA.PROOF_OF_DELIVERY_NAME
# 		,FA.CARRIER_TYPE
# 		,FA.LOAD_TRACK_SDUK
# 		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
# 		,FA.TIME_ZONE
# 		,FA.LOGI_NEXT_FLAG
# 		,FA.PROOF_OF_DELIVERY_LOCATION
# 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0---- 
# 		--,FA.PROOF_OF_DELIVERY_DATE_TIME
# 		,cast(null as string) as LATITUDE --,FA.LATITUDE
# 		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
# 		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
#         ,fa.CREATION_DATE_KEY
#         ,fa.CREATION_MONTH_KEY
#         ,FA.PICKUP_CITY			--T3.2
# 		,FA.PICKUP_PROVINCE		--T3.2
# 		,FA.PICKUP_POSTAL		--T3.2
# 		,FA.PICKUP_COUNTRY		--T3.2
#         ,FTO.AccountRegion  ---C1.1
# 		,FTO.AccountType   ---C1.1
# 		,FTO.AccountName   ---C1.1
# 		,FTO.AccountNumber  ---C1.1
#   		,FTO.is_semi_orchestrated  --T4.0
# 	FROM fact_order FTO
# 	INNER JOIN sc360_uat.sc360_silver_ps.fact_milestone_activity FA ON FA.Source_system_key in ('') and CREATION_DATE_KEY in ('') and  FA.UPS_ORDER_NUMBER = FTO.UPS_TRANSPORT_ORDER_NUMBER
#         AND FA.SOURCE_SYSTEM_KEY in (1002) --T3.0
# 		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY 
#     and (FA.ACTIVITY_DATE between case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end - 90 and case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end + 90
#          or
#          FA.ACTIVITY_DATE =  case when date('sc360_cosmos_1002_premium') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
#          )
# 	LEFT JOIN sc360_uat.sc360_metadata_ps.map_milestone_activity MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
# 		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY) as temp
# 		where temp.rn = 1
	

# COMMAND ----------

# %sql

# WITH fact_order
# AS (
# 	SELECT  FTO.UPS_ORDER_NUMBER
#         ,FTO.CLIENT_SDUK AS CLIENT_SDUK  --T2.3 			 
# 		,FTO.cust_GLD_ACCOUNT_MAPPED_KEY GLD_ACCOUNT_MAPPED_KEY
# 		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY 
# 		,fto.warehosue_GLD_WAREHOUSE_MAPPED_KEY GLD_WAREHOUSE_MAPPED_KEY
# 		,FTO.SOURCE_SYSTEM_KEY 
# 		,FTO.SOURCE_SYSTEM_NAME --version 1.1
#         ,FTTR.UPS_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER --T2.0 change
# 		,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
# 		--,FTO.TRANSACTION_TYPE_ID AS TransactionTypeId
#         ,CASE WHEN dst.upsOrderNumber is not null THEN dst.TransactionTypeId ELSE FTO.TRANSACTION_TYPE_ID END AS TransactionTypeId --T4.0
# 		,FTO.IS_MANAGED
#         ,fto.is_inbound
#         ,fto.CARRIER_CARRIER_CODE
#         ,FTO.service_SERVICE_NAME
#         ,FTO.local_SERVICE_NAME
#         ,FTO.local_CARRIERNAME
#         ,FTO.CARRIER_CARRIER_NAME
#         ,FTO.local_SERVICELEVELNAME
#         ,FTO.CARRIER_LEVEL_OF_SERVICE_DESC
#         ,FTO.CARRIER_LEVEL_OF_SERVICE_CODE
#         ,fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER as AccountNumber   --C1.1
# 		,fto.is_deleted is_deleted
# 		,FTTR.LEVEL_OF_SERVICE_CODE                 AS 	LEVEL_OF_SERVICE_CODE
#         ,FTTR.CARRIER_CODE                 			AS 	CARRIER_CODE
#         ,FTO.cust_COUNTRY as AccountRegion     ---C1.1
# 		,FTO.cust_ACCOUNT_TYPE as AccountType ---C1.1
#   		,FTO.cust_CUSTOMER_ACCOUNT_NAME as AccountName     ---C1.1
#         ,case when dst.upsOrderNumber  is not null then 1 else 0 end as is_semi_orchestrated    --T4.0
#         ,FTO.IS_INTERNATIONAL    --T4.0    
# 	FROM sc360_uat.sc360_silver_ps.fact_order FTO
# 	join delta d on FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number
#     AND FTO.SOURCE_SYSTEM_KEY in (1002) --T3.0  
# 		 LEFT JOIN sc360_uat.sc360_silver_ps.fact_transportation FTTR ON (
# 			CASE 
# 				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
# 					THEN nvl(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
# 				ELSE FTTR.SOURCE_SYSTEM_KEY
# 				END = FTO.SOURCE_SYSTEM_KEY
# 			AND CASE 
# 				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
# 					THEN FTTR.UPS_WMS_ORDER_NUMBER
# 				ELSE FTTR.UPS_ORDER_NUMBER
# 				END = FTO.UPS_ORDER_NUMBER
# 			)
# 		left join semi_stitched_orders dst on FTO.source_system_key = dst.SourceSystemKey and FTO.ups_order_Number = dst.upsOrderNumber  --T4.0
# 		--and case when FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then FTO.CLIENT_SDUK = dst.CLIENT_SDUK  ELSE TRUE end  --T4.0    
# 	where FTO.onboarded_customer_flag = 1
# 	AND NOT (
# 	NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
# 	AND FTO.SOURCE_SYSTEM_KEY = 1002
#     AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.0
# 	) 
#     --QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
# 	)
	
# ,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
# AS (	
# SELECT TBL.SOURCE_SYSTEM_KEY AS SourceSystemKey
# 	,TBL.SOURCE_SYSTEM_NAME AS SourceSystemName
# 	,TBL.GLD_ACCOUNT_MAPPED_KEY AS AccountId
# 	,TBL.GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
#     ,TBL.CLIENT_SDUK --T2.3 							
# 	,TBL.UPSOrderNumber
# 	,TBL.UPSASNNumber
# 	,TBL.TRACKING_NUMBER AS TrackingNumber
# 	,TBL.TransactionTypeId
# 	,cast(null as string) AS MilestoneId
# 	,TM.MilestoneName AS MilestoneName
#     ,TM.TransactionTypeName
# 	,cast(null as string) AS ActivityId
# 	,TBL.ActivityName AS ActivityName
# 	,TBL.ACTIVITY_DATE AS ActivityDate
#     ,TBL.UTC_ACTIVITY_DATE AS UTC_ActivityDate --C1.0
# 	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_ActivityDate --C1.0
# 	,CASE 
# 		WHEN TBL.ACTIVITY_DATE IS NULL
# 			THEN 'N'
# 		ELSE 'Y'
# 		END AS ActivityCompletionFlag
# 	,TBL.PLANNED_MILESTONE_DATE AS PlannedMilestoneDate
# 	,CASE 
# 		WHEN TBL.Milestone_Completion_Flag = 'Y'
# 			THEN TBL.ACTIVITY_DATE
# 		END AS MilestoneDate
#     ,CASE 
# 		WHEN TBL.Milestone_Completion_Flag = 'Y'
# 			THEN TBL.UTC_ACTIVITY_DATE
# 		END AS UTC_MilestoneDate --C1.0
# 	,CASE 
# 		WHEN TBL.Milestone_Completion_Flag = 'Y'
# 			THEN TBL.TZ_OFFSET_ACTIVITY_DATE
# 		END AS TZ_OFFSET_MilestoneDate	--C1.0
# 	,CASE 
# 		WHEN TBL.Milestone_Completion_Flag <> 'Y'
# 			THEN 'N'
# 		ELSE TBL.Milestone_Completion_Flag
# 		END AS MilestoneCompletionFlag
# 	,TM.MilestoneOrder
# 	,'' AS CurrentMilestoneFlag
# 	,TBL.SEGMENT_ID
# 	,TBL.ACTIVITY_NOTES
# 	,TBL.VENDOR_NAME
# 	,TBL.PROOF_OF_DELIVERY_NAME
# 	,TBL.CARRIER_TYPE
# 	,0 AS P_Flag
# 	,TBL.LOAD_TRACK_SDUK
# 	,TBL.ActivityCode
# 	,TBL.FTZ_STATUS
# 	,TBL.TIME_ZONE TimeZone
# 	,TBL.LOGI_NEXT_FLAG
# 	,TBL.PROOF_OF_DELIVERY_LOCATION
# 	,TBL.PROOF_OF_DELIVERY_DATE_TIME
# 	,TBL.LATITUDE
# 	,TBL.LONGITUDE
#     ,TBL.is_deleted
#     ,TBL.CREATION_DATE_KEY
#     ,TBL.CREATION_MONTH_KEY
#     ,TBL.PICKUP_CITY		--T3.2
# 	,TBL.PICKUP_PROVINCE	--T3.2
# 	,TBL.PICKUP_POSTAL		--T3.2
# 	,TBL.PICKUP_COUNTRY		--T3.2
#     ,TBL.AccountRegion  ---C1.1
#     ,TBL.AccountType   --C1.1
#     ,TBL.AccountName   --C1.1
#     ,TBL.AccountNumber  --C1.1
#     ,TBL.is_semi_orchestrated      --T4.0
# FROM (select * from 
#   (
#     select *, row_number() over(partition by SOURCE_SYSTEM_KEY
# 	,SOURCE_SYSTEM_NAME
# 	,GLD_ACCOUNT_MAPPED_KEY
# 	,GLD_WAREHOUSE_MAPPED_KEY
# 	,CLIENT_SDUK 
# 	,UPSOrderNumber
# 	,UPSASNNumber
# 	,TRACKING_NUMBER
# 	,TransactionTypeId
# 	,ActivityName
# 	,ACTIVITY_DATE
#   ,UTC_ACTIVITY_DATE
#  	,TZ_OFFSET_ACTIVITY_DATE
#     ,Milestone_Completion_Flag
# 	,CASE 
# 		WHEN ACTIVITY_DATE IS NULL
# 			THEN 'N'
# 		ELSE 'Y'
# 		END
# 	,PLANNED_MILESTONE_DATE
# 	,CASE 
# 		WHEN Milestone_Completion_Flag = 'Y'
# 			THEN ACTIVITY_DATE
# 		END
# 	,CASE 
# 		WHEN Milestone_Completion_Flag <> 'Y'
# 			THEN 'N'
# 		ELSE Milestone_Completion_Flag
# 		END
# 	,SEGMENT_ID
# 	,ACTIVITY_NOTES
# 	,VENDOR_NAME
# 	,PROOF_OF_DELIVERY_NAME
# 	,CARRIER_TYPE
# 	,LOAD_TRACK_SDUK
# 	,ActivityCode
# 	,FTZ_STATUS
# 	,TIME_ZONE
# 	,LOGI_NEXT_FLAG
# 	,PROOF_OF_DELIVERY_LOCATION
# 	,PROOF_OF_DELIVERY_DATE_TIME
# 	,LATITUDE
# 	,LONGITUDE
#     ,is_deleted
#     ,CREATION_DATE_KEY
#     ,CREATION_MONTH_KEY
#     ,PICKUP_CITY
# 	,PICKUP_PROVINCE
# 	,PICKUP_POSTAL
# 	,PICKUP_COUNTRY
#     ,AccountRegion
#     ,AccountType
#     ,AccountName 
#     ,AccountNumber
#     ,is_semi_orchestrated
#     ORDER BY (SELECT NULL)) as rn
#  from
# 	(
# 	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
# 		,FTO.GLD_WAREHOUSE_MAPPED_KEY
# 		,FTO.CLIENT_SDUK		--T2.2 					 
# 		,FTO.SOURCE_SYSTEM_KEY
# 		,FTO.SOURCE_SYSTEM_NAME
# 		,FTO.TransactionTypeId
# 		,MA.MilestoneName
# 		,MA.ActivityCode
# 		,MA.ActivityName
# 		,MA.Milestone_Completion_Flag
# 		,nvl(FTO.UPS_TRANSPORT_INBOUND_ORDER_NUMBER, FTO.UPS_ORDER_NUMBER) AS UPSOrderNumber
# 		,CASE 
# 			WHEN FTO.IS_MANAGED = 0
# 				THEN FTO.UPS_ORDER_NUMBER
# 			ELSE NULL
# 			END UPSASNNumber
# 		,FA.ACTIVITY_DATE
#         ,FA.UTC_ACTIVITY_DATE --C1.0
# 		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
# 		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
																										 
# 		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
# 		,FA.TRACKING_NUMBER
# 		,FA.SEGMENT_ID
# 		,FA.ACTIVITY_NOTES
# 		,FA.VENDOR_NAME
# 		,FA.PROOF_OF_DELIVERY_NAME
# 		,FA.CARRIER_TYPE
# 		,FA.LOAD_TRACK_SDUK
# 		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
# 		,FA.TIME_ZONE
# 		,FA.LOGI_NEXT_FLAG
# 		,FA.PROOF_OF_DELIVERY_LOCATION
# 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0----
# 		,cast(null as string) as LATITUDE --,FA.LATITUDE
# 		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
# 		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
#         ,FA.CREATION_DATE_KEY
#         ,FA.CREATION_MONTH_KEY
#         ,FA.PICKUP_CITY			--T3.2
# 		,FA.PICKUP_PROVINCE		--T3.2
# 		,FA.PICKUP_POSTAL		--T3.2
# 		,FA.PICKUP_COUNTRY		--T3.2
#         ,FTO.AccountRegion  ---C1.1
# 		,FTO.AccountType   ---C1.1
# 		,FTO.AccountName   ---C1.1
# 		,FTO.AccountNumber  ---C1.1
#   		,FTO.is_semi_orchestrated   --T4.0
# 	FROM fact_order FTO
# 	INNER JOIN sc360_uat.sc360_silver_ps.fact_milestone_activity FA ON FA.Source_system_key in ('') and CREATION_DATE_KEY in ('') and  FA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
#         AND FA.SOURCE_SYSTEM_KEY in (1002) --T3.0
#     and (FA.ACTIVITY_DATE between case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end - 90 and case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end + 90
#          or
#          case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
#          )
# 	LEFT JOIN sc360_uat.sc360_metadata_ps.map_milestone_activity MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
# 		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
	
# 	UNION ALL
	
# 	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
# 		,FTO.GLD_WAREHOUSE_MAPPED_KEY
# 		,FTO.CLIENT_SDUK		--T2.2				 
# 		,FTO.SOURCE_SYSTEM_KEY
# 		,FTO.SOURCE_SYSTEM_NAME
# 		,FTO.TransactionTypeId
# 		,MA.MilestoneName
# 		,MA.ActivityCode
# 		,MA.ActivityName
# 		,MA.Milestone_Completion_Flag
# 		,FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
# 		,CASE 
# 			WHEN FTO.IS_MANAGED = 0
# 				THEN FTO.UPS_ORDER_NUMBER
# 			ELSE NULL
# 			END UPSASNNumber
# 		,FA.ACTIVITY_DATE
#         ,FA.UTC_ACTIVITY_DATE 	--C1.0
# 		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
# 		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
																										 
# 		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
# 		,FA.TRACKING_NUMBER
# 		,FA.SEGMENT_ID
# 		,FA.ACTIVITY_NOTES
# 		,FA.VENDOR_NAME
# 		,FA.PROOF_OF_DELIVERY_NAME
# 		,FA.CARRIER_TYPE
# 		,FA.LOAD_TRACK_SDUK
# 		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
# 		,FA.TIME_ZONE
# 		,FA.LOGI_NEXT_FLAG
# 		,FA.PROOF_OF_DELIVERY_LOCATION
# 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0---- 
# 		--,FA.PROOF_OF_DELIVERY_DATE_TIME
# 		,cast(null as string) as LATITUDE --,FA.LATITUDE
# 		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
# 		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
#         ,fa.CREATION_DATE_KEY
#         ,fa.CREATION_MONTH_KEY
#         ,FA.PICKUP_CITY			--T3.2
# 		,FA.PICKUP_PROVINCE		--T3.2
# 		,FA.PICKUP_POSTAL		--T3.2
# 		,FA.PICKUP_COUNTRY		--T3.2
#         ,FTO.AccountRegion  ---C1.1
# 		,FTO.AccountType   ---C1.1
# 		,FTO.AccountName   ---C1.1
# 		,FTO.AccountNumber  ---C1.1
#   		,FTO.is_semi_orchestrated  --T4.0
# 	FROM fact_order FTO
# 	INNER JOIN sc360_uat.sc360_silver_ps.fact_milestone_activity FA ON FA.Source_system_key in ('') and CREATION_DATE_KEY in ('') and  FA.UPS_ORDER_NUMBER = FTO.UPS_TRANSPORT_ORDER_NUMBER
#         AND FA.SOURCE_SYSTEM_KEY in (1002) --T3.0
# 		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY 
#     and (FA.ACTIVITY_DATE between case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end - 90 and case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end + 90
#          or
#          FA.ACTIVITY_DATE =  case when date('sc360_cosmos_1002_premium') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
#          )
# 	LEFT JOIN sc360_uat.sc360_metadata_ps.map_milestone_activity MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
# 		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
#       )
#     ) as temp
# 		where temp.rn = 1
# 	) TBL
# LEFT JOIN sc360_uat.sc360_metadata_ps.map_transactiontype_milestone TM ON TBL.TransactionTypeId = TM.TransactionTypeId
# 	AND TBL.MilestoneName = TM.MilestoneName
# )

# ,MAX_Milestone_tv
# AS
# (
# SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MAX(MilestoneOrder) AS MilestoneOrder          
# FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG   
# where ActivityDate is not null and ActivityDate >=current_date - 90
# and is_semi_orchestrated = 0   --T4.0
# GROUP BY UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK

# --union  --T4.0
# --select UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MaxMilestoneOrder  
# --from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
# --where MilestoneOrder is not null and ActivityDate is not null and ActivityDate >=current_date - 90
# --and is_semi_orchestrated = 1
# --group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
# --qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1

# )

# ,Current_MAX_Milestone as
# (
# SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,MIN(UTC_ActivityDate) AS UTC_ActivityDate,MAX(MilestoneOrder) AS MilestoneOrder      
# FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG         
# WHERE MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
# and is_semi_orchestrated = 0  --T4.0
# GROUP BY UPSOrderNumber, SourceSystemKey, AccountId ,CLIENT_SDUK   

# --union  --T4.0
# --select UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,
# --MIN(UTC_ActivityDate) AS UTC_ActivityDate  
# --,MAX(MilestoneOrder) AS MaxMilestoneOrder   
# --from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
# --where MilestoneOrder is not null and MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
# --and is_semi_orchestrated = 1
# --group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
# --qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1
# ),
# Current_Milestone as
# (    
# SELECT    
# NVL(CMA.UPSOrderNumber,MM.UPSOrderNumber) UPSOrderNumber, MM.SourceSystemKey,MM.AccountId,  MM.CLIENT_SDUK, 
# ActivityDate,  
# CASE WHEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder) = MM.MilestoneOrder   
# 	 THEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder)   
# 	 ELSE CMA.MilestoneOrder+1 END MilestoneOrder        
# FROM MAX_Milestone_tv MM       
# LEFT JOIN Current_MAX_Milestone CMA      
# ON MM.UPSOrderNumber = CMA.UPSOrderNumber AND MM.SourceSystemKey = CMA.SourceSystemKey AND MM.AccountId = CMA.AccountId   ) 

# ,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1
# AS 
# (
# select SO.SourceSystemKey
#         ,SO.SourceSystemName
#         ,SO.AccountId
# 		,SO.CLIENT_SDUK 	
#         ,SO.FacilityId
#         ,SO.UPSOrderNumber
#         ,SO.UPSASNNumber
#         ,SO.TrackingNumber
#         ,SO.TransactionTypeId
#         ,SO.MilestoneId
#         ,SO.TransactionTypeName
#         ,SO.MilestoneName
#         ,SO.ActivityId
#         ,SO.ActivityName
#         --,SO.ACTIVITY_STATUS
#         ,SO.ActivityDate
#         ,SO.UTC_ActivityDate	--C1.0
#         ,SO.TZ_OFFSET_ActivityDate	--C1.0
#         ,SO.ActivityCompletionFlag
#         ,SO.PlannedMilestoneDate
#         ,SO.MilestoneDate
#         ,SO.UTC_MilestoneDate	--C1.0
#         ,SO.TZ_OFFSET_MilestoneDate	--C1.0
#         ,SO.MilestoneCompletionFlag
#         ,SO.MilestoneOrder
#         ,case WHEN CM.UPSOrderNumber is not null THEN 'Y' END as CurrentMilestoneFlag
#         ,SO.SEGMENT_ID
#         ,SO.ACTIVITY_NOTES
#         ,SO.VENDOR_NAME
#         ,SO.PROOF_OF_DELIVERY_NAME
#         ,SO.CARRIER_TYPE
#         ,SO.P_Flag
#         ,SO.LOAD_TRACK_SDUK
#         ,SO.ActivityCode
#         ,SO.FTZ_STATUS
#         ,SO.TimeZone
#         ,SO.LOGI_NEXT_FLAG
#         ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
#         ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
#         ,SO.LATITUDE --UPSGLD-14945
#         ,SO.LONGITUDE --UPSGLD-14945
#         ,SO.is_deleted
#         ,SO.CREATION_DATE_KEY
#         ,SO.CREATION_MONTH_KEY
#         ,SO.PICKUP_CITY			--T3.2
# 		,SO.PICKUP_PROVINCE		--T3.2
# 		,SO.PICKUP_POSTAL		--T3.2
# 		,SO.PICKUP_COUNTRY		--T3.2
#         ,SO.AccountRegion  ---C1.1
# 		,SO.AccountType   ---C1.1
# 		,SO.AccountName   ---C1.1
# 		,SO.AccountNumber  ---C1.1
#         FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG SO        
#         LEFT JOIN Current_Milestone CM      
#             ON SO.UPSOrderNumber = CM.UPSOrderNumber    
#             AND SO.MilestoneOrder = CM.MilestoneOrder
#             AND SO.SourceSystemKey = CM.SourceSystemKey
#             AND SO.AccountId = CM.AccountId
# 			 ) --T2.2 
# ,exclude_temp 
# as
# ( 
# SELECT distinct UPSOrderNumber,SourceSystemKey, AccountId,CLIENT_SDUK
#   FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 
#   WHERE  CurrentMilestoneFlag = 'Y' and ActivityDate is null
# )
# , carrier
# as
# (
# select
#   fto.Ups_Order_Number UPSOrderNumber,
#   fto.Source_System_Key SourceSystemKey,
#   fto.is_inbound,
#   FTO.CLIENT_SDUK, -- T2.2  							
#   max(fto.DP_SERVICELINE_KEY) as DP_SERVICELINE_KEY,
#   array_sort(collect_set(
#     named_struct(
#       'carrierCode',
																									   
#       fto.CARRIER_CARRIER_CODE,
#       'CarrierName',
#       CASE
																									
#         WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
#         WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN FTO.local_CARRIERNAME
#         ELSE FTO.CARRIER_CARRIER_NAME
#       END,
#       'shipmentServiceLevel',CASE
																																							 
#         WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
#         WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
#           '-',
#           RIGHT(FTO.local_SERVICELEVELNAME, 7),
#           FTO.service_SERVICE_NAME
#         )
#         ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
#       END,
#       'shipmentServiceLevelCode',
#       CASE
																																							 
#         WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
#         WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
#           '-',
#           RIGHT(FTO.local_SERVICELEVELNAME, 7),
#           FTO.service_SERVICE_NAME
#         )
#         ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
#       END,
#       'Account_number',
#        fto.AccountNumber  ---C1.1
#     )
#   )) AS CarrierServiceDetails
# from
#   fact_order fto
# group by
#   fto.UPS_Order_Number,
#   fto.Source_System_Key,
#   fto.is_inbound,
#   fto.CLIENT_SDUK	 
# )
#  select 
#      md5(concat_ws(',',SO.SourceSystemKey,SO.UPSOrderNumber,SO.TransactionTypeId,SO.LOAD_TRACK_SDUK,SO.CLIENT_SDUK)) AS id
#          ,SO.UPSOrderNumber as UpsOrderNumber
#          ,SO.SourceSystemKey
#          ,SO.SourceSystemName
#         ,ca.is_inbound
#         ,ca.DP_SERVICELINE_KEY
#         ,SO.AccountId
#         ,SO.FacilityId
#         ,SO.MilestoneOrder
#         ,SO.MilestoneName
#         ,SO.MilestoneCompletionFlag
#         ,date_format(SO.MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') MilestoneDate
#         ,date_format(SO.UTC_MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_MilestoneDate --C1.0
#         ,SO.TZ_OFFSET_MilestoneDate TZ_OFFSET_MilestoneDate	--C1.0
#         ,SO.ActivityCode
#         ,SO.ActivityName
#         ,date_format(SO.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') ActivityDate
#         ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_ActivityDate --C1.0
#         ,SO.TZ_OFFSET_ActivityDate TZ_OFFSET_ActivityDate		--C1.0
#         ,date_format(SO.ActivityDate, 'yyyy-MM-dd') ActivityDateShort
#         ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd') UTC_ActivityDateShort	--C1.0
#         ,SO.TZ_OFFSET_ActivityDate TZ_OFFSET_ActivityDateShort		--C1.0
#         ,SO.ACTIVITY_NOTES
#         ,SO.ActivityCompletionFlag
#         ,SO.CARRIER_TYPE
#         ,SO.FTZ_STATUS as FTZStatus
#         ,SO.LOGI_NEXT_FLAG
#         ,SO.PROOF_OF_DELIVERY_NAME
#         ,date_format(SO.PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') PlannedMilestoneDate
#         ,SO.SEGMENT_ID
#         ,SO.TimeZone
#         ,SO.TrackingNumber
#         ,SO.UPSASNNumber
#         ,SO.VENDOR_NAME
#         ,SO.TransactionTypeId
#         ,SO.TransactionTypeName
#         ,SO.LOAD_TRACK_SDUK
#         ,ca.CarrierServiceDetails
#         ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
#         ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
#         ,SO.LATITUDE --UPSGLD-14945
#         ,SO.LONGITUDE --UPSGLD-14945
#         -----cosmos columns ends here---------------------
#         ,cast(null as string) Source_Activity_Code
#         ,cast(null as string) Source_Activity_Name
#         ,SO.MilestoneId
#         ,SO.ActivityId
#         ,case WHEN (EX.UPSOrderNumber is null and MM.UPSOrderNumber is not null) THEN 'Y' 
#               ELSE SO.CurrentMilestoneFlag 
#          END as CurrentMilestoneFlag
#         ,SO.P_Flag
#         ,case when SO.ActivityDate is null then 1 else so.is_deleted end as is_deleted
#         ,SO.CREATION_DATE_KEY
#         ,SO.CREATION_MONTH_KEY
#         ,SO.PICKUP_CITY			--T3.2
# 		,SO.PICKUP_PROVINCE		--T3.2
# 		,SO.PICKUP_POSTAL		--T3.2
# 		,SO.PICKUP_COUNTRY		--T3.2
#         ,SO.AccountRegion  ---C1.1
# 		,SO.AccountType   ---C1.1
# 		,SO.AccountName   ---C1.1
# 		,SO.AccountNumber  ---C1.1
#         FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 SO
#         LEFT JOIN exclude_temp EX
#             ON (  SO.UPSOrderNumber = EX.UPSOrderNumber    
#                  AND SO.SourceSystemKey = EX.SourceSystemKey
#                  AND SO.AccountId = EX.AccountId
#                  ) -- T2.2
#         LEFT JOIN MAX_Milestone_tv MM      
#             ON
#           ( SO.UPSOrderNumber = MM.UPSOrderNumber    
#             AND SO.MilestoneOrder = MM.MilestoneOrder
#             AND SO.SourceSystemKey = MM.SourceSystemKey
#             AND SO.AccountId = MM.AccountId
#            ) 
#          left join carrier ca
#          ON so.UPSOrderNumber = ca.UPSOrderNumber 
#   AND so.SourceSystemKey = ca.SourceSystemKey
									  
        

# COMMAND ----------

        # logger.info('Getting source query')
        # source_query = get_query(hwm,days_back,part_key,source_system_key )
        # print(source_query)
        # logger.info('Soft Delete start ...')            #T1.0
        # df_orch_orders =spark.sql(get_query_orch_orders(hwm,days_back,source_system_key))
        # df_orch_orders.createOrReplaceTempView("orch_orders")              
        # spark.sql(soft_delete_query(source_system_key,hwm,days_back)) #T1.0
        # logger.info('Soft Delete completed ...')        #T1.0
        # logger.info('Reading source data...')
        # src_df = spark.sql(source_query)

        # ## SCD1 dl_hash
        # logger.debug("Generating hash")
        # columns = src_df.schema.fieldNames()
        # logger.debug("columns: {columns}".format(columns=columns))
        # hash_exclude_col = []
        # logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        # hash_col = subtract_list(columns,hash_exclude_col)
        # logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

        # logger.debug("Adding hash")
        # src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        
        # ## SCD1 primary keys
        # primary_keys = ['id']
        # logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        # ## Partition information
        # source_system_key_part = ''
        # partition_keys_value_string = unique_partitions_target
        # partition_keys_value_string = source_system_key_part + partition_keys_value_string
        # logger.info(f'partition_key_string: {partition_keys_value_string}')  #v3.0

        # logger.debug("Adding audit columns")
        # src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
        # print(src_df.count())
        # logger.info(f'Merging to delta table : {target_table}')
        # mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        # logger.info(f'Merging to delta table finished: {target_table}')

        # ## Audit success
        # audit_result['status'] = 'success'
        # audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        # logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        # audit(audit_result)       


# COMMAND ----------


    # logger.info('Main function is running')
    
    # ############################ notebook Variable #################################################
    # schema= gold_db
    # table_name = 'digital_summary_milestone_activity_test'
    # target_table = f'{schema}.{table_name}'
    # #source=schema
    # source=  f'{hwm_reference}' #T2.2
    # ################################################################################################
    
    
    # ############################ ETL AUDIT #########################################################
    # pid = get_pid()
    # logger.info(f"pid: {pid}")
    # audit_result['process_id'] = pid
    # audit_result['process_name'] = 'pr_load_summary_milestone_activity_test' ####Notebook name
    # audit_result['process_type'] = source
    # audit_result['layer'] = schema
    # audit_result['table_name'] = table_name
    # audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    # audit_result['start_time'] = start_time
    # ##################################################################################################
  
                
    # try:
                
    #     ############################ GET HWM #########################################################
    #     logger.info('getting hwm')
    #     ##hwm changes added c1.2 -- start
    #     new_silver_hwm = get_silver_highwatermark(v_job_name,v_task_name,source_system_key)
    #     if override_hwm == '' and overall_override_hwm == '':
    #         existing_gold_hwm = get_hwm(source,table_name)
    #         if(not new_silver_hwm):
    #           logger.info('getting hwm from delta control table')
    #           hwm = existing_gold_hwm
    #         elif(existing_gold_hwm < new_silver_hwm):
    #           logger.info('getting hwm from delta control table')
    #           hwm = existing_gold_hwm
    #         else:
    #           logger.info('getting new hwm from tbl_highwatermark_control table')
    #           hwm = new_silver_hwm
    #     ##hwm changes added c1.2 -- end
    #     else:
    #         logger.info('getting override hwm')
    #         if override_hwm == '':
    #             hwm = overall_override_hwm
    #         else:
    #             hwm = override_hwm
    #     logger.info('hwm: {hwm}'.format(hwm=hwm))
    #     ##################################################################################################
        
        
        
    #     ############################ Get Delta ###################################################
    #     #spark.sql(get_delta_silver(hwm,days_back))   #v1.2
    #     delta =spark.sql(get_delta(hwm,days_back,source_system_key))
    #     ##################################################################################################
        
        
    #     ############################ GET source partitions ###############################################
    #     if hwm!='1900-01-01 00:00:00':

    #         delta.cache() #T3.0
    #         delta.createOrReplaceTempView("delta") #T3.0
    #         logger.info('get_semi_stitched_orders')      #T4.0
    #         semi_stitched_orders = spark.sql(get_semi_stitched_orders(hwm,source_system_key))   #T7.0 
    #         semi_stitched_orders.cache()  #T4.0
    #         logger.info('get_semi_stitched_orders completed')      #T4.0            
    #         semi_stitched_orders.createOrReplaceTempView("semi_stitched_orders")  #T7.0
    #         part_df =spark.sql(get_query_part(hwm,days_back,source_system_key)) #T2.2
    #         part_df.cache()
    #         check = part_df.first()
    #         if check == None:
    #             logger.info(f'Processed Skipped as no data to process.')
                
    #         unique_partitions = partition_key_string(part_df,'["Source_system_key","CREATION_DATE_KEY"]')
    #         #unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey","CREATION_DATE_KEY"]')
    #         unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
    #         unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
    #         part_key = unique_partitions.replace('t.','')
    #     else:
    #         delta.createOrReplaceTempView("delta") #T3.0
    #         logger.info('get_semi_stitched_orders')      #T4.0
    #         semi_stitched_orders = spark.sql(get_semi_stitched_orders(hwm,source_system_key))   #T4.0
    #         logger.info('get_semi_stitched_orders completed')      #T4.0            
    #         semi_stitched_orders.createOrReplaceTempView("semi_stitched_orders")  #T4.0
    #         part_df =spark.sql(get_query_part(hwm,days_back,source_system_key)) #T2.2
    #         part_df.cache()
    #         check = part_df.first()
    #         if check == None:
    #             logger.info(f'Processed Skipped as no data to process.')
                
    #         unique_partitions=partition_key_string(part_df,'["Source_system_key"]')
    #         unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
    #         part_key = unique_partitions.replace('t.','')
    #     logger.info(f'part_key: {part_key}')   #v3.0
    #     ##################################################################################################
        

    #     logger.info('Getting source query')
    #     source_query = get_query(hwm,days_back,part_key,source_system_key )
    #     print(source_query)
    #     logger.info('Soft Delete start ...')            #T1.0
    #     df_orch_orders =spark.sql(get_query_orch_orders(hwm,days_back,source_system_key))
    #     df_orch_orders.createOrReplaceTempView("orch_orders")              
    #     spark.sql(soft_delete_query(source_system_key,hwm,days_back)) #T1.0
    #     logger.info('Soft Delete completed ...')        #T1.0
    #     logger.info('Reading source data...')
    #     src_df = spark.sql(source_query)
        
        
    #     ############################ SCD1 Preparation ####################################################
    #     ## SCD1 dl_hash
    #     logger.debug("Generating hash")
    #     columns = src_df.schema.fieldNames()
    #     logger.debug("columns: {columns}".format(columns=columns))
    #     hash_exclude_col = []
    #     logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
    #     hash_col = subtract_list(columns,hash_exclude_col)
    #     logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

    #     logger.debug("Adding hash")
    #     src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        
    #     ## SCD1 primary keys
    #     primary_keys = ['id']
    #     logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
    #     ## Partition information
    #     source_system_key_part = ''
    #     partition_keys_value_string = unique_partitions_target
    #     partition_keys_value_string = source_system_key_part + partition_keys_value_string
    #     logger.info(f'partition_key_string: {partition_keys_value_string}')  #v3.0
    #     ##################################################################################################

        
    #     logger.debug("Adding audit columns")
    #     src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
    #     ############################ SCD1 processing #####################################################
    #     logger.info(f'Merging to delta table : {target_table}')
    #     mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
    #     logger.info(f'Merging to delta table finished: {target_table}')
    #     ##################################################################################################
                

    #     ## Audit success
    #     audit_result['status'] = 'success'
    #     audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
    #     logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
    #     audit(audit_result)        

    #     ############################ orch merge processing #####################################################
    #     audit_result['process_name'] = 'pr_load_summary_milestone_activity_orch_merge' ####Notebook name
    #     part_df_orch =spark.sql(get_query_part_orch(hwm,days_back,source_system_key)) 
    #     unique_partitions_target_orch=partition_key_string(part_df_orch,'["SourceSystemKey"]')
    #     source_system_key_part_orch = ''
    #     partition_keys_value_string_orch = unique_partitions_target_orch
    #     partition_keys_value_string_orch = source_system_key_part_orch + partition_keys_value_string_orch
    #     logger.info(f'partition_key_string_orch: {partition_keys_value_string_orch}')  #v3.0        
    #     orch_df = spark.sql(get_query_orch(hwm,days_back,part_key,source_system_key))
    #     logger.info(f'Merging to delta table : {target_table}')
    #     mergeToPartitionedDelta(orch_df,target_table,primary_keys,partition_keys_value_string_orch)
    #     logger.info(f'Merging to delta table finished: {target_table}')
    #     ##########################################################################################################


    #     ## Setting HWM
    #     logger.info('setting hwm')
    #     res=set_hwm(source,table_name,start_time,pid)
    #     logger.info(res)  
       
    #     ## Audit success
    #     audit_result['status'] = 'success'
    #     purge_clause = f"ActivityDate < current_date-({days_back}+10)"
    #     audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)  
                      
    #     logger.info('Process finished successfully.')
        
    #     #optimize
    #     # optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)

    #     optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")  #v9.0  #v9.0
        
    #     update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added c1.2
        


    # except Exception as e:
    #     ## Audit failure
    #     audit_result['status'] = 'failed'
    #     audit_result['ERROR_MESSAGE'] = str(e)
        
    #     raise
    # finally:
    #     audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
    #     logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
    #     audit(audit_result)

# COMMAND ----------

# print(source_query)

# COMMAND ----------

# print(src_df.count())

# COMMAND ----------

# source_query_prod = get_query_prod(hwm,days_back,part_key,source_system_key )
# src_df_prod = spark.sql(source_query_prod)
# print(src_df_prod.count())

# COMMAND ----------

  # %sql

  # WITH fact_order
  # AS (
  # 	SELECT  FTO.UPS_ORDER_NUMBER
  #         ,FTO.CLIENT_SDUK AS CLIENT_SDUK  --T2.3 			 
  # 		,FTO.cust_GLD_ACCOUNT_MAPPED_KEY GLD_ACCOUNT_MAPPED_KEY
  # 		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY 
  # 		,fto.warehosue_GLD_WAREHOUSE_MAPPED_KEY GLD_WAREHOUSE_MAPPED_KEY
  # 		,FTO.SOURCE_SYSTEM_KEY 
  # 		,FTO.SOURCE_SYSTEM_NAME --version 1.1
  #         ,FTTR.UPS_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER --T2.0 change
  # 		,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
  # 		--,FTO.TRANSACTION_TYPE_ID AS TransactionTypeId
  #         ,CASE WHEN dst.upsOrderNumber is not null THEN dst.TransactionTypeId ELSE FTO.TRANSACTION_TYPE_ID END AS TransactionTypeId --T4.0
  # 		,FTO.IS_MANAGED
  #         ,fto.is_inbound
  #         ,fto.CARRIER_CARRIER_CODE
  #         ,FTO.service_SERVICE_NAME
  #         ,FTO.local_SERVICE_NAME
  #         ,FTO.local_CARRIERNAME
  #         ,FTO.CARRIER_CARRIER_NAME
  #         ,FTO.local_SERVICELEVELNAME
  #         ,FTO.CARRIER_LEVEL_OF_SERVICE_DESC
  #         ,FTO.CARRIER_LEVEL_OF_SERVICE_CODE
  #         ,fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER as AccountNumber   --C1.1
  # 		,fto.is_deleted is_deleted
  # 		,FTTR.LEVEL_OF_SERVICE_CODE                 AS 	LEVEL_OF_SERVICE_CODE
  #         ,FTTR.CARRIER_CODE                 			AS 	CARRIER_CODE
  #         ,FTO.cust_COUNTRY as AccountRegion     ---C1.1
  # 		,FTO.cust_ACCOUNT_TYPE as AccountType ---C1.1
  #   		,FTO.cust_CUSTOMER_ACCOUNT_NAME as AccountName     ---C1.1
  #         ,case when dst.upsOrderNumber  is not null then 1 else 0 end as is_semi_orchestrated    --T4.0
  #         ,FTO.IS_INTERNATIONAL    --T4.0    
  # 	FROM sc360_uat.sc360_silver_ps.fact_order FTO
  # 	join delta d on FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number
  #     AND FTO.SOURCE_SYSTEM_KEY in (1002) --T3.0  
  # 		 LEFT JOIN sc360_uat.sc360_silver_ps.fact_transportation FTTR ON (
  # 			CASE 
  # 				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
  # 					THEN nvl(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
  # 				ELSE FTTR.SOURCE_SYSTEM_KEY
  # 				END = FTO.SOURCE_SYSTEM_KEY
  # 			AND CASE 
  # 				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
  # 					THEN FTTR.UPS_WMS_ORDER_NUMBER
  # 				ELSE FTTR.UPS_ORDER_NUMBER
  # 				END = FTO.UPS_ORDER_NUMBER
  # 			)
  # 		left join semi_stitched_orders dst on FTO.source_system_key = dst.SourceSystemKey and FTO.ups_order_Number = dst.upsOrderNumber  --T4.0
  # 		--and case when FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then FTO.CLIENT_SDUK = dst.CLIENT_SDUK  ELSE TRUE end  --T4.0    
  # 	where FTO.onboarded_customer_flag = 1
  # 	AND NOT (
  # 	NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
  # 	AND FTO.SOURCE_SYSTEM_KEY = 1002
  #     AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.0
  # 	) 
  #     --QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
  # 	)
    
  # ,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
  # AS (	
  # SELECT distinct TBL.SOURCE_SYSTEM_KEY AS SourceSystemKey
  # 	,TBL.SOURCE_SYSTEM_NAME AS SourceSystemName
  # 	,TBL.GLD_ACCOUNT_MAPPED_KEY AS AccountId
  # 	,TBL.GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
  #     ,TBL.CLIENT_SDUK --T2.3 							
  # 	,TBL.UPSOrderNumber
  # 	,TBL.UPSASNNumber
  # 	,TBL.TRACKING_NUMBER AS TrackingNumber
  # 	,TBL.TransactionTypeId
  # 	,cast(null as string) AS MilestoneId
  # 	,TM.MilestoneName AS MilestoneName
  #     ,TM.TransactionTypeName
  # 	,cast(null as string) AS ActivityId
  # 	,TBL.ActivityName AS ActivityName
  # 	,TBL.ACTIVITY_DATE AS ActivityDate
  #     ,TBL.UTC_ACTIVITY_DATE AS UTC_ActivityDate --C1.0
  # 	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_ActivityDate --C1.0
  # 	,CASE 
  # 		WHEN TBL.ACTIVITY_DATE IS NULL
  # 			THEN 'N'
  # 		ELSE 'Y'
  # 		END AS ActivityCompletionFlag
  # 	,TBL.PLANNED_MILESTONE_DATE AS PlannedMilestoneDate
  # 	,CASE 
  # 		WHEN TBL.Milestone_Completion_Flag = 'Y'
  # 			THEN TBL.ACTIVITY_DATE
  # 		END AS MilestoneDate
  #     ,CASE 
  # 		WHEN TBL.Milestone_Completion_Flag = 'Y'
  # 			THEN TBL.UTC_ACTIVITY_DATE
  # 		END AS UTC_MilestoneDate --C1.0
  # 	,CASE 
  # 		WHEN TBL.Milestone_Completion_Flag = 'Y'
  # 			THEN TBL.TZ_OFFSET_ACTIVITY_DATE
  # 		END AS TZ_OFFSET_MilestoneDate	--C1.0
  # 	,CASE 
  # 		WHEN TBL.Milestone_Completion_Flag <> 'Y'
  # 			THEN 'N'
  # 		ELSE TBL.Milestone_Completion_Flag
  # 		END AS MilestoneCompletionFlag
  # 	,TM.MilestoneOrder
  # 	,'' AS CurrentMilestoneFlag
  # 	,TBL.SEGMENT_ID
  # 	,TBL.ACTIVITY_NOTES
  # 	,TBL.VENDOR_NAME
  # 	,TBL.PROOF_OF_DELIVERY_NAME
  # 	,TBL.CARRIER_TYPE
  # 	,0 AS P_Flag
  # 	,TBL.LOAD_TRACK_SDUK
  # 	,TBL.ActivityCode
  # 	,TBL.FTZ_STATUS
  # 	,TBL.TIME_ZONE TimeZone
  # 	,TBL.LOGI_NEXT_FLAG
  # 	,TBL.PROOF_OF_DELIVERY_LOCATION
  # 	,TBL.PROOF_OF_DELIVERY_DATE_TIME
  # 	,TBL.LATITUDE
  # 	,TBL.LONGITUDE
  #     ,TBL.is_deleted
  #     ,TBL.CREATION_DATE_KEY
  #     ,TBL.CREATION_MONTH_KEY
  #     ,TBL.PICKUP_CITY		--T3.2
  # 	,TBL.PICKUP_PROVINCE	--T3.2
  # 	,TBL.PICKUP_POSTAL		--T3.2
  # 	,TBL.PICKUP_COUNTRY		--T3.2
  #     ,TBL.AccountRegion  ---C1.1
  #     ,TBL.AccountType   --C1.1
  #     ,TBL.AccountName   --C1.1
  #     ,TBL.AccountNumber  --C1.1
  #     ,TBL.is_semi_orchestrated      --T4.0
  # FROM (
  # 	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
  # 		,FTO.GLD_WAREHOUSE_MAPPED_KEY
  # 		,FTO.CLIENT_SDUK		--T2.2 					 
  # 		,FTO.SOURCE_SYSTEM_KEY
  # 		,FTO.SOURCE_SYSTEM_NAME
  # 		,FTO.TransactionTypeId
  # 		,MA.MilestoneName
  # 		,MA.ActivityCode
  # 		,MA.ActivityName
  # 		,MA.Milestone_Completion_Flag
  # 		,nvl(FTO.UPS_TRANSPORT_INBOUND_ORDER_NUMBER, FTO.UPS_ORDER_NUMBER) AS UPSOrderNumber
  # 		,CASE 
  # 			WHEN FTO.IS_MANAGED = 0
  # 				THEN FTO.UPS_ORDER_NUMBER
  # 			ELSE NULL
  # 			END UPSASNNumber
  # 		,FA.ACTIVITY_DATE
  #         ,FA.UTC_ACTIVITY_DATE --C1.0
  # 		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
  # 		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
                                                      
  # 		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
  # 		,FA.TRACKING_NUMBER
  # 		,FA.SEGMENT_ID
  # 		,FA.ACTIVITY_NOTES
  # 		,FA.VENDOR_NAME
  # 		,FA.PROOF_OF_DELIVERY_NAME
  # 		,FA.CARRIER_TYPE
  # 		,FA.LOAD_TRACK_SDUK
  # 		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
  # 		,FA.TIME_ZONE
  # 		,FA.LOGI_NEXT_FLAG
  # 		,FA.PROOF_OF_DELIVERY_LOCATION
  # 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0----
  # 		,cast(null as string) as LATITUDE --,FA.LATITUDE
  # 		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
  # 		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
  #         ,FA.CREATION_DATE_KEY
  #         ,FA.CREATION_MONTH_KEY
  #         ,FA.PICKUP_CITY			--T3.2
  # 		,FA.PICKUP_PROVINCE		--T3.2
  # 		,FA.PICKUP_POSTAL		--T3.2
  # 		,FA.PICKUP_COUNTRY		--T3.2
  #         ,FTO.AccountRegion  ---C1.1
  # 		,FTO.AccountType   ---C1.1
  # 		,FTO.AccountName   ---C1.1
  # 		,FTO.AccountNumber  ---C1.1
  #   		,FTO.is_semi_orchestrated   --T4.0
  # 	FROM fact_order FTO
  # 	INNER JOIN sc360_uat.sc360_silver_ps.fact_milestone_activity FA ON FA.Source_system_key in ('') and CREATION_DATE_KEY in ('') and  FA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
  #         AND FA.SOURCE_SYSTEM_KEY in (1002) --T3.0
  #     and (FA.ACTIVITY_DATE between case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end - 90 and case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end + 90
  #          or
  #          case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
  #          )
  # 	LEFT JOIN sc360_uat.sc360_metadata_ps.map_milestone_activity MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
  # 		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
      
  # 	UNION ALL
    
  # 	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
  # 		,FTO.GLD_WAREHOUSE_MAPPED_KEY
  # 		,FTO.CLIENT_SDUK		--T2.2				 
  # 		,FTO.SOURCE_SYSTEM_KEY
  # 		,FTO.SOURCE_SYSTEM_NAME
  # 		,FTO.TransactionTypeId
  # 		,MA.MilestoneName
  # 		,MA.ActivityCode
  # 		,MA.ActivityName
  # 		,MA.Milestone_Completion_Flag
  # 		,FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
  # 		,CASE 
  # 			WHEN FTO.IS_MANAGED = 0
  # 				THEN FTO.UPS_ORDER_NUMBER
  # 			ELSE NULL
  # 			END UPSASNNumber
  # 		,FA.ACTIVITY_DATE
  #         ,FA.UTC_ACTIVITY_DATE 	--C1.0
  # 		,FA.TZ_OFFSET_ACTIVITY_DATE	--C1.0
  # 		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
                                                      
  # 		,cast(null as string) as PLANNED_MILESTONE_DATE--,FA.PLANNED_MILESTONE_DATE
  # 		,FA.TRACKING_NUMBER
  # 		,FA.SEGMENT_ID
  # 		,FA.ACTIVITY_NOTES
  # 		,FA.VENDOR_NAME
  # 		,FA.PROOF_OF_DELIVERY_NAME
  # 		,FA.CARRIER_TYPE
  # 		,FA.LOAD_TRACK_SDUK
  # 		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
  # 		,FA.TIME_ZONE
  # 		,FA.LOGI_NEXT_FLAG
  # 		,FA.PROOF_OF_DELIVERY_LOCATION
  # 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0---- 
  # 		--,FA.PROOF_OF_DELIVERY_DATE_TIME
  # 		,cast(null as string) as LATITUDE --,FA.LATITUDE
  # 		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
  # 		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
  #         ,fa.CREATION_DATE_KEY
  #         ,fa.CREATION_MONTH_KEY
  #         ,FA.PICKUP_CITY			--T3.2
  # 		,FA.PICKUP_PROVINCE		--T3.2
  # 		,FA.PICKUP_POSTAL		--T3.2
  # 		,FA.PICKUP_COUNTRY		--T3.2
  #         ,FTO.AccountRegion  ---C1.1
  # 		,FTO.AccountType   ---C1.1
  # 		,FTO.AccountName   ---C1.1
  # 		,FTO.AccountNumber  ---C1.1
  #   		,FTO.is_semi_orchestrated  --T4.0
  # 	FROM fact_order FTO
  # 	INNER JOIN sc360_uat.sc360_silver_ps.fact_milestone_activity FA ON FA.Source_system_key in ('') and CREATION_DATE_KEY in ('') and  FA.UPS_ORDER_NUMBER = FTO.UPS_TRANSPORT_ORDER_NUMBER
  #         AND FA.SOURCE_SYSTEM_KEY in (1002) --T3.0
  # 		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY 
  #     and (FA.ACTIVITY_DATE between case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end - 90 and case when date('sc360_cosmos_1002_premium') = '1900-01-01' then current_date else  date('sc360_cosmos_1002_premium') end + 90
  #          or
  #          FA.ACTIVITY_DATE =  case when date('sc360_cosmos_1002_premium') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
  #          )
  # 	LEFT JOIN sc360_uat.sc360_metadata_ps.map_milestone_activity MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
  # 		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
  # 	) TBL
  # LEFT JOIN sc360_uat.sc360_metadata_ps.map_transactiontype_milestone TM ON TBL.TransactionTypeId = TM.TransactionTypeId
  # 	AND TBL.MilestoneName = TM.MilestoneName
  #   GROUP BY TBL.SOURCE_SYSTEM_KEY
  # 	,TBL.SOURCE_SYSTEM_NAME
  # 	,TBL.GLD_ACCOUNT_MAPPED_KEY
  # 	,TBL.GLD_WAREHOUSE_MAPPED_KEY
  # 	,TBL.CLIENT_SDUK -- T2.2 	 
  # 	,TBL.UPSOrderNumber
  # 	,TBL.UPSASNNumber
  # 	,TBL.TRACKING_NUMBER
  # 	,TBL.TransactionTypeId
  # 	,TM.MilestoneName
  #     ,TM.TransactionTypeName
  # 	,TBL.ActivityName
  # 	,TBL.ACTIVITY_DATE
  #     ,TBL.UTC_ACTIVITY_DATE	--C1.0
  #  	,TBL.TZ_OFFSET_ACTIVITY_DATE	--C1.0
  #     ,TBL.Milestone_Completion_Flag	--C1.0
  # 	,CASE 
  # 		WHEN TBL.ACTIVITY_DATE IS NULL
  # 			THEN 'N'
  # 		ELSE 'Y'
  # 		END
  # 	,TBL.PLANNED_MILESTONE_DATE
  # 	,CASE 
  # 		WHEN TBL.Milestone_Completion_Flag = 'Y'
  # 			THEN ACTIVITY_DATE
  # 		END
  # 	,CASE 
  # 		WHEN TBL.Milestone_Completion_Flag <> 'Y'
  # 			THEN 'N'
  # 		ELSE TBL.Milestone_Completion_Flag
  # 		END
  # 	,TM.MilestoneOrder
  # 	,TBL.SEGMENT_ID
  # 	,TBL.ACTIVITY_NOTES
  # 	,TBL.VENDOR_NAME
  # 	,TBL.PROOF_OF_DELIVERY_NAME
  # 	,TBL.CARRIER_TYPE
  # 	,TBL.LOAD_TRACK_SDUK
  # 	,TBL.ActivityCode
  # 	,TBL.FTZ_STATUS
  # 	,TBL.TIME_ZONE
  # 	,TBL.LOGI_NEXT_FLAG
  # 	,TBL.PROOF_OF_DELIVERY_LOCATION
  # 	,TBL.PROOF_OF_DELIVERY_DATE_TIME
  # 	,TBL.LATITUDE
  # 	,TBL.LONGITUDE
  #     ,TBL.is_deleted
  #     ,TBL.CREATION_DATE_KEY
  #     ,TBL.CREATION_MONTH_KEY
  #     ,TBL.PICKUP_CITY		--T3.2
  # 	,TBL.PICKUP_PROVINCE	--T3.2
  # 	,TBL.PICKUP_POSTAL		--T3.2
  # 	,TBL.PICKUP_COUNTRY		--T3.2
  #     ,TBL.AccountRegion  ---C1.1
  #     ,TBL.AccountType   ---C1.1
  #     ,TBL.AccountName   ---C1.1
  #     ,TBL.AccountNumber  ---C1.1
  #     ,TBL.is_semi_orchestrated    --T4.0
  # )

  # ,MAX_Milestone_tv
  # AS
  # (
  # SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MAX(MilestoneOrder) AS MilestoneOrder          
  # FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG   
  # where ActivityDate is not null and ActivityDate >=current_date - 90
  # and is_semi_orchestrated = 0   --T4.0
  # GROUP BY UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK

  # --union  --T4.0
  # --select UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MaxMilestoneOrder  
  # --from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
  # --where MilestoneOrder is not null and ActivityDate is not null and ActivityDate >=current_date - 90
  # --and is_semi_orchestrated = 1
  # --group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
  # --qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1

  # )

  # ,Current_MAX_Milestone as
  # (
  # SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,MIN(UTC_ActivityDate) AS UTC_ActivityDate,MAX(MilestoneOrder) AS MilestoneOrder      
  # FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG         
  # WHERE MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
  # and is_semi_orchestrated = 0  --T4.0
  # GROUP BY UPSOrderNumber, SourceSystemKey, AccountId ,CLIENT_SDUK   

  # --union  --T4.0
  # --select UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,
  # --MIN(UTC_ActivityDate) AS UTC_ActivityDate  
  # --,MAX(MilestoneOrder) AS MaxMilestoneOrder   
  # --from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
  # --where MilestoneOrder is not null and MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
  # --and is_semi_orchestrated = 1
  # --group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
  # --qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1
  # ),
  # Current_Milestone as
  # (    
  # SELECT    
  # NVL(CMA.UPSOrderNumber,MM.UPSOrderNumber) UPSOrderNumber, MM.SourceSystemKey,MM.AccountId,  MM.CLIENT_SDUK, 
  # ActivityDate,  
  # CASE WHEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder) = MM.MilestoneOrder   
  # 	 THEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder)   
  # 	 ELSE CMA.MilestoneOrder+1 END MilestoneOrder        
  # FROM MAX_Milestone_tv MM       
  # LEFT JOIN Current_MAX_Milestone CMA      
  # ON MM.UPSOrderNumber = CMA.UPSOrderNumber AND MM.SourceSystemKey = CMA.SourceSystemKey AND MM.AccountId = CMA.AccountId   ) 

  # ,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1
  # AS 
  # (
  # select SO.SourceSystemKey
  #         ,SO.SourceSystemName
  #         ,SO.AccountId
  # 		,SO.CLIENT_SDUK 	
  #         ,SO.FacilityId
  #         ,SO.UPSOrderNumber
  #         ,SO.UPSASNNumber
  #         ,SO.TrackingNumber
  #         ,SO.TransactionTypeId
  #         ,SO.MilestoneId
  #         ,SO.TransactionTypeName
  #         ,SO.MilestoneName
  #         ,SO.ActivityId
  #         ,SO.ActivityName
  #         --,SO.ACTIVITY_STATUS
  #         ,SO.ActivityDate
  #         ,SO.UTC_ActivityDate	--C1.0
  #         ,SO.TZ_OFFSET_ActivityDate	--C1.0
  #         ,SO.ActivityCompletionFlag
  #         ,SO.PlannedMilestoneDate
  #         ,SO.MilestoneDate
  #         ,SO.UTC_MilestoneDate	--C1.0
  #         ,SO.TZ_OFFSET_MilestoneDate	--C1.0
  #         ,SO.MilestoneCompletionFlag
  #         ,SO.MilestoneOrder
  #         ,case WHEN CM.UPSOrderNumber is not null THEN 'Y' END as CurrentMilestoneFlag
  #         ,SO.SEGMENT_ID
  #         ,SO.ACTIVITY_NOTES
  #         ,SO.VENDOR_NAME
  #         ,SO.PROOF_OF_DELIVERY_NAME
  #         ,SO.CARRIER_TYPE
  #         ,SO.P_Flag
  #         ,SO.LOAD_TRACK_SDUK
  #         ,SO.ActivityCode
  #         ,SO.FTZ_STATUS
  #         ,SO.TimeZone
  #         ,SO.LOGI_NEXT_FLAG
  #         ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
  #         ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
  #         ,SO.LATITUDE --UPSGLD-14945
  #         ,SO.LONGITUDE --UPSGLD-14945
  #         ,SO.is_deleted
  #         ,SO.CREATION_DATE_KEY
  #         ,SO.CREATION_MONTH_KEY
  #         ,SO.PICKUP_CITY			--T3.2
  # 		,SO.PICKUP_PROVINCE		--T3.2
  # 		,SO.PICKUP_POSTAL		--T3.2
  # 		,SO.PICKUP_COUNTRY		--T3.2
  #         ,SO.AccountRegion  ---C1.1
  # 		,SO.AccountType   ---C1.1
  # 		,SO.AccountName   ---C1.1
  # 		,SO.AccountNumber  ---C1.1
  #         FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG SO        
  #         LEFT JOIN Current_Milestone CM      
  #             ON SO.UPSOrderNumber = CM.UPSOrderNumber    
  #             AND SO.MilestoneOrder = CM.MilestoneOrder
  #             AND SO.SourceSystemKey = CM.SourceSystemKey
  #             AND SO.AccountId = CM.AccountId
  # 			 ) --T2.2 
  # ,exclude_temp 
  # as
  # ( 
  # SELECT distinct UPSOrderNumber,SourceSystemKey, AccountId,CLIENT_SDUK
  #   FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 
  #   WHERE  CurrentMilestoneFlag = 'Y' and ActivityDate is null
  # )
  # , carrier
  # as
  # (
  # select
  #   fto.Ups_Order_Number UPSOrderNumber,
  #   fto.Source_System_Key SourceSystemKey,
  #   fto.is_inbound,
  #   FTO.CLIENT_SDUK, -- T2.2  							
  #   max(fto.DP_SERVICELINE_KEY) as DP_SERVICELINE_KEY,
  #   array_sort(collect_set(
  #     named_struct(
  #       'carrierCode',
                                                      
  #       fto.CARRIER_CARRIER_CODE,
  #       'CarrierName',
  #       CASE
                                                    
  #         WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
  #         WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN FTO.local_CARRIERNAME
  #         ELSE FTO.CARRIER_CARRIER_NAME
  #       END,
  #       'shipmentServiceLevel',CASE
                                                                                
  #         WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
  #         WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
  #           '-',
  #           RIGHT(FTO.local_SERVICELEVELNAME, 7),
  #           FTO.service_SERVICE_NAME
  #         )
  #         ELSE FTO.CARRIER_LEVEL_OF_SERVICE_DESC
  #       END,
  #       'shipmentServiceLevelCode',
  #       CASE
                                                                                
  #         WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
  #         WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
  #           '-',
  #           RIGHT(FTO.local_SERVICELEVELNAME, 7),
  #           FTO.service_SERVICE_NAME
  #         )
  #         ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
  #       END,
  #       'Account_number',
  #        fto.AccountNumber  ---C1.1
  #     )
  #   )) AS CarrierServiceDetails
  # from
  #   fact_order fto
  # group by
  #   fto.UPS_Order_Number,
  #   fto.Source_System_Key,
  #   fto.is_inbound,
  #   fto.CLIENT_SDUK	 
  # )
  #  select 
  #      md5(concat_ws(',',SO.SourceSystemKey,SO.UPSOrderNumber,SO.TransactionTypeId,SO.LOAD_TRACK_SDUK,SO.CLIENT_SDUK)) AS id
  #          ,SO.UPSOrderNumber as UpsOrderNumber
  #          ,SO.SourceSystemKey
  #          ,SO.SourceSystemName
  #         ,ca.is_inbound
  #         ,ca.DP_SERVICELINE_KEY
  #         ,SO.AccountId
  #         ,SO.FacilityId
  #         ,SO.MilestoneOrder
  #         ,SO.MilestoneName
  #         ,SO.MilestoneCompletionFlag
  #         ,date_format(SO.MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') MilestoneDate
  #         ,date_format(SO.UTC_MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_MilestoneDate --C1.0
  #         ,SO.TZ_OFFSET_MilestoneDate TZ_OFFSET_MilestoneDate	--C1.0
  #         ,SO.ActivityCode
  #         ,SO.ActivityName
  #         ,date_format(SO.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') ActivityDate
  #         ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_ActivityDate --C1.0
  #         ,SO.TZ_OFFSET_ActivityDate TZ_OFFSET_ActivityDate		--C1.0
  #         ,date_format(SO.ActivityDate, 'yyyy-MM-dd') ActivityDateShort
  #         ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd') UTC_ActivityDateShort	--C1.0
  #         ,SO.TZ_OFFSET_ActivityDate TZ_OFFSET_ActivityDateShort		--C1.0
  #         ,SO.ACTIVITY_NOTES
  #         ,SO.ActivityCompletionFlag
  #         ,SO.CARRIER_TYPE
  #         ,SO.FTZ_STATUS as FTZStatus
  #         ,SO.LOGI_NEXT_FLAG
  #         ,SO.PROOF_OF_DELIVERY_NAME
  #         ,date_format(SO.PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') PlannedMilestoneDate
  #         ,SO.SEGMENT_ID
  #         ,SO.TimeZone
  #         ,SO.TrackingNumber
  #         ,SO.UPSASNNumber
  #         ,SO.VENDOR_NAME
  #         ,SO.TransactionTypeId
  #         ,SO.TransactionTypeName
  #         ,SO.LOAD_TRACK_SDUK
  #         ,ca.CarrierServiceDetails
  #         ,SO.PROOF_OF_DELIVERY_LOCATION --UPSGLD-14945
  #         ,SO.PROOF_OF_DELIVERY_DATE_TIME --UPSGLD-14945
  #         ,SO.LATITUDE --UPSGLD-14945
  #         ,SO.LONGITUDE --UPSGLD-14945
  #         -----cosmos columns ends here---------------------
  #         ,cast(null as string) Source_Activity_Code
  #         ,cast(null as string) Source_Activity_Name
  #         ,SO.MilestoneId
  #         ,SO.ActivityId
  #         ,case WHEN (EX.UPSOrderNumber is null and MM.UPSOrderNumber is not null) THEN 'Y' 
  #               ELSE SO.CurrentMilestoneFlag 
  #          END as CurrentMilestoneFlag
  #         ,SO.P_Flag
  #         ,case when SO.ActivityDate is null then 1 else so.is_deleted end as is_deleted
  #         ,SO.CREATION_DATE_KEY
  #         ,SO.CREATION_MONTH_KEY
  #         ,SO.PICKUP_CITY			--T3.2
  # 		,SO.PICKUP_PROVINCE		--T3.2
  # 		,SO.PICKUP_POSTAL		--T3.2
  # 		,SO.PICKUP_COUNTRY		--T3.2
  #         ,SO.AccountRegion  ---C1.1
  # 		,SO.AccountType   ---C1.1
  # 		,SO.AccountName   ---C1.1
  # 		,SO.AccountNumber  ---C1.1
  #         FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 SO
  #         LEFT JOIN exclude_temp EX
  #             ON (  SO.UPSOrderNumber = EX.UPSOrderNumber    
  #                  AND SO.SourceSystemKey = EX.SourceSystemKey
  #                  AND SO.AccountId = EX.AccountId
  #                  ) -- T2.2
  #         LEFT JOIN MAX_Milestone_tv MM      
  #             ON
  #           ( SO.UPSOrderNumber = MM.UPSOrderNumber    
  #             AND SO.MilestoneOrder = MM.MilestoneOrder
  #             AND SO.SourceSystemKey = MM.SourceSystemKey
  #             AND SO.AccountId = MM.AccountId
  #            ) 
  #          left join carrier ca
  #          ON so.UPSOrderNumber = ca.UPSOrderNumber 
  #   AND so.SourceSystemKey = ca.SourceSystemKey
                      
          
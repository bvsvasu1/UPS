# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC <br>c1.0 Nandhini/Kunal : Created Notebook to reflect only postsales data
# MAGIC <br>c2.0 New HWM Logic changes
# MAGIC <br> T1.0 - Fix for milestone duplicate issue in case of transaction type changes -- Cindri 
# MAGIC <br> T2.0 - Added new logic to stitch smallpack for CTP project - Sanket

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

##hwm changes added c2.0 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c2.0 --end 


# COMMAND ----------

# DBTITLE 1,get_semi_stitched_orders T2.0
def get_semi_stitched_orders(hwm, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query = ("""
        CREATE OR REPLACE TEMP VIEW semi_stitched_orders as
         select distinct  fo.SourceSystemKey,
            fo.UPSOrderNumber,
            fo.CLIENT_SDUK,
            fo.IS_INBOUND
            --,fo.IS_INTERNATIONAL
            --,fo.IS_MANAGED
            ,fo.TransactionTypeId as TransactionTypeId
            ,fo.TransactionTypeName
        from delta d
        inner join sc360_uat.sc360_gold.digital_summary_smallpack_orch fo 
            on fo.SourceSystemKey = d.source_system_key and fo.upsorderNumber = d.ups_order_Number
            and case when fo.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028) then fo.CLIENT_SDUK = d.CLIENT_SDUK  ELSE TRUE end  
        where fo.is_deleted = 0
    """.format(**source_tables,hwm=hwm, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)
#T20.0 end

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""with cte as ( 
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.CLIENT_SDUK
                    ,c.cust_GLD_ACCOUNT_MAPPED_KEY                                        
                FROM {fact_order} C
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} 
               
                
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
                ,CLIENT_SDUK
                ,DC.GLD_ACCOUNT_MAPPED_KEY  as cust_GLD_ACCOUNT_MAPPED_KEY                                   
                FROM {fact_transportation} FTTR
                inner join {dim_customer} DC on FTTR.CLIENT_SDUK = DC.CUSTOMER_ACCOUNT_SDUK and FTTR.SOURCE_SYSTEM_KEY = DC.SOURCE_SYSTEM_KEY
                WHERE FTTR.dl_update_timestamp >= '{hwm}' 
                 AND FTTR.UPS_WMS_SOURCE_SYSTEM_KEY in {source_system_key}
                               
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.CLIENT_SDUK
                    ,FO.cust_GLD_ACCOUNT_MAPPED_KEY                                  
                FROM {fact_milestone_activity} C
                Left join {fact_order} FO on c.UPS_ORDER_NUMBER = FO.UPS_ORDER_NUMBER and c.SOURCE_SYSTEM_KEY = FO.SOURCE_SYSTEM_KEY
                and c.CLIENT_SDUK = FO.CLIENT_SDUK
                WHERE C.dl_update_timestamp >= '{hwm}' 
                 AND C.SOURCE_SYSTEM_KEY in {source_system_key} 

                 --T2.0 start
                  union 
                    SELECT C.SourceSystemKey source_system_key
                        ,C.upsorderNumber ups_order_Number
                        ,C.client_sduk 
                        ,FO.cust_GLD_ACCOUNT_MAPPED_KEY  
                    FROM sc360_uat.sc360_gold.digital_summary_smallpack_orch C
                    Left join {fact_order} FO on c.UPSORDERNUMBER = FO.UPS_ORDER_NUMBER and c.SOURCESYSTEMKEY = FO.SOURCE_SYSTEM_KEY
                    and c.CLIENT_SDUK = FO.CLIENT_SDUK                    
                    WHERE C.dl_update_timestamp >= '{hwm}'
                    AND C.SourceSystemKey in {source_system_key}

                    --T2.0 END
                
                UNION
                select
                    CASE
                    WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY' THEN nvl(
                        FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY,
                        FA.SOURCE_SYSTEM_KEY
                    )
                    ELSE FTTRS.SOURCE_SYSTEM_KEY
                    END AS source_system_key,
                    CASE
                    WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY' THEN FTTRS.UPS_WMS_ORDER_NUMBER
                    ELSE FTTRS.UPS_ORDER_NUMBER
                    END AS ups_order_Number ,
                    FA.CLIENT_SDUK,
                    DC.GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY
                FROM {fact_milestone_activity} FA
                    INNER JOIN {fact_transportation} FTTRS ON (
                    FTTRS.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY
                    AND FTTRS.UPS_ORDER_NUMBER = FA.UPS_ORDER_NUMBER
                    )
                    inner join {dim_customer} DC on 
                    FTTRS.CLIENT_SDUK = DC.CUSTOMER_ACCOUNT_SDUK and FTTRS.SOURCE_SYSTEM_KEY = DC.SOURCE_SYSTEM_KEY
                Where FA.dl_update_timestamp >= '{hwm}' 
                    AND FA.source_system_key = 1011 
                    AND FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY in {source_system_key}
                )
                select distinct * from cte where source_system_key in {source_system_key}

 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    with cte as (select distinct m.Source_system_key ,m.Source_system_key as sourcesystemkey, m.CREATION_MONTH_KEY,m.CREATION_DATE_KEY
                FROM {fact_milestone_activity} m
                join delta d on m.source_system_key = d.source_system_key and m.ups_order_Number = d.ups_order_Number
                where  
(m.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  m.ACTIVITY_DATE is null end
         )
          AND m.SOURCE_SYSTEM_KEY in {source_system_key}
        
        UNION
            select 1011 as Source_system_key,
            1011 as Sourcesystemkey,
            '1900-01' as CREATION_MONTH_KEY,
            '1900-01-01' as CREATION_DATE_KEY
        
            )
        select * from cte  where source_system_key in {source_system_key}
 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key)) 
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 0,Source query
def get_query(hwm,days_back,part_key,source_system_key):#T2.2
    logger.debug("hwm: " + str(hwm))
    query =("""
WITH fact_order
AS (
	SELECT  FTO.UPS_ORDER_NUMBER
        ,FTO.CLIENT_SDUK AS CLIENT_SDUK                                            
		,FTO.cust_GLD_ACCOUNT_MAPPED_KEY GLD_ACCOUNT_MAPPED_KEY
		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY 
		,fto.warehosue_GLD_WAREHOUSE_MAPPED_KEY GLD_WAREHOUSE_MAPPED_KEY
		,FTO.SOURCE_SYSTEM_KEY 
		,FTO.SOURCE_SYSTEM_NAME 
        ,FTTR.UPS_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER 
		,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
		--,FTO.TRANSACTION_TYPE_ID AS TransactionTypeId
  		,CASE WHEN dst.upsOrderNumber is not null THEN dst.TransactionTypeId ELSE FTO.TRANSACTION_TYPE_ID END AS TransactionTypeId --T2.0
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
        ,fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER
		,fto.is_deleted is_deleted
        ,FTTR.LEVEL_OF_SERVICE_CODE                 AS 	LEVEL_OF_SERVICE_CODE
        ,FTTR.CARRIER_CODE                 			AS 	CARRIER_CODE
    	,FTO.TZ_OFFSET_Origin 
        ,FTO.TZ_OFFSET_Destination 
        ,FTO.IS_INTERNATIONAL  --T2.0
		,case when dst.upsOrderNumber  is not null then 1 else 0 end as is_semi_orchestrated        --T2.0
	FROM {fact_order} FTO
	join delta d on FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number
    and FTO.cust_GLD_ACCOUNT_MAPPED_KEY = d.cust_GLD_ACCOUNT_MAPPED_KEY   
    AND FTO.SOURCE_SYSTEM_KEY in {source_system_key}                                                                                       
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
			AND FTTR.UPS_WMS_SOURCE_SYSTEM_KEY in {source_system_key} 
			)   
    left join {dim_customer} DC on FTTR.CLIENT_SDUK = DC.CUSTOMER_ACCOUNT_SDUK 
    and FTTR.SOURCE_SYSTEM_KEY = DC.SOURCE_SYSTEM_KEY and DC.GLD_ACCOUNT_MAPPED_KEY=FTO.cust_GLD_ACCOUNT_MAPPED_KEY    
	left join semi_stitched_orders dst on FTO.source_system_key = dst.SourceSystemKey and FTO.ups_order_Number = dst.upsOrderNumber  --T2.0
	and case when FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then FTO.CLIENT_SDUK = dst.CLIENT_SDUK  ELSE TRUE end  --T2.0    
	where FTO.onboarded_customer_flag = 1
	AND NOT (
	NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
	AND FTO.SOURCE_SYSTEM_KEY = 1002
    AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 
	)
    QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1 
	)
	
,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
AS (	
SELECT TBL.SOURCE_SYSTEM_KEY AS SourceSystemKey
	,TBL.SOURCE_SYSTEM_NAME AS SourceSystemName
	,TBL.GLD_ACCOUNT_MAPPED_KEY AS AccountId
	,TBL.GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
    ,TBL.CLIENT_SDUK  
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
	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_ActivityDate  
	,TBL.UTC_ACTIVITY_DATE AS UTC_ActivityDate 
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END AS ActivityCompletionFlag
	,TBL.PLANNED_MILESTONE_DATE AS PlannedMilestoneDate
 	,TBL.TZ_OFFSET_PLANNED_MILESTONE_DATE AS TZ_OFFSET_PlannedMilestoneDate  
	,TBL.UTC_PLANNED_MILESTONE_DATE AS UTC_PlannedMilestoneDate 
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.ACTIVITY_DATE
		END AS MilestoneDate
	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_MilestoneDate 
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.UTC_ACTIVITY_DATE
		END AS UTC_MilestoneDate  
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
	,TBL.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME 
	,TBL.UTC_PROOF_OF_DELIVERY_DATE_TIME 
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,TBL.CREATION_MONTH_KEY
    ,TBL.DOM_ORDER_NUMBER 
    ,TBL.SCH_PICKUP_DTM            
	,TBL.TZ_OFFSET_SCH_PICKUP_DTM  
	,TBL.UTC_SCH_PICKUP_DTM  
	,TBL.ACT_PICKUP_DTM            
	,TBL.TZ_OFFSET_ACT_PICKUP_DTM 
	,TBL.UTC_ACT_PICKUP_DTM 
	,TBL.DEPARTURE_STATUS          
	,TBL.SCH_DROPOFF_DTM           
	,TBL.TZ_OFFSET_SCH_DROPOFF_DTM
	,TBL.UTC_SCH_DROPOFF_DTM
	,TBL.ACT_DROPOFF_DTM           
	,TBL.TZ_OFFSET_ACT_DROPOFF_DTM 
	,TBL.UTC_ACT_DROPOFF_DTM	
	,TBL.ARRIVAL_STATUS            
	,TBL.VENDOR_SERVICE_NM         
	,TBL.PICKUP_TIMEZONE_NM        
	,TBL.DROPOFF_TIMEZONE_NM       
	,TBL.PICKUP_LOCATION_ID        
	,TBL.DROPOFF_LOCATION_ID       
	,TBL.TRANSPORTATION_MODE       
	,TBL.ORIGIN                    
	,TBL.DESTINATION               
	,TBL.CARRIER                   
	,TBL.FLIGHTVOYAGENUMBER        
	,TBL.PICKUP_CITY		
	,TBL.PICKUP_PROVINCE	
	,TBL.PICKUP_POSTAL		
	,TBL.PICKUP_COUNTRY		
 	,TBL.TZ_OFFSET_Origin 		
    ,TBL.TZ_OFFSET_Destination 	
    ,TBL.is_semi_orchestrated      --T2.0
FROM (
	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
		,FTO.GLD_WAREHOUSE_MAPPED_KEY
        ,FTO.CLIENT_SDUK		                                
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
		,FA.TZ_OFFSET_ACTIVITY_DATE 
		,FA.UTC_ACTIVITY_DATE 
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
            as PLANNED_MILESTONE_DATE
         ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.TZ_OFFSET_PLANNED_MILESTONE_DATE ELSE cast(null as decimal(4,2)) END 
            as TZ_OFFSET_PLANNED_MILESTONE_DATE  
         ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.UTC_PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
            as UTC_PLANNED_MILESTONE_DATE      
		,FA.TRACKING_NUMBER
		,FA.SEGMENT_ID
		,FA.ACTIVITY_NOTES
		,FA.VENDOR_NAME
		,FA.PROOF_OF_DELIVERY_NAME
		,FA.CARRIER_TYPE
		,FA.LOAD_TRACK_SDUK
		,cast(null as string) as FTZ_STATUS
		,FA.TIME_ZONE
		,FA.LOGI_NEXT_FLAG
		,FA.PROOF_OF_DELIVERY_LOCATION
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME 
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME else null end) as decimal(4,2)) as TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.UTC_PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as UTC_PROOF_OF_DELIVERY_DATE_TIME  
		--,FA.PROOF_OF_DELIVERY_DATE_TIME
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(null as string) END LATITUDE 
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(null as string) END LONGITUDE 
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,FA.CREATION_DATE_KEY
        ,FA.CREATION_MONTH_KEY
        ,FA.DOM_ORDER_NUMBER 
        ,FA.SCH_PICKUP_DTM            
        ,FA.TZ_OFFSET_SCH_PICKUP_DTM 
		,FA.UTC_SCH_PICKUP_DTM 
		,FA.ACT_PICKUP_DTM            
		,FA.TZ_OFFSET_ACT_PICKUP_DTM  
		,FA.UTC_ACT_PICKUP_DTM   
		,FA.DEPARTURE_STATUS          
		,FA.SCH_DROPOFF_DTM           
		,FA.TZ_OFFSET_SCH_DROPOFF_DTM  
		,FA.UTC_SCH_DROPOFF_DTM  
		,FA.ACT_DROPOFF_DTM           
		,FA.TZ_OFFSET_ACT_DROPOFF_DTM   
		,FA.UTC_ACT_DROPOFF_DTM   
		,FA.ARRIVAL_STATUS            
		,FA.VENDOR_SERVICE_NM         
		,FA.PICKUP_TIMEZONE_NM        
		,FA.DROPOFF_TIMEZONE_NM       
		,FA.PICKUP_LOCATION_ID        
		,FA.DROPOFF_LOCATION_ID       
		,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD in ('air','cha') THEN 'FLIGHT' END TRANSPORTATION_MODE 
		,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN 
		,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION 
		,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER 
		,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER 
		,FA.PICKUP_CITY			
		,FA.PICKUP_PROVINCE		
		,FA.PICKUP_POSTAL		
		,FA.PICKUP_COUNTRY		
		,FTO.TZ_OFFSET_Origin 		
    	,FTO.TZ_OFFSET_Destination 
		,FTO.is_semi_orchestrated      --T2.0
	FROM fact_order FTO
	INNER JOIN {fact_milestone_activity} FA ON FA.{part_key} FA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
		AND FA.SOURCE_SYSTEM_KEY in {source_system_key} 
		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY AND FA.ACTIVITY_CODE not in (290,300) 
       AND FTO.CLIENT_SDUK = FA.CLIENT_SDUK         --c1.0       
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
         or case when (FA.SOURCE_SYSTEM_KEY=1013 and FA.ACTIVITY_CODE like 'VT%') then FA.ACTIVITY_DATE is null else false end 
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) 
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
        
	UNION ALL
	
	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
		,FTO.GLD_WAREHOUSE_MAPPED_KEY
        ,FTO.CLIENT_SDUK		                                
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
		,FA.TZ_OFFSET_ACTIVITY_DATE 
		,FA.UTC_ACTIVITY_DATE 
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
            as PLANNED_MILESTONE_DATE
        ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.TZ_OFFSET_PLANNED_MILESTONE_DATE ELSE cast(null as decimal(4,2)) END 
            as TZ_OFFSET_PLANNED_MILESTONE_DATE  
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.UTC_PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
            as UTC_PLANNED_MILESTONE_DATE
		,FA.TRACKING_NUMBER
		,FA.SEGMENT_ID
		,FA.ACTIVITY_NOTES
		,FA.VENDOR_NAME
		,FA.PROOF_OF_DELIVERY_NAME
		,FA.CARRIER_TYPE
		,FA.LOAD_TRACK_SDUK
		,cast(null as string) as FTZ_STATUS
		,FA.TIME_ZONE
		,FA.LOGI_NEXT_FLAG
		,FA.PROOF_OF_DELIVERY_LOCATION
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME  
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME else null end) as decimal(4,2)) as TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.UTC_PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as UTC_PROOF_OF_DELIVERY_DATE_TIME  
		--,FA.PROOF_OF_DELIVERY_DATE_TIME
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(null as string) END LATITUDE --,FA.LATITUDE--C1.0
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(null as string) END LONGITUDE --,FA.LONGITUDE--C1.0
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,FA.CREATION_DATE_KEY
        ,FA.CREATION_MONTH_KEY
        ,FA.DOM_ORDER_NUMBER 
        ,FA.SCH_PICKUP_DTM            
        ,FA.TZ_OFFSET_SCH_PICKUP_DTM   
        ,FA.UTC_SCH_PICKUP_DTM  	
		,FA.ACT_PICKUP_DTM            
		,FA.TZ_OFFSET_ACT_PICKUP_DTM 
		,FA.UTC_ACT_PICKUP_DTM 
		,FA.DEPARTURE_STATUS          
		,FA.SCH_DROPOFF_DTM           
		,FA.TZ_OFFSET_SCH_DROPOFF_DTM  
		,FA.UTC_SCH_DROPOFF_DTM 		
		,FA.ACT_DROPOFF_DTM           
		,FA.TZ_OFFSET_ACT_DROPOFF_DTM   
		,FA.UTC_ACT_DROPOFF_DTM   
		,FA.ARRIVAL_STATUS            
		,FA.VENDOR_SERVICE_NM         
		,FA.PICKUP_TIMEZONE_NM        
		,FA.DROPOFF_TIMEZONE_NM       
		,FA.PICKUP_LOCATION_ID        
		,FA.DROPOFF_LOCATION_ID       
		,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE 
		,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN 
		,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION 
		,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER 
		,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER 
		,FA.PICKUP_CITY			
		,FA.PICKUP_PROVINCE		
		,FA.PICKUP_POSTAL		
		,FA.PICKUP_COUNTRY		
		,FTO.TZ_OFFSET_Origin 		
    	,FTO.TZ_OFFSET_Destination 
     	,FTO.is_semi_orchestrated      --T2.0
	FROM fact_order FTO
	INNER JOIN {fact_milestone_activity} FA ON FA.{part_key} FA.UPS_ORDER_NUMBER = FTO.UPS_TRANSPORT_ORDER_NUMBER
		AND FA.SOURCE_SYSTEM_KEY in {source_system_key} 
		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY 
        AND CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1028)  then FTO.CLIENT_SDUK = FA.CLIENT_SDUK ELSE TRUE END                                        
        AND FA.ACTIVITY_CODE not in (290,300)   
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) 
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY   
    
	----- -------------- T2.0 CLICK TO PORCH STICHING STARTS-------------------------------------------
    union all 
    SELECT
      FTO.GLD_ACCOUNT_MAPPED_KEY,        
      FTO.GLD_WAREHOUSE_MAPPED_KEY,
      FTO.CLIENT_SDUK, -- T2.2
      FTO.SOURCE_SYSTEM_KEY,
      FTO.SOURCE_SYSTEM_NAME,
      FTO.TransactionTypeId,
      --CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 141 ELSE 140 END AS TransactionTypeId,
      MA.MilestoneName,    
      MA.ActivityCode,  
      MA.ActivityName,
     -- FA.ACTIVITY_STATUS,
      MA.Milestone_Completion_Flag,      
      FTO.UPS_ORDER_NUMBER AS UPSOrderNumber,      
      CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER ELSE  NULL END UPSASNNumber,      
      FA.ACTIVITY_DATE,  
      FA.TZ_OFFSET_ACTIVITY_DATE,    -- T3.3
      FA.UTC_ACTIVITY_DATE,        -- T3.3  
      FA.ACTIVITY_COMPLETION_FLAG,      
      FA.PLANNED_MILESTONE_DATE,  
      FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,    -- T3.3
      FA.UTC_PLANNED_MILESTONE_DATE,       -- T3.3
      FS.TRACKING_NUMBER,  
      FA.SEGMENT_ID,  
      FA.ACTIVITY_NOTES,  
      FA.VENDOR_NAME,  
      FA.PROOF_OF_DELIVERY_NAME,  
      FA.CARRIER_TYPE,            
      FA.LOAD_TRACK_SDUK,
      FA.FTZ_STATUS,
      FA.TIME_ZONE,
      FA.LOGI_NEXT_FLAG,
      FA.PROOF_OF_DELIVERY_LOCATION, --UPSGLD-14945
      FA.PROOF_OF_DELIVERY_DATE_TIME, --UPSGLD-14945
      FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,  -- T3.3
      FA.UTC_PROOF_OF_DELIVERY_DATE_TIME, -- T3.3
      CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE,  --T3.5
      --C1.0--UPSGLD-14945
      CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE  --T3.5
      --C1.0--UPSGLD-14945
      --FA.activity_month_part_key,
      --CASE WHEN FA.SOURCE_SYSTEM_KEY IN ('1011','1022') and UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (PARTITION BY FA.UPS_WMS_ORDER_NUMBER ORDER BY FA.SOURCE_SYSTEM_KEY DESC) ELSE 0  END AS R
      ,greatest(fto.is_deleted,FA.is_deleted) is_deleted
      ,FA.CREATION_DATE_KEY --T2.2
      ,FA.CREATION_MONTH_KEY --T2.2
      ,FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER --T1.0
      ,FA.SCH_PICKUP_DTM               --v3.1
      ,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
      ,FA.UTC_SCH_PICKUP_DTM -- T3.3
    ,FA.ACT_PICKUP_DTM               --v3.1
    ,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
    ,FA.UTC_ACT_PICKUP_DTM  -- T3.3
    ,FA.DEPARTURE_STATUS             --v3.1
    ,FA.SCH_DROPOFF_DTM              --v3.1
    ,FA.TZ_OFFSET_SCH_DROPOFF_DTM   -- T3.3
    ,FA.UTC_SCH_DROPOFF_DTM   -- T3.3
    ,FA.ACT_DROPOFF_DTM              --v3.1
    ,FA.TZ_OFFSET_ACT_DROPOFF_DTM    -- T3.3
    ,FA.UTC_ACT_DROPOFF_DTM    -- T3.3
    ,FA.ARRIVAL_STATUS               --v3.1
    ,FA.VENDOR_SERVICE_NM            --v3.1
    ,FA.PICKUP_TIMEZONE_NM           --v3.1
    ,FA.DROPOFF_TIMEZONE_NM          --v3.1
    ,FA.PICKUP_LOCATION_ID           --v3.1
    ,FA.DROPOFF_LOCATION_ID          --v3.1
    ,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE                                               --v3.1
    ,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN              --v3.1
    ,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
    ,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER                                                                         --v3.1
    ,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER                                                                                                  --v3.1
    ,FA.PICKUP_CITY     --T3.2
    ,FA.PICKUP_PROVINCE   --T3.2
    ,FA.PICKUP_POSTAL   --T3.2
    ,FA.PICKUP_COUNTRY    --T3.2
    ,FTO.TZ_OFFSET_Origin     --T3.4
    ,FTO.TZ_OFFSET_Destination  --T3.4
	,FTO.is_semi_orchestrated      --TX.X
    FROM FACT_ORDER FTO
    INNER JOIN sc360_uat.sc360_silver.fact_shipment fs
      on fs.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
    INNER JOIN sc360_uat.sc360_silver.fact_order parcels
      on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
    INNER JOIN sc360_uat.sc360_silver.fact_milestone_activity FA
      on parcels.UPS_ORDER_NUMBER=FA.UPS_ORDER_NUMBER AND parcels.SOURCE_SYSTEM_KEY=1024
    --left join sc360_uat.sc360_silver.dim_customer c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1024    --T2.2                   
    LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MA on FA.ACTIVITY_CODE = MA.ActivityCode AND 
    FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY --and 
    --MA.SOURCE_SYSTEM_KEY =1024
    where FA.SOURCE_SYSTEM_KEY = 1024 AND FTO.SOURCE_SYSTEM_KEY not in (1024,1011) AND  FTO.IS_MANAGED != 1 AND FTO.is_semi_orchestrated  = 1
    --and fto.ups_order_number IN('5257550','5136901','5206530','5241840','5166436') 
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - 90 and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + 90
    or
    FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
    --and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028)  THEN  FTO.GLD_ACCOUNT_MAPPED_KEY = --parcels.cust_GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   -- T2.2
    
    ----- -------------- T2.0 CLICK TO PORCH STICHING ENDS-------------------------------------------		

    UNION ALL 
    
    Select 

         GLD_ACCOUNT_MAPPED_KEY
		,GLD_WAREHOUSE_MAPPED_KEY
        ,CLIENT_SDUK                                                   
		,SOURCE_SYSTEM_KEY
		,SOURCE_SYSTEM_NAME
		,TransactionTypeId
		,MilestoneName
		,ActivityCode
		,ActivityName
		,Milestone_Completion_Flag
		,UPSOrderNumber
		,UPSASNNumber
		,ACTIVITY_DATE
		,TZ_OFFSET_ACTIVITY_DATE    
      	,UTC_ACTIVITY_DATE   		 	
		,ACTIVITY_COMPLETION_FLAG
		,PLANNED_MILESTONE_DATE
		,TZ_OFFSET_PLANNED_MILESTONE_DATE  
		,UTC_PLANNED_MILESTONE_DATE		
		,TRACKING_NUMBER
		,SEGMENT_ID
		,ACTIVITY_NOTES
		,VENDOR_NAME
		,PROOF_OF_DELIVERY_NAME
		,CARRIER_TYPE
		,LOAD_TRACK_SDUK
		,FTZ_STATUS
		,TIME_ZONE
		,LOGI_NEXT_FLAG
		,PROOF_OF_DELIVERY_LOCATION
		,PROOF_OF_DELIVERY_DATE_TIME
		,TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME 
		,UTC_PROOF_OF_DELIVERY_DATE_TIME
		,LATITUDE
		,LONGITUDE
		,is_deleted
        ,CREATION_DATE_KEY
        ,CREATION_MONTH_KEY
        ,DOM_ORDER_NUMBER 
        ,SCH_PICKUP_DTM          
        ,TZ_OFFSET_SCH_PICKUP_DTM   
        ,UTC_SCH_PICKUP_DTM   
		,ACT_PICKUP_DTM          
		,TZ_OFFSET_ACT_PICKUP_DTM 
		,UTC_ACT_PICKUP_DTM  
		,DEPARTURE_STATUS        
		,SCH_DROPOFF_DTM         
		,TZ_OFFSET_SCH_DROPOFF_DTM  
		,UTC_SCH_DROPOFF_DTM  
		,ACT_DROPOFF_DTM         
		,TZ_OFFSET_ACT_DROPOFF_DTM   
		,UTC_ACT_DROPOFF_DTM   
		,ARRIVAL_STATUS          
		,VENDOR_SERVICE_NM       
		,PICKUP_TIMEZONE_NM      
		,DROPOFF_TIMEZONE_NM     
		,PICKUP_LOCATION_ID      
		,DROPOFF_LOCATION_ID     
		,TRANSPORTATION_MODE     
		,ORIGIN                  
		,DESTINATION             
		,CARRIER                 
		,FLIGHTVOYAGENUMBER      
		,PICKUP_CITY		
		,PICKUP_PROVINCE	
		,PICKUP_POSTAL		
		,PICKUP_COUNTRY		
		,TZ_OFFSET_Origin 		
    	,TZ_OFFSET_Destination 	
		,is_semi_orchestrated      --T2.0
    from
    (SELECT 
      FTO.GLD_ACCOUNT_MAPPED_KEY,        
      FTO.GLD_WAREHOUSE_MAPPED_KEY,
      FTO.CLIENT_SDUK,  
      FTO.SOURCE_SYSTEM_KEY, 
      FTO.SOURCE_SYSTEM_NAME,
      FTO.TransactionTypeId,
      MA.MilestoneName,    
      MA.ActivityCode,   
      MA.ActivityName,
      FA.ACTIVITY_STATUS,
      MA.Milestone_Completion_Flag,      
      FTO.UPS_ORDER_NUMBER AS UPSOrderNumber,      
      CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER ELSE  NULL END UPSASNNumber,      
      FA.ACTIVITY_DATE,   
      FA.TZ_OFFSET_ACTIVITY_DATE,    
      FA.UTC_ACTIVITY_DATE,   		 	
      FA.ACTIVITY_COMPLETION_FLAG,      
      FA.PLANNED_MILESTONE_DATE,  
      FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,    
      FA.UTC_PLANNED_MILESTONE_DATE,       
      FA.TRACKING_NUMBER,  
      FA.SEGMENT_ID,  
      FA.ACTIVITY_NOTES,  
      FA.VENDOR_NAME,  
      FA.PROOF_OF_DELIVERY_NAME,  
      FA.CARRIER_TYPE,            
      FA.LOAD_TRACK_SDUK,
      FA.FTZ_STATUS,
      FA.TIME_ZONE,
      FA.LOGI_NEXT_FLAG,
      FA.PROOF_OF_DELIVERY_LOCATION, 
      FA.PROOF_OF_DELIVERY_DATE_TIME, 
      FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,  
      FA.UTC_PROOF_OF_DELIVERY_DATE_TIME, 
      CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(null as string) END LATITUDE,       
      CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(null as string) END LONGITUDE,      
      CASE WHEN FA.SOURCE_SYSTEM_KEY IN ('1011','1022') and UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (PARTITION BY FA.UPS_WMS_ORDER_NUMBER ORDER BY FA.SOURCE_SYSTEM_KEY DESC) ELSE 0  END AS R 
      ,greatest(fto.is_deleted,FA.is_deleted) is_deleted
      ,FA.CREATION_DATE_KEY 
      ,FA.CREATION_MONTH_KEY 
      ,FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER 
      ,FA.SCH_PICKUP_DTM              
      ,FA.TZ_OFFSET_SCH_PICKUP_DTM 
      ,FA.UTC_SCH_PICKUP_DTM 
	  ,FA.ACT_PICKUP_DTM              
	  ,FA.TZ_OFFSET_ACT_PICKUP_DTM  
	  ,FA.UTC_ACT_PICKUP_DTM 	
	  ,FA.DEPARTURE_STATUS            
	  ,FA.SCH_DROPOFF_DTM             
	  ,FA.TZ_OFFSET_SCH_DROPOFF_DTM   
	  ,FA.UTC_SCH_DROPOFF_DTM  	
	  ,FA.ACT_DROPOFF_DTM             
	  ,FA.TZ_OFFSET_ACT_DROPOFF_DTM    
	  ,FA.UTC_ACT_DROPOFF_DTM    
	  ,FA.ARRIVAL_STATUS              
	  ,FA.VENDOR_SERVICE_NM           
	  ,FA.PICKUP_TIMEZONE_NM          
	  ,FA.DROPOFF_TIMEZONE_NM         
	  ,FA.PICKUP_LOCATION_ID          
	  ,FA.DROPOFF_LOCATION_ID         
	  ,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE                                              
	  ,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN             
	  ,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION 
	  ,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER                                                                        
	  ,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER                                                                                                 
		,FA.PICKUP_CITY			
		,FA.PICKUP_PROVINCE		
		,FA.PICKUP_POSTAL		
		,FA.PICKUP_COUNTRY		
		,FTO.TZ_OFFSET_Origin 		
    	,FTO.TZ_OFFSET_Destination 	
     ,FTO.is_semi_orchestrated      --T2.0
    FROM FACT_ORDER FTO
    inner join {fact_milestone_activity} FA  on 
    (FTO.UPS_TRANSPORT_ORDER_NUMBER= FA.UPS_ORDER_NUMBER and FA.SOURCE_SYSTEM_KEY = 1011) 
    left join {dim_customer} c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1011                      
    LEFT JOIN {map_milestone_activity} MA on FA.ACTIVITY_CODE = MA.ActivityCode AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
    where FA.SOURCE_SYSTEM_KEY = 1011 AND FTO.SOURCE_SYSTEM_KEY <> 1011 AND
    (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
    or
    FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
    and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028)  THEN FTO.GLD_ACCOUNT_MAPPED_KEY = c.GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   
    ) temp
    where temp.R in ('1','0')     

	) TBL
LEFT JOIN {map_transactiontype_milestone} TM ON TBL.TransactionTypeId = TM.TransactionTypeId
	AND TBL.MilestoneName = TM.MilestoneName
GROUP BY TBL.SOURCE_SYSTEM_KEY
	,TBL.SOURCE_SYSTEM_NAME
	,TBL.GLD_ACCOUNT_MAPPED_KEY
	,TBL.GLD_WAREHOUSE_MAPPED_KEY
    ,TBL.CLIENT_SDUK                                                      
	,TBL.UPSOrderNumber
	,TBL.UPSASNNumber
	,TBL.TRACKING_NUMBER
	,TBL.TransactionTypeId
	,TM.MilestoneName
    ,TM.TransactionTypeName
	,TBL.ActivityName
	,TBL.ACTIVITY_DATE
	,TBL.TZ_OFFSET_ACTIVITY_DATE 
	,TBL.UTC_ACTIVITY_DATE 
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END
	,TBL.PLANNED_MILESTONE_DATE
	,TBL.TZ_OFFSET_PLANNED_MILESTONE_DATE 
	,TBL.UTC_PLANNED_MILESTONE_DATE  
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN ACTIVITY_DATE
		END
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN UTC_ACTIVITY_DATE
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
	,TBL.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME 
	,TBL.UTC_PROOF_OF_DELIVERY_DATE_TIME  
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,tbl.CREATION_MONTH_KEY
    ,TBL.DOM_ORDER_NUMBER 
    ,TBL.SCH_PICKUP_DTM          
    ,TBL.TZ_OFFSET_SCH_PICKUP_DTM  
    ,TBL.UTC_SCH_PICKUP_DTM  
	,TBL.ACT_PICKUP_DTM          
	,TBL.TZ_OFFSET_ACT_PICKUP_DTM   
	,TBL.UTC_ACT_PICKUP_DTM   
	,TBL.DEPARTURE_STATUS        
	,TBL.SCH_DROPOFF_DTM         
	,TBL.TZ_OFFSET_SCH_DROPOFF_DTM  
	,TBL.UTC_SCH_DROPOFF_DTM 
	,TBL.ACT_DROPOFF_DTM         
	,TBL.TZ_OFFSET_ACT_DROPOFF_DTM  
	,TBL.UTC_ACT_DROPOFF_DTM   
	,TBL.ARRIVAL_STATUS          
	,TBL.VENDOR_SERVICE_NM       
	,TBL.PICKUP_TIMEZONE_NM      
	,TBL.DROPOFF_TIMEZONE_NM     
	,TBL.PICKUP_LOCATION_ID      
	,TBL.DROPOFF_LOCATION_ID     
	,TBL.TRANSPORTATION_MODE     
	,TBL.ORIGIN                  
	,TBL.DESTINATION             
	,TBL.CARRIER                 
	,TBL.FLIGHTVOYAGENUMBER      
	,TBL.PICKUP_CITY		
	,TBL.PICKUP_PROVINCE	
	,TBL.PICKUP_POSTAL		
	,TBL.PICKUP_COUNTRY		
	,TBL.TZ_OFFSET_Origin 		
    ,TBL.TZ_OFFSET_Destination 	
    ,TBL.is_semi_orchestrated      --T2.0
)

,MAX_Milestone_tv
AS
(
SELECT  UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MilestoneOrder          
FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG   
where ActivityDate is not null and ActivityDate >=current_date - 90
and is_semi_orchestrated = 0
GROUP BY UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK

union
select UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MaxMilestoneOrder  
from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
where TrackingNumber is not null and ActivityDate is not null and ActivityDate >=current_date - 90
and is_semi_orchestrated = 1
group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1

)

,Current_MAX_Milestone as
(
SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,

MIN(UTC_ActivityDate) AS UTC_ActivityDate  
,MAX(MilestoneOrder) AS MilestoneOrder      
FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG         
WHERE MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
and is_semi_orchestrated = 0
GROUP BY UPSOrderNumber, SourceSystemKey, AccountId,CLIENT_SDUK

union
select UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,
MIN(UTC_ActivityDate) AS UTC_ActivityDate  
,MAX(MilestoneOrder) AS MaxMilestoneOrder   
from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
where TrackingNumber is not null and MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
and is_semi_orchestrated = 1
group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1

),
Current_Milestone as
(    
SELECT    
NVL(CMA.UPSOrderNumber,MM.UPSOrderNumber) UPSOrderNumber, MM.SourceSystemKey,MM.AccountId,MM.CLIENT_SDUK,  
ActivityDate,UTC_ActivityDate,-- Timezone  
CASE WHEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder) = MM.MilestoneOrder   
	 THEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder)   
	 ELSE CMA.MilestoneOrder+1 END MilestoneOrder        
FROM MAX_Milestone_tv MM       
LEFT JOIN Current_MAX_Milestone CMA      
ON MM.UPSOrderNumber = CMA.UPSOrderNumber AND MM.SourceSystemKey = CMA.SourceSystemKey AND MM.AccountId = CMA.AccountId 
AND CASE WHEN   MM.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  then MM.CLIENT_SDUK = CMA.CLIENT_SDUK ELSE TRUE END )    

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
        ,SO.TZ_OFFSET_ActivityDate  
        ,SO.UTC_ActivityDate  -- 
        ,SO.ActivityCompletionFlag
        ,SO.PlannedMilestoneDate
        ,SO.TZ_OFFSET_PlannedMilestoneDate  
        ,SO.UTC_PlannedMilestoneDate 
        ,SO.MilestoneDate
        ,SO.TZ_OFFSET_MilestoneDate  
        ,SO.UTC_MilestoneDate  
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
        ,SO.PROOF_OF_DELIVERY_LOCATION 
        ,SO.PROOF_OF_DELIVERY_DATE_TIME 
        ,SO.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  
        ,SO.UTC_PROOF_OF_DELIVERY_DATE_TIME 
        ,SO.LATITUDE 
        ,SO.LONGITUDE 
        ,SO.is_deleted
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.DOM_ORDER_NUMBER 
        ,SO.SCH_PICKUP_DTM           
        ,SO.TZ_OFFSET_SCH_PICKUP_DTM 
        ,SO.UTC_SCH_PICKUP_DTM 		
		,SO.ACT_PICKUP_DTM           
		,SO.TZ_OFFSET_ACT_PICKUP_DTM  
		,SO.UTC_ACT_PICKUP_DTM
		,SO.DEPARTURE_STATUS         
		,SO.SCH_DROPOFF_DTM          
		,SO.TZ_OFFSET_SCH_DROPOFF_DTM 
		,SO.UTC_SCH_DROPOFF_DTM  
		,SO.ACT_DROPOFF_DTM          
		,SO.TZ_OFFSET_ACT_DROPOFF_DTM   
		,SO.UTC_ACT_DROPOFF_DTM  
		,SO.ARRIVAL_STATUS           
		,SO.VENDOR_SERVICE_NM        
		,SO.PICKUP_TIMEZONE_NM       
		,SO.DROPOFF_TIMEZONE_NM      
		,SO.PICKUP_LOCATION_ID       
		,SO.DROPOFF_LOCATION_ID      
		,SO.TRANSPORTATION_MODE      
		,SO.ORIGIN                   
		,SO.DESTINATION              
		,SO.CARRIER                  
		,SO.FLIGHTVOYAGENUMBER       
		,SO.PICKUP_CITY			
		,SO.PICKUP_PROVINCE		
		,SO.PICKUP_POSTAL		
		,SO.PICKUP_COUNTRY		
		,SO.TZ_OFFSET_Origin 		
    	,SO.TZ_OFFSET_Destination 	
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG SO        
        LEFT JOIN Current_Milestone CM      
            ON SO.UPSOrderNumber = CM.UPSOrderNumber    
            AND SO.MilestoneOrder = CM.MilestoneOrder
            AND SO.SourceSystemKey = CM.SourceSystemKey
            AND SO.AccountId = CM.AccountId
            AND CASE WHEN SO.SourceSystemKey in (1028)  THEN SO.CLIENT_SDUK = CM.CLIENT_SDUK ELSE TRUE END ) 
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
  FTO.CLIENT_SDUK,   
  max(fto.DP_SERVICELINE_KEY) as DP_SERVICELINE_KEY,
  array_sort(collect_set(
    named_struct(
      'carrierCode',
      CASE WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.CARRIER_CODE,'') <> '' THEN FTO.CARRIER_CODE
      ELSE fto.CARRIER_CARRIER_CODE END,
      'CarrierName',
      CASE
        WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.CARRIER_CODE,'') <> '' THEN FTO.CARRIER_CODE
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN FTO.local_CARRIERNAME
        ELSE FTO.CARRIER_CARRIER_NAME
      END,
      'shipmentServiceLevel',CASE
        WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.LEVEL_OF_SERVICE_CODE,'') <> '' THEN FTO.LEVEL_OF_SERVICE_CODE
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
        WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.LEVEL_OF_SERVICE_CODE,'') <> '' THEN FTO.LEVEL_OF_SERVICE_CODE
        WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
        WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
          '-',
          RIGHT(FTO.local_SERVICELEVELNAME, 7),
          FTO.service_SERVICE_NAME
        )
        ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
      END,
      'Account_number',
      fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER
    )
  )) AS CarrierServiceDetails
from
  fact_order fto
group by
  fto.UPS_Order_Number,
  fto.Source_System_Key,
  fto.is_inbound,
  fto.CLIENT_SDUK 
),
-- start
FINAL AS (
 select 
     md5(concat_ws(',',SO.SourceSystemKey,SO.UPSOrderNumber,SO.TransactionTypeId,SO.LOAD_TRACK_SDUK,SO.CLIENT_SDUK)) AS id
         ,SO.UPSOrderNumber as UpsOrderNumber
         ,SO.SourceSystemKey
         ,SO.SourceSystemName
        ,ca.is_inbound
        ,ca.DP_SERVICELINE_KEY
        ,SO.AccountId
        ,SO.CLIENT_SDUK              
        ,SO.FacilityId
        ,SO.MilestoneOrder
        ,SO.MilestoneName
        ,case when (SO.ActivityDate is null and SO.ActivityCode='VT0' and SO.SourceSystemKey =1013) then 'N' else SO.MilestoneCompletionFlag end as MilestoneCompletionFlag  
        ,date_format(SO.MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') MilestoneDate
        ,SO.TZ_OFFSET_MilestoneDate  
        ,date_format(SO.UTC_MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_MilestoneDate 
        ,SO.ActivityCode
        ,SO.ActivityName
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') ActivityDate
        ,SO.TZ_OFFSET_ActivityDate AS TZ_OFFSET_ActivityDate  
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_ActivityDate  
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd') ActivityDateShort
        ,SO.TZ_OFFSET_ActivityDate AS TZ_OFFSET_ActivityDateShort  
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd') UTC_ActivityDateShort   
        ,SO.ACTIVITY_NOTES
        ,SO.ActivityCompletionFlag
        ,SO.CARRIER_TYPE
        ,SO.FTZ_STATUS as FTZStatus
        ,SO.LOGI_NEXT_FLAG
        ,SO.PROOF_OF_DELIVERY_NAME
        ,date_format(SO.PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') PlannedMilestoneDate
        ,SO.TZ_OFFSET_PlannedMilestoneDate  
        ,date_format(SO.UTC_PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_PlannedMilestoneDate 
        ,SO.SEGMENT_ID
        ,SO.TimeZone
        ,SO.TrackingNumber
        ,SO.UPSASNNumber
        ,SO.VENDOR_NAME
        ,SO.TransactionTypeId
        ,SO.TransactionTypeName
        ,SO.LOAD_TRACK_SDUK
        ,ca.CarrierServiceDetails
        ,SO.PROOF_OF_DELIVERY_LOCATION 
        ,SO.PROOF_OF_DELIVERY_DATE_TIME 
        ,SO.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME 
        ,SO.UTC_PROOF_OF_DELIVERY_DATE_TIME 
        ,SO.LATITUDE 
        ,SO.LONGITUDE 
        -----cosmos columns ends here---------------------
        ,cast(null as string) Source_Activity_Code
        ,cast(null as string) Source_Activity_Name
        ,SO.MilestoneId
        ,SO.ActivityId
        ,case WHEN (EX.UPSOrderNumber is null and MM.UPSOrderNumber is not null) THEN 'Y' 
              ELSE SO.CurrentMilestoneFlag 
         END as CurrentMilestoneFlag
        ,SO.P_Flag
        ,case when (SO.ActivityCode not like 'VT%' and SO.ActivityDate is null) then 1 else so.is_deleted end as is_deleted  
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.DOM_ORDER_NUMBER as DOM_ORDER_NO
        ,SO.SCH_PICKUP_DTM estimatedDeparture                             
        ,SO.TZ_OFFSET_SCH_PICKUP_DTM TZ_OFFSET_estimatedDeparture   
        ,SO.UTC_SCH_PICKUP_DTM UTC_estimatedDeparture   
		,SO.ACT_PICKUP_DTM actualDeparture                                
		,SO.TZ_OFFSET_ACT_PICKUP_DTM TZ_OFFSET_actualDeparture   
		,SO.UTC_ACT_PICKUP_DTM UTC_actualDeparture 	
		,SO.DEPARTURE_STATUS departureStatus                              
		,SO.SCH_DROPOFF_DTM estimatedArrival                              
		,SO.TZ_OFFSET_SCH_DROPOFF_DTM TZ_OFFSET_estimatedArrival
		,SO.UTC_SCH_DROPOFF_DTM UTC_estimatedArrival  
		,SO.ACT_DROPOFF_DTM actualArrival                                 
		,SO.TZ_OFFSET_ACT_DROPOFF_DTM TZ_OFFSET_actualArrival 
		,SO.UTC_ACT_DROPOFF_DTM UTC_actualArrival  
		,SO.ARRIVAL_STATUS arrivalStatus                                  
		,SO.VENDOR_SERVICE_NM                                             
		,SO.PICKUP_TIMEZONE_NM                                            
		,SO.DROPOFF_TIMEZONE_NM                                           
		,SO.PICKUP_LOCATION_ID                                            
		,SO.DROPOFF_LOCATION_ID                                           
		,SO.TRANSPORTATION_MODE transportationMode                        
		,SO.ORIGIN                                                        
		,SO.DESTINATION                                                   
		,SO.CARRIER                                                       
		,SO.FLIGHTVOYAGENUMBER                                            
		,CASE WHEN SO.SourceSystemKey = 1013 THEN 1 ELSE 0 END IS_EC_FLAG 
		,SO.PICKUP_CITY			
		,SO.PICKUP_PROVINCE		
		,SO.PICKUP_POSTAL		
		,SO.PICKUP_COUNTRY		
		,SO.TZ_OFFSET_Origin 		
    	,SO.TZ_OFFSET_Destination 	
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 SO
        LEFT JOIN exclude_temp EX
            ON (  SO.UPSOrderNumber = EX.UPSOrderNumber    
                 AND SO.SourceSystemKey = EX.SourceSystemKey
                 AND SO.AccountId = EX.AccountId
                 AND CASE WHEN  SO.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  THEN SO.CLIENT_SDUK = EX.CLIENT_SDUK ELSE TRUE END )  
        LEFT JOIN MAX_Milestone_tv MM      
            ON
          ( SO.UPSOrderNumber = MM.UPSOrderNumber    
            AND SO.MilestoneOrder = MM.MilestoneOrder
            AND SO.SourceSystemKey = MM.SourceSystemKey
            AND SO.AccountId = MM.AccountId
           AND CASE WHEN  SO.SourceSystemKey in (1028)  THEN SO.CLIENT_SDUK = MM.CLIENT_SDUK ELSE TRUE END                                                 
           ) 
         left join carrier ca
         ON so.UPSOrderNumber = ca.UPSOrderNumber 
	AND so.SourceSystemKey = ca.SourceSystemKey
	AND CASE WHEN  SO.SourceSystemKey in (1028)  THEN SO.CLIENT_SDUK = ca.CLIENT_SDUK ELSE TRUE END                                     
  )
      
    select * from  FINAL  where sourcesystemkey in {source_system_key} 
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key)) #T2.2
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,soft delete records based on transaction type id change
def soft_delete_query(source_system_key,hwm,days_back): #T1.0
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
        where fto.dl_update_timestamp > '1900-01-01'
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
        inner join {fact_order} fto on ma.UpsOrderNumber = fto.UPS_ORDER_NUMBER
        and ma.SourceSystemKey = fto.SOURCE_SYSTEM_KEY        
        and ma.Is_Inbound = fto.Is_Inbound 
        and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1020, 1000) then FTO.CLIENT_SDUK = ma.CLIENT_SDUK  ELSE TRUE end
        inner join semi_stitched_orders so on so.UPSORDERNUMBER = fto.UPS_ORDER_NUMBER and so.SOURCESYSTEMKEY = fto.SOURCE_SYSTEM_KEY and so.IS_INBOUND = fto.IS_INBOUND
        and so.CLIENT_SDUK = ma.CLIENT_SDUK
        where fto.dl_update_timestamp > '1900-01-01'
        and fto.source_system_key not in (1011)
        and ttm.is_semi_orchestrated != 1
        and fto.is_deleted = 0
        and ma.is_deleted = 0
        and fto.source_system_key in {source_system_key}
        and fto.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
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

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'digital_summary_milestone_activity'
    target_table = f'{schema}.{table_name}'
    source=  f'{hwm_reference}' #T2.2
    #source = 'sc360_gold_partition_v1'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_milestone_activity' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################


    try:
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        ##hwm changes added c2.0 -- start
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
        ##hwm changes added c2.0 -- end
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

            part_df =spark.sql(get_query_part(hwm,days_back,source_system_key)) #T2.2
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
        spark.sql(get_semi_stitched_orders(hwm,source_system_key))   #T
        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)#T2.2

        logger.info('Soft Delete start ...')            #T1.0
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
                

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid,3600)
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
        purge_clause = f"sourcesystemkey in {source_system_key} and ActivityDate < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)  
                      
        logger.info('Process finished successfully.')
        
        #optimize
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}") #c3.0
        
        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added c2.0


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
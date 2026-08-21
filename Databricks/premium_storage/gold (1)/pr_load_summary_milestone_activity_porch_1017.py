# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC <br>T3.4 MGate timezone changes
# MAGIC <br>CH2.0  Added new column userId for chain of custody table -- Meena Abarna -- CW000004217
# MAGIC <br>T3.5 Softeon EU shipment consolidation
# MAGIC <br>c3.2  New HWM changes
# MAGIC <br>T3.5 POD changes  - Sanket patil Cw000005578@ups
# MAGIC <br>T3.6 Added onboardedflag condition in delta Amit T (cw000006193)
# MAGIC <br>T4.0 - Fix for milestone duplicate issue in case of transaction type changes -- Cindri
# MAGIC <br>T4.1 - Click to Porch Smallpack stiching -- Sourav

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

##hwm changes added c3.2 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)

dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c3.2 --end

# COMMAND ----------

# DBTITLE 1,Get INBOUND_ASN_TV
def get_inbound_asn_tv(hwm,days_back):     
    logger.debug("hwm: " + str(hwm))
    query =("""
            --T3.1 start
CREATE OR REPLACE TEMP VIEW INBOUND_ASN_TV
as
SELECT
	TD.UPS_ORDER_NUMBER,
	TD.SOURCE_SYSTEM_KEY,
	CASE WHEN TD.IS_MANAGED = 0 THEN TD.UPS_ORDER_NUMBER ELSE  FTO.UPS_ORDER_NUMBER END UPSASNNumber,
	FTO.SOURCE_SYSTEM_KEY AS ASN_SOURCE_SYSTEM_KEY,
	FTD.CLIENT_ASN ClientASNNumber,
	TD.CLIENT_SDUK CLIENT_SDUK
FROM {fact_order} TD
	INNER JOIN {fact_transport_details} FTD  
 		ON (TD.SOURCE_SYSTEM_KEY=FTD.SOURCE_SYSTEM_KEY AND TD.UPS_ORDER_NUMBER=FTD.UPS_ORDER_NUMBER)
INNER JOIN {fact_order} FTO ON  FTD.CLIENT_ASN = FTO.CUSTOMER_ORDER_NUMBER AND FTO.IS_ASN = 1  
AND case when  TD.SOURCE_SYSTEM_KEY = 1011 AND FTD.CLIENT_ASN <> ''    then 1017 else TD.SOURCE_SYSTEM_KEY end = FTO.SOURCE_SYSTEM_KEY
AND case when  TD.SOURCE_SYSTEM_KEY = 1011 AND FTD.CLIENT_ASN <> ''  then FTO.UPS_ORDER_NUMBER  else TD.UPS_ORDER_NUMBER end = FTO.UPS_ORDER_NUMBER  
WHERE TD.SOURCE_SYSTEM_KEY = 1011 and FTO.SOURCE_SYSTEM_KEY =1017
--and TD.UPS_ORDER_NUMBER ='SWSN12717663'
--T3.1 end
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Get changed MercuryGate Milestone Activities
def get_delta_silver(hwm,days_back):     
    logger.debug("hwm: " + str(hwm))
    query =("""
CREATE OR REPLACE TEMP VIEW delta_fetch_tv_ma as 
    SELECT SOURCE_SYSTEM_KEY, UPS_ORDER_NUMBER, CLIENT_SDUK --T2.3
    FROM {fact_milestone_activity}
    Where (source_system_key IN (1021,1022,1026)
    and (ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' 
        then current_date else  date('{hwm}') end - {days_back} 
        and case when date('{hwm}') = '1900-01-01' 
        then current_date 
        else  date('{hwm}') end + {days_back}
         or
         case when date('{hwm}') = '1900-01-01' then false else  ACTIVITY_DATE is null end
         ))
    GROUP BY SOURCE_SYSTEM_KEY, UPS_ORDER_NUMBER, CLIENT_SDUK --T2.3
/*CREATE OR REPLACE TEMP VIEW delta_fetch_tv_ma as   --v1.2
with cte_delta_fetch_tv_ma as (
  select
    FA.UPS_ORDER_NUMBER,
    FA.SOURCE_SYSTEM_KEY SOURCE_SYSTEM_KEY,
    CASE
      WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY' THEN nvl(
        FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY,
        FA.SOURCE_SYSTEM_KEY
      )
      ELSE FTTRS.SOURCE_SYSTEM_KEY
    END AS FTO_SOURCE_SYSTEM_KEY,
    CASE
      WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY' THEN FTTRS.UPS_WMS_ORDER_NUMBER
      ELSE FTTRS.UPS_ORDER_NUMBER
    END AS FTO_UPS_ORDER_NUMBER 
    ,FA.CLIENT_SDUK --T2.3
    --, row_number() over (partition by FA.UPS_ORDER_NUMBER,FA.SOURCE_SYSTEM_KEY ORDER BY FA.dl_update_timestamp desc ) rn
  FROM silver.fact_milestone_activity FA
    INNER JOIN silver.fact_transportation FTTRS ON (
      FTTRS.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY
      AND FTTRS.UPS_ORDER_NUMBER = FA.UPS_ORDER_NUMBER
    )
  Where
    FA.source_system_key = 1011 
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('{hwm}') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
         )        
     QUALIFY ROW_NUMBER() OVER( PARTITION BY FA.CLIENT_SDUK, FA.UPS_ORDER_NUMBER, FA.SOURCE_SYSTEM_KEY ORDER BY FA.dl_update_timestamp DESC ) = 1
)
select * from cte_delta_fetch_tv_ma
where FTO_SOURCE_SYSTEM_KEY in (1009, 1023, 1017, 1012, 1014, 1032, 1016, 1028,1029) --v2.0*/
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

def get_semi_stitched_orders(hwm, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query = ("""
        CREATE OR REPLACE TEMP VIEW semi_stitched_orders as
        select distinct  fo.SOURCE_SYSTEM_KEY as SourceSystemKey,
            fo.UPS_ORDER_NUMBER as UPSOrderNumber,
            fo.CLIENT_SDUK,
            fo.IS_INBOUND
            ,fo.IS_INTERNATIONAL
            ,fo.IS_MANAGED
            --,sort_array(collect_list(DISTINCT fs.TRACKING_NUMBER)) as TRACKING_NUMBER_list
             ,ttm.TransactionTypeId
             ,ttm.TransactionTypeName
            ,CASE WHEN fo.IS_INTERNATIONAL = 1 THEN 141 ELSE 140 END  AS FixTransactionTypeId
        from sc360_uat.sc360_silver.fact_order fo
        join sc360_uat.sc360_silver.fact_shipment fs
            on fs.UPS_ORDER_NUMBER = fo.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
        join sc360_uat.sc360_silver.fact_order parcels
            on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
        LEFT JOIN sc360_uat.sc360_metadata.map_transactiontype_milestone_ctp TTM ON 
                        fo.IS_INBOUND = TTM.IS_INBOUND 
                        AND fo.IS_INTERNATIONAL=TTM.IS_INTERNATIONAL 
                        AND fo.IS_MANAGED=TTM.IS_MANAGED
                        --and TTM.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
                        and TTM.is_semi_orchestrated = 1          
        where fo.IS_MANAGED != 1  -- Still doubtful
        and fo.is_deleted = 0 and fs.is_deleted = 0 and parcels.is_deleted = 0
        and fo.onboarded_customer_flag = 1
        and fo.SOURCE_SYSTEM_KEY in (1017)
        and fo.source_system_key not in (1024,1011,1022)
        --and (fo.dl_update_timestamp > '{hwm}' or parcels.dl_update_timestamp > '{hwm}' or fs.dl_update_timestamp > '{hwm}')
        and fo.UPS_ORDER_NUMBER in ('5257550','5136901','5206530','5241840','5166436')
    """.format(**source_tables,hwm=hwm, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)
#T20.0 end

# COMMAND ----------

spark.sql(get_semi_stitched_orders('2024-11-23','(1017)'))

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from semi_stitched_orders

# COMMAND ----------

# MAGIC %sql refresh table sc360_uat.sc360_metadata.map_transactiontype_milestone_ctp

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW semi_stitched_orders as
# MAGIC         select distinct  fo.SOURCE_SYSTEM_KEY as SourceSystemKey,
# MAGIC             fo.UPS_ORDER_NUMBER as UPSOrderNumber,
# MAGIC             fo.CLIENT_SDUK,
# MAGIC             fo.IS_INBOUND
# MAGIC             ,fo.IS_INTERNATIONAL
# MAGIC             ,fo.IS_MANAGED
# MAGIC             --,sort_array(collect_list(DISTINCT fs.TRACKING_NUMBER)) as TRACKING_NUMBER_list
# MAGIC             ,ttm.TransactionTypeId
# MAGIC             ,ttm.TransactionTypeName
# MAGIC             ,CASE WHEN fo.IS_INTERNATIONAL = 1 THEN 141 ELSE 140 END  AS FixTransactionTypeId
# MAGIC         from sc360_uat.sc360_silver.fact_order fo
# MAGIC         join sc360_uat.sc360_silver.fact_shipment fs
# MAGIC             on fs.UPS_ORDER_NUMBER = fo.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
# MAGIC         join sc360_uat.sc360_silver.fact_order parcels
# MAGIC             on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
# MAGIC         LEFT JOIN sc360_uat.sc360_metadata.map_transactiontype_milestone_ctp TTM ON 
# MAGIC                         fo.IS_INBOUND = TTM.IS_INBOUND 
# MAGIC                         AND fo.IS_INTERNATIONAL=TTM.IS_INTERNATIONAL 
# MAGIC                         AND fo.IS_MANAGED=TTM.IS_MANAGED
# MAGIC                         and TTM.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
# MAGIC                         and TTM.is_semi_orchestrated = 1          
# MAGIC         where fo.IS_MANAGED != 1  -- Still doubtful
# MAGIC         and fo.is_deleted = 0 and fs.is_deleted = 0 and parcels.is_deleted = 0
# MAGIC         and fo.onboarded_customer_flag = 1
# MAGIC         and fo.SOURCE_SYSTEM_KEY in (1017)
# MAGIC         and fo.source_system_key not in (1024,1011,1022)
# MAGIC         --and (fo.dl_update_timestamp > '{hwm}' or parcels.dl_update_timestamp > '{hwm}' or fs.dl_update_timestamp > '{hwm}')
# MAGIC         and fo.UPS_ORDER_NUMBER in ('5257550','5136901','5206530','5241840','5166436')

# COMMAND ----------

# MAGIC %sql
# MAGIC select *  from semi_stitched_orders

# COMMAND ----------

# %sql
#         CREATE OR REPLACE TEMP VIEW semi_stitched_orders as
#         select fo.SOURCE_SYSTEM_KEY as SourceSystemKey,
#             fo.UPS_ORDER_NUMBER as UPSOrderNumber,
#             fo.CLIENT_SDUK,
#             fo.IS_INBOUND
#             --,sort_array(collect_list(DISTINCT fs.TRACKING_NUMBER)) as TRACKING_NUMBER_list
#         from sc360_uat.sc360_silver.fact_order fo
#         join sc360_uat.sc360_silver.fact_shipment fs
#             on fs.UPS_ORDER_NUMBER = fo.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = fo.SOURCE_SYSTEM_KEY
#         join sc360_uat.sc360_silver.fact_order parcels
#             on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
#         where fo.IS_MANAGED != 1  -- Still doubtful
#         and fo.is_deleted = 0 and fs.is_deleted = 0 and parcels.is_deleted = 0
#         and fo.onboarded_customer_flag = 1
#         and fo.SOURCE_SYSTEM_KEY in (1017)
#         and fo.source_system_key not in (1024,1011,1022)
#         --and (fo.dl_update_timestamp > '{hwm}' or parcels.dl_update_timestamp > '{hwm}' or fs.dl_update_timestamp > '{hwm}')
#         and fo.UPS_ORDER_NUMBER in ('5257550','5136901','5206530','5241840','5166436')
#         group by fo.UPS_ORDER_NUMBER, fo.CLIENT_SDUK, fo.SOURCE_SYSTEM_KEY, fo.IS_INBOUND
#             limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from semi_stitched_orders

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""with cte as ( 
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.CLIENT_SDUK --T2.3                                         
                FROM {fact_order} C
                WHERE C.dl_update_timestamp >= '{hwm}'
                AND C.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
				AND C.onboarded_customer_flag = 1  --T3.6
               
                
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
                 AND FTTR.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
                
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
             AND FTO.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
			 AND FTO.onboarded_customer_flag = 1  --T3.6
                
                UNION
                
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.CLIENT_SDUK --T2.3                                  
                FROM {fact_milestone_activity} C
                WHERE C.dl_update_timestamp >= '{hwm}' 
                 AND C.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
                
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
                    FA.CLIENT_SDUK
                FROM {fact_milestone_activity} FA
                    INNER JOIN {fact_transportation} FTTRS ON (
                    FTTRS.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY
                    AND FTTRS.UPS_ORDER_NUMBER = FA.UPS_ORDER_NUMBER
                    )
                Where FA.dl_update_timestamp >= '{hwm}' 
                    AND FA.source_system_key = 1011 
                
                --T3.1 start
                UNION

                select
                    FTD.SOURCE_SYSTEM_KEY source_system_key,
                    FTD.UPS_ORDER_NUMBER AS ups_order_Number,
                    FTD.CLIENT_SDUK
                FROM {fact_milestone_activity} FA
                    INNER JOIN INBOUND_ASN_TV FTD ON (
                    FTD.ASN_SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY
                    AND FTD.UPSASNNumber = FA.UPS_ORDER_NUMBER
                    )
                Where FA.dl_update_timestamp >= '{hwm}' 
                --T3.1 end
                
                --T2.0 change
                --UNION  --v1.2 start
                --SELECT C.FTO_source_system_key as source_system_key
                --    ,C.FTO_ups_order_Number as ups_order_Number
                --FROM delta_fetch_tv_ma C   --v1.2 end
                )
                select * from cte where source_system_key in {source_system_key} and ups_order_number IN ('5257550','5136901','5206530','5241840','5166436')

 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# MAGIC %sql 
# MAGIC create or replace temp view delta as
# MAGIC with cte as ( 
# MAGIC                 SELECT C.source_system_key
# MAGIC                     ,C.ups_order_Number
# MAGIC                     ,C.CLIENT_SDUK --T2.3                                         
# MAGIC                 FROM sc360_uat.sc360_silver.fact_order C
# MAGIC                 WHERE C.dl_update_timestamp >= '2025-01-01'
# MAGIC                 AND C.SOURCE_SYSTEM_KEY in (1017) --PS1.1
# MAGIC 				AND C.onboarded_customer_flag = 1  --T3.6
# MAGIC                 and ups_order_number IN ('5257550','5136901','5206530','5241840','5166436')
# MAGIC
# MAGIC  
# MAGIC                 )
# MAGIC                 select * from cte --where source_system_key in {source_system_key} and ups_order_number IN ('5257550','5136901','5206530','5241840','5166436')

# COMMAND ----------



# COMMAND ----------

# %sql
# select * from delta

# COMMAND ----------

# MAGIC %sql
# MAGIC with cte as ( 
# MAGIC                 SELECT C.source_system_key
# MAGIC                     ,C.ups_order_Number
# MAGIC                     ,C.CLIENT_SDUK --T2.3                                         
# MAGIC                 FROM sc360_uat.sc360_silver.fact_order C
# MAGIC                 WHERE C.dl_update_timestamp >= '2025-01-01'
# MAGIC                 AND C.SOURCE_SYSTEM_KEY in (1017) --PS1.1
# MAGIC 				AND C.onboarded_customer_flag = 1  --T3.6
# MAGIC                 and ups_order_number IN ('5257550','5136901','5206530','5241840','5166436')
# MAGIC
# MAGIC  
# MAGIC                 )
# MAGIC                 select * from cte --where source_system_key in {source_system_key} and ups_order_number IN ('5257550','5136901','5206530','5241840','5166436')

# COMMAND ----------

def get_delta(hwm,days_back, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
            with cte as ( 
                SELECT C.source_system_key
                    ,C.ups_order_Number
                    ,C.CLIENT_SDUK --T2.3                                         
                FROM sc360_uat.sc360_silver.fact_order C
                WHERE C.dl_update_timestamp >= '2025-01-01'
                AND C.SOURCE_SYSTEM_KEY in (1017) --PS1.1
				AND C.onboarded_customer_flag = 1  --T3.6
                and ups_order_number IN ('5257550','5136901','5206530','5241840','5166436')

 
                )
                select * from cte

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
          AND m.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
        --T2.1 start
        UNION 
            select distinct SOURCE_SYSTEM_KEY,Source_system_key as sourcesystemkey ,
            '1900-01' as CREATION_MONTH_KEY, 
            '1900-01-01' as CREATION_DATE_KEY
            from delta_fetch_tv_ma
        --UNION
        --    select distinct SOURCE_SYSTEM_KEY as Source_system_key, 
        --    '1900-01' as CREATION_MONTH_KEY, 
        --    '1900-01-01' as CREATION_DATE_KEY
        --    from delta
        UNION
            select 1011 as Source_system_key,
            1011 as Sourcesystemkey,
            '1900-01' as CREATION_MONTH_KEY,
            '1900-01-01' as CREATION_DATE_KEY
        --T2.1 end
            )
        select * from cte  where source_system_key in {source_system_key}
 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key)) #T2.2
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW  fact_order
# MAGIC AS (
# MAGIC 	SELECT  FTO.UPS_ORDER_NUMBER
# MAGIC         ,FTO.CLIENT_SDUK AS CLIENT_SDUK  --T2.3                                          
# MAGIC 		,FTO.cust_GLD_ACCOUNT_MAPPED_KEY GLD_ACCOUNT_MAPPED_KEY
# MAGIC 		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY 
# MAGIC 		,fto.warehosue_GLD_WAREHOUSE_MAPPED_KEY GLD_WAREHOUSE_MAPPED_KEY
# MAGIC 		,FTO.SOURCE_SYSTEM_KEY 
# MAGIC 		,FTO.SOURCE_SYSTEM_NAME --version 1.1
# MAGIC         ,NVL(FTTRC.UPS_ORDER_NUMBER, FTTR.UPS_ORDER_NUMBER) AS UPS_TRANSPORT_ORDER_NUMBER --T2.0 change --T3.5
# MAGIC 		,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
# MAGIC 		-- ,FTO.TRANSACTION_TYPE_ID AS TransactionTypeId
# MAGIC 		,CASE WHEN dst.upsOrderNumber is not null THEN dst.TransactionTypeId ELSE FTO.TRANSACTION_TYPE_ID END AS TransactionTypeId --TX.X
# MAGIC 		,FTO.IS_MANAGED
# MAGIC         ,fto.is_inbound
# MAGIC         ,fto.CARRIER_CARRIER_CODE
# MAGIC         ,FTO.service_SERVICE_NAME
# MAGIC         ,FTO.local_SERVICE_NAME
# MAGIC         ,FTO.local_CARRIERNAME
# MAGIC         ,FTO.CARRIER_CARRIER_NAME
# MAGIC         ,FTO.local_SERVICELEVELNAME
# MAGIC         ,FTO.CARRIER_LEVEL_OF_SERVICE_DESC
# MAGIC         ,FTO.CARRIER_LEVEL_OF_SERVICE_CODE
# MAGIC         ,fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER
# MAGIC 		,fto.is_deleted is_deleted
# MAGIC         ,NVL(FTTRC.LEVEL_OF_SERVICE_CODE, FTTR.LEVEL_OF_SERVICE_CODE)           AS 	LEVEL_OF_SERVICE_CODE --T3.5
# MAGIC         ,NVL(FTTRC.CARRIER_CODE, FTTR.CARRIER_CODE)                 			AS 	CARRIER_CODE --T3.5
# MAGIC     	,FTO.TZ_OFFSET_Origin --T3.4
# MAGIC         ,FTO.TZ_OFFSET_Destination --T3.4
# MAGIC         ,FTO.IS_INTERNATIONAL  --TX.X
# MAGIC 		,case when dst.upsOrderNumber  is not null then 1 else 0 end as is_semi_orchestrated
# MAGIC 	FROM sc360_uat.sc360_silver.fact_order FTO
# MAGIC 	join delta d on FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number
# MAGIC     and case when FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then FTO.CLIENT_SDUK = d.CLIENT_SDUK  ELSE TRUE end  --T2.3   --c2.0
# MAGIC     AND FTO.SOURCE_SYSTEM_KEY in (1017) --PS1.1                                                                                       
# MAGIC 		 LEFT JOIN sc360_uat.sc360_silver.fact_transportation FTTR ON (
# MAGIC 			CASE 
# MAGIC 				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
# MAGIC 					THEN nvl(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
# MAGIC 				ELSE FTTR.SOURCE_SYSTEM_KEY
# MAGIC 				END = FTO.SOURCE_SYSTEM_KEY
# MAGIC 			AND CASE 
# MAGIC 				WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
# MAGIC 					THEN FTTR.UPS_WMS_ORDER_NUMBER
# MAGIC 				ELSE FTTR.UPS_ORDER_NUMBER
# MAGIC 				END = FTO.UPS_ORDER_NUMBER
# MAGIC 			AND FTTR.SOURCE_SYSTEM_KEY in (1017) --PS1.1
# MAGIC 			)
# MAGIC 		--T3.5 Start
# MAGIC 		LEFT JOIN sc360_uat.sc360_silver.fact_transportation FTTRC ON (FTTRC.SOURCE_SYSTEM_KEY = 1011
# MAGIC 			AND FTTRC.CNSLDTD_SHIPMENT_FLAG = 'TRUE'
# MAGIC   			AND FTTRC.UPS_WMS_ORDER_NUMBER = FTO.PICKUP_NO
# MAGIC 			AND FTO.SOURCE_SYSTEM_KEY = 1016 and length(FTO.PICKUP_NO) > 1
# MAGIC      		) 
# MAGIC        	--T3.5 End  
# MAGIC 		left join semi_stitched_orders dst on FTO.source_system_key = dst.SourceSystemKey and FTO.ups_order_Number = dst.upsOrderNumber  --TX.X
# MAGIC 		and case when FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then FTO.CLIENT_SDUK = dst.CLIENT_SDUK  ELSE TRUE end  --TX.X
# MAGIC         -- T2.0 change
# MAGIC 		-- LEFT JOIN silver.fact_transportation FTTRS ON (  --v1.2 start
# MAGIC 		--	CASE 
# MAGIC 		--		WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
# MAGIC 		--			THEN nvl(FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
# MAGIC 		--		ELSE FTTRS.SOURCE_SYSTEM_KEY
# MAGIC 		--		END = FTO.SOURCE_SYSTEM_KEY
# MAGIC 		--	AND CASE 
# MAGIC 		--		WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
# MAGIC 		--			THEN FTTRS.UPS_WMS_ORDER_NUMBER
# MAGIC 		--		ELSE FTTRS.UPS_ORDER_NUMBER
# MAGIC 		--		END = FTO.UPS_ORDER_NUMBER
# MAGIC 		--	)   --v1.2 end 
# MAGIC     
# MAGIC 	where FTO.onboarded_customer_flag = 1
# MAGIC 	AND NOT (
# MAGIC 	NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
# MAGIC 	AND FTO.SOURCE_SYSTEM_KEY = 1002
# MAGIC     AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.0
# MAGIC 	)
# MAGIC     QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
# MAGIC /*    
# MAGIC UNION
# MAGIC     SELECT  FTO.UPS_ORDER_NUMBER
# MAGIC         ,FTO.CLIENT_SDUK AS CLIENT_SDUK  --T2.3                                          
# MAGIC 		,FTO.cust_GLD_ACCOUNT_MAPPED_KEY GLD_ACCOUNT_MAPPED_KEY
# MAGIC 		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY 
# MAGIC 		,fto.warehosue_GLD_WAREHOUSE_MAPPED_KEY GLD_WAREHOUSE_MAPPED_KEY
# MAGIC 		,FTO.SOURCE_SYSTEM_KEY 
# MAGIC 		,FTO.SOURCE_SYSTEM_NAME --version 1.1
# MAGIC         ,FTTR.UPS_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER --T2.0 change
# MAGIC 		,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
# MAGIC 		,FTO.TRANSACTION_TYPE_ID AS TransactionTypeId
# MAGIC 		,FTO.IS_MANAGED
# MAGIC         ,fto.is_inbound
# MAGIC         ,fto.CARRIER_CARRIER_CODE
# MAGIC         ,FTO.service_SERVICE_NAME
# MAGIC         ,FTO.local_SERVICE_NAME
# MAGIC         ,FTO.local_CARRIERNAME
# MAGIC         ,FTO.CARRIER_CARRIER_NAME
# MAGIC         ,FTO.local_SERVICELEVELNAME
# MAGIC         ,FTO.CARRIER_LEVEL_OF_SERVICE_DESC
# MAGIC         ,FTO.CARRIER_LEVEL_OF_SERVICE_CODE
# MAGIC         ,fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER
# MAGIC 		,fto.is_deleted is_deleted
# MAGIC         ,FTTR.LEVEL_OF_SERVICE_CODE                 AS 	LEVEL_OF_SERVICE_CODE
# MAGIC         ,FTTR.CARRIER_CODE                 			AS 	CARRIER_CODE
# MAGIC         ,FTO.TZ_OFFSET_Origin 		--T3.4
# MAGIC     	,FTO.TZ_OFFSET_Destination 	--T3.4
# MAGIC 	FROM {fact_order} FTO
# MAGIC 	INNER JOIN silver.FACT_TRANSPORTATION FTTR ON
# MAGIC     (CASE WHEN (FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY' OR (FTTR.TRANS_ONLY_FLAG is NULL AND FTTR.UPS_WMS_ORDER_NUMBER IS NOT NULL AND FTTR.SOURCE_SYSTEM_KEY = 1026))
# MAGIC                THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FTO.SOURCE_SYSTEM_KEY)   
# MAGIC            ELSE FTTR.SOURCE_SYSTEM_KEY END = FTO.SOURCE_SYSTEM_KEY       
# MAGIC         AND CASE WHEN (FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY' OR (FTTR.TRANS_ONLY_FLAG is NULL AND FTTR.UPS_WMS_ORDER_NUMBER IS NOT NULL AND FTTR.SOURCE_SYSTEM_KEY = 1026))  
# MAGIC                 THEN FTTR.UPS_WMS_ORDER_NUMBER   
# MAGIC            ELSE FTTR.UPS_ORDER_NUMBER END = FTO.UPS_ORDER_NUMBER
# MAGIC            
# MAGIC            AND FTO.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
# MAGIC            AND FTTR.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
# MAGIC            )  
# MAGIC     INNER JOIN delta_fetch_tv_ma DA ON FTO.SOURCE_SYSTEM_KEY = 1011 AND (DA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER OR DA.UPS_ORDER_NUMBER = FTTR.UPS_ORDER_NUMBER)
# MAGIC 	where FTO.onboarded_customer_flag = 1
# MAGIC     QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1 */
# MAGIC 	)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from fact_order

# COMMAND ----------

# %sql
# select * from semi_stitched_orders where upsordernumber = '31318979'

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC       FTO.GLD_ACCOUNT_MAPPED_KEY,        
# MAGIC       FTO.GLD_WAREHOUSE_MAPPED_KEY,
# MAGIC       FTO.CLIENT_SDUK, -- T2.2
# MAGIC       FTO.SOURCE_SYSTEM_KEY,
# MAGIC       FTO.SOURCE_SYSTEM_NAME,
# MAGIC       --FTO.TransactionTypeId,
# MAGIC       CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 141 ELSE 140 END AS TransactionTypeId,
# MAGIC       MA.MilestoneName,    
# MAGIC       MA.ActivityCode,  
# MAGIC       MA.ActivityName,
# MAGIC       FA.ACTIVITY_STATUS,
# MAGIC       MA.Milestone_Completion_Flag,      
# MAGIC       FTO.UPS_ORDER_NUMBER AS UPSOrderNumber,      
# MAGIC       CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER ELSE  NULL END UPSASNNumber,      
# MAGIC       FA.ACTIVITY_DATE,  
# MAGIC       FA.TZ_OFFSET_ACTIVITY_DATE,    -- T3.3
# MAGIC       FA.UTC_ACTIVITY_DATE,        -- T3.3  
# MAGIC       FA.ACTIVITY_COMPLETION_FLAG,      
# MAGIC       FA.PLANNED_MILESTONE_DATE,  
# MAGIC       FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,    -- T3.3
# MAGIC       FA.UTC_PLANNED_MILESTONE_DATE,       -- T3.3
# MAGIC       FS.TRACKING_NUMBER,  
# MAGIC       FA.SEGMENT_ID,  
# MAGIC       FA.ACTIVITY_NOTES,  
# MAGIC       FA.VENDOR_NAME,  
# MAGIC       FA.PROOF_OF_DELIVERY_NAME,  
# MAGIC       FA.CARRIER_TYPE,            
# MAGIC       FA.LOAD_TRACK_SDUK,
# MAGIC       FA.FTZ_STATUS,
# MAGIC       FA.TIME_ZONE,
# MAGIC       FA.LOGI_NEXT_FLAG,
# MAGIC       FA.PROOF_OF_DELIVERY_LOCATION, --UPSGLD-14945
# MAGIC       FA.PROOF_OF_DELIVERY_DATE_TIME, --UPSGLD-14945
# MAGIC       FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,  -- T3.3
# MAGIC       FA.UTC_PROOF_OF_DELIVERY_DATE_TIME, -- T3.3
# MAGIC       CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE,  --T3.5
# MAGIC       --C1.0--UPSGLD-14945
# MAGIC       CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE,  --T3.5
# MAGIC       --C1.0--UPSGLD-14945
# MAGIC       --FA.activity_month_part_key,
# MAGIC       CASE WHEN FA.SOURCE_SYSTEM_KEY IN ('1011','1022') and UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (PARTITION BY FA.UPS_WMS_ORDER_NUMBER ORDER BY FA.SOURCE_SYSTEM_KEY DESC) ELSE 0  END AS R
# MAGIC       ,greatest(fto.is_deleted,FA.is_deleted) is_deleted
# MAGIC       ,FA.CREATION_DATE_KEY --T2.2
# MAGIC       ,FA.CREATION_MONTH_KEY --T2.2
# MAGIC       ,FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER --T1.0
# MAGIC       ,FA.SCH_PICKUP_DTM               --v3.1
# MAGIC       ,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
# MAGIC       ,FA.UTC_SCH_PICKUP_DTM -- T3.3
# MAGIC     ,FA.ACT_PICKUP_DTM               --v3.1
# MAGIC     ,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
# MAGIC     ,FA.UTC_ACT_PICKUP_DTM  -- T3.3
# MAGIC     ,FA.DEPARTURE_STATUS             --v3.1
# MAGIC     ,FA.SCH_DROPOFF_DTM              --v3.1
# MAGIC     ,FA.TZ_OFFSET_SCH_DROPOFF_DTM   -- T3.3
# MAGIC     ,FA.UTC_SCH_DROPOFF_DTM   -- T3.3
# MAGIC     ,FA.ACT_DROPOFF_DTM              --v3.1
# MAGIC     ,FA.TZ_OFFSET_ACT_DROPOFF_DTM    -- T3.3
# MAGIC     ,FA.UTC_ACT_DROPOFF_DTM    -- T3.3
# MAGIC     ,FA.ARRIVAL_STATUS               --v3.1
# MAGIC     ,FA.VENDOR_SERVICE_NM            --v3.1
# MAGIC     ,FA.PICKUP_TIMEZONE_NM           --v3.1
# MAGIC     ,FA.DROPOFF_TIMEZONE_NM          --v3.1
# MAGIC     ,FA.PICKUP_LOCATION_ID           --v3.1
# MAGIC     ,FA.DROPOFF_LOCATION_ID          --v3.1
# MAGIC     ,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE                                               --v3.1
# MAGIC     ,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN              --v3.1
# MAGIC     ,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
# MAGIC     ,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER                                                                         --v3.1
# MAGIC     ,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER                                                                                                  --v3.1
# MAGIC     ,FA.PICKUP_CITY     --T3.2
# MAGIC     ,FA.PICKUP_PROVINCE   --T3.2
# MAGIC     ,FA.PICKUP_POSTAL   --T3.2
# MAGIC     ,FA.PICKUP_COUNTRY    --T3.2
# MAGIC     ,FTO.TZ_OFFSET_Origin     --T3.4
# MAGIC       ,FTO.TZ_OFFSET_Destination  --T3.4
# MAGIC         ,FA.userId  --CH2.0---
# MAGIC         ,FA.LEFT_AT          --T3.5
# MAGIC         ,FA.SIGNATURE_REQUIRED_IND   --T3.5
# MAGIC     ,FA.PHOTO_CAPTURE_IR          --T3.5
# MAGIC     ,FA.PHOTO_DISPOSITION_CD      --T3.5
# MAGIC     ,FA.POD_SIGNATURE_IMAGE       --T3.5
# MAGIC     FROM FACT_ORDER FTO
# MAGIC     INNER JOIN sc360_uat.sc360_silver.fact_shipment fs
# MAGIC       on fs.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
# MAGIC     INNER JOIN sc360_uat.sc360_silver.fact_order parcels
# MAGIC       on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
# MAGIC     INNER JOIN sc360_uat.sc360_silver.fact_milestone_activity FA
# MAGIC       on parcels.UPS_ORDER_NUMBER=FA.UPS_ORDER_NUMBER AND FA.SOURCE_SYSTEM_KEY=1024
# MAGIC     left join sc360_uat.sc360_silver.dim_customer c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1024    --T2.2                   
# MAGIC     LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MA on FA.ACTIVITY_CODE = MA.ActivityCode AND 
# MAGIC     FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY --and 
# MAGIC     --MA.SOURCE_SYSTEM_KEY =1024
# MAGIC     where FA.SOURCE_SYSTEM_KEY = 1024 AND FTO.SOURCE_SYSTEM_KEY not in (1024,1011) AND  FTO.IS_MANAGED != 1 
# MAGIC     --and fto.ups_order_number IN('5257550','5136901','5206530','5241840','5166436') 
# MAGIC     and (FA.ACTIVITY_DATE between case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end - 90 and case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end + 90
# MAGIC     or
# MAGIC     FA.ACTIVITY_DATE =  case when date('2025-01-01') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
# MAGIC     and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028)  THEN  FTO.GLD_ACCOUNT_MAPPED_KEY = c.GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   -- T2.2
# MAGIC
# MAGIC     and fs.SOURCE_SYSTEM_KEY in (1017)
# MAGIC     and FA.SOURCE_SYSTEM_KEY=1024
# MAGIC     

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace temp view DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
# MAGIC  AS (	
# MAGIC SELECT TBL.SOURCE_SYSTEM_KEY AS SourceSystemKey
# MAGIC 	,TBL.SOURCE_SYSTEM_NAME AS SourceSystemName
# MAGIC 	,TBL.GLD_ACCOUNT_MAPPED_KEY AS AccountId
# MAGIC 	,TBL.GLD_WAREHOUSE_MAPPED_KEY AS FacilityId
# MAGIC     ,TBL.CLIENT_SDUK --T2.3 
# MAGIC 	,TBL.UPSOrderNumber
# MAGIC 	,TBL.UPSASNNumber
# MAGIC 	,TBL.TRACKING_NUMBER AS TrackingNumber
# MAGIC 	,TBL.TransactionTypeId
# MAGIC 	,cast(null as string) AS MilestoneId
# MAGIC 	,TM.MilestoneName AS MilestoneName
# MAGIC     ,TM.TransactionTypeName
# MAGIC 	,cast(null as string) AS ActivityId
# MAGIC 	,TBL.ActivityName AS ActivityName
# MAGIC 	,TBL.ACTIVITY_DATE AS ActivityDate
# MAGIC 	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_ActivityDate  -- T3.3
# MAGIC 	,TBL.UTC_ACTIVITY_DATE AS UTC_ActivityDate -- T3.3
# MAGIC 	,CASE 
# MAGIC 		WHEN TBL.ACTIVITY_DATE IS NULL
# MAGIC 			THEN 'N'
# MAGIC 		ELSE 'Y'
# MAGIC 		END AS ActivityCompletionFlag
# MAGIC 	,TBL.PLANNED_MILESTONE_DATE AS PlannedMilestoneDate
# MAGIC  	,TBL.TZ_OFFSET_PLANNED_MILESTONE_DATE AS TZ_OFFSET_PlannedMilestoneDate  -- T3.3
# MAGIC 	,TBL.UTC_PLANNED_MILESTONE_DATE AS UTC_PlannedMilestoneDate  -- T3.3
# MAGIC 	,CASE 
# MAGIC 		WHEN TBL.Milestone_Completion_Flag = 'Y'
# MAGIC 			THEN TBL.ACTIVITY_DATE
# MAGIC 		END AS MilestoneDate
# MAGIC 	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_MilestoneDate  -- T3.3
# MAGIC 	,CASE 
# MAGIC 		WHEN TBL.Milestone_Completion_Flag = 'Y'
# MAGIC 			THEN TBL.UTC_ACTIVITY_DATE
# MAGIC 		END AS UTC_MilestoneDate  -- T3.3
# MAGIC 	,CASE 
# MAGIC 		WHEN TBL.Milestone_Completion_Flag <> 'Y'
# MAGIC 			THEN 'N'
# MAGIC 		ELSE TBL.Milestone_Completion_Flag
# MAGIC 		END AS MilestoneCompletionFlag
# MAGIC 	,TM.MilestoneOrder
# MAGIC 	,'' AS CurrentMilestoneFlag
# MAGIC 	,TBL.SEGMENT_ID
# MAGIC 	,TBL.ACTIVITY_NOTES
# MAGIC 	,TBL.VENDOR_NAME
# MAGIC 	,TBL.PROOF_OF_DELIVERY_NAME
# MAGIC 	,TBL.CARRIER_TYPE
# MAGIC 	,0 AS P_Flag
# MAGIC 	,TBL.LOAD_TRACK_SDUK
# MAGIC 	,TBL.ActivityCode
# MAGIC 	,TBL.FTZ_STATUS
# MAGIC 	,TBL.TIME_ZONE TimeZone
# MAGIC 	,TBL.LOGI_NEXT_FLAG
# MAGIC 	,TBL.PROOF_OF_DELIVERY_LOCATION
# MAGIC 	,TBL.PROOF_OF_DELIVERY_DATE_TIME
# MAGIC 	,TBL.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  --T3.3
# MAGIC 	,TBL.UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
# MAGIC 	,TBL.LATITUDE
# MAGIC 	,TBL.LONGITUDE
# MAGIC     ,TBL.is_deleted
# MAGIC     ,TBL.CREATION_DATE_KEY
# MAGIC     ,TBL.CREATION_MONTH_KEY
# MAGIC     ,TBL.DOM_ORDER_NUMBER --T1.3
# MAGIC     ,TBL.SCH_PICKUP_DTM             --v3.1
# MAGIC 	,TBL.TZ_OFFSET_SCH_PICKUP_DTM   --- T3.3
# MAGIC 	,TBL.UTC_SCH_PICKUP_DTM   --- T3.3
# MAGIC 	,TBL.ACT_PICKUP_DTM             --v3.1
# MAGIC 	,TBL.TZ_OFFSET_ACT_PICKUP_DTM  --T3.3
# MAGIC 	,TBL.UTC_ACT_PICKUP_DTM  --T3.3
# MAGIC 	,TBL.DEPARTURE_STATUS           --v3.1
# MAGIC 	,TBL.SCH_DROPOFF_DTM            --v3.1
# MAGIC 	,TBL.TZ_OFFSET_SCH_DROPOFF_DTM --T3.3
# MAGIC 	,TBL.UTC_SCH_DROPOFF_DTM --T3.3
# MAGIC 	,TBL.ACT_DROPOFF_DTM            --v3.1
# MAGIC 	,TBL.TZ_OFFSET_ACT_DROPOFF_DTM -- T3.3
# MAGIC 	,TBL.UTC_ACT_DROPOFF_DTM	-- T3.3
# MAGIC 	,TBL.ARRIVAL_STATUS             --v3.1
# MAGIC 	,TBL.VENDOR_SERVICE_NM          --v3.1
# MAGIC 	,TBL.PICKUP_TIMEZONE_NM         --v3.1
# MAGIC 	,TBL.DROPOFF_TIMEZONE_NM        --v3.1
# MAGIC 	,TBL.PICKUP_LOCATION_ID         --v3.1
# MAGIC 	,TBL.DROPOFF_LOCATION_ID        --v3.1
# MAGIC 	,TBL.TRANSPORTATION_MODE        --v3.1
# MAGIC 	,TBL.ORIGIN                     --v3.1
# MAGIC 	,TBL.DESTINATION                --v3.1
# MAGIC 	,TBL.CARRIER                    --v3.1
# MAGIC 	,TBL.FLIGHTVOYAGENUMBER         --v3.1
# MAGIC 	,TBL.PICKUP_CITY		--T3.2
# MAGIC 	,TBL.PICKUP_PROVINCE	--T3.2
# MAGIC 	,TBL.PICKUP_POSTAL		--T3.2
# MAGIC 	,TBL.PICKUP_COUNTRY		--T3.2
# MAGIC  	,TBL.TZ_OFFSET_Origin 		--T3.4
# MAGIC     ,TBL.TZ_OFFSET_Destination 	--T3.4
# MAGIC     ,TBL.userId  --CH2.0---
# MAGIC         ,TBL.LEFT_AT            --T3.5 
# MAGIC         ,TBL.SIGNATURE_REQUIRED_IND    --T3.5
# MAGIC 		,TBL.PHOTO_CAPTURE_IR          --T3.5
# MAGIC 		,TBL.PHOTO_DISPOSITION_CD      --T3.5
# MAGIC 		,TBL.POD_SIGNATURE_IMAGE       --T3.5
# MAGIC 		,TBL.is_semi_orchestrated      --TX.X
# MAGIC FROM (
# MAGIC 	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
# MAGIC 		,FTO.GLD_WAREHOUSE_MAPPED_KEY
# MAGIC         ,FTO.CLIENT_SDUK		--T2.2                                 
# MAGIC 		,FTO.SOURCE_SYSTEM_KEY
# MAGIC 		,FTO.SOURCE_SYSTEM_NAME
# MAGIC 		,FTO.TransactionTypeId
# MAGIC 		,MA.MilestoneName
# MAGIC 		,MA.ActivityCode
# MAGIC 		,MA.ActivityName
# MAGIC 		,MA.Milestone_Completion_Flag
# MAGIC 		,nvl(FTO.UPS_TRANSPORT_INBOUND_ORDER_NUMBER, FTO.UPS_ORDER_NUMBER) AS UPSOrderNumber
# MAGIC 		,CASE 
# MAGIC 			WHEN FTO.IS_MANAGED = 0
# MAGIC 				THEN FTO.UPS_ORDER_NUMBER
# MAGIC 			ELSE NULL
# MAGIC 			END UPSASNNumber
# MAGIC 		,FA.ACTIVITY_DATE
# MAGIC 		,FA.TZ_OFFSET_ACTIVITY_DATE -- T3.3
# MAGIC 		,FA.UTC_ACTIVITY_DATE -- T3.3
# MAGIC 		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
# MAGIC 		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
# MAGIC             as PLANNED_MILESTONE_DATE
# MAGIC          ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.TZ_OFFSET_PLANNED_MILESTONE_DATE ELSE cast(null as decimal(4,2)) END 
# MAGIC             as TZ_OFFSET_PLANNED_MILESTONE_DATE  -- T3.3
# MAGIC          ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.UTC_PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
# MAGIC             as UTC_PLANNED_MILESTONE_DATE      -- T3.3
# MAGIC 		,FA.TRACKING_NUMBER
# MAGIC 		,FA.SEGMENT_ID
# MAGIC 		,FA.ACTIVITY_NOTES
# MAGIC 		,FA.VENDOR_NAME
# MAGIC 		,FA.PROOF_OF_DELIVERY_NAME
# MAGIC 		,FA.CARRIER_TYPE
# MAGIC 		,FA.LOAD_TRACK_SDUK
# MAGIC 		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
# MAGIC 		,FA.TIME_ZONE
# MAGIC 		,FA.LOGI_NEXT_FLAG
# MAGIC 		,FA.PROOF_OF_DELIVERY_LOCATION
# MAGIC 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0----
# MAGIC 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME else null end) as decimal(4,2)) as TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
# MAGIC 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.UTC_PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
# MAGIC 		--,FA.PROOF_OF_DELIVERY_DATE_TIME
# MAGIC 		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE --,FA.LATITUDE--C1.0 --T3.5
# MAGIC 		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE --,FA.LONGITUDE--C1.0 --T3.5
# MAGIC 		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
# MAGIC         ,FA.CREATION_DATE_KEY
# MAGIC         ,FA.CREATION_MONTH_KEY
# MAGIC         ,FA.DOM_ORDER_NUMBER --T1.0
# MAGIC         ,FA.SCH_PICKUP_DTM             --v3.1
# MAGIC         ,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
# MAGIC 		,FA.UTC_SCH_PICKUP_DTM -- T3.3
# MAGIC 		,FA.ACT_PICKUP_DTM             --v3.1
# MAGIC 		,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
# MAGIC 		,FA.UTC_ACT_PICKUP_DTM   -- T3.3
# MAGIC 		,FA.DEPARTURE_STATUS           --v3.1
# MAGIC 		,FA.SCH_DROPOFF_DTM            --v3.1
# MAGIC 		,FA.TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
# MAGIC 		,FA.UTC_SCH_DROPOFF_DTM  -- T3.3
# MAGIC 		,FA.ACT_DROPOFF_DTM            --v3.1
# MAGIC 		,FA.TZ_OFFSET_ACT_DROPOFF_DTM   -- T3.3
# MAGIC 		,FA.UTC_ACT_DROPOFF_DTM   -- T3.3
# MAGIC 		,FA.ARRIVAL_STATUS             --v3.1
# MAGIC 		,FA.VENDOR_SERVICE_NM          --v3.1
# MAGIC 		,FA.PICKUP_TIMEZONE_NM         --v3.1
# MAGIC 		,FA.DROPOFF_TIMEZONE_NM        --v3.1
# MAGIC 		,FA.PICKUP_LOCATION_ID         --v3.1
# MAGIC 		,FA.DROPOFF_LOCATION_ID        --v3.1
# MAGIC 		,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD in ('air','cha') THEN 'FLIGHT' END TRANSPORTATION_MODE  --v3.1
# MAGIC 		,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN  --v3.1
# MAGIC 		,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
# MAGIC 		,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER  --v3.1
# MAGIC 		,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER  --v3.1
# MAGIC 		,FA.PICKUP_CITY			--T3.2
# MAGIC 		,FA.PICKUP_PROVINCE		--T3.2
# MAGIC 		,FA.PICKUP_POSTAL		--T3.2
# MAGIC 		,FA.PICKUP_COUNTRY		--T3.2
# MAGIC 		,FTO.TZ_OFFSET_Origin 		--T3.4
# MAGIC     	,FTO.TZ_OFFSET_Destination 	--T3.4
# MAGIC         ,FA.userId  --CH2.0---
# MAGIC         ,FA.LEFT_AT          --T3.5
# MAGIC         ,FA.SIGNATURE_REQUIRED_IND   --T3.5
# MAGIC 		,FA.PHOTO_CAPTURE_IR          --T3.5
# MAGIC 		,FA.PHOTO_DISPOSITION_CD      --T3.5
# MAGIC 		,FA.POD_SIGNATURE_IMAGE       --T3.5
# MAGIC 		,FTO.is_semi_orchestrated      --TX.X
# MAGIC 	FROM fact_order FTO
# MAGIC 	INNER JOIN  sc360_uat.sc360_silver.fact_milestone_activity FA ON  FA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
# MAGIC 		AND FA.SOURCE_SYSTEM_KEY in (1017) --PS1.1
# MAGIC 		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY AND FA.ACTIVITY_CODE not in (290,300)   --T1.0
# MAGIC         AND CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1000,1020,(1017), 1016, 1023, 1028) then 
# MAGIC             FTO.CLIENT_SDUK = FA.CLIENT_SDUK ELSE TRUE END --T2.2  --c2.0
# MAGIC         --AND FTO.CLIENT_SDUK = FA.CLIENT_SDUK   --T2.2              
# MAGIC     and (FA.ACTIVITY_DATE between case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end - 90 and case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end + 90
# MAGIC          or
# MAGIC          case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
# MAGIC          or case when (FA.SOURCE_SYSTEM_KEY=1013 and FA.ACTIVITY_CODE like 'VT%') then FA.ACTIVITY_DATE is null else false end --c3.1
# MAGIC          )
# MAGIC 	LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
# MAGIC 		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
# MAGIC         
# MAGIC 	UNION ALL
# MAGIC 	
# MAGIC 	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
# MAGIC 		,FTO.GLD_WAREHOUSE_MAPPED_KEY
# MAGIC         ,FTO.CLIENT_SDUK		--T2.2                                 
# MAGIC 		,FTO.SOURCE_SYSTEM_KEY
# MAGIC 		,FTO.SOURCE_SYSTEM_NAME
# MAGIC 		,FTO.TransactionTypeId
# MAGIC 		,MA.MilestoneName
# MAGIC 		,MA.ActivityCode
# MAGIC 		,MA.ActivityName
# MAGIC 		,MA.Milestone_Completion_Flag
# MAGIC 		,FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
# MAGIC 		,CASE 
# MAGIC 			WHEN FTO.IS_MANAGED = 0
# MAGIC 				THEN FTO.UPS_ORDER_NUMBER
# MAGIC 			ELSE NULL
# MAGIC 			END UPSASNNumber
# MAGIC 		,FA.ACTIVITY_DATE
# MAGIC 		,FA.TZ_OFFSET_ACTIVITY_DATE -- T3.3
# MAGIC 		,FA.UTC_ACTIVITY_DATE -- T3.3
# MAGIC 		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
# MAGIC 		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
# MAGIC             as PLANNED_MILESTONE_DATE
# MAGIC         ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.TZ_OFFSET_PLANNED_MILESTONE_DATE ELSE cast(null as decimal(4,2)) END 
# MAGIC             as TZ_OFFSET_PLANNED_MILESTONE_DATE  -- T3.3
# MAGIC 		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.UTC_PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
# MAGIC             as UTC_PLANNED_MILESTONE_DATE --T3.3
# MAGIC 		,FA.TRACKING_NUMBER
# MAGIC 		,FA.SEGMENT_ID
# MAGIC 		,FA.ACTIVITY_NOTES
# MAGIC 		,FA.VENDOR_NAME
# MAGIC 		,FA.PROOF_OF_DELIVERY_NAME
# MAGIC 		,FA.CARRIER_TYPE
# MAGIC 		,FA.LOAD_TRACK_SDUK
# MAGIC 		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
# MAGIC 		,FA.TIME_ZONE
# MAGIC 		,FA.LOGI_NEXT_FLAG
# MAGIC 		,FA.PROOF_OF_DELIVERY_LOCATION
# MAGIC 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0---- 
# MAGIC 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME else null end) as decimal(4,2)) as TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
# MAGIC 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.UTC_PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
# MAGIC 		--,FA.PROOF_OF_DELIVERY_DATE_TIME
# MAGIC 		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE --,FA.LATITUDE--C1.0   --T3.5
# MAGIC 		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE --,FA.LONGITUDE--C1.0   --T3.5
# MAGIC 		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
# MAGIC         ,FA.CREATION_DATE_KEY
# MAGIC         ,FA.CREATION_MONTH_KEY
# MAGIC         ,FA.DOM_ORDER_NUMBER --T1.0
# MAGIC         ,FA.SCH_PICKUP_DTM             --v3.1
# MAGIC         ,FA.TZ_OFFSET_SCH_PICKUP_DTM   -- T3.3
# MAGIC         ,FA.UTC_SCH_PICKUP_DTM  	-- T3.3
# MAGIC 		,FA.ACT_PICKUP_DTM             --v3.1
# MAGIC 		,FA.TZ_OFFSET_ACT_PICKUP_DTM -- T3.3
# MAGIC 		,FA.UTC_ACT_PICKUP_DTM -- T3.3
# MAGIC 		,FA.DEPARTURE_STATUS           --v3.1
# MAGIC 		,FA.SCH_DROPOFF_DTM            --v3.1
# MAGIC 		,FA.TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
# MAGIC 		,FA.UTC_SCH_DROPOFF_DTM 		-- T3.3
# MAGIC 		,FA.ACT_DROPOFF_DTM            --v3.1
# MAGIC 		,FA.TZ_OFFSET_ACT_DROPOFF_DTM   -- T3.3
# MAGIC 		,FA.UTC_ACT_DROPOFF_DTM   -- T3.3
# MAGIC 		,FA.ARRIVAL_STATUS             --v3.1
# MAGIC 		,FA.VENDOR_SERVICE_NM          --v3.1
# MAGIC 		,FA.PICKUP_TIMEZONE_NM         --v3.1
# MAGIC 		,FA.DROPOFF_TIMEZONE_NM        --v3.1
# MAGIC 		,FA.PICKUP_LOCATION_ID         --v3.1
# MAGIC 		,FA.DROPOFF_LOCATION_ID        --v3.1
# MAGIC 		,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE  --v3.1
# MAGIC 		,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN  --v3.1
# MAGIC 		,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
# MAGIC 		,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER  --v3.1
# MAGIC 		,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER  --v3.1
# MAGIC 		,FA.PICKUP_CITY			--T3.2
# MAGIC 		,FA.PICKUP_PROVINCE		--T3.2
# MAGIC 		,FA.PICKUP_POSTAL		--T3.2
# MAGIC 		,FA.PICKUP_COUNTRY		--T3.2
# MAGIC 		,FTO.TZ_OFFSET_Origin 		--T3.4
# MAGIC     	,FTO.TZ_OFFSET_Destination 	--T3.4
# MAGIC         ,FA.userId  --CH2.0---
# MAGIC         ,FA.LEFT_AT           --T3.5
# MAGIC         ,FA.SIGNATURE_REQUIRED_IND    --T3.5
# MAGIC 		,FA.PHOTO_CAPTURE_IR          --T3.5
# MAGIC 		,FA.PHOTO_DISPOSITION_CD      --T3.5
# MAGIC 		,FA.POD_SIGNATURE_IMAGE       --T3.5
# MAGIC 		,FTO.is_semi_orchestrated      --TX.X
# MAGIC 	FROM fact_order FTO
# MAGIC 	INNER JOIN  sc360_uat.sc360_silver.fact_milestone_activity FA ON  FA.UPS_ORDER_NUMBER = FTO.UPS_TRANSPORT_ORDER_NUMBER
# MAGIC 		AND FA.SOURCE_SYSTEM_KEY in (1017) --PS1.1
# MAGIC 		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY 
# MAGIC         AND CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1000,1020,(1017), 1016, 1023, 1028)  then FTO.CLIENT_SDUK = FA.CLIENT_SDUK ELSE TRUE END --T2.2 --c2.0                                       
# MAGIC         AND FA.ACTIVITY_CODE not in (290,300)   --T1.0
# MAGIC     and (FA.ACTIVITY_DATE between case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end - 90 and case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end + 90
# MAGIC          or
# MAGIC          FA.ACTIVITY_DATE =  case when date('2025-01-01') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
# MAGIC          )
# MAGIC 	LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
# MAGIC 		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
# MAGIC /*
# MAGIC     UNION ALL
# MAGIC 	
# MAGIC 	SELECT 
# MAGIC         --FTO.cust_GLD_ACCOUNT_MAPPED_KEY
# MAGIC 		--,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY
# MAGIC 		--,FTO.SOURCE_SYSTEM_KEY
# MAGIC 		--,FTO.SOURCE_SYSTEM_NAME
# MAGIC 		--,FTO.TRANSACTION_TYPE_ID as TransactionTypeId
# MAGIC         FTO.GLD_ACCOUNT_MAPPED_KEY
# MAGIC 		,FTO.GLD_WAREHOUSE_MAPPED_KEY
# MAGIC         ,FTO.CLIENT_SDUK	--T2.2                       
# MAGIC 		,FTO.SOURCE_SYSTEM_KEY
# MAGIC 		,FTO.SOURCE_SYSTEM_NAME
# MAGIC 		,FTO.TransactionTypeId
# MAGIC 		,MA.MilestoneName
# MAGIC 		,MA.ActivityCode
# MAGIC 		,MA.ActivityName
# MAGIC 		,MA.Milestone_Completion_Flag
# MAGIC 		,FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
# MAGIC 		,CASE 
# MAGIC 			WHEN FTO.IS_MANAGED = 0
# MAGIC 				THEN FTO.UPS_ORDER_NUMBER
# MAGIC 			ELSE NULL
# MAGIC 			END UPSASNNumber
# MAGIC 		,FA.ACTIVITY_DATE
# MAGIC 		,CAST(NULL AS decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE -- T3.3
# MAGIC 		,CAST(NULL AS STRING)  AS UTC_ACTIVITY_DATE -- T3.3
# MAGIC 		,FA.ACTIVITY_COMPLETION_FLAG
# MAGIC 		,FA.PLANNED_MILESTONE_DATE
# MAGIC 		,CAST(NULL AS decimal(4,2)) AS TZ_OFFSET_PLANNED_MILESTONE_DATE  -- T3.3
# MAGIC 		,CAST(NULL AS STRING) AS UTC_PLANNED_MILESTONE_DATE    -- T3.3
# MAGIC 		,FA.TRACKING_NUMBER
# MAGIC 		,FA.SEGMENT_ID
# MAGIC 		,FA.ACTIVITY_NOTES
# MAGIC 		,FA.VENDOR_NAME
# MAGIC 		,FA.PROOF_OF_DELIVERY_NAME
# MAGIC 		,FA.CARRIER_TYPE
# MAGIC 		,FA.LOAD_TRACK_SDUK
# MAGIC 		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
# MAGIC 		,FA.TIME_ZONE
# MAGIC 		,FA.LOGI_NEXT_FLAG
# MAGIC 		,FA.PROOF_OF_DELIVERY_LOCATION
# MAGIC 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0---- 
# MAGIC 		,cast(null as decimal(4,2)) AS TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
# MAGIC 		,cast(null as string) AS UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
# MAGIC 		--,FA.PROOF_OF_DELIVERY_DATE_TIME
# MAGIC 		,cast(null as string) as LATITUDE --,FA.LATITUDE
# MAGIC 		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
# MAGIC 		,greatest(fto.is_deleted,FA.is_deleted) AS is_deleted
# MAGIC         ,'1900-01-01' as CREATION_DATE_KEY  ----T2.2
# MAGIC         ,'1900-01' as CREATION_MONTH_KEY  --T2.2
# MAGIC         ,'' as DOM_ORDER_NUMBER
# MAGIC         ,NULL AS SCH_PICKUP_DTM        --v3.1
# MAGIC         ,NULL AS TZ_OFFSET_SCH_PICKUP_DTM  -- T3.3
# MAGIC         ,NULL AS UTC_SCH_PICKUP_DTM -- T3.3
# MAGIC 		,NULL AS ACT_PICKUP_DTM        --v3.1
# MAGIC 		,NULL AS TZ_OFFSET_ACT_PICKUP_DTM -- T3.3
# MAGIC 		,NULL AS UTC_ACT_PICKUP_DTM -- T3.3
# MAGIC 		,NULL AS DEPARTURE_STATUS      --v3.1
# MAGIC 		,NULL AS SCH_DROPOFF_DTM       --v3.1
# MAGIC 		,NULL AS TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
# MAGIC 		,NULL AS UTC_SCH_DROPOFF_DTM   -- T3.3
# MAGIC 		,NULL AS ACT_DROPOFF_DTM       --v3.1
# MAGIC 		,NULL AS TZ_OFFSET_ACT_DROPOFF_DTM    -- T3.3
# MAGIC 		,NULL AS UTC_ACT_DROPOFF_DTM     -- T3.3
# MAGIC 		,NULL AS ARRIVAL_STATUS        --v3.1
# MAGIC 		,NULL AS VENDOR_SERVICE_NM     --v3.1
# MAGIC 		,NULL AS PICKUP_TIMEZONE_NM    --v3.1
# MAGIC 		,NULL AS DROPOFF_TIMEZONE_NM   --v3.1
# MAGIC 		,NULL AS PICKUP_LOCATION_ID    --v3.1
# MAGIC 		,NULL AS DROPOFF_LOCATION_ID   --v3.1
# MAGIC 		,NULL AS TRANSPORTATION_MODE   --v3.1
# MAGIC 		,NULL AS ORIGIN                --v3.1
# MAGIC 		,NULL AS DESTINATION           --v3.1
# MAGIC 		,NULL AS CARRIER               --v3.1
# MAGIC 		,NULL AS FLIGHTVOYAGENUMBER    --v3.1
# MAGIC 		,NULL AS PICKUP_CITY			--T3.2
# MAGIC 		,NULL AS PICKUP_PROVINCE		--T3.2
# MAGIC 		,NULL AS PICKUP_POSTAL			--T3.2
# MAGIC 		,NULL AS PICKUP_COUNTRY			--T3.2
# MAGIC 		,FTO.TZ_OFFSET_Origin 		--T3.4
# MAGIC     	,FTO.TZ_OFFSET_Destination 	--T3.4
# MAGIC         ,NULL AS userId  --CH2.0---
# MAGIC         
# MAGIC     FROM fact_order FTO
# MAGIC     INNER JOIN silver.FACT_TRANSPORTATION FTTR ON
# MAGIC     (CASE WHEN (FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY' OR (FTTR.TRANS_ONLY_FLAG is NULL AND FTTR.UPS_WMS_ORDER_NUMBER IS NOT NULL AND FTTR.SOURCE_SYSTEM_KEY = 1026))
# MAGIC                THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FTO.SOURCE_SYSTEM_KEY)   
# MAGIC            ELSE FTTR.SOURCE_SYSTEM_KEY END = FTO.SOURCE_SYSTEM_KEY       
# MAGIC         AND CASE WHEN (FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY' OR (FTTR.TRANS_ONLY_FLAG is NULL AND FTTR.UPS_WMS_ORDER_NUMBER IS NOT NULL AND FTTR.SOURCE_SYSTEM_KEY = 1026))  
# MAGIC                 THEN FTTR.UPS_WMS_ORDER_NUMBER   
# MAGIC            ELSE FTTR.UPS_ORDER_NUMBER END = FTO.UPS_ORDER_NUMBER)  
# MAGIC     INNER JOIN silver.fact_milestone_activity FA ON 
# MAGIC     FA.UPS_ORDER_NUMBER = FTTR.UPS_ORDER_NUMBER 
# MAGIC     INNER JOIN delta_fetch_tv_ma DA ON DA.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY
# MAGIC     AND DA.UPS_ORDER_NUMBER = FA.UPS_ORDER_NUMBER
# MAGIC     LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MA on FA.ACTIVITY_CODE = MA.ActivityCode AND MA.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY
# MAGIC     WHERE FA.SOURCE_SYSTEM_KEY IN (1021,1022,1026)
# MAGIC     QUALIFY ROW_NUMBER() OVER( PARTITION BY FA.LOAD_TRACK_SDUK, FA.SOURCE_SYSTEM_KEY ORDER BY FA.dl_update_timestamp DESC ) = 1 */
# MAGIC
# MAGIC     --T3.1 start
# MAGIC     UNION ALL
# MAGIC 	
# MAGIC 	SELECT FTO.GLD_ACCOUNT_MAPPED_KEY
# MAGIC 		,FTO.GLD_WAREHOUSE_MAPPED_KEY
# MAGIC         ,FTO.CLIENT_SDUK		--T2.2                                 
# MAGIC 		,FTO.SOURCE_SYSTEM_KEY
# MAGIC 		,FTO.SOURCE_SYSTEM_NAME
# MAGIC 		,FTO.TransactionTypeId
# MAGIC 		,MA.MilestoneName
# MAGIC 		,MA.ActivityCode
# MAGIC 		,MA.ActivityName
# MAGIC 		,MA.Milestone_Completion_Flag
# MAGIC 		,FTO.UPS_ORDER_NUMBER AS UPSOrderNumber
# MAGIC 		,CASE 
# MAGIC 			WHEN FTO.IS_MANAGED = 0
# MAGIC 				THEN FTO.UPS_ORDER_NUMBER
# MAGIC 			ELSE NULL
# MAGIC 			END UPSASNNumber
# MAGIC 		,FA.ACTIVITY_DATE
# MAGIC 		,FA.TZ_OFFSET_ACTIVITY_DATE  -- T3.3	
# MAGIC 		,FA.UTC_ACTIVITY_DATE		-- T3.3
# MAGIC 		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
# MAGIC 		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
# MAGIC             as PLANNED_MILESTONE_DATE
# MAGIC         ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.TZ_OFFSET_PLANNED_MILESTONE_DATE ELSE cast(null as decimal(4,2)) END 
# MAGIC             as TZ_OFFSET_PLANNED_MILESTONE_DATE  -- T3.3
# MAGIC         ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.UTC_PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
# MAGIC             as UTC_PLANNED_MILESTONE_DATE         -- T3.3
# MAGIC 		,FA.TRACKING_NUMBER
# MAGIC 		,FA.SEGMENT_ID
# MAGIC 		,FA.ACTIVITY_NOTES
# MAGIC 		,FA.VENDOR_NAME
# MAGIC 		,FA.PROOF_OF_DELIVERY_NAME
# MAGIC 		,FA.CARRIER_TYPE
# MAGIC 		,FA.LOAD_TRACK_SDUK
# MAGIC 		,cast(null as string) as FTZ_STATUS--,FA.FTZ_STATUS
# MAGIC 		,FA.TIME_ZONE
# MAGIC 		,FA.LOGI_NEXT_FLAG
# MAGIC 		,FA.PROOF_OF_DELIVERY_LOCATION
# MAGIC 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as PROOF_OF_DELIVERY_DATE_TIME ----CH1.0---- 
# MAGIC 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME else null end) as decimal(4,2)) as TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  --T3.3
# MAGIC 		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.UTC_PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as UTC_PROOF_OF_DELIVERY_DATE_TIME  --T3.3
# MAGIC 		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE --,FA.LATITUDE--C1.0     --T3.5
# MAGIC 		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE --,FA.LONGITUDE--C1.0 --T3.5
# MAGIC 		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
# MAGIC         ,FA.CREATION_DATE_KEY
# MAGIC         ,FA.CREATION_MONTH_KEY
# MAGIC         ,FA.DOM_ORDER_NUMBER --T1.0
# MAGIC         ,FA.SCH_PICKUP_DTM             --v3.1
# MAGIC         ,FA.TZ_OFFSET_SCH_PICKUP_DTM  -- T3.3
# MAGIC         ,FA.UTC_SCH_PICKUP_DTM   -- T3.3
# MAGIC 		,FA.ACT_PICKUP_DTM             --v3.1
# MAGIC 		,FA.TZ_OFFSET_ACT_PICKUP_DTM  --T3.3
# MAGIC 		,FA.UTC_ACT_PICKUP_DTM  --T3.3
# MAGIC 		,FA.DEPARTURE_STATUS           --v3.1
# MAGIC 		,FA.SCH_DROPOFF_DTM            --v3.1
# MAGIC 		,FA.TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
# MAGIC 		,FA.UTC_SCH_DROPOFF_DTM  -- T3.3
# MAGIC 		,FA.ACT_DROPOFF_DTM            --v3.1
# MAGIC 		,FA.TZ_OFFSET_ACT_DROPOFF_DTM  -- T3.3
# MAGIC 		,FA.UTC_ACT_DROPOFF_DTM    -- T3.3
# MAGIC 		,FA.ARRIVAL_STATUS             --v3.1
# MAGIC 		,FA.VENDOR_SERVICE_NM          --v3.1
# MAGIC 		,FA.PICKUP_TIMEZONE_NM         --v3.1
# MAGIC 		,FA.DROPOFF_TIMEZONE_NM        --v3.1
# MAGIC 		,FA.PICKUP_LOCATION_ID         --v3.1
# MAGIC 		,FA.DROPOFF_LOCATION_ID        --v3.1
# MAGIC 		,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE  --v3.1
# MAGIC 		,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN  --v3.1
# MAGIC 		,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
# MAGIC 		,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER  --v3.1
# MAGIC 		,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER  --v3.1
# MAGIC 		,FA.PICKUP_CITY			--T3.2
# MAGIC 		,FA.PICKUP_PROVINCE		--T3.2
# MAGIC 		,FA.PICKUP_POSTAL		--T3.2
# MAGIC 		,FA.PICKUP_COUNTRY		--T3.2
# MAGIC 		,FTO.TZ_OFFSET_Origin 		--T3.4
# MAGIC     	,FTO.TZ_OFFSET_Destination 	--T3.4
# MAGIC         ,FA.userId  --CH2.0---
# MAGIC         ,FA.LEFT_AT          --T3.5
# MAGIC         ,FA.SIGNATURE_REQUIRED_IND   --T3.5
# MAGIC 		,FA.PHOTO_CAPTURE_IR          --T3.5
# MAGIC 		,FA.PHOTO_DISPOSITION_CD      --T3.5
# MAGIC 		,FA.POD_SIGNATURE_IMAGE       --T3.5
# MAGIC 		,FTO.is_semi_orchestrated      --TX.X
# MAGIC     FROM fact_order FTO
# MAGIC     INNER JOIN INBOUND_ASN_TV IA ON IA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER 
# MAGIC         AND IA.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY       
# MAGIC     INNER JOIN  sc360_uat.sc360_silver.fact_milestone_activity FA  ON  IA.UPSASNNumber  = FA.UPS_ORDER_NUMBER 
# MAGIC         AND IA.ASN_SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY  
# MAGIC         and (FA.ACTIVITY_DATE between case when date('1900-01-01 00:00:00') = '1900-01-01' then current_date else  date('1900-01-01 00:00:00') end -  90  and case when date('1900-01-01 00:00:00') = '1900-01-01' then current_date else  date('1900-01-01 00:00:00') end +  90 
# MAGIC          or
# MAGIC          FA.ACTIVITY_DATE =  case when date('1900-01-01 00:00:00') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
# MAGIC          )
# MAGIC 	LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) 
# MAGIC 		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
# MAGIC     --T3.1 end
# MAGIC
# MAGIC
# MAGIC     
# MAGIC     UNION ALL  --v1.2 start 
# MAGIC     
# MAGIC     Select 
# MAGIC
# MAGIC          GLD_ACCOUNT_MAPPED_KEY
# MAGIC 		,GLD_WAREHOUSE_MAPPED_KEY
# MAGIC         ,CLIENT_SDUK -- T2.2                                                  
# MAGIC 		,SOURCE_SYSTEM_KEY
# MAGIC 		,SOURCE_SYSTEM_NAME
# MAGIC 		,TransactionTypeId
# MAGIC 		,MilestoneName
# MAGIC 		,ActivityCode
# MAGIC 		,ActivityName
# MAGIC 		,Milestone_Completion_Flag
# MAGIC 		,UPSOrderNumber
# MAGIC 		,UPSASNNumber
# MAGIC 		,ACTIVITY_DATE
# MAGIC 		,TZ_OFFSET_ACTIVITY_DATE    -- T3.3
# MAGIC       	,UTC_ACTIVITY_DATE   		 -- T3.3	
# MAGIC 		,ACTIVITY_COMPLETION_FLAG
# MAGIC 		,PLANNED_MILESTONE_DATE
# MAGIC 		,TZ_OFFSET_PLANNED_MILESTONE_DATE  -- T3.3
# MAGIC 		,UTC_PLANNED_MILESTONE_DATE		-- T3.3
# MAGIC 		,TRACKING_NUMBER
# MAGIC 		,SEGMENT_ID
# MAGIC 		,ACTIVITY_NOTES
# MAGIC 		,VENDOR_NAME
# MAGIC 		,PROOF_OF_DELIVERY_NAME
# MAGIC 		,CARRIER_TYPE
# MAGIC 		,LOAD_TRACK_SDUK
# MAGIC 		,FTZ_STATUS
# MAGIC 		,TIME_ZONE
# MAGIC 		,LOGI_NEXT_FLAG
# MAGIC 		,PROOF_OF_DELIVERY_LOCATION
# MAGIC 		,PROOF_OF_DELIVERY_DATE_TIME
# MAGIC 		,TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  --T3.3
# MAGIC 		,UTC_PROOF_OF_DELIVERY_DATE_TIME --T3.3
# MAGIC 		,LATITUDE       
# MAGIC 		,LONGITUDE      
# MAGIC 		,is_deleted
# MAGIC         ,CREATION_DATE_KEY
# MAGIC         ,CREATION_MONTH_KEY
# MAGIC         ,DOM_ORDER_NUMBER --T1.0
# MAGIC         ,SCH_PICKUP_DTM           --v3.1
# MAGIC         ,TZ_OFFSET_SCH_PICKUP_DTM   -- T3.3
# MAGIC         ,UTC_SCH_PICKUP_DTM   -- T3.3
# MAGIC 		,ACT_PICKUP_DTM           --v3.1
# MAGIC 		,TZ_OFFSET_ACT_PICKUP_DTM  --T3.3
# MAGIC 		,UTC_ACT_PICKUP_DTM   --T3.3
# MAGIC 		,DEPARTURE_STATUS         --v3.1
# MAGIC 		,SCH_DROPOFF_DTM          --v3.1
# MAGIC 		,TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
# MAGIC 		,UTC_SCH_DROPOFF_DTM  -- T3.3
# MAGIC 		,ACT_DROPOFF_DTM          --v3.1
# MAGIC 		,TZ_OFFSET_ACT_DROPOFF_DTM   -- T3.3
# MAGIC 		,UTC_ACT_DROPOFF_DTM   -- T3.3
# MAGIC 		,ARRIVAL_STATUS           --v3.1
# MAGIC 		,VENDOR_SERVICE_NM        --v3.1
# MAGIC 		,PICKUP_TIMEZONE_NM       --v3.1
# MAGIC 		,DROPOFF_TIMEZONE_NM      --v3.1
# MAGIC 		,PICKUP_LOCATION_ID       --v3.1
# MAGIC 		,DROPOFF_LOCATION_ID      --v3.1
# MAGIC 		,TRANSPORTATION_MODE      --v3.1
# MAGIC 		,ORIGIN                   --v3.1
# MAGIC 		,DESTINATION              --v3.1
# MAGIC 		,CARRIER                  --v3.1
# MAGIC 		,FLIGHTVOYAGENUMBER       --v3.1
# MAGIC 		,PICKUP_CITY		--T3.2
# MAGIC 		,PICKUP_PROVINCE	--T3.2
# MAGIC 		,PICKUP_POSTAL		--T3.2
# MAGIC 		,PICKUP_COUNTRY		--T3.2
# MAGIC 		,TZ_OFFSET_Origin 		--T3.4
# MAGIC     	,TZ_OFFSET_Destination 	--T3.4
# MAGIC         ,userId  --CH2.0---
# MAGIC         ,LEFT_AT 				--T3.5
# MAGIC         ,SIGNATURE_REQUIRED_IND   --T3.5
# MAGIC 		,PHOTO_CAPTURE_IR          --T3.5
# MAGIC 		,PHOTO_DISPOSITION_CD      --T3.5
# MAGIC 		,POD_SIGNATURE_IMAGE       --T3.5
# MAGIC 		,is_semi_orchestrated      --TX.X
# MAGIC
# MAGIC     from
# MAGIC     (SELECT 
# MAGIC       FTO.GLD_ACCOUNT_MAPPED_KEY,        
# MAGIC       FTO.GLD_WAREHOUSE_MAPPED_KEY,
# MAGIC       FTO.CLIENT_SDUK, -- T2.2 
# MAGIC       FTO.SOURCE_SYSTEM_KEY, 
# MAGIC       FTO.SOURCE_SYSTEM_NAME,
# MAGIC       FTO.TransactionTypeId,
# MAGIC       MA.MilestoneName,    
# MAGIC       MA.ActivityCode,   
# MAGIC       MA.ActivityName,
# MAGIC       FA.ACTIVITY_STATUS,
# MAGIC       MA.Milestone_Completion_Flag,      
# MAGIC       FTO.UPS_ORDER_NUMBER AS UPSOrderNumber,      
# MAGIC       CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER ELSE  NULL END UPSASNNumber,      
# MAGIC       FA.ACTIVITY_DATE,   
# MAGIC       FA.TZ_OFFSET_ACTIVITY_DATE,    -- T3.3
# MAGIC       FA.UTC_ACTIVITY_DATE,   		 -- T3.3	
# MAGIC       FA.ACTIVITY_COMPLETION_FLAG,      
# MAGIC       FA.PLANNED_MILESTONE_DATE,  
# MAGIC       FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,    -- T3.3
# MAGIC       FA.UTC_PLANNED_MILESTONE_DATE,       -- T3.3
# MAGIC       FA.TRACKING_NUMBER,  
# MAGIC       FA.SEGMENT_ID,  
# MAGIC       FA.ACTIVITY_NOTES,  
# MAGIC       FA.VENDOR_NAME,  
# MAGIC       FA.PROOF_OF_DELIVERY_NAME,  
# MAGIC       FA.CARRIER_TYPE,            
# MAGIC       FA.LOAD_TRACK_SDUK,
# MAGIC       FA.FTZ_STATUS,
# MAGIC       FA.TIME_ZONE,
# MAGIC       FA.LOGI_NEXT_FLAG,
# MAGIC       FA.PROOF_OF_DELIVERY_LOCATION, --UPSGLD-14945
# MAGIC       FA.PROOF_OF_DELIVERY_DATE_TIME, --UPSGLD-14945
# MAGIC       FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,  -- T3.3
# MAGIC       FA.UTC_PROOF_OF_DELIVERY_DATE_TIME, -- T3.3
# MAGIC       CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE,  --T3.5
# MAGIC       --C1.0--UPSGLD-14945
# MAGIC       CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE,  --T3.5
# MAGIC       --C1.0--UPSGLD-14945
# MAGIC       --FA.activity_month_part_key,
# MAGIC       CASE WHEN FA.SOURCE_SYSTEM_KEY IN ('1011','1022') and UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (PARTITION BY FA.UPS_WMS_ORDER_NUMBER ORDER BY FA.SOURCE_SYSTEM_KEY DESC) ELSE 0  END AS R 
# MAGIC       ,greatest(fto.is_deleted,FA.is_deleted) is_deleted
# MAGIC       ,FA.CREATION_DATE_KEY --T2.2
# MAGIC       ,FA.CREATION_MONTH_KEY --T2.2
# MAGIC       ,FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER --T1.0
# MAGIC       ,FA.SCH_PICKUP_DTM               --v3.1
# MAGIC       ,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
# MAGIC       ,FA.UTC_SCH_PICKUP_DTM -- T3.3
# MAGIC 	  ,FA.ACT_PICKUP_DTM               --v3.1
# MAGIC 	  ,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
# MAGIC 	  ,FA.UTC_ACT_PICKUP_DTM 	-- T3.3
# MAGIC 	  ,FA.DEPARTURE_STATUS             --v3.1
# MAGIC 	  ,FA.SCH_DROPOFF_DTM              --v3.1
# MAGIC 	  ,FA.TZ_OFFSET_SCH_DROPOFF_DTM   -- T3.3
# MAGIC 	  ,FA.UTC_SCH_DROPOFF_DTM  	-- T3.3
# MAGIC 	  ,FA.ACT_DROPOFF_DTM              --v3.1
# MAGIC 	  ,FA.TZ_OFFSET_ACT_DROPOFF_DTM    -- T3.3
# MAGIC 	  ,FA.UTC_ACT_DROPOFF_DTM    -- T3.3
# MAGIC 	  ,FA.ARRIVAL_STATUS               --v3.1
# MAGIC 	  ,FA.VENDOR_SERVICE_NM            --v3.1
# MAGIC 	  ,FA.PICKUP_TIMEZONE_NM           --v3.1
# MAGIC 	  ,FA.DROPOFF_TIMEZONE_NM          --v3.1
# MAGIC 	  ,FA.PICKUP_LOCATION_ID           --v3.1
# MAGIC 	  ,FA.DROPOFF_LOCATION_ID          --v3.1
# MAGIC 	  ,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE                                               --v3.1
# MAGIC 	  ,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN              --v3.1
# MAGIC 	  ,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
# MAGIC 	  ,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER                                                                         --v3.1
# MAGIC 	  ,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER                                                                                                  --v3.1
# MAGIC 		,FA.PICKUP_CITY			--T3.2
# MAGIC 		,FA.PICKUP_PROVINCE		--T3.2
# MAGIC 		,FA.PICKUP_POSTAL		--T3.2
# MAGIC 		,FA.PICKUP_COUNTRY		--T3.2
# MAGIC 		,FTO.TZ_OFFSET_Origin 		--T3.4
# MAGIC     	,FTO.TZ_OFFSET_Destination 	--T3.4
# MAGIC         ,FA.userId  --CH2.0---
# MAGIC         ,FA.LEFT_AT          --T3.5
# MAGIC         ,FA.SIGNATURE_REQUIRED_IND   --T3.5
# MAGIC 		,FA.PHOTO_CAPTURE_IR          --T3.5
# MAGIC 		,FA.PHOTO_DISPOSITION_CD      --T3.5
# MAGIC 		,FA.POD_SIGNATURE_IMAGE       --T3.5
# MAGIC 		,FTO.is_semi_orchestrated      --TX.X
# MAGIC     FROM FACT_ORDER FTO
# MAGIC     inner join  sc360_uat.sc360_silver.fact_milestone_activity FA  on 
# MAGIC     (FTO.UPS_TRANSPORT_ORDER_NUMBER= FA.UPS_ORDER_NUMBER and FA.SOURCE_SYSTEM_KEY = 1011 
# MAGIC     --AND CASE WHEN FTO.SOURCE_SYSTEM_KEY in ((1017), 1016, 1023, 1028)  THEN FTO.CLIENT_SDUK = FA.CLIENT_SDUK ELSE TRUE END  --T2.2
# MAGIC     )--T2.2  
# MAGIC     left join sc360_uat.sc360_silver.dim_customer c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1011    --T2.2                   
# MAGIC     LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MA on FA.ACTIVITY_CODE = MA.ActivityCode AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
# MAGIC     where FA.SOURCE_SYSTEM_KEY = 1011 AND FTO.SOURCE_SYSTEM_KEY <> 1011 AND
# MAGIC     (FA.ACTIVITY_DATE between case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end - 90 and case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end + 90
# MAGIC     or
# MAGIC     FA.ACTIVITY_DATE =  case when date('2025-01-01') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
# MAGIC     and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in ((1017), 1016, 1023, 1028)  THEN FTO.GLD_ACCOUNT_MAPPED_KEY = c.GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   -- T2.2 
# MAGIC     
# MAGIC     ----- -------------- T4.1 CLICK TO PORCH STICHING STARTS-------------------------------------------
# MAGIC     union all 
# MAGIC     SELECT
# MAGIC       FTO.GLD_ACCOUNT_MAPPED_KEY,        
# MAGIC       FTO.GLD_WAREHOUSE_MAPPED_KEY,
# MAGIC       FTO.CLIENT_SDUK, -- T2.2
# MAGIC       FTO.SOURCE_SYSTEM_KEY,
# MAGIC       FTO.SOURCE_SYSTEM_NAME,
# MAGIC       --FTO.TransactionTypeId,
# MAGIC       CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 141 ELSE 140 END AS TransactionTypeId,
# MAGIC       MA.MilestoneName,    
# MAGIC       MA.ActivityCode,  
# MAGIC       MA.ActivityName,
# MAGIC       FA.ACTIVITY_STATUS,
# MAGIC       MA.Milestone_Completion_Flag,      
# MAGIC       FTO.UPS_ORDER_NUMBER AS UPSOrderNumber,      
# MAGIC       CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER ELSE  NULL END UPSASNNumber,      
# MAGIC       FA.ACTIVITY_DATE,  
# MAGIC       FA.TZ_OFFSET_ACTIVITY_DATE,    -- T3.3
# MAGIC       FA.UTC_ACTIVITY_DATE,        -- T3.3  
# MAGIC       FA.ACTIVITY_COMPLETION_FLAG,      
# MAGIC       FA.PLANNED_MILESTONE_DATE,  
# MAGIC       FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,    -- T3.3
# MAGIC       FA.UTC_PLANNED_MILESTONE_DATE,       -- T3.3
# MAGIC       FS.TRACKING_NUMBER,  
# MAGIC       FA.SEGMENT_ID,  
# MAGIC       FA.ACTIVITY_NOTES,  
# MAGIC       FA.VENDOR_NAME,  
# MAGIC       FA.PROOF_OF_DELIVERY_NAME,  
# MAGIC       FA.CARRIER_TYPE,            
# MAGIC       FA.LOAD_TRACK_SDUK,
# MAGIC       FA.FTZ_STATUS,
# MAGIC       FA.TIME_ZONE,
# MAGIC       FA.LOGI_NEXT_FLAG,
# MAGIC       FA.PROOF_OF_DELIVERY_LOCATION, --UPSGLD-14945
# MAGIC       FA.PROOF_OF_DELIVERY_DATE_TIME, --UPSGLD-14945
# MAGIC       FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,  -- T3.3
# MAGIC       FA.UTC_PROOF_OF_DELIVERY_DATE_TIME, -- T3.3
# MAGIC       CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE,  --T3.5
# MAGIC       --C1.0--UPSGLD-14945
# MAGIC       CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE,  --T3.5
# MAGIC       --C1.0--UPSGLD-14945
# MAGIC       --FA.activity_month_part_key,
# MAGIC       CASE WHEN FA.SOURCE_SYSTEM_KEY IN ('1011','1022') and UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (PARTITION BY FA.UPS_WMS_ORDER_NUMBER ORDER BY FA.SOURCE_SYSTEM_KEY DESC) ELSE 0  END AS R
# MAGIC       ,greatest(fto.is_deleted,FA.is_deleted) is_deleted
# MAGIC       ,FA.CREATION_DATE_KEY --T2.2
# MAGIC       ,FA.CREATION_MONTH_KEY --T2.2
# MAGIC       ,FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER --T1.0
# MAGIC       ,FA.SCH_PICKUP_DTM               --v3.1
# MAGIC       ,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
# MAGIC       ,FA.UTC_SCH_PICKUP_DTM -- T3.3
# MAGIC     ,FA.ACT_PICKUP_DTM               --v3.1
# MAGIC     ,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
# MAGIC     ,FA.UTC_ACT_PICKUP_DTM  -- T3.3
# MAGIC     ,FA.DEPARTURE_STATUS             --v3.1
# MAGIC     ,FA.SCH_DROPOFF_DTM              --v3.1
# MAGIC     ,FA.TZ_OFFSET_SCH_DROPOFF_DTM   -- T3.3
# MAGIC     ,FA.UTC_SCH_DROPOFF_DTM   -- T3.3
# MAGIC     ,FA.ACT_DROPOFF_DTM              --v3.1
# MAGIC     ,FA.TZ_OFFSET_ACT_DROPOFF_DTM    -- T3.3
# MAGIC     ,FA.UTC_ACT_DROPOFF_DTM    -- T3.3
# MAGIC     ,FA.ARRIVAL_STATUS               --v3.1
# MAGIC     ,FA.VENDOR_SERVICE_NM            --v3.1
# MAGIC     ,FA.PICKUP_TIMEZONE_NM           --v3.1
# MAGIC     ,FA.DROPOFF_TIMEZONE_NM          --v3.1
# MAGIC     ,FA.PICKUP_LOCATION_ID           --v3.1
# MAGIC     ,FA.DROPOFF_LOCATION_ID          --v3.1
# MAGIC     ,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE                                               --v3.1
# MAGIC     ,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN              --v3.1
# MAGIC     ,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
# MAGIC     ,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER                                                                         --v3.1
# MAGIC     ,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER                                                                                                  --v3.1
# MAGIC     ,FA.PICKUP_CITY     --T3.2
# MAGIC     ,FA.PICKUP_PROVINCE   --T3.2
# MAGIC     ,FA.PICKUP_POSTAL   --T3.2
# MAGIC     ,FA.PICKUP_COUNTRY    --T3.2
# MAGIC     ,FTO.TZ_OFFSET_Origin     --T3.4
# MAGIC       ,FTO.TZ_OFFSET_Destination  --T3.4
# MAGIC         ,FA.userId  --CH2.0---
# MAGIC         ,FA.LEFT_AT          --T3.5
# MAGIC         ,FA.SIGNATURE_REQUIRED_IND   --T3.5
# MAGIC     ,FA.PHOTO_CAPTURE_IR          --T3.5
# MAGIC     ,FA.PHOTO_DISPOSITION_CD      --T3.5
# MAGIC     ,FA.POD_SIGNATURE_IMAGE       --T3.5
# MAGIC 		,FTO.is_semi_orchestrated      --TX.X
# MAGIC     FROM FACT_ORDER FTO
# MAGIC     INNER JOIN sc360_uat.sc360_silver.fact_shipment fs
# MAGIC       on fs.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
# MAGIC     INNER JOIN sc360_uat.sc360_silver.fact_order parcels
# MAGIC       on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
# MAGIC     INNER JOIN sc360_uat.sc360_silver.fact_milestone_activity FA
# MAGIC       on parcels.UPS_ORDER_NUMBER=FA.UPS_ORDER_NUMBER AND parcels.SOURCE_SYSTEM_KEY=1024
# MAGIC     left join sc360_uat.sc360_silver.dim_customer c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1024    --T2.2                   
# MAGIC     LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MA on FA.ACTIVITY_CODE = MA.ActivityCode AND 
# MAGIC     FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY --and 
# MAGIC     --MA.SOURCE_SYSTEM_KEY =1024
# MAGIC     where FA.SOURCE_SYSTEM_KEY = 1024 AND FTO.SOURCE_SYSTEM_KEY not in (1024,1011) AND  FTO.IS_MANAGED != 1 AND FTO.is_semi_orchestrated  = 1
# MAGIC     --and fto.ups_order_number IN('5257550','5136901','5206530','5241840','5166436') 
# MAGIC     and (FA.ACTIVITY_DATE between case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end - 90 and case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end + 90
# MAGIC     or
# MAGIC     FA.ACTIVITY_DATE =  case when date('2025-01-01') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
# MAGIC     and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028)  THEN  FTO.GLD_ACCOUNT_MAPPED_KEY = c.GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   -- T2.2
# MAGIC     
# MAGIC     ----- -------------- T4.1 CLICK TO PORCH STICHING ENDS-------------------------------------------		
# MAGIC
# MAGIC     ) temp
# MAGIC     where temp.R in ('1','0')   --v1.2 end  
# MAGIC
# MAGIC 	) TBL
# MAGIC LEFT JOIN sc360_uat.sc360_metadata.map_transactiontype_milestone TM ON TBL.TransactionTypeId = TM.TransactionTypeId 
# MAGIC  --LEFT JOIN sc360_uat.sc360_metadata.map_transactiontype_milestone TM ON TM.TransactionTypeId  IN (106,113,104)
# MAGIC 	AND TBL.MilestoneName = TM.MilestoneName
# MAGIC  --WHERE TBL.UPSORDERNUMBER IN('5257550','5136901','5206530','5241840','5166436')
# MAGIC GROUP BY TBL.SOURCE_SYSTEM_KEY
# MAGIC 	,TBL.SOURCE_SYSTEM_NAME
# MAGIC 	,TBL.GLD_ACCOUNT_MAPPED_KEY
# MAGIC 	,TBL.GLD_WAREHOUSE_MAPPED_KEY
# MAGIC     ,TBL.CLIENT_SDUK -- T2.2                                                     
# MAGIC 	,TBL.UPSOrderNumber
# MAGIC 	,TBL.UPSASNNumber
# MAGIC 	,TBL.TRACKING_NUMBER
# MAGIC 	,TBL.TransactionTypeId
# MAGIC 	,TM.MilestoneName
# MAGIC     ,TM.TransactionTypeName
# MAGIC 	,TBL.ActivityName
# MAGIC 	,TBL.ACTIVITY_DATE
# MAGIC 	,TBL.TZ_OFFSET_ACTIVITY_DATE -- T3.3
# MAGIC 	,TBL.UTC_ACTIVITY_DATE -- T3.3
# MAGIC 	,CASE 
# MAGIC 		WHEN TBL.ACTIVITY_DATE IS NULL
# MAGIC 			THEN 'N'
# MAGIC 		ELSE 'Y'
# MAGIC 		END
# MAGIC 	,TBL.PLANNED_MILESTONE_DATE
# MAGIC 	,TBL.TZ_OFFSET_PLANNED_MILESTONE_DATE -- T3.3
# MAGIC 	,TBL.UTC_PLANNED_MILESTONE_DATE  -- T3.3
# MAGIC 	,CASE 
# MAGIC 		WHEN TBL.Milestone_Completion_Flag = 'Y'
# MAGIC 			THEN ACTIVITY_DATE
# MAGIC 		END
# MAGIC 	,CASE 
# MAGIC 		WHEN TBL.Milestone_Completion_Flag = 'Y'
# MAGIC 			THEN UTC_ACTIVITY_DATE
# MAGIC 		END
# MAGIC 	,CASE 
# MAGIC 		WHEN TBL.Milestone_Completion_Flag <> 'Y'
# MAGIC 			THEN 'N'
# MAGIC 		ELSE TBL.Milestone_Completion_Flag
# MAGIC 		END
# MAGIC 	,TM.MilestoneOrder
# MAGIC 	,TBL.SEGMENT_ID
# MAGIC 	,TBL.ACTIVITY_NOTES
# MAGIC 	,TBL.VENDOR_NAME
# MAGIC 	,TBL.PROOF_OF_DELIVERY_NAME
# MAGIC 	,TBL.CARRIER_TYPE
# MAGIC 	,TBL.LOAD_TRACK_SDUK
# MAGIC 	,TBL.ActivityCode
# MAGIC 	,TBL.FTZ_STATUS
# MAGIC 	,TBL.TIME_ZONE
# MAGIC 	,TBL.LOGI_NEXT_FLAG
# MAGIC 	,TBL.PROOF_OF_DELIVERY_LOCATION
# MAGIC 	,TBL.PROOF_OF_DELIVERY_DATE_TIME
# MAGIC 	,TBL.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
# MAGIC 	,TBL.UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
# MAGIC 	,TBL.LATITUDE
# MAGIC 	,TBL.LONGITUDE
# MAGIC     ,TBL.is_deleted
# MAGIC     ,TBL.CREATION_DATE_KEY
# MAGIC     ,tbl.CREATION_MONTH_KEY
# MAGIC     ,TBL.DOM_ORDER_NUMBER --T1.0
# MAGIC     ,TBL.SCH_PICKUP_DTM           --v3.1
# MAGIC     ,TBL.TZ_OFFSET_SCH_PICKUP_DTM  -- T3.3
# MAGIC     ,TBL.UTC_SCH_PICKUP_DTM  -- T3.3
# MAGIC 	,TBL.ACT_PICKUP_DTM           --v3.1
# MAGIC 	,TBL.TZ_OFFSET_ACT_PICKUP_DTM   -- T3.3
# MAGIC 	,TBL.UTC_ACT_PICKUP_DTM   -- T3.3
# MAGIC 	,TBL.DEPARTURE_STATUS         --v3.1
# MAGIC 	,TBL.SCH_DROPOFF_DTM          --v3.1
# MAGIC 	,TBL.TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
# MAGIC 	,TBL.UTC_SCH_DROPOFF_DTM -- T3.3
# MAGIC 	,TBL.ACT_DROPOFF_DTM          --v3.1
# MAGIC 	,TBL.TZ_OFFSET_ACT_DROPOFF_DTM  -- T3.3
# MAGIC 	,TBL.UTC_ACT_DROPOFF_DTM   -- T3.3
# MAGIC 	,TBL.ARRIVAL_STATUS           --v3.1
# MAGIC 	,TBL.VENDOR_SERVICE_NM        --v3.1
# MAGIC 	,TBL.PICKUP_TIMEZONE_NM       --v3.1
# MAGIC 	,TBL.DROPOFF_TIMEZONE_NM      --v3.1
# MAGIC 	,TBL.PICKUP_LOCATION_ID       --v3.1
# MAGIC 	,TBL.DROPOFF_LOCATION_ID      --v3.1
# MAGIC 	,TBL.TRANSPORTATION_MODE      --v3.1
# MAGIC 	,TBL.ORIGIN                   --v3.1
# MAGIC 	,TBL.DESTINATION              --v3.1
# MAGIC 	,TBL.CARRIER                  --v3.1
# MAGIC 	,TBL.FLIGHTVOYAGENUMBER       --v3.1
# MAGIC 	,TBL.PICKUP_CITY		--T3.2
# MAGIC 	,TBL.PICKUP_PROVINCE	--T3.2
# MAGIC 	,TBL.PICKUP_POSTAL		--T3.2
# MAGIC 	,TBL.PICKUP_COUNTRY		--T3.2
# MAGIC 	,TBL.TZ_OFFSET_Origin 		--T3.4
# MAGIC     ,TBL.TZ_OFFSET_Destination 	--T3.4
# MAGIC     ,TBL.userId  --CH2.0---
# MAGIC         ,TBL.LEFT_AT            --T3.5 
# MAGIC         ,TBL.SIGNATURE_REQUIRED_IND    --T3.5
# MAGIC 		,TBL.PHOTO_CAPTURE_IR          --T3.5
# MAGIC 		,TBL.PHOTO_DISPOSITION_CD      --T3.5
# MAGIC 		,TBL.POD_SIGNATURE_IMAGE       --T3.5
# MAGIC 		,TBL.is_semi_orchestrated      --TX.X
# MAGIC         
# MAGIC )
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG

# COMMAND ----------

# MAGIC %sql
# MAGIC  SELECT
# MAGIC       FTO.GLD_ACCOUNT_MAPPED_KEY,        
# MAGIC       FTO.GLD_WAREHOUSE_MAPPED_KEY,
# MAGIC       FTO.CLIENT_SDUK, -- T2.2
# MAGIC       FTO.SOURCE_SYSTEM_KEY,
# MAGIC       FTO.SOURCE_SYSTEM_NAME,
# MAGIC       --FTO.TransactionTypeId,
# MAGIC       CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 141 ELSE 140 END AS TransactionTypeId,
# MAGIC       MA.MilestoneName,    
# MAGIC       MA.ActivityCode,  
# MAGIC       MA.ActivityName,
# MAGIC       FA.ACTIVITY_STATUS,
# MAGIC       MA.Milestone_Completion_Flag,      
# MAGIC       FTO.UPS_ORDER_NUMBER AS UPSOrderNumber,      
# MAGIC       CASE WHEN FTO.IS_MANAGED = 0 THEN FTO.UPS_ORDER_NUMBER ELSE  NULL END UPSASNNumber,      
# MAGIC       FA.ACTIVITY_DATE,  
# MAGIC       FA.TZ_OFFSET_ACTIVITY_DATE,    -- T3.3
# MAGIC       FA.UTC_ACTIVITY_DATE,        -- T3.3  
# MAGIC       FA.ACTIVITY_COMPLETION_FLAG,      
# MAGIC       FA.PLANNED_MILESTONE_DATE,  
# MAGIC       FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,    -- T3.3
# MAGIC       FA.UTC_PLANNED_MILESTONE_DATE,       -- T3.3
# MAGIC       FS.TRACKING_NUMBER,  
# MAGIC       FA.SEGMENT_ID,  
# MAGIC       FA.ACTIVITY_NOTES,  
# MAGIC       FA.VENDOR_NAME,  
# MAGIC       FA.PROOF_OF_DELIVERY_NAME,  
# MAGIC       FA.CARRIER_TYPE,            
# MAGIC       FA.LOAD_TRACK_SDUK,
# MAGIC       FA.FTZ_STATUS,
# MAGIC       FA.TIME_ZONE,
# MAGIC       FA.LOGI_NEXT_FLAG,
# MAGIC       FA.PROOF_OF_DELIVERY_LOCATION, --UPSGLD-14945
# MAGIC       FA.PROOF_OF_DELIVERY_DATE_TIME, --UPSGLD-14945
# MAGIC       FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,  -- T3.3
# MAGIC       FA.UTC_PROOF_OF_DELIVERY_DATE_TIME, -- T3.3
# MAGIC       CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE,  --T3.5
# MAGIC       --C1.0--UPSGLD-14945
# MAGIC       CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE,  --T3.5
# MAGIC       --C1.0--UPSGLD-14945
# MAGIC       --FA.activity_month_part_key,
# MAGIC       CASE WHEN FA.SOURCE_SYSTEM_KEY IN ('1011','1022') and UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (PARTITION BY FA.UPS_WMS_ORDER_NUMBER ORDER BY FA.SOURCE_SYSTEM_KEY DESC) ELSE 0  END AS R
# MAGIC       ,greatest(fto.is_deleted,FA.is_deleted) is_deleted
# MAGIC       ,FA.CREATION_DATE_KEY --T2.2
# MAGIC       ,FA.CREATION_MONTH_KEY --T2.2
# MAGIC       ,FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER --T1.0
# MAGIC       ,FA.SCH_PICKUP_DTM               --v3.1
# MAGIC       ,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
# MAGIC       ,FA.UTC_SCH_PICKUP_DTM -- T3.3
# MAGIC     ,FA.ACT_PICKUP_DTM               --v3.1
# MAGIC     ,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
# MAGIC     ,FA.UTC_ACT_PICKUP_DTM  -- T3.3
# MAGIC     ,FA.DEPARTURE_STATUS             --v3.1
# MAGIC     ,FA.SCH_DROPOFF_DTM              --v3.1
# MAGIC     ,FA.TZ_OFFSET_SCH_DROPOFF_DTM   -- T3.3
# MAGIC     ,FA.UTC_SCH_DROPOFF_DTM   -- T3.3
# MAGIC     ,FA.ACT_DROPOFF_DTM              --v3.1
# MAGIC     ,FA.TZ_OFFSET_ACT_DROPOFF_DTM    -- T3.3
# MAGIC     ,FA.UTC_ACT_DROPOFF_DTM    -- T3.3
# MAGIC     ,FA.ARRIVAL_STATUS               --v3.1
# MAGIC     ,FA.VENDOR_SERVICE_NM            --v3.1
# MAGIC     ,FA.PICKUP_TIMEZONE_NM           --v3.1
# MAGIC     ,FA.DROPOFF_TIMEZONE_NM          --v3.1
# MAGIC     ,FA.PICKUP_LOCATION_ID           --v3.1
# MAGIC     ,FA.DROPOFF_LOCATION_ID          --v3.1
# MAGIC     ,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE                                               --v3.1
# MAGIC     ,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN              --v3.1
# MAGIC     ,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
# MAGIC     ,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER                                                                         --v3.1
# MAGIC     ,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER                                                                                                  --v3.1
# MAGIC     ,FA.PICKUP_CITY     --T3.2
# MAGIC     ,FA.PICKUP_PROVINCE   --T3.2
# MAGIC     ,FA.PICKUP_POSTAL   --T3.2
# MAGIC     ,FA.PICKUP_COUNTRY    --T3.2
# MAGIC     ,FTO.TZ_OFFSET_Origin     --T3.4
# MAGIC       ,FTO.TZ_OFFSET_Destination  --T3.4
# MAGIC         ,FA.userId  --CH2.0---
# MAGIC         ,FA.LEFT_AT          --T3.5
# MAGIC         ,FA.SIGNATURE_REQUIRED_IND   --T3.5
# MAGIC     ,FA.PHOTO_CAPTURE_IR          --T3.5
# MAGIC     ,FA.PHOTO_DISPOSITION_CD      --T3.5
# MAGIC     ,FA.POD_SIGNATURE_IMAGE       --T3.5
# MAGIC 		,FTO.is_semi_orchestrated      --TX.X
# MAGIC     FROM FACT_ORDER FTO
# MAGIC     INNER JOIN sc360_uat.sc360_silver.fact_shipment fs
# MAGIC       on fs.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
# MAGIC     INNER JOIN sc360_uat.sc360_silver.fact_order parcels
# MAGIC       on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
# MAGIC     INNER JOIN sc360_uat.sc360_silver.fact_milestone_activity FA
# MAGIC       on parcels.UPS_ORDER_NUMBER=FA.UPS_ORDER_NUMBER AND parcels.SOURCE_SYSTEM_KEY=1024
# MAGIC     left join sc360_uat.sc360_silver.dim_customer c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1024    --T2.2                   
# MAGIC     LEFT JOIN sc360_uat.sc360_metadata.map_milestone_activity MA on FA.ACTIVITY_CODE = MA.ActivityCode AND 
# MAGIC     FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY --and 
# MAGIC     --MA.SOURCE_SYSTEM_KEY =1024
# MAGIC     where FA.SOURCE_SYSTEM_KEY = 1024 AND FTO.SOURCE_SYSTEM_KEY not in (1024,1011) AND  FTO.IS_MANAGED != 1 AND FTO.is_semi_orchestrated  = 1
# MAGIC     --and fto.ups_order_number IN('5257550','5136901','5206530','5241840','5166436') 
# MAGIC     and (FA.ACTIVITY_DATE between case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end - 90 and case when date('2025-01-01') = '1900-01-01' then current_date else  date('2025-01-01') end + 90
# MAGIC     or
# MAGIC     FA.ACTIVITY_DATE =  case when date('2025-01-01') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
# MAGIC     and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028)  THEN  FTO.GLD_ACCOUNT_MAPPED_KEY = c.GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   -- T2.2
# MAGIC     
# MAGIC     ----- -------------- T4.1 CLICK TO PORCH STICHING ENDS-------------------------------------------		

# COMMAND ----------

# %sql
# create or replace temp view MAX_Milestone_tv
# AS
# (
# SELECT  UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MilestoneOrder          
# FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG   
# where ActivityDate is not null and ActivityDate >=current_date - 90
# and is_semi_orchestrated = 0
# GROUP BY UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK

# union

# select UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MaxMilestoneOrder  
# from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
# where TrackingNumber is not null and ActivityDate is not null and ActivityDate >=current_date - 90
# and is_semi_orchestrated = 1
# group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
# qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1

# )

# COMMAND ----------

# %sql
# select * from MAX_Milestone_tv

# COMMAND ----------

# %sql
# select * from MAX_Milestone_tv

# COMMAND ----------

# %sql
# create or replace temp view Current_MAX_Milestone as
# (
# SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,

# MIN(UTC_ActivityDate) AS UTC_ActivityDate  -- T3.3
# ,MAX(MilestoneOrder) AS MilestoneOrder      
# FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG         
# WHERE MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
# and is_semi_orchestrated = 0
# GROUP BY UPSOrderNumber, SourceSystemKey, AccountId,CLIENT_SDUK


# union
# select UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,
# MIN(UTC_ActivityDate) AS UTC_ActivityDate  
# ,MAX(MilestoneOrder) AS MaxMilestoneOrder   
# from DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG
# where TrackingNumber is not null and MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90
# and is_semi_orchestrated = 1
# group by Sourcesystemkey,client_sduk,UpsOrderNumber,TrackingNumber,AccountId
# qualify row_number() over(partition by UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK order by MaxMilestoneOrder) = 1


# )

# COMMAND ----------

# %sql
# select * from Current_MAX_Milestone

# COMMAND ----------

# %sql
# create or replace temp view Current_Milestone as
# (    
# SELECT    
# NVL(CMA.UPSOrderNumber,MM.UPSOrderNumber) UPSOrderNumber, MM.SourceSystemKey,MM.AccountId,MM.CLIENT_SDUK,  
# ActivityDate,UTC_ActivityDate,-- Timezone  
# CASE WHEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder) = MM.MilestoneOrder   
# 	 THEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder)   
# 	 ELSE CMA.MilestoneOrder+1 END MilestoneOrder        
# FROM MAX_Milestone_tv MM       
# LEFT JOIN Current_MAX_Milestone CMA      
# ON MM.UPSOrderNumber = CMA.UPSOrderNumber AND MM.SourceSystemKey = CMA.SourceSystemKey AND MM.AccountId = CMA.AccountId 
# AND CASE WHEN   MM.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  then MM.CLIENT_SDUK = CMA.CLIENT_SDUK ELSE TRUE END ) -- T2.2  --c2.0 


# COMMAND ----------

# %sql
# select * from Current_Milestone

# COMMAND ----------

# %sql
# select * from Current_Milestone

# COMMAND ----------

# %sql
# WITH MAX_Milestone_tv
# AS
# (
# SELECT  UPSOrderNumber,SourceSystemKey,AccountId, CLIENT_SDUK,MAX(MilestoneOrder) AS MilestoneOrder          
# FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG   
# where ActivityDate is not null and ActivityDate >=current_date - 90
# GROUP BY UPSOrderNumber, SourceSystemKey,AccountId ,CLIENT_SDUK
# )

# ,Current_MAX_Milestone as
# (
# SELECT  UPSOrderNumber,SourceSystemKey,AccountId,CLIENT_SDUK, MIN(ActivityDate) AS ActivityDate,

# MIN(UTC_ActivityDate) AS UTC_ActivityDate  -- T3.3
# ,MAX(MilestoneOrder) AS MilestoneOrder      
# FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG         
# WHERE MilestoneCompletionFlag = 'Y' and MilestoneDate IS NOT NULL and ActivityDate is not null and ActivityDate >= CURRENT_DATE - 90

# GROUP BY UPSOrderNumber, SourceSystemKey, AccountId,CLIENT_SDUK
# ),
# Current_Milestone as
# (    
# SELECT    
# NVL(CMA.UPSOrderNumber,MM.UPSOrderNumber) UPSOrderNumber, MM.SourceSystemKey,MM.AccountId,MM.CLIENT_SDUK,  
# ActivityDate,UTC_ActivityDate,-- Timezone  
# CASE WHEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder) = MM.MilestoneOrder   
# 	 THEN NVL(CMA.MilestoneOrder,MM.MilestoneOrder)   
# 	 ELSE CMA.MilestoneOrder+1 END MilestoneOrder        
# FROM MAX_Milestone_tv MM       
# LEFT JOIN Current_MAX_Milestone CMA      
# ON MM.UPSOrderNumber = CMA.UPSOrderNumber AND MM.SourceSystemKey = CMA.SourceSystemKey AND MM.AccountId = CMA.AccountId 
# AND CASE WHEN   MM.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  then MM.CLIENT_SDUK = CMA.CLIENT_SDUK ELSE TRUE END ) -- T2.2  --c2.0 

# ,DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1
# AS 
# (
# select SO.SourceSystemKey
#         ,SO.SourceSystemName
#         ,SO.AccountId
#         ,SO.CLIENT_SDUK                                         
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
#         ,SO.TZ_OFFSET_ActivityDate  -- T3.3
#         ,SO.UTC_ActivityDate  -- -- T3.3
#         ,SO.ActivityCompletionFlag
#         ,SO.PlannedMilestoneDate
#         ,SO.TZ_OFFSET_PlannedMilestoneDate  -- T3.3
#         ,SO.UTC_PlannedMilestoneDate -- T3.3
#         ,SO.MilestoneDate
#         ,SO.TZ_OFFSET_MilestoneDate  -- T3.3
#         ,SO.UTC_MilestoneDate  -- T3.3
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
#         ,SO.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
#         ,SO.UTC_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
#         ,SO.LATITUDE --UPSGLD-14945
#         ,SO.LONGITUDE --UPSGLD-14945
#         ,SO.is_deleted
#         ,SO.CREATION_DATE_KEY
#         ,SO.CREATION_MONTH_KEY
#         ,SO.DOM_ORDER_NUMBER --T1.0
#         ,SO.SCH_PICKUP_DTM            --v3.1
#         ,SO.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
#         ,SO.UTC_SCH_PICKUP_DTM 		--T3.3
# 		,SO.ACT_PICKUP_DTM            --v3.1
# 		,SO.TZ_OFFSET_ACT_PICKUP_DTM   --T3.3
# 		,SO.UTC_ACT_PICKUP_DTM --T3.3
# 		,SO.DEPARTURE_STATUS          --v3.1
# 		,SO.SCH_DROPOFF_DTM           --v3.1
# 		,SO.TZ_OFFSET_SCH_DROPOFF_DTM -- T3.3
# 		,SO.UTC_SCH_DROPOFF_DTM  -- T3.3
# 		,SO.ACT_DROPOFF_DTM           --v3.1
# 		,SO.TZ_OFFSET_ACT_DROPOFF_DTM   -- T3.3
# 		,SO.UTC_ACT_DROPOFF_DTM  -- T3.3
# 		,SO.ARRIVAL_STATUS            --v3.1
# 		,SO.VENDOR_SERVICE_NM         --v3.1
# 		,SO.PICKUP_TIMEZONE_NM        --v3.1
# 		,SO.DROPOFF_TIMEZONE_NM       --v3.1
# 		,SO.PICKUP_LOCATION_ID        --v3.1
# 		,SO.DROPOFF_LOCATION_ID       --v3.1
# 		,SO.TRANSPORTATION_MODE       --v3.1
# 		,SO.ORIGIN                    --v3.1
# 		,SO.DESTINATION               --v3.1
# 		,SO.CARRIER                   --v3.1
# 		,SO.FLIGHTVOYAGENUMBER        --v3.1
# 		,SO.PICKUP_CITY			--T3.2
# 		,SO.PICKUP_PROVINCE		--T3.2
# 		,SO.PICKUP_POSTAL		--T3.2
# 		,SO.PICKUP_COUNTRY		--T3.2
# 		,SO.TZ_OFFSET_Origin 		--T3.4
#     	,SO.TZ_OFFSET_Destination 	--T3.4
#         ,SO.userId  --CH2.0---
#         ,SO.LEFT_AT       --T3.5
#         ,SO.SIGNATURE_REQUIRED_IND    --T3.5 
# 		,SO.PHOTO_CAPTURE_IR          --T3.5
# 		,SO.PHOTO_DISPOSITION_CD      --T3.5
# 		,SO.POD_SIGNATURE_IMAGE       --T3.5
#         FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG SO        
#         LEFT JOIN Current_Milestone CM      
#             ON SO.UPSOrderNumber = CM.UPSOrderNumber    
#             AND SO.MilestoneOrder = CM.MilestoneOrder
#             AND SO.SourceSystemKey = CM.SourceSystemKey
#             AND SO.AccountId = CM.AccountId
#             AND CASE WHEN SO.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  THEN SO.CLIENT_SDUK = CM.CLIENT_SDUK ELSE TRUE END ) --T2.2 --c2.0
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
#       CASE WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.CARRIER_CODE,'') <> '' THEN FTO.CARRIER_CODE
#       ELSE fto.CARRIER_CARRIER_CODE END,
#       'CarrierName',
#       CASE
#         WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.CARRIER_CODE,'') <> '' THEN FTO.CARRIER_CODE
#         WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
#         WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN FTO.local_CARRIERNAME
#         ELSE FTO.CARRIER_CARRIER_NAME
#       END,
#       'shipmentServiceLevel',CASE
#         WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.LEVEL_OF_SERVICE_CODE,'') <> '' THEN FTO.LEVEL_OF_SERVICE_CODE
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
#         WHEN FTO.Source_System_Key = '1011' AND NVL(FTO.LEVEL_OF_SERVICE_CODE,'') <> '' THEN FTO.LEVEL_OF_SERVICE_CODE
#         WHEN FTO.service_SERVICE_NAME = 'Customer Pickup' THEN FTO.service_SERVICE_NAME
#         WHEN FTO.service_SERVICE_NAME = FTO.local_SERVICE_NAME THEN concat_ws(
#           '-',
#           RIGHT(FTO.local_SERVICELEVELNAME, 7),
#           FTO.service_SERVICE_NAME
#         )
#         ELSE FTO.CARRIER_LEVEL_OF_SERVICE_CODE
#       END,
#       'Account_number',
#       fto.cust_EXT_CUSTOMER_ACCOUNT_NUMBER
#     )
#   )) AS CarrierServiceDetails
# from
#   fact_order fto
# group by
#   fto.UPS_Order_Number,
#   fto.Source_System_Key,
#   fto.is_inbound,
#   fto.CLIENT_SDUK -- T2.2
# ),
# ----T1.0 start
# FINAL AS (
#  select 
#      md5(concat_ws(',',SO.SourceSystemKey,SO.UPSOrderNumber,SO.TransactionTypeId,SO.LOAD_TRACK_SDUK,SO.CLIENT_SDUK)) AS id
#          ,SO.UPSOrderNumber as UpsOrderNumber
#          ,SO.SourceSystemKey
#          ,SO.SourceSystemName
#         ,ca.is_inbound
#         ,ca.DP_SERVICELINE_KEY
#         ,SO.AccountId
#         ,SO.CLIENT_SDUK   --T2.2            
#         ,SO.FacilityId
#         ,SO.MilestoneOrder
#         ,SO.MilestoneName
#         ,case when (SO.ActivityDate is null and SO.ActivityCode='VT0' and SO.SourceSystemKey =1013) then 'N' else SO.MilestoneCompletionFlag end as MilestoneCompletionFlag  --c3.1
#         ,date_format(SO.MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') MilestoneDate
#         ,SO.TZ_OFFSET_MilestoneDate  -- T3.3
#         ,date_format(SO.UTC_MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_MilestoneDate -- T3.3
#         ,SO.ActivityCode
#         ,SO.ActivityName
#         ,date_format(SO.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') ActivityDate
#         ,SO.TZ_OFFSET_ActivityDate AS TZ_OFFSET_ActivityDate  -- T3.3
#         ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_ActivityDate  -- T3.3
#         ,date_format(SO.ActivityDate, 'yyyy-MM-dd') ActivityDateShort
#         ,SO.TZ_OFFSET_ActivityDate AS TZ_OFFSET_ActivityDateShort  -- T3.3
#         ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd') UTC_ActivityDateShort   -- T3.3
#         ,SO.ACTIVITY_NOTES
#         ,SO.ActivityCompletionFlag
#         ,SO.CARRIER_TYPE
#         ,SO.FTZ_STATUS as FTZStatus
#         ,SO.LOGI_NEXT_FLAG
#         ,SO.PROOF_OF_DELIVERY_NAME
#         ,date_format(SO.PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') PlannedMilestoneDate
#         ,SO.TZ_OFFSET_PlannedMilestoneDate  -- T3.3
#         ,date_format(SO.UTC_PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_PlannedMilestoneDate -- T3.3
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
#         ,SO.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
#         ,SO.UTC_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
#         ,SO.LATITUDE --UPSGLD-14945
#         ,SO.LONGITUDE --UPSGLD-14945
#         ,SO.userId  --CH2.0---
#         ,SO.LEFT_AT            --T3.5
#         ,SO.SIGNATURE_REQUIRED_IND    --T3.5
# 		,SO.PHOTO_CAPTURE_IR          --T3.5
# 		,SO.PHOTO_DISPOSITION_CD      --T3.5
# 		,SO.POD_SIGNATURE_IMAGE       --T3.5
#         -----cosmos columns ends here---------------------
#         ,cast(null as string) Source_Activity_Code
#         ,cast(null as string) Source_Activity_Name
#         ,SO.MilestoneId
#         ,SO.ActivityId
#         ,case WHEN (EX.UPSOrderNumber is null and MM.UPSOrderNumber is not null) THEN 'Y' 
#               ELSE SO.CurrentMilestoneFlag 
#          END as CurrentMilestoneFlag
#         ,SO.P_Flag
#         ,case when (SO.ActivityCode not like 'VT%' and SO.ActivityDate is null) then 1 else so.is_deleted end as is_deleted  --c3.1
#         ,SO.CREATION_DATE_KEY
#         ,SO.CREATION_MONTH_KEY
#         ,SO.DOM_ORDER_NUMBER as DOM_ORDER_NO
#         ,SO.SCH_PICKUP_DTM estimatedDeparture                              --v3.1
#         ,SO.TZ_OFFSET_SCH_PICKUP_DTM TZ_OFFSET_estimatedDeparture   -- T3.3
#         ,SO.UTC_SCH_PICKUP_DTM UTC_estimatedDeparture   -- T3.3
# 		,SO.ACT_PICKUP_DTM actualDeparture                                 --v3.1
# 		,SO.TZ_OFFSET_ACT_PICKUP_DTM TZ_OFFSET_actualDeparture   -- T3.3
# 		,SO.UTC_ACT_PICKUP_DTM UTC_actualDeparture 	-- T3.3
# 		,SO.DEPARTURE_STATUS departureStatus                               --v3.1
# 		,SO.SCH_DROPOFF_DTM estimatedArrival                               --v3.1
# 		,SO.TZ_OFFSET_SCH_DROPOFF_DTM TZ_OFFSET_estimatedArrival --T3.3
# 		,SO.UTC_SCH_DROPOFF_DTM UTC_estimatedArrival  -- T3.3
# 		,SO.ACT_DROPOFF_DTM actualArrival                                  --v3.1
# 		,SO.TZ_OFFSET_ACT_DROPOFF_DTM TZ_OFFSET_actualArrival  --T3.3
# 		,SO.UTC_ACT_DROPOFF_DTM UTC_actualArrival  -- T3.3
# 		,SO.ARRIVAL_STATUS arrivalStatus                                   --v3.1
# 		,SO.VENDOR_SERVICE_NM                                              --v3.1
# 		,SO.PICKUP_TIMEZONE_NM                                             --v3.1
# 		,SO.DROPOFF_TIMEZONE_NM                                            --v3.1
# 		,SO.PICKUP_LOCATION_ID                                             --v3.1
# 		,SO.DROPOFF_LOCATION_ID                                            --v3.1
# 		,SO.TRANSPORTATION_MODE transportationMode                         --v3.1
# 		,SO.ORIGIN                                                         --v3.1
# 		,SO.DESTINATION                                                    --v3.1
# 		,SO.CARRIER                                                        --v3.1
# 		,SO.FLIGHTVOYAGENUMBER                                             --v3.1
# 		,CASE WHEN SO.SourceSystemKey = 1013 THEN 1 ELSE 0 END IS_EC_FLAG  --v3.1
# 		,SO.PICKUP_CITY			--T3.2
# 		,SO.PICKUP_PROVINCE		--T3.2
# 		,SO.PICKUP_POSTAL		--T3.2
# 		,SO.PICKUP_COUNTRY		--T3.2
# 		,SO.TZ_OFFSET_Origin 		--T3.4
#     	,SO.TZ_OFFSET_Destination 	--T3.4
#         FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 SO
#         LEFT JOIN exclude_temp EX
#             ON (  SO.UPSOrderNumber = EX.UPSOrderNumber    
#                  AND SO.SourceSystemKey = EX.SourceSystemKey
#                  AND SO.AccountId = EX.AccountId
#                  AND CASE WHEN  SO.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  THEN SO.CLIENT_SDUK = EX.CLIENT_SDUK ELSE TRUE END ) -- T2.2 --c2.0
#         LEFT JOIN MAX_Milestone_tv MM      
#             ON
#           ( SO.UPSOrderNumber = MM.UPSOrderNumber    
#             AND SO.MilestoneOrder = MM.MilestoneOrder
#             AND SO.SourceSystemKey = MM.SourceSystemKey
#             AND SO.AccountId = MM.AccountId
#            AND CASE WHEN  SO.SourceSystemKey in (1009, 1016, 1023, 1028)  THEN SO.CLIENT_SDUK = MM.CLIENT_SDUK ELSE TRUE END                                                 
#            ) 
#          left join carrier ca
#          ON so.UPSOrderNumber = ca.UPSOrderNumber 
# 	AND so.SourceSystemKey = ca.SourceSystemKey
# 	AND CASE WHEN  SO.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  THEN SO.CLIENT_SDUK = ca.CLIENT_SDUK ELSE TRUE END --T2.2 --c2.0            
#  --WHERE SO.UPSORDERNUMBER IN('5257550','5136901','5206530','5241840','5166436')                     
#   )
#   select * from FINAL 

# COMMAND ----------

# DBTITLE 0,Source query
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
        ,NVL(FTTRC.UPS_ORDER_NUMBER, FTTR.UPS_ORDER_NUMBER) AS UPS_TRANSPORT_ORDER_NUMBER --T2.0 change --T3.5
		,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
		--,FTO.TRANSACTION_TYPE_ID AS TransactionTypeId
		,CASE WHEN dst.upsOrderNumber is not null THEN CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 141 ELSE 140 END ELSE FTO.TRANSACTION_TYPE_ID END AS TransactionTypeId --TX.X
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
        ,NVL(FTTRC.LEVEL_OF_SERVICE_CODE, FTTR.LEVEL_OF_SERVICE_CODE)           AS 	LEVEL_OF_SERVICE_CODE --T3.5
        ,NVL(FTTRC.CARRIER_CODE, FTTR.CARRIER_CODE)                 			AS 	CARRIER_CODE --T3.5
    	,FTO.TZ_OFFSET_Origin --T3.4
        ,FTO.TZ_OFFSET_Destination --T3.4
        ,FTO.IS_INTERNATIONAL  --TX.X
      ,case when dst.upsOrderNumber  is not null then 1 else 0 end as is_semi_orchestrated   --TX.X
	FROM {fact_order} FTO
	join delta d on FTO.source_system_key = d.source_system_key and FTO.ups_order_Number = d.ups_order_Number
    and case when FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then FTO.CLIENT_SDUK = d.CLIENT_SDUK  ELSE TRUE end  --T2.3   --c2.0
    AND FTO.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1                                                                                       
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
			AND FTTR.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
			)
		--T3.5 Start
		LEFT JOIN {fact_transportation} FTTRC ON (FTTRC.SOURCE_SYSTEM_KEY = 1011
			AND FTTRC.CNSLDTD_SHIPMENT_FLAG = 'TRUE'
  			AND FTTRC.UPS_WMS_ORDER_NUMBER = FTO.PICKUP_NO
			AND FTO.SOURCE_SYSTEM_KEY = 1016 and length(FTO.PICKUP_NO) > 1
     		) 
       	--T3.5 End  
		left join semi_stitched_orders dst on FTO.source_system_key = dst.SourceSystemKey and FTO.ups_order_Number = dst.upsOrderNumber  --TX.X
		and case when FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then FTO.CLIENT_SDUK = dst.CLIENT_SDUK  ELSE TRUE end  --TX.X
        -- T2.0 change
		-- LEFT JOIN silver.fact_transportation FTTRS ON (  --v1.2 start
		--	CASE 
		--		WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
		--			THEN nvl(FTTRS.UPS_WMS_SOURCE_SYSTEM_KEY, FTO.SOURCE_SYSTEM_KEY)
		--		ELSE FTTRS.SOURCE_SYSTEM_KEY
		--		END = FTO.SOURCE_SYSTEM_KEY
		--	AND CASE 
		--		WHEN FTTRS.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
		--			THEN FTTRS.UPS_WMS_ORDER_NUMBER
		--		ELSE FTTRS.UPS_ORDER_NUMBER
		--		END = FTO.UPS_ORDER_NUMBER
		--	)   --v1.2 end 
    
	where FTO.onboarded_customer_flag = 1
	AND NOT (
	NVL(FTO.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
	AND FTO.SOURCE_SYSTEM_KEY = 1002
    AND FTO.service_TRANSPORTATION_NOT_REQUIRED = 1 --Version 1.0
	)
    QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1
/*    
UNION
    SELECT  FTO.UPS_ORDER_NUMBER
        ,FTO.CLIENT_SDUK AS CLIENT_SDUK  --T2.3                                          
		,FTO.cust_GLD_ACCOUNT_MAPPED_KEY GLD_ACCOUNT_MAPPED_KEY
		,FTO.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY 
		,fto.warehosue_GLD_WAREHOUSE_MAPPED_KEY GLD_WAREHOUSE_MAPPED_KEY
		,FTO.SOURCE_SYSTEM_KEY 
		,FTO.SOURCE_SYSTEM_NAME --version 1.1
        ,FTTR.UPS_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER --T2.0 change
		,cast(null as string) AS UPS_TRANSPORT_INBOUND_ORDER_NUMBER 
		,FTO.TRANSACTION_TYPE_ID AS TransactionTypeId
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
        ,FTO.TZ_OFFSET_Origin 		--T3.4
    	,FTO.TZ_OFFSET_Destination 	--T3.4
	FROM {fact_order} FTO
	INNER JOIN silver.FACT_TRANSPORTATION FTTR ON
    (CASE WHEN (FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY' OR (FTTR.TRANS_ONLY_FLAG is NULL AND FTTR.UPS_WMS_ORDER_NUMBER IS NOT NULL AND FTTR.SOURCE_SYSTEM_KEY = 1026))
               THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FTO.SOURCE_SYSTEM_KEY)   
           ELSE FTTR.SOURCE_SYSTEM_KEY END = FTO.SOURCE_SYSTEM_KEY       
        AND CASE WHEN (FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY' OR (FTTR.TRANS_ONLY_FLAG is NULL AND FTTR.UPS_WMS_ORDER_NUMBER IS NOT NULL AND FTTR.SOURCE_SYSTEM_KEY = 1026))  
                THEN FTTR.UPS_WMS_ORDER_NUMBER   
           ELSE FTTR.UPS_ORDER_NUMBER END = FTO.UPS_ORDER_NUMBER
           
           AND FTO.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
           AND FTTR.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
           )  
    INNER JOIN delta_fetch_tv_ma DA ON FTO.SOURCE_SYSTEM_KEY = 1011 AND (DA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER OR DA.UPS_ORDER_NUMBER = FTTR.UPS_ORDER_NUMBER)
	where FTO.onboarded_customer_flag = 1
    QUALIFY ROW_NUMBER() OVER(PARTITION BY FTO.CLIENT_SDUK, FTO.UPS_ORDER_NUMBER,FTO.SOURCE_SYSTEM_KEY ORDER BY FTO.dl_update_timestamp DESC)=1 */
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
	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_ActivityDate  -- T3.3
	,TBL.UTC_ACTIVITY_DATE AS UTC_ActivityDate -- T3.3
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END AS ActivityCompletionFlag
	,TBL.PLANNED_MILESTONE_DATE AS PlannedMilestoneDate
 	,TBL.TZ_OFFSET_PLANNED_MILESTONE_DATE AS TZ_OFFSET_PlannedMilestoneDate  -- T3.3
	,TBL.UTC_PLANNED_MILESTONE_DATE AS UTC_PlannedMilestoneDate  -- T3.3
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.ACTIVITY_DATE
		END AS MilestoneDate
	,TBL.TZ_OFFSET_ACTIVITY_DATE AS TZ_OFFSET_MilestoneDate  -- T3.3
	,CASE 
		WHEN TBL.Milestone_Completion_Flag = 'Y'
			THEN TBL.UTC_ACTIVITY_DATE
		END AS UTC_MilestoneDate  -- T3.3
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
	,TBL.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  --T3.3
	,TBL.UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,TBL.CREATION_MONTH_KEY
    ,TBL.DOM_ORDER_NUMBER --T1.3
    ,TBL.SCH_PICKUP_DTM             --v3.1
	,TBL.TZ_OFFSET_SCH_PICKUP_DTM   --- T3.3
	,TBL.UTC_SCH_PICKUP_DTM   --- T3.3
	,TBL.ACT_PICKUP_DTM             --v3.1
	,TBL.TZ_OFFSET_ACT_PICKUP_DTM  --T3.3
	,TBL.UTC_ACT_PICKUP_DTM  --T3.3
	,TBL.DEPARTURE_STATUS           --v3.1
	,TBL.SCH_DROPOFF_DTM            --v3.1
	,TBL.TZ_OFFSET_SCH_DROPOFF_DTM --T3.3
	,TBL.UTC_SCH_DROPOFF_DTM --T3.3
	,TBL.ACT_DROPOFF_DTM            --v3.1
	,TBL.TZ_OFFSET_ACT_DROPOFF_DTM -- T3.3
	,TBL.UTC_ACT_DROPOFF_DTM	-- T3.3
	,TBL.ARRIVAL_STATUS             --v3.1
	,TBL.VENDOR_SERVICE_NM          --v3.1
	,TBL.PICKUP_TIMEZONE_NM         --v3.1
	,TBL.DROPOFF_TIMEZONE_NM        --v3.1
	,TBL.PICKUP_LOCATION_ID         --v3.1
	,TBL.DROPOFF_LOCATION_ID        --v3.1
	,TBL.TRANSPORTATION_MODE        --v3.1
	,TBL.ORIGIN                     --v3.1
	,TBL.DESTINATION                --v3.1
	,TBL.CARRIER                    --v3.1
	,TBL.FLIGHTVOYAGENUMBER         --v3.1
	,TBL.PICKUP_CITY		--T3.2
	,TBL.PICKUP_PROVINCE	--T3.2
	,TBL.PICKUP_POSTAL		--T3.2
	,TBL.PICKUP_COUNTRY		--T3.2
 	,TBL.TZ_OFFSET_Origin 		--T3.4
    ,TBL.TZ_OFFSET_Destination 	--T3.4
    ,TBL.userId  --CH2.0---
        ,TBL.LEFT_AT            --T3.5 
        ,TBL.SIGNATURE_REQUIRED_IND    --T3.5
		,TBL.PHOTO_CAPTURE_IR          --T3.5
		,TBL.PHOTO_DISPOSITION_CD      --T3.5
		,TBL.POD_SIGNATURE_IMAGE       --T3.5
		,TBL.is_semi_orchestrated      --TX.X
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
		,FA.TZ_OFFSET_ACTIVITY_DATE -- T3.3
		,FA.UTC_ACTIVITY_DATE -- T3.3
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
            as PLANNED_MILESTONE_DATE
         ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.TZ_OFFSET_PLANNED_MILESTONE_DATE ELSE cast(null as decimal(4,2)) END 
            as TZ_OFFSET_PLANNED_MILESTONE_DATE  -- T3.3
         ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.UTC_PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
            as UTC_PLANNED_MILESTONE_DATE      -- T3.3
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
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME else null end) as decimal(4,2)) as TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.UTC_PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
		--,FA.PROOF_OF_DELIVERY_DATE_TIME
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE --,FA.LATITUDE--C1.0 --T3.5
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE --,FA.LONGITUDE--C1.0 --T3.5
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,FA.CREATION_DATE_KEY
        ,FA.CREATION_MONTH_KEY
        ,FA.DOM_ORDER_NUMBER --T1.0
        ,FA.SCH_PICKUP_DTM             --v3.1
        ,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
		,FA.UTC_SCH_PICKUP_DTM -- T3.3
		,FA.ACT_PICKUP_DTM             --v3.1
		,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
		,FA.UTC_ACT_PICKUP_DTM   -- T3.3
		,FA.DEPARTURE_STATUS           --v3.1
		,FA.SCH_DROPOFF_DTM            --v3.1
		,FA.TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
		,FA.UTC_SCH_DROPOFF_DTM  -- T3.3
		,FA.ACT_DROPOFF_DTM            --v3.1
		,FA.TZ_OFFSET_ACT_DROPOFF_DTM   -- T3.3
		,FA.UTC_ACT_DROPOFF_DTM   -- T3.3
		,FA.ARRIVAL_STATUS             --v3.1
		,FA.VENDOR_SERVICE_NM          --v3.1
		,FA.PICKUP_TIMEZONE_NM         --v3.1
		,FA.DROPOFF_TIMEZONE_NM        --v3.1
		,FA.PICKUP_LOCATION_ID         --v3.1
		,FA.DROPOFF_LOCATION_ID        --v3.1
		,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD in ('air','cha') THEN 'FLIGHT' END TRANSPORTATION_MODE  --v3.1
		,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN  --v3.1
		,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
		,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER  --v3.1
		,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER  --v3.1
		,FA.PICKUP_CITY			--T3.2
		,FA.PICKUP_PROVINCE		--T3.2
		,FA.PICKUP_POSTAL		--T3.2
		,FA.PICKUP_COUNTRY		--T3.2
		,FTO.TZ_OFFSET_Origin 		--T3.4
    	,FTO.TZ_OFFSET_Destination 	--T3.4
        ,FA.userId  --CH2.0---
        ,FA.LEFT_AT          --T3.5
        ,FA.SIGNATURE_REQUIRED_IND   --T3.5
		,FA.PHOTO_CAPTURE_IR          --T3.5
		,FA.PHOTO_DISPOSITION_CD      --T3.5
		,FA.POD_SIGNATURE_IMAGE       --T3.5
		,FTO.is_semi_orchestrated      --TX.X
	FROM fact_order FTO
	INNER JOIN {fact_milestone_activity} FA ON FA.{part_key} FA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
		AND FA.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY AND FA.ACTIVITY_CODE not in (290,300)   --T1.0
        AND CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028) then 
            FTO.CLIENT_SDUK = FA.CLIENT_SDUK ELSE TRUE END --T2.2  --c2.0
        --AND FTO.CLIENT_SDUK = FA.CLIENT_SDUK   --T2.2              
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FA.ACTIVITY_DATE is null end
         or case when (FA.SOURCE_SYSTEM_KEY=1013 and FA.ACTIVITY_CODE like 'VT%') then FA.ACTIVITY_DATE is null else false end --c3.1
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
        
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
		,FA.TZ_OFFSET_ACTIVITY_DATE -- T3.3
		,FA.UTC_ACTIVITY_DATE -- T3.3
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
            as PLANNED_MILESTONE_DATE
        ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.TZ_OFFSET_PLANNED_MILESTONE_DATE ELSE cast(null as decimal(4,2)) END 
            as TZ_OFFSET_PLANNED_MILESTONE_DATE  -- T3.3
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.UTC_PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
            as UTC_PLANNED_MILESTONE_DATE --T3.3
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
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME else null end) as decimal(4,2)) as TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.UTC_PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
		--,FA.PROOF_OF_DELIVERY_DATE_TIME
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE --,FA.LATITUDE--C1.0   --T3.5
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE --,FA.LONGITUDE--C1.0   --T3.5
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,FA.CREATION_DATE_KEY
        ,FA.CREATION_MONTH_KEY
        ,FA.DOM_ORDER_NUMBER --T1.0
        ,FA.SCH_PICKUP_DTM             --v3.1
        ,FA.TZ_OFFSET_SCH_PICKUP_DTM   -- T3.3
        ,FA.UTC_SCH_PICKUP_DTM  	-- T3.3
		,FA.ACT_PICKUP_DTM             --v3.1
		,FA.TZ_OFFSET_ACT_PICKUP_DTM -- T3.3
		,FA.UTC_ACT_PICKUP_DTM -- T3.3
		,FA.DEPARTURE_STATUS           --v3.1
		,FA.SCH_DROPOFF_DTM            --v3.1
		,FA.TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
		,FA.UTC_SCH_DROPOFF_DTM 		-- T3.3
		,FA.ACT_DROPOFF_DTM            --v3.1
		,FA.TZ_OFFSET_ACT_DROPOFF_DTM   -- T3.3
		,FA.UTC_ACT_DROPOFF_DTM   -- T3.3
		,FA.ARRIVAL_STATUS             --v3.1
		,FA.VENDOR_SERVICE_NM          --v3.1
		,FA.PICKUP_TIMEZONE_NM         --v3.1
		,FA.DROPOFF_TIMEZONE_NM        --v3.1
		,FA.PICKUP_LOCATION_ID         --v3.1
		,FA.DROPOFF_LOCATION_ID        --v3.1
		,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE  --v3.1
		,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN  --v3.1
		,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
		,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER  --v3.1
		,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER  --v3.1
		,FA.PICKUP_CITY			--T3.2
		,FA.PICKUP_PROVINCE		--T3.2
		,FA.PICKUP_POSTAL		--T3.2
		,FA.PICKUP_COUNTRY		--T3.2
		,FTO.TZ_OFFSET_Origin 		--T3.4
    	,FTO.TZ_OFFSET_Destination 	--T3.4
        ,FA.userId  --CH2.0---
        ,FA.LEFT_AT           --T3.5
        ,FA.SIGNATURE_REQUIRED_IND    --T3.5
		,FA.PHOTO_CAPTURE_IR          --T3.5
		,FA.PHOTO_DISPOSITION_CD      --T3.5
		,FA.POD_SIGNATURE_IMAGE       --T3.5
		,FTO.is_semi_orchestrated      --TX.X
	FROM fact_order FTO
	INNER JOIN {fact_milestone_activity} FA ON FA.{part_key} FA.UPS_ORDER_NUMBER = FTO.UPS_TRANSPORT_ORDER_NUMBER
		AND FA.SOURCE_SYSTEM_KEY in {source_system_key} --PS1.1
		AND FTO.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY 
        AND CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1000,1020,1009, 1016, 1023, 1028)  then FTO.CLIENT_SDUK = FA.CLIENT_SDUK ELSE TRUE END --T2.2 --c2.0                                       
        AND FA.ACTIVITY_CODE not in (290,300)   --T1.0
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) ----CH1.0----
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
/*
    UNION ALL
	
	SELECT 
        --FTO.cust_GLD_ACCOUNT_MAPPED_KEY
		--,FTO.warehosue_GLD_WAREHOUSE_MAPPED_KEY
		--,FTO.SOURCE_SYSTEM_KEY
		--,FTO.SOURCE_SYSTEM_NAME
		--,FTO.TRANSACTION_TYPE_ID as TransactionTypeId
        FTO.GLD_ACCOUNT_MAPPED_KEY
		,FTO.GLD_WAREHOUSE_MAPPED_KEY
        ,FTO.CLIENT_SDUK	--T2.2                       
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
		,CAST(NULL AS decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE -- T3.3
		,CAST(NULL AS STRING)  AS UTC_ACTIVITY_DATE -- T3.3
		,FA.ACTIVITY_COMPLETION_FLAG
		,FA.PLANNED_MILESTONE_DATE
		,CAST(NULL AS decimal(4,2)) AS TZ_OFFSET_PLANNED_MILESTONE_DATE  -- T3.3
		,CAST(NULL AS STRING) AS UTC_PLANNED_MILESTONE_DATE    -- T3.3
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
		,cast(null as decimal(4,2)) AS TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
		,cast(null as string) AS UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
		--,FA.PROOF_OF_DELIVERY_DATE_TIME
		,cast(null as string) as LATITUDE --,FA.LATITUDE
		,cast(null as string) as LONGITUDE --,FA.LONGITUDE
		,greatest(fto.is_deleted,FA.is_deleted) AS is_deleted
        ,'1900-01-01' as CREATION_DATE_KEY  ----T2.2
        ,'1900-01' as CREATION_MONTH_KEY  --T2.2
        ,'' as DOM_ORDER_NUMBER
        ,NULL AS SCH_PICKUP_DTM        --v3.1
        ,NULL AS TZ_OFFSET_SCH_PICKUP_DTM  -- T3.3
        ,NULL AS UTC_SCH_PICKUP_DTM -- T3.3
		,NULL AS ACT_PICKUP_DTM        --v3.1
		,NULL AS TZ_OFFSET_ACT_PICKUP_DTM -- T3.3
		,NULL AS UTC_ACT_PICKUP_DTM -- T3.3
		,NULL AS DEPARTURE_STATUS      --v3.1
		,NULL AS SCH_DROPOFF_DTM       --v3.1
		,NULL AS TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
		,NULL AS UTC_SCH_DROPOFF_DTM   -- T3.3
		,NULL AS ACT_DROPOFF_DTM       --v3.1
		,NULL AS TZ_OFFSET_ACT_DROPOFF_DTM    -- T3.3
		,NULL AS UTC_ACT_DROPOFF_DTM     -- T3.3
		,NULL AS ARRIVAL_STATUS        --v3.1
		,NULL AS VENDOR_SERVICE_NM     --v3.1
		,NULL AS PICKUP_TIMEZONE_NM    --v3.1
		,NULL AS DROPOFF_TIMEZONE_NM   --v3.1
		,NULL AS PICKUP_LOCATION_ID    --v3.1
		,NULL AS DROPOFF_LOCATION_ID   --v3.1
		,NULL AS TRANSPORTATION_MODE   --v3.1
		,NULL AS ORIGIN                --v3.1
		,NULL AS DESTINATION           --v3.1
		,NULL AS CARRIER               --v3.1
		,NULL AS FLIGHTVOYAGENUMBER    --v3.1
		,NULL AS PICKUP_CITY			--T3.2
		,NULL AS PICKUP_PROVINCE		--T3.2
		,NULL AS PICKUP_POSTAL			--T3.2
		,NULL AS PICKUP_COUNTRY			--T3.2
		,FTO.TZ_OFFSET_Origin 		--T3.4
    	,FTO.TZ_OFFSET_Destination 	--T3.4
        ,NULL AS userId  --CH2.0---
        
    FROM fact_order FTO
    INNER JOIN silver.FACT_TRANSPORTATION FTTR ON
    (CASE WHEN (FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY' OR (FTTR.TRANS_ONLY_FLAG is NULL AND FTTR.UPS_WMS_ORDER_NUMBER IS NOT NULL AND FTTR.SOURCE_SYSTEM_KEY = 1026))
               THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FTO.SOURCE_SYSTEM_KEY)   
           ELSE FTTR.SOURCE_SYSTEM_KEY END = FTO.SOURCE_SYSTEM_KEY       
        AND CASE WHEN (FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY' OR (FTTR.TRANS_ONLY_FLAG is NULL AND FTTR.UPS_WMS_ORDER_NUMBER IS NOT NULL AND FTTR.SOURCE_SYSTEM_KEY = 1026))  
                THEN FTTR.UPS_WMS_ORDER_NUMBER   
           ELSE FTTR.UPS_ORDER_NUMBER END = FTO.UPS_ORDER_NUMBER)  
    INNER JOIN silver.fact_milestone_activity FA ON 
    FA.UPS_ORDER_NUMBER = FTTR.UPS_ORDER_NUMBER 
    INNER JOIN delta_fetch_tv_ma DA ON DA.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY
    AND DA.UPS_ORDER_NUMBER = FA.UPS_ORDER_NUMBER
    LEFT JOIN {map_milestone_activity} MA on FA.ACTIVITY_CODE = MA.ActivityCode AND MA.SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY
    WHERE FA.SOURCE_SYSTEM_KEY IN (1021,1022,1026)
    QUALIFY ROW_NUMBER() OVER( PARTITION BY FA.LOAD_TRACK_SDUK, FA.SOURCE_SYSTEM_KEY ORDER BY FA.dl_update_timestamp DESC ) = 1 */

    --T3.1 start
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
		,FA.TZ_OFFSET_ACTIVITY_DATE  -- T3.3	
		,FA.UTC_ACTIVITY_DATE		-- T3.3
		,cast(null as string) as ACTIVITY_COMPLETION_FLAG--,FA.ACTIVITY_COMPLETION_FLAG
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
            as PLANNED_MILESTONE_DATE
        ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.TZ_OFFSET_PLANNED_MILESTONE_DATE ELSE cast(null as decimal(4,2)) END 
            as TZ_OFFSET_PLANNED_MILESTONE_DATE  -- T3.3
        ,CASE WHEN FTO.SOURCE_SYSTEM_KEY = '1011' THEN FA.UTC_PLANNED_MILESTONE_DATE ELSE cast(null as string) END 
            as UTC_PLANNED_MILESTONE_DATE         -- T3.3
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
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME else null end) as decimal(4,2)) as TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  --T3.3
		,cast((case when FA.SOURCE_SYSTEM_KEY = 1024 then FA.UTC_PROOF_OF_DELIVERY_DATE_TIME else null end) as string) as UTC_PROOF_OF_DELIVERY_DATE_TIME  --T3.3
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE --,FA.LATITUDE--C1.0     --T3.5
		,CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE --,FA.LONGITUDE--C1.0 --T3.5
		,greatest(fto.is_deleted,FA.is_deleted) is_deleted
        ,FA.CREATION_DATE_KEY
        ,FA.CREATION_MONTH_KEY
        ,FA.DOM_ORDER_NUMBER --T1.0
        ,FA.SCH_PICKUP_DTM             --v3.1
        ,FA.TZ_OFFSET_SCH_PICKUP_DTM  -- T3.3
        ,FA.UTC_SCH_PICKUP_DTM   -- T3.3
		,FA.ACT_PICKUP_DTM             --v3.1
		,FA.TZ_OFFSET_ACT_PICKUP_DTM  --T3.3
		,FA.UTC_ACT_PICKUP_DTM  --T3.3
		,FA.DEPARTURE_STATUS           --v3.1
		,FA.SCH_DROPOFF_DTM            --v3.1
		,FA.TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
		,FA.UTC_SCH_DROPOFF_DTM  -- T3.3
		,FA.ACT_DROPOFF_DTM            --v3.1
		,FA.TZ_OFFSET_ACT_DROPOFF_DTM  -- T3.3
		,FA.UTC_ACT_DROPOFF_DTM    -- T3.3
		,FA.ARRIVAL_STATUS             --v3.1
		,FA.VENDOR_SERVICE_NM          --v3.1
		,FA.PICKUP_TIMEZONE_NM         --v3.1
		,FA.DROPOFF_TIMEZONE_NM        --v3.1
		,FA.PICKUP_LOCATION_ID         --v3.1
		,FA.DROPOFF_LOCATION_ID        --v3.1
		,CASE WHEN FA.VENDOR_TYPE_CD = 'pud' THEN 'TRUCK' WHEN FA.VENDOR_TYPE_CD = 'air' THEN 'FLIGHT' END TRANSPORTATION_MODE  --v3.1
		,NVL(FA.PICKUP_LOCATION_NM,concat_ws(' ',FA.PICKUP_STREET,FA.PICKUP_SUITE,FA.PICKUP_CITY,FA.PICKUP_PROVINCE,FA.PICKUP_POSTAL,FA.PICKUP_COUNTRY)) ORIGIN  --v3.1
		,NVL(FA.DROPOFF_LOCATION_NM,concat_ws(' ',FA.DROPOFF_STREET,FA.DROPOFF_SUITE,FA.DROPOFF_CITY,FA.DROPOFF_PROVINCE,FA.DROPOFF_POSTAL,FA.DROPOFF_COUNTRY)) DESTINATION  --v3.1
		,CONCAT_WS(' ',FA.VENDOR_NAME,FA.VENDOR_SERVICE_NM,FA.VENDOR_CD,FA.VENDOR_REFERENCE) CARRIER  --v3.1
		,CONCAT_WS(' ',FA.VENDOR_CD,FA.VENDOR_REFERENCE) FLIGHTVOYAGENUMBER  --v3.1
		,FA.PICKUP_CITY			--T3.2
		,FA.PICKUP_PROVINCE		--T3.2
		,FA.PICKUP_POSTAL		--T3.2
		,FA.PICKUP_COUNTRY		--T3.2
		,FTO.TZ_OFFSET_Origin 		--T3.4
    	,FTO.TZ_OFFSET_Destination 	--T3.4
        ,FA.userId  --CH2.0---
        ,FA.LEFT_AT          --T3.5
        ,FA.SIGNATURE_REQUIRED_IND   --T3.5
		,FA.PHOTO_CAPTURE_IR          --T3.5
		,FA.PHOTO_DISPOSITION_CD      --T3.5
		,FA.POD_SIGNATURE_IMAGE       --T3.5
		,FTO.is_semi_orchestrated      --TX.X
    FROM fact_order FTO
    INNER JOIN INBOUND_ASN_TV IA ON IA.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER 
        AND IA.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY       
    INNER JOIN {fact_milestone_activity} FA  ON  IA.UPSASNNumber  = FA.UPS_ORDER_NUMBER 
        AND IA.ASN_SOURCE_SYSTEM_KEY = FA.SOURCE_SYSTEM_KEY  
        and (FA.ACTIVITY_DATE between case when date('1900-01-01 00:00:00') = '1900-01-01' then current_date else  date('1900-01-01 00:00:00') end -  90  and case when date('1900-01-01 00:00:00') = '1900-01-01' then current_date else  date('1900-01-01 00:00:00') end +  90 
         or
         FA.ACTIVITY_DATE =  case when date('1900-01-01 00:00:00') = '1900-01-01' then '1900-01-01 00:00:00' else  null end 
         )
	LEFT JOIN {map_milestone_activity} MA ON UPPER(FA.ACTIVITY_CODE) = UPPER(MA.ActivityCode) 
		AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
    --T3.1 end
    
    UNION ALL  --v1.2 start 
    
    Select 

         GLD_ACCOUNT_MAPPED_KEY
		,GLD_WAREHOUSE_MAPPED_KEY
        ,CLIENT_SDUK -- T2.2                                                  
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
		,TZ_OFFSET_ACTIVITY_DATE    -- T3.3
      	,UTC_ACTIVITY_DATE   		 -- T3.3	
		,ACTIVITY_COMPLETION_FLAG
		,PLANNED_MILESTONE_DATE
		,TZ_OFFSET_PLANNED_MILESTONE_DATE  -- T3.3
		,UTC_PLANNED_MILESTONE_DATE		-- T3.3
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
		,TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  --T3.3
		,UTC_PROOF_OF_DELIVERY_DATE_TIME --T3.3
		,LATITUDE       
		,LONGITUDE      
		,is_deleted
        ,CREATION_DATE_KEY
        ,CREATION_MONTH_KEY
        ,DOM_ORDER_NUMBER --T1.0
        ,SCH_PICKUP_DTM           --v3.1
        ,TZ_OFFSET_SCH_PICKUP_DTM   -- T3.3
        ,UTC_SCH_PICKUP_DTM   -- T3.3
		,ACT_PICKUP_DTM           --v3.1
		,TZ_OFFSET_ACT_PICKUP_DTM  --T3.3
		,UTC_ACT_PICKUP_DTM   --T3.3
		,DEPARTURE_STATUS         --v3.1
		,SCH_DROPOFF_DTM          --v3.1
		,TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
		,UTC_SCH_DROPOFF_DTM  -- T3.3
		,ACT_DROPOFF_DTM          --v3.1
		,TZ_OFFSET_ACT_DROPOFF_DTM   -- T3.3
		,UTC_ACT_DROPOFF_DTM   -- T3.3
		,ARRIVAL_STATUS           --v3.1
		,VENDOR_SERVICE_NM        --v3.1
		,PICKUP_TIMEZONE_NM       --v3.1
		,DROPOFF_TIMEZONE_NM      --v3.1
		,PICKUP_LOCATION_ID       --v3.1
		,DROPOFF_LOCATION_ID      --v3.1
		,TRANSPORTATION_MODE      --v3.1
		,ORIGIN                   --v3.1
		,DESTINATION              --v3.1
		,CARRIER                  --v3.1
		,FLIGHTVOYAGENUMBER       --v3.1
		,PICKUP_CITY		--T3.2
		,PICKUP_PROVINCE	--T3.2
		,PICKUP_POSTAL		--T3.2
		,PICKUP_COUNTRY		--T3.2
		,TZ_OFFSET_Origin 		--T3.4
    	,TZ_OFFSET_Destination 	--T3.4
        ,userId  --CH2.0---
        ,LEFT_AT 				--T3.5
        ,SIGNATURE_REQUIRED_IND   --T3.5
		,PHOTO_CAPTURE_IR          --T3.5
		,PHOTO_DISPOSITION_CD      --T3.5
		,POD_SIGNATURE_IMAGE       --T3.5
  		,is_semi_orchestrated      --TX.X
    from
    (SELECT 
      FTO.GLD_ACCOUNT_MAPPED_KEY,        
      FTO.GLD_WAREHOUSE_MAPPED_KEY,
      FTO.CLIENT_SDUK, -- T2.2 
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
      FA.TZ_OFFSET_ACTIVITY_DATE,    -- T3.3
      FA.UTC_ACTIVITY_DATE,   		 -- T3.3	
      FA.ACTIVITY_COMPLETION_FLAG,      
      FA.PLANNED_MILESTONE_DATE,  
      FA.TZ_OFFSET_PLANNED_MILESTONE_DATE,    -- T3.3
      FA.UTC_PLANNED_MILESTONE_DATE,       -- T3.3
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
      FA.PROOF_OF_DELIVERY_LOCATION, --UPSGLD-14945
      FA.PROOF_OF_DELIVERY_DATE_TIME, --UPSGLD-14945
      FA.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME,  -- T3.3
      FA.UTC_PROOF_OF_DELIVERY_DATE_TIME, -- T3.3
      CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLATITUDE ELSE cast(FA.LATITUDE as string) END LATITUDE,  --T3.5
      --C1.0--UPSGLD-14945
      CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE,  --T3.5
      --C1.0--UPSGLD-14945
      --FA.activity_month_part_key,
      CASE WHEN FA.SOURCE_SYSTEM_KEY IN ('1011','1022') and UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (PARTITION BY FA.UPS_WMS_ORDER_NUMBER ORDER BY FA.SOURCE_SYSTEM_KEY DESC) ELSE 0  END AS R 
      ,greatest(fto.is_deleted,FA.is_deleted) is_deleted
      ,FA.CREATION_DATE_KEY --T2.2
      ,FA.CREATION_MONTH_KEY --T2.2
      ,FTO.UPS_ORDER_NUMBER AS DOM_ORDER_NUMBER --T1.0
      ,FA.SCH_PICKUP_DTM               --v3.1
      ,FA.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
      ,FA.UTC_SCH_PICKUP_DTM -- T3.3
	  ,FA.ACT_PICKUP_DTM               --v3.1
	  ,FA.TZ_OFFSET_ACT_PICKUP_DTM  -- T3.3
	  ,FA.UTC_ACT_PICKUP_DTM 	-- T3.3
	  ,FA.DEPARTURE_STATUS             --v3.1
	  ,FA.SCH_DROPOFF_DTM              --v3.1
	  ,FA.TZ_OFFSET_SCH_DROPOFF_DTM   -- T3.3
	  ,FA.UTC_SCH_DROPOFF_DTM  	-- T3.3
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
		,FA.PICKUP_CITY			--T3.2
		,FA.PICKUP_PROVINCE		--T3.2
		,FA.PICKUP_POSTAL		--T3.2
		,FA.PICKUP_COUNTRY		--T3.2
		,FTO.TZ_OFFSET_Origin 		--T3.4
    	,FTO.TZ_OFFSET_Destination 	--T3.4
        ,FA.userId  --CH2.0---
        ,FA.LEFT_AT          --T3.5
        ,FA.SIGNATURE_REQUIRED_IND   --T3.5
		,FA.PHOTO_CAPTURE_IR          --T3.5
		,FA.PHOTO_DISPOSITION_CD      --T3.5
		,FA.POD_SIGNATURE_IMAGE       --T3.5
		,FTO.is_semi_orchestrated      --TX.X
    FROM FACT_ORDER FTO
    inner join {fact_milestone_activity} FA  on 
    (FTO.UPS_TRANSPORT_ORDER_NUMBER= FA.UPS_ORDER_NUMBER and FA.SOURCE_SYSTEM_KEY = 1011 
    --AND CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028)  THEN FTO.CLIENT_SDUK = FA.CLIENT_SDUK ELSE TRUE END  --T2.2
    )--T2.2  
    left join {dim_customer} c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1011    --T2.2                   
    LEFT JOIN {map_milestone_activity} MA on FA.ACTIVITY_CODE = MA.ActivityCode AND FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY
    where FA.SOURCE_SYSTEM_KEY = 1011 AND FTO.SOURCE_SYSTEM_KEY <> 1011 AND
    (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
    or
    FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
    and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028)  THEN FTO.GLD_ACCOUNT_MAPPED_KEY = c.GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   -- T2.2 
    
    ----- -------------- T4.1 CLICK TO PORCH STICHING STARTS-------------------------------------------
    union all 
    SELECT
      FTO.GLD_ACCOUNT_MAPPED_KEY,        
      FTO.GLD_WAREHOUSE_MAPPED_KEY,
      FTO.CLIENT_SDUK, -- T2.2
      FTO.SOURCE_SYSTEM_KEY,
      FTO.SOURCE_SYSTEM_NAME,
      --FTO.TransactionTypeId,
      CASE WHEN FTO.IS_INTERNATIONAL = 1 THEN 141 ELSE 140 END AS TransactionTypeId,
      MA.MilestoneName,    
      MA.ActivityCode,  
      MA.ActivityName,
      FA.ACTIVITY_STATUS,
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
      CASE WHEN FTO.SOURCE_SYSTEM_KEY = 1025 THEN FA.ACTIVITYSCANLONGITUDE ELSE cast(FA.LONGITUDE as string) END LONGITUDE,  --T3.5
      --C1.0--UPSGLD-14945
      --FA.activity_month_part_key,
      CASE WHEN FA.SOURCE_SYSTEM_KEY IN ('1011','1022') and UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (PARTITION BY FA.UPS_WMS_ORDER_NUMBER ORDER BY FA.SOURCE_SYSTEM_KEY DESC) ELSE 0  END AS R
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
        ,FA.userId  --CH2.0---
        ,FA.LEFT_AT          --T3.5
        ,FA.SIGNATURE_REQUIRED_IND   --T3.5
    ,FA.PHOTO_CAPTURE_IR          --T3.5
    ,FA.PHOTO_DISPOSITION_CD      --T3.5
    ,FA.POD_SIGNATURE_IMAGE       --T3.5
    ,FTO.is_semi_orchestrated      --TX.X
    FROM FACT_ORDER FTO
    INNER JOIN {fact_shipment} fs
      on fs.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER and fs.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
    INNER JOIN {fact_order} parcels
      on parcels.UPS_ORDER_NUMBER = fs.TRACKING_NUMBER and parcels.SOURCE_SYSTEM_KEY = 1024
    INNER JOIN {fact_milestone_activity} FA
      on parcels.UPS_ORDER_NUMBER=FA.UPS_ORDER_NUMBER AND parcels.SOURCE_SYSTEM_KEY=1024
    left join {dim_customer} c on c.CUSTOMER_ACCOUNT_SDUK = FA.CLIENT_SDUK and c.SOURCE_SYSTEM_KEY = 1024    --T2.2                   
    LEFT JOIN {map_milestone_activity} MA on FA.ACTIVITY_CODE = MA.ActivityCode AND 
    FA.SOURCE_SYSTEM_KEY = MA.SOURCE_SYSTEM_KEY --and 
    --MA.SOURCE_SYSTEM_KEY =1024
    where FA.SOURCE_SYSTEM_KEY = 1024 AND FTO.SOURCE_SYSTEM_KEY not in (1024,1011) AND  FTO.IS_MANAGED != 1 and FTO.is_semi_orchestrated = 1
    --and fto.ups_order_number IN('5257550','5136901','5206530','5241840','5166436') 
    and (FA.ACTIVITY_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
    or
    FA.ACTIVITY_DATE =  case when date('{hwm}') = '1900-01-01' then '1900-01-01 00:00:00' else  null end )
    and  CASE WHEN FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028)  THEN  FTO.GLD_ACCOUNT_MAPPED_KEY = c.GLD_ACCOUNT_MAPPED_KEY ELSE TRUE END   -- T2.2
    
    ----- -------------- T4.1 CLICK TO PORCH STICHING ENDS-------------------------------------------
    ) temp
    where temp.R in ('1','0')   --v1.2 end  

	) TBL
LEFT JOIN sc360_uat.sc360_metadata.map_transactiontype_milestone TM ON TBL.TransactionTypeId = TM.TransactionTypeId 
 --LEFT JOIN {map_transactiontype_milestone} TM ON TM.TransactionTypeId  IN (106,113,104)
	AND TBL.MilestoneName = TM.MilestoneName
 --WHERE TBL.UPSORDERNUMBER IN('5257550','5136901','5206530','5241840','5166436')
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
	,TBL.TZ_OFFSET_ACTIVITY_DATE -- T3.3
	,TBL.UTC_ACTIVITY_DATE -- T3.3
	,CASE 
		WHEN TBL.ACTIVITY_DATE IS NULL
			THEN 'N'
		ELSE 'Y'
		END
	,TBL.PLANNED_MILESTONE_DATE
	,TBL.TZ_OFFSET_PLANNED_MILESTONE_DATE -- T3.3
	,TBL.UTC_PLANNED_MILESTONE_DATE  -- T3.3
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
	,TBL.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
	,TBL.UTC_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
	,TBL.LATITUDE
	,TBL.LONGITUDE
    ,TBL.is_deleted
    ,TBL.CREATION_DATE_KEY
    ,tbl.CREATION_MONTH_KEY
    ,TBL.DOM_ORDER_NUMBER --T1.0
    ,TBL.SCH_PICKUP_DTM           --v3.1
    ,TBL.TZ_OFFSET_SCH_PICKUP_DTM  -- T3.3
    ,TBL.UTC_SCH_PICKUP_DTM  -- T3.3
	,TBL.ACT_PICKUP_DTM           --v3.1
	,TBL.TZ_OFFSET_ACT_PICKUP_DTM   -- T3.3
	,TBL.UTC_ACT_PICKUP_DTM   -- T3.3
	,TBL.DEPARTURE_STATUS         --v3.1
	,TBL.SCH_DROPOFF_DTM          --v3.1
	,TBL.TZ_OFFSET_SCH_DROPOFF_DTM  -- T3.3
	,TBL.UTC_SCH_DROPOFF_DTM -- T3.3
	,TBL.ACT_DROPOFF_DTM          --v3.1
	,TBL.TZ_OFFSET_ACT_DROPOFF_DTM  -- T3.3
	,TBL.UTC_ACT_DROPOFF_DTM   -- T3.3
	,TBL.ARRIVAL_STATUS           --v3.1
	,TBL.VENDOR_SERVICE_NM        --v3.1
	,TBL.PICKUP_TIMEZONE_NM       --v3.1
	,TBL.DROPOFF_TIMEZONE_NM      --v3.1
	,TBL.PICKUP_LOCATION_ID       --v3.1
	,TBL.DROPOFF_LOCATION_ID      --v3.1
	,TBL.TRANSPORTATION_MODE      --v3.1
	,TBL.ORIGIN                   --v3.1
	,TBL.DESTINATION              --v3.1
	,TBL.CARRIER                  --v3.1
	,TBL.FLIGHTVOYAGENUMBER       --v3.1
	,TBL.PICKUP_CITY		--T3.2
	,TBL.PICKUP_PROVINCE	--T3.2
	,TBL.PICKUP_POSTAL		--T3.2
	,TBL.PICKUP_COUNTRY		--T3.2
	,TBL.TZ_OFFSET_Origin 		--T3.4
    ,TBL.TZ_OFFSET_Destination 	--T3.4
    ,TBL.userId  --CH2.0---
        ,TBL.LEFT_AT            --T3.5 
        ,TBL.SIGNATURE_REQUIRED_IND    --T3.5
		,TBL.PHOTO_CAPTURE_IR          --T3.5
		,TBL.PHOTO_DISPOSITION_CD      --T3.5
		,TBL.POD_SIGNATURE_IMAGE       --T3.5
		,TBL.is_semi_orchestrated      --TX.X
        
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

MIN(UTC_ActivityDate) AS UTC_ActivityDate  -- T3.3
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
AND CASE WHEN   MM.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  then MM.CLIENT_SDUK = CMA.CLIENT_SDUK ELSE TRUE END ) -- T2.2  --c2.0 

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
        ,SO.TZ_OFFSET_ActivityDate  -- T3.3
        ,SO.UTC_ActivityDate  -- -- T3.3
        ,SO.ActivityCompletionFlag
        ,SO.PlannedMilestoneDate
        ,SO.TZ_OFFSET_PlannedMilestoneDate  -- T3.3
        ,SO.UTC_PlannedMilestoneDate -- T3.3
        ,SO.MilestoneDate
        ,SO.TZ_OFFSET_MilestoneDate  -- T3.3
        ,SO.UTC_MilestoneDate  -- T3.3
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
        ,SO.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
        ,SO.UTC_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
        ,SO.LATITUDE --UPSGLD-14945
        ,SO.LONGITUDE --UPSGLD-14945
        ,SO.is_deleted
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.DOM_ORDER_NUMBER --T1.0
        ,SO.SCH_PICKUP_DTM            --v3.1
        ,SO.TZ_OFFSET_SCH_PICKUP_DTM -- T3.3
        ,SO.UTC_SCH_PICKUP_DTM 		--T3.3
		,SO.ACT_PICKUP_DTM            --v3.1
		,SO.TZ_OFFSET_ACT_PICKUP_DTM   --T3.3
		,SO.UTC_ACT_PICKUP_DTM --T3.3
		,SO.DEPARTURE_STATUS          --v3.1
		,SO.SCH_DROPOFF_DTM           --v3.1
		,SO.TZ_OFFSET_SCH_DROPOFF_DTM -- T3.3
		,SO.UTC_SCH_DROPOFF_DTM  -- T3.3
		,SO.ACT_DROPOFF_DTM           --v3.1
		,SO.TZ_OFFSET_ACT_DROPOFF_DTM   -- T3.3
		,SO.UTC_ACT_DROPOFF_DTM  -- T3.3
		,SO.ARRIVAL_STATUS            --v3.1
		,SO.VENDOR_SERVICE_NM         --v3.1
		,SO.PICKUP_TIMEZONE_NM        --v3.1
		,SO.DROPOFF_TIMEZONE_NM       --v3.1
		,SO.PICKUP_LOCATION_ID        --v3.1
		,SO.DROPOFF_LOCATION_ID       --v3.1
		,SO.TRANSPORTATION_MODE       --v3.1
		,SO.ORIGIN                    --v3.1
		,SO.DESTINATION               --v3.1
		,SO.CARRIER                   --v3.1
		,SO.FLIGHTVOYAGENUMBER        --v3.1
		,SO.PICKUP_CITY			--T3.2
		,SO.PICKUP_PROVINCE		--T3.2
		,SO.PICKUP_POSTAL		--T3.2
		,SO.PICKUP_COUNTRY		--T3.2
		,SO.TZ_OFFSET_Origin 		--T3.4
    	,SO.TZ_OFFSET_Destination 	--T3.4
        ,SO.userId  --CH2.0---
        ,SO.LEFT_AT       --T3.5
        ,SO.SIGNATURE_REQUIRED_IND    --T3.5 
		,SO.PHOTO_CAPTURE_IR          --T3.5
		,SO.PHOTO_DISPOSITION_CD      --T3.5
		,SO.POD_SIGNATURE_IMAGE       --T3.5
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG SO        
        LEFT JOIN Current_Milestone CM      
            ON SO.UPSOrderNumber = CM.UPSOrderNumber    
            AND SO.MilestoneOrder = CM.MilestoneOrder
            AND SO.SourceSystemKey = CM.SourceSystemKey
            AND SO.AccountId = CM.AccountId
            AND CASE WHEN SO.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  THEN SO.CLIENT_SDUK = CM.CLIENT_SDUK ELSE TRUE END ) --T2.2 --c2.0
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
  fto.CLIENT_SDUK -- T2.2
),
----T1.0 start
FINAL AS (
 select 
     md5(concat_ws(',',SO.SourceSystemKey,SO.UPSOrderNumber,SO.TransactionTypeId,SO.LOAD_TRACK_SDUK,SO.CLIENT_SDUK)) AS id
         ,SO.UPSOrderNumber as UpsOrderNumber
         ,SO.SourceSystemKey
         ,SO.SourceSystemName
        ,ca.is_inbound
        ,ca.DP_SERVICELINE_KEY
        ,SO.AccountId
        ,SO.CLIENT_SDUK   --T2.2            
        ,SO.FacilityId
        ,SO.MilestoneOrder
        ,SO.MilestoneName
        ,case when (SO.ActivityDate is null and SO.ActivityCode='VT0' and SO.SourceSystemKey =1013) then 'N' else SO.MilestoneCompletionFlag end as MilestoneCompletionFlag  --c3.1
        ,date_format(SO.MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') MilestoneDate
        ,SO.TZ_OFFSET_MilestoneDate  -- T3.3
        ,date_format(SO.UTC_MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_MilestoneDate -- T3.3
        ,SO.ActivityCode
        ,SO.ActivityName
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') ActivityDate
        ,SO.TZ_OFFSET_ActivityDate AS TZ_OFFSET_ActivityDate  -- T3.3
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_ActivityDate  -- T3.3
        ,date_format(SO.ActivityDate, 'yyyy-MM-dd') ActivityDateShort
        ,SO.TZ_OFFSET_ActivityDate AS TZ_OFFSET_ActivityDateShort  -- T3.3
        ,date_format(SO.UTC_ActivityDate, 'yyyy-MM-dd') UTC_ActivityDateShort   -- T3.3
        ,SO.ACTIVITY_NOTES
        ,SO.ActivityCompletionFlag
        ,SO.CARRIER_TYPE
        ,SO.FTZ_STATUS as FTZStatus
        ,SO.LOGI_NEXT_FLAG
        ,SO.PROOF_OF_DELIVERY_NAME
        ,date_format(SO.PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') PlannedMilestoneDate
        ,SO.TZ_OFFSET_PlannedMilestoneDate  -- T3.3
        ,date_format(SO.UTC_PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') UTC_PlannedMilestoneDate -- T3.3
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
        ,SO.TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
        ,SO.UTC_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
        ,SO.LATITUDE --UPSGLD-14945
        ,SO.LONGITUDE --UPSGLD-14945
        ,SO.userId  --CH2.0---
        ,SO.LEFT_AT            --T3.5
        ,SO.SIGNATURE_REQUIRED_IND    --T3.5
		,SO.PHOTO_CAPTURE_IR          --T3.5
		,SO.PHOTO_DISPOSITION_CD      --T3.5
		,SO.POD_SIGNATURE_IMAGE       --T3.5
        -----cosmos columns ends here---------------------
        ,cast(null as string) Source_Activity_Code
        ,cast(null as string) Source_Activity_Name
        ,SO.MilestoneId
        ,SO.ActivityId
        ,case WHEN (EX.UPSOrderNumber is null and MM.UPSOrderNumber is not null) THEN 'Y' 
              ELSE SO.CurrentMilestoneFlag 
         END as CurrentMilestoneFlag
        ,SO.P_Flag
        ,case when (SO.ActivityCode not like 'VT%' and SO.ActivityDate is null) then 1 else so.is_deleted end as is_deleted  --c3.1
        ,SO.CREATION_DATE_KEY
        ,SO.CREATION_MONTH_KEY
        ,SO.DOM_ORDER_NUMBER as DOM_ORDER_NO
        ,SO.SCH_PICKUP_DTM estimatedDeparture                              --v3.1
        ,SO.TZ_OFFSET_SCH_PICKUP_DTM TZ_OFFSET_estimatedDeparture   -- T3.3
        ,SO.UTC_SCH_PICKUP_DTM UTC_estimatedDeparture   -- T3.3
		,SO.ACT_PICKUP_DTM actualDeparture                                 --v3.1
		,SO.TZ_OFFSET_ACT_PICKUP_DTM TZ_OFFSET_actualDeparture   -- T3.3
		,SO.UTC_ACT_PICKUP_DTM UTC_actualDeparture 	-- T3.3
		,SO.DEPARTURE_STATUS departureStatus                               --v3.1
		,SO.SCH_DROPOFF_DTM estimatedArrival                               --v3.1
		,SO.TZ_OFFSET_SCH_DROPOFF_DTM TZ_OFFSET_estimatedArrival --T3.3
		,SO.UTC_SCH_DROPOFF_DTM UTC_estimatedArrival  -- T3.3
		,SO.ACT_DROPOFF_DTM actualArrival                                  --v3.1
		,SO.TZ_OFFSET_ACT_DROPOFF_DTM TZ_OFFSET_actualArrival  --T3.3
		,SO.UTC_ACT_DROPOFF_DTM UTC_actualArrival  -- T3.3
		,SO.ARRIVAL_STATUS arrivalStatus                                   --v3.1
		,SO.VENDOR_SERVICE_NM                                              --v3.1
		,SO.PICKUP_TIMEZONE_NM                                             --v3.1
		,SO.DROPOFF_TIMEZONE_NM                                            --v3.1
		,SO.PICKUP_LOCATION_ID                                             --v3.1
		,SO.DROPOFF_LOCATION_ID                                            --v3.1
		,SO.TRANSPORTATION_MODE transportationMode                         --v3.1
		,SO.ORIGIN                                                         --v3.1
		,SO.DESTINATION                                                    --v3.1
		,SO.CARRIER                                                        --v3.1
		,SO.FLIGHTVOYAGENUMBER                                             --v3.1
		,CASE WHEN SO.SourceSystemKey = 1013 THEN 1 ELSE 0 END IS_EC_FLAG  --v3.1
		,SO.PICKUP_CITY			--T3.2
		,SO.PICKUP_PROVINCE		--T3.2
		,SO.PICKUP_POSTAL		--T3.2
		,SO.PICKUP_COUNTRY		--T3.2
		,SO.TZ_OFFSET_Origin 		--T3.4
    	,SO.TZ_OFFSET_Destination 	--T3.4
        FROM DIGITAL_SUMMARY_MILESTONE_ACTIVITY_STG1 SO
        LEFT JOIN exclude_temp EX
            ON (  SO.UPSOrderNumber = EX.UPSOrderNumber    
                 AND SO.SourceSystemKey = EX.SourceSystemKey
                 AND SO.AccountId = EX.AccountId
                 AND CASE WHEN  SO.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  THEN SO.CLIENT_SDUK = EX.CLIENT_SDUK ELSE TRUE END ) -- T2.2 --c2.0
        LEFT JOIN MAX_Milestone_tv MM      
            ON
          ( SO.UPSOrderNumber = MM.UPSOrderNumber    
            AND SO.MilestoneOrder = MM.MilestoneOrder
            AND SO.SourceSystemKey = MM.SourceSystemKey
            AND SO.AccountId = MM.AccountId
           AND CASE WHEN  SO.SourceSystemKey in (1009, 1016, 1023, 1028)  THEN SO.CLIENT_SDUK = MM.CLIENT_SDUK ELSE TRUE END                                                 
           ) 
         left join carrier ca
         ON so.UPSOrderNumber = ca.UPSOrderNumber 
	AND so.SourceSystemKey = ca.SourceSystemKey
	AND CASE WHEN  SO.SourceSystemKey in (1000,1020,1009, 1016, 1023, 1028)  THEN SO.CLIENT_SDUK = ca.CLIENT_SDUK ELSE TRUE END --T2.2 --c2.0            
 --WHERE SO.UPSORDERNUMBER IN('5257550','5136901','5206530','5241840','5166436')                     
  ),
  final_parameterized(
  SELECT * FROM FINAL                 
      UNION 
      SELECT 
          md5(concat_ws(',','1027',DOM_ORDER_NO,'118',LOAD_TRACK_SDUK,CLIENT_SDUK)) AS id
                ,DOM_ORDER_NO as UpsOrderNumber
                ,'1027' as SourceSystemKey
                ,'SOFTEON-DOM' SourceSystemName
                ,3 as is_inbound
                ,DP_SERVICELINE_KEY
                ,AccountId
                ,CLIENT_SDUK            
                ,FacilityId
                ,TM.MilestoneOrder
                ,TM.MilestoneName
                ,MilestoneCompletionFlag
                ,MilestoneDate
                ,TZ_OFFSET_MilestoneDate  -- T3.3
                ,UTC_MilestoneDate  -- T3.3
                ,ActivityCode
                ,ActivityName
                ,ActivityDate
                ,TZ_OFFSET_ActivityDate  -- T3.3
                ,UTC_ActivityDate  -- T3.3
                ,ActivityDateShort
                ,TZ_OFFSET_ActivityDateShort  -- T3.3
                ,UTC_ActivityDateShort -- T3.3
                ,ACTIVITY_NOTES
                ,ActivityCompletionFlag
                ,CARRIER_TYPE
                ,FTZStatus
                ,LOGI_NEXT_FLAG
                ,PROOF_OF_DELIVERY_NAME
                ,PlannedMilestoneDate
                ,TZ_OFFSET_PlannedMilestoneDate  --  T3.3
                ,UTC_PlannedMilestoneDate  --  T3.3
                ,SEGMENT_ID
                ,TimeZone
                ,TrackingNumber
                ,UPSASNNumber
                ,VENDOR_NAME
                ,'118' as TransactionTypeId
                ,'WH-OUT-DOMSOFT' as TransactionTypeName
                ,LOAD_TRACK_SDUK
                ,CarrierServiceDetails
                ,PROOF_OF_DELIVERY_LOCATION
                ,PROOF_OF_DELIVERY_DATE_TIME
                ,TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME  -- T3.3
                ,UTC_PROOF_OF_DELIVERY_DATE_TIME -- T3.3
                ,LATITUDE --UPSGLD-14945
                ,LONGITUDE --UPSGLD-14945
                ,userId  --CH2.0---
        ,LEFT_AT           --T3.5  
        ,SIGNATURE_REQUIRED_IND       --T3.5
		,PHOTO_CAPTURE_IR          --T3.5
		,PHOTO_DISPOSITION_CD      --T3.5
		,POD_SIGNATURE_IMAGE       --T3.5 
                -----cosmos columns ends here---------------------
                ,Source_Activity_Code
                ,Source_Activity_Name
                ,FINAL.MilestoneId
                ,ActivityId
                ,CurrentMilestoneFlag
                ,P_Flag
                ,is_deleted
                ,CREATION_DATE_KEY
                ,CREATION_MONTH_KEY
                ,DOM_ORDER_NO
                ,estimatedDeparture     --v3.1
                ,TZ_OFFSET_estimatedDeparture     --T3.3
                ,UTC_estimatedDeparture     --T3.3
				,actualDeparture        --v3.1
				,TZ_OFFSET_actualDeparture        --T3.3
				,UTC_actualDeparture        --T3.3
				,departureStatus        --v3.1
				,estimatedArrival       --v3.1
				,TZ_OFFSET_estimatedArrival       --T3.3
				,UTC_estimatedArrival       --T3.3
				,actualArrival          --v3.1
				,TZ_OFFSET_actualArrival          --T3.3
				,UTC_actualArrival          --T3.3
				,arrivalStatus          --v3.1
				,VENDOR_SERVICE_NM      --v3.1
				,PICKUP_TIMEZONE_NM     --v3.1
				,DROPOFF_TIMEZONE_NM    --v3.1
				,PICKUP_LOCATION_ID     --v3.1
				,DROPOFF_LOCATION_ID    --v3.1
				,transportationMode     --v3.1
				,ORIGIN                 --v3.1
				,DESTINATION            --v3.1
				,CARRIER                --v3.1
				,FLIGHTVOYAGENUMBER     --v3.1
				,IS_EC_FLAG             --v3.1
				,PICKUP_CITY		--T3.2
				,PICKUP_PROVINCE	--T3.2
				,PICKUP_POSTAL		--T3.2
				,PICKUP_COUNTRY		--T3.2
				,TZ_OFFSET_Origin 		--T3.4
    			,TZ_OFFSET_Destination 	--T3.4
      FROM FINAL
      JOIN sc360_uat.sc360_metadata.map_transactiontype_milestone TM ON TM.TransactionTypeId = 118
        AND TM.MilestoneName = FINAL.MilestoneName
      WHERE SourceSystemKey in (1017) AND NVL(DOM_ORDER_NO,'') != ''
      --T1.0 end
	    )
      select * from  final_parameterized  where sourcesystemkey in {source_system_key} 
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key)) #T2.2
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# %sql
# SELECT
#   DISTINCT ma.id,
#   ma.SourceSystemKey SourceSystemKey
# from
#   sc360_uat.sc360_gold.digital_summary_milestone_activity_ctp ma
#   inner join sc360_uat.sc360_silver.fact_order fto on ma.UpsOrderNumber = fto.UPS_ORDER_NUMBER
#   and ma.SourceSystemKey = fto.SOURCE_SYSTEM_KEY
#   and ma.Is_Inbound = fto.Is_Inbound
#   and case
#     when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1020, 1000) then FTO.CLIENT_SDUK = ma.CLIENT_SDUK
#     ELSE TRUE
#   end
#   inner join (
#     select
#       ttm.transactiontypeid,
#       max(ttm.Is_International) Is_International
#     from
#       sc360_uat.sc360_metadata.map_transactiontype_milestone_ctp ttm
#     -- where Is_International is not null
#     group by
#       ttm.transactiontypeid
#   ) ttmx on ttmx.transactiontypeid = ma.TransactionTypeId
# where
#   fto.dl_update_timestamp > '1900-01-01'
#   and ttmx.Is_International != FTO.Is_International
#   and fto.is_deleted = 0
#   and ma.is_deleted = 0
#   and fto.source_system_key in (1009, 1016, 1023, 1028, 1020, 1000, 1017, 1020) 
#   -- and (ma.TransactionTypeId = 140 and fto.is_international = 1)
#   -- and (ma.TransactionTypeId = 141 and fto.is_international = 0)
#   and fto.UPS_ORDER_NUMBER in (
#     '31413600',
#     '30536226',
#     '31644674',
#     '31564099',
#     '30812625',
#     '31417637',
#     '31327127',
#     '31496219',
#     '30896175',
#     '31318979',
#     '30550046'
#   )

# COMMAND ----------

# %sql
#         SELECT
#         DISTINCT ma.id,
#         ma.SourceSystemKey SourceSystemKey
#         from sc360_uat.sc360_gold.digital_summary_milestone_activity_ctp ma
#         inner join sc360_uat.sc360_silver.fact_order fto on ma.UpsOrderNumber = fto.UPS_ORDER_NUMBER
#         and ma.SourceSystemKey = fto.SOURCE_SYSTEM_KEY        
#         and ma.Is_Inbound = fto.Is_Inbound 
#         and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1020, 1000) then FTO.CLIENT_SDUK = ma.CLIENT_SDUK  ELSE TRUE end
#         where fto.dl_update_timestamp > '1900-01-01'
#         and ma.TransactionTypeId != FTO.transaction_type_id
#         and fto.is_deleted = 0
#         and ma.is_deleted = 0
#         and fto.source_system_key in (1017)
#         and (ma.TransactionTypeId = 140 and fto.is_international = 1)
#         and (ma.TransactionTypeId = 141 and fto.is_international = 0)
#         and  fto.UPS_ORDER_NUMBER in ('5257550','5136901','5206530','5241840','5166436')

# COMMAND ----------

# DBTITLE 1,soft delete records based on transaction type id change
# def soft_delete_query(source_system_key,hwm): #T4.0
#     query="""
# WITH TEMP
# AS (
#         SELECT
#         DISTINCT ma.id,
#         ma.SourceSystemKey SourceSystemKey
#         from {digital_summary_milestone_activity} ma
#         inner join {fact_order} fto on ma.UpsOrderNumber = fto.UPS_ORDER_NUMBER
#         and ma.SourceSystemKey = fto.SOURCE_SYSTEM_KEY        
#         and ma.Is_Inbound = fto.Is_Inbound 
#         and case when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1020, 1000) then FTO.CLIENT_SDUK = ma.CLIENT_SDUK  ELSE TRUE end
#         where fto.dl_update_timestamp > '{hwm}'
#         and ma.TransactionTypeId != FTO.transaction_type_id
#         and fto.is_deleted = 0
#         and ma.is_deleted = 0
#         and fto.source_system_key in {source_system_key}
#   )
# MERGE INTO {digital_summary_milestone_activity} t
# USING TEMP S
# 	ON (
# 			t.id = s.id
# 			AND t.SourceSystemKey = s.SourceSystemKey
# 			AND t.SourceSystemKey in {source_system_key}
# 			)
# WHEN MATCHED
# 	THEN
# 		UPDATE
# 		SET t.is_deleted = 1
# 			,t.dl_update_timestamp = current_timestamp
# 			,t.dl_hash = 'NULL'
#       """.format(**source_tables, source_system_key = source_system_key,hwm=hwm)
#     logger.debug("query :"+query)
#     return (query)

# COMMAND ----------

# def soft_delete_query(source_system_key,hwm): #T4.0
#     query="""
#         SELECT
#         DISTINCT ma.id,
#         ma.SourceSystemKey SourceSystemKey
#         from
#         sc360_uat.sc360_gold.digital_summary_milestone_activity_ctp ma
#         inner join sc360_uat.sc360_silver.fact_order fto on ma.UpsOrderNumber = fto.UPS_ORDER_NUMBER
#         and ma.SourceSystemKey = fto.SOURCE_SYSTEM_KEY
#         and ma.Is_Inbound = fto.Is_Inbound
#         and case
#             when FTO.SOURCE_SYSTEM_KEY in (1009, 1016, 1023, 1028, 1020, 1000) then FTO.CLIENT_SDUK = ma.CLIENT_SDUK
#             ELSE TRUE
#         end
#         inner join (
#             select
#             ttm.transactiontypeid,
#             max(ttm.Is_International) Is_International
#             from
#             sc360_uat.sc360_metadata.map_transactiontype_milestone_ctp ttm
#             -- where Is_International is not null
#             group by
#             ttm.transactiontypeid
#         ) ttmx on ttmx.transactiontypeid = ma.TransactionTypeId
#         where
#         fto.dl_update_timestamp > '1900-01-01'
#         and ttmx.Is_International != FTO.Is_International
#         and fto.is_deleted = 0
#         and ma.is_deleted = 0
#         and fto.source_system_key in {source_system_key}
#   )
# MERGE INTO {digital_summary_milestone_activity} t
# USING TEMP S
# 	ON (
# 			t.id = s.id
# 			AND t.SourceSystemKey = s.SourceSystemKey
# 			AND t.SourceSystemKey in {source_system_key}
# 			)
# WHEN MATCHED
# 	THEN
# 		UPDATE
# 		SET t.is_deleted = 1
# 			,t.dl_update_timestamp = current_timestamp
# 			,t.dl_hash = 'NULL'
#       """.format(**source_tables, source_system_key = source_system_key,hwm=hwm)
#     logger.debug("query :"+query)
#     return (query)

# COMMAND ----------

delta =spark.sql(get_delta('2025-10-01',90,'(1017)'))

# COMMAND ----------

delta.display()

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    print("main")
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'digital_summary_milestone_activity_ctp'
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
        ##hwm changes added c3.2  -- start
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
        ##hwm changes added c3.2  -- end 
           
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################
        
        
        
        ############################ Get Delta ###################################################
        spark.sql(get_inbound_asn_tv(hwm,days_back)) #T3.1 change
        spark.sql(get_delta_silver(hwm,days_back))   #v1.2   T2.0 change
        spark.sql(get_semi_stitched_orders(hwm,source_system_key))   #TX.X
        delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################
        
        print("64")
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
        

        logger.info('Getting source query')
        print("98")
        source_query = get_query(hwm,days_back,part_key,source_system_key)#T2.2
        print(source_query)

        # logger.info('Soft Delete start ...')            #T4.0
        # spark.sql(soft_delete_query(source_system_key,hwm)) #T4.0
        # logger.info('Soft Delete completed ...')        #T4.0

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
        print('count',src_df.count())
        display(src_df)
        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        ## Setting HWM
        logger.info('setting hwm')
        #res=set_hwm(source,table_name,start_time,pid)
        #logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
        purge_clause = f"sourcesystemkey in {source_system_key} and ActivityDate < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)  
                      
        logger.info('Process finished successfully.')
        
        #optimize
        #optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}") #c3.0
        #update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added updating is_processed flag c3.2 


    except Exception as e:
        ## Audit failure
       # audit_result['status'] = 'failed'
        #audit_result['ERROR_MESSAGE'] = str(e)
        
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        #audit(audit_result)

# COMMAND ----------

main()
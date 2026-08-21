# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC </br> c1.0 Nihanth Optoro related changes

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

dbutils.widgets.text("summary_wip_activity_agg_override_hwm", "","")
dbutils.widgets.get("summary_wip_activity_agg_override_hwm")
override_hwm = getArgument("summary_wip_activity_agg_override_hwm").strip()
logger.debug("summary_wip_activity_agg_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)


# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta_query(hwm, days_back):
    logger.debug("hwm: " + str(hwm))
    query ="""
        create or replace temp view temp_fact_orders 
        as
          select * from {fact_order} o where  o.dl_update_timestamp>='{hwm}' 
            AND  o.ORDER_PLACED_DATE >= case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back}
            AND  o.onboarded_customer_flag = 1
            AND NOT (
            NVL(o.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
            AND o.SOURCE_SYSTEM_KEY = 1002
            )
        """.format(**source_tables,hwm=hwm,days_back=days_back)
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key=None):
    query ="""
    WITH
fact_Transportation_tv
as 
(
  select * from (select *,CASE WHEN SOURCE_SYSTEM_KEY IN ('1011','1022') AND UPS_WMS_ORDER_NUMBER IS NOT NULL THEN RANK() OVER (PARTITION BY UPS_WMS_ORDER_NUMBER ORDER BY SOURCE_SYSTEM_KEY DESC) ELSE 0  END AS R from {fact_transportation}) A where
A.R IN ('1','0')
), Milestone_Activity  
  as
  (
  SELECT SourceSystemKey
	,AccountId
	,UPSOrderNumber
	,MIN(case when CurrentMilestoneFlag = 'Y' then MilestoneOrder else null end) AS MilestoneOrder
	,MAX(case when ActivityName = 'Booking Created' then ActivityDate else null end) AS ShipmentBookedDate 
	,MAX(case when ActivityCode IN ('AG','AB','AA','071') then ActivityDate else null end) AS ShipmentEstimatedDeliveryDate --changelog,  --change log sprint 56
	,MAX(case when ActivityCode in ('D','D1','D9','DELIVER','155')  then ActivityDate else null end) AS ShipmentActualDeliveryDate --changelog, --change log sprint 56
    ,MAX(case when ActivityCode IN ('AF') then ActivityDate else null end) AS ShipmentActualpickupDatetime    --change log sprint 56 
FROM {digital_summary_milestone_activity}
GROUP BY SourceSystemKey
	,AccountId
	,UPSOrderNumber 
 )
,
Milestone  
  as
(
SELECT SMA.SourceSystemKey,SMA.AccountId,SMA.UPSOrderNumber,MAX(SMA.MilestoneName) CurrentMilestoneName, MAX(SMA.MilestoneDate) CurrentMilestoneDate      
     
FROM Milestone_Activity MA      
INNER JOIN {digital_summary_milestone_activity}  SMA       
ON MA.SourceSystemKey = SMA.SourceSystemKey AND MA.AccountId = SMA.AccountId     
   AND MA.UPSOrderNumber = SMA.UPSOrderNumber  AND MA.MilestoneOrder = SMA.MilestoneOrder
GROUP BY SMA.SourceSystemKey,SMA.AccountId,SMA.UPSOrderNumber 
)
,
 DetailActivity
as 
(
      SELECT
        MA.ActivityDate,
        O.UPS_ORDER_NUMBER UPSOrderNumber,
        O.SOURCE_SYSTEM_KEY SourceSystemKey,
        MA.ActivityName,
        RANK() OVER (
          PARTITION BY O.UPS_Order_Number,
          O.Source_System_Key
          ORDER BY            
             MA.MilestoneOrder DESC,
             MA.ActivityDate DESC
        ) AS Activity_Rank

      FROM
        temp_fact_orders O
        INNER JOIN {digital_summary_milestone_activity} MA ON O.UPS_Order_Number = MA.UPSOrderNumber
        AND O.Source_System_Key = MA.SourceSystemKey
      WHERE
        O.IS_INBOUND in (0,5)  --c1.0
        AND MA.CurrentMilestoneFlag = 'Y'
        AND NVL(O.ORDER_CANCELLED_FLAG, 'N') = 'N'
),
DigitalSummaryOrders as 
(
  SELECT
    O.UPS_ORDER_NUMBER UPSOrderNumber,
    O.SOURCE_SYSTEM_KEY SourceSystemKey,
    CASE WHEN O.SOURCE_SYSTEM_KEY = 1002 THEN O.service_SERVICE_NAME ELSE FTTR.CARRIER_MODE END AS ServiceMode,
    CASE WHEN O.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' THEN O.warehosue_BUILDING_CODE ELSE O.warehosue_WAREHOUSE_CODE END AS OrderWarehouse,
    O.IS_ASN,
    MA.ActivityName AS ActivityName,
    nvl(date_format(CAST(O.ORDER_SHIPPED_DATE AS DATE), 'yyyy-MM-dd'),'') AS DateShipped,
    nvl(date_format(CAST(O.ORDER_PLACED_DATE AS DATE), 'yyyy-MM-dd'),'') AS DateReceived,
    O.cust_GLD_ACCOUNT_MAPPED_KEY AccountId,
    O.cust_DP_SERVICELINE_KEY DP_SERVICELINE_KEY,
    O.warehosue_GLD_WAREHOUSE_MAPPED_KEY FacilityId,
    CASE WHEN O.SOURCE_SYSTEM_KEY IN (1000,1001,1011) THEN O.SOURCE_ORDER_TYPE ELSE O.SOURCE_ORDER_SUB_TYPE END as OrderType,
    NVL(FTTR.COLD_CHAIN_INDICATOR,'N') as COLD_CHAIN_INDICATOR,
    nvl(date_format(CAST(CASE WHEN O.IS_INBOUND =1 THEN FTTR.SCHEDULED_SHIPMENT_DATE
    ELSE O.DONOT_SHIP_BEFORE_DATE     
  END AS DATE), 'yyyy-MM-dd'),'') AS ScheduleShipmentDate,
    ML.CurrentMilestoneName CurrentMilestone,
    CASE WHEN O.SOURCE_SYSTEM_KEY = 1011 THEN FTTR.LEVEL_OF_SERVICE_CODE         
       WHEN O.ttm_Is_Inbound = 0 AND O.ttm_is_Managed = 1 AND FTTR.SOURCE_SYSTEM_KEY IN (1021,1022) THEN FTTR.LEVEL_OF_SERVICE_CODE
       WHEN O.service_SERVICE_NAME = 'Customer Pickup' THEN O.service_SERVICE_NAME
       WHEN O.service_SERVICE_NAME = O.local_SERVICE_NAME THEN concat_ws('',RIGHT(O.local_SERVICELEVELNAME,7),O.service_SERVICE_NAME) 
    ELSE  O.CARRIER_LEVEL_OF_SERVICE_DESC end as shipmentServiceLevel,
    --c1.0 optoro changes start--
    O.OPTORO_SKU Optoro_SKU,
    O.OUTBOUND_SHIPMENT_IDENTIFIER Outbound_Shipment_Identifier,
    O.OPTORO_COMPANY Optoro_Company,
    O.OUTBOUND_ASN Outbound_ASN_Number,
    O.OPTORO_TRACKING_NUMBER Optoro_Tracking_number,
    O.TO_DISPOSITION to_disposition,
    O.OUTBOUND_CHANNEL Outbound_Channel
    --c1.0 optoro changes end--
  FROM
     {fact_order} O
    LEFT JOIN fact_Transportation_tv FTTR  ON (CASE WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS' THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,O.SOURCE_SYSTEM_KEY) ELSE FTTR.SOURCE_SYSTEM_KEY END = O.SOURCE_SYSTEM_KEY AND CASE WHEN FTTR.TRANS_ONLY_FLAG 
 = 'NON_TRANS' THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = O.UPS_ORDER_NUMBER)
   LEFT JOIN Milestone ML ON (O.Source_System_Key = ML.SourceSystemKey AND  O.cust_GLD_ACCOUNT_MAPPED_KEY = ML.AccountId AND O.UPS_ORDER_NUMBER = ML.UPSOrderNumber)
    INNER JOIN DetailActivity MA ON O.UPS_Order_Number = MA.UPSOrderNumber
    AND O.Source_System_Key = MA.SourceSystemKey
    and Activity_Rank = 1
  WHERE
    O.IS_INBOUND in (0,5)  --c1.0
    AND NVL(O.ORDER_CANCELLED_FLAG, 'N') = 'N'
)
,SMRYORDER as (
SELECT
  DS.UPSOrderNumber,
  DS.SourceSystemKey,
  DS.ServiceMode,
  DS.IS_ASN,
  'Shipped' AS ActivityName,
  DS.SourceSystemKey + 07 AS ActivityOrderId,
  DS.OrderWareHouse as warehouseCode,
  DS.DateShipped,
  DS.DateReceived,
  1 as is_shipped,
  DS.AccountId,
  DS.DP_SERVICELINE_KEY,
  DS.FacilityId,
  DS.OrderType,
  DS.COLD_CHAIN_INDICATOR,
  DS.ScheduleShipmentDate,
  DS.CurrentMilestone,
  DS.shipmentServiceLevel,
  --c1.0 optoro changes start--
  DS.Optoro_SKU,
  DS.Outbound_Shipment_Identifier,
  DS.Optoro_Company,
  DS.Outbound_ASN_Number,
  DS.Optoro_Tracking_number,
  DS.Outbound_Channel
  --c1.0 optoro changes end--
FROM
  DigitalSummaryOrders DS
Where
  DS.DateShipped <> ''
GROUP BY
  DS.UPSOrderNumber,
  DS.SourceSystemKey,
  DS.ServiceMode,
  DS.IS_ASN,
  ActivityName,
  ActivityOrderId,
  DS.OrderWareHouse,
  DS.DateShipped,
  DS.DateReceived,
  DS.AccountId,
  DS.DP_SERVICELINE_KEY,
  DS.FacilityId,
  DS.OrderType,
  DS.COLD_CHAIN_INDICATOR,
  DS.ScheduleShipmentDate,
  DS.CurrentMilestone,
  DS.shipmentServiceLevel,
  --c1.0 optoro changes start--
  DS.Optoro_SKU,
  DS.Outbound_Shipment_Identifier,
  DS.Optoro_Company,
  DS.Outbound_ASN_Number,
  DS.Optoro_Tracking_number,
  DS.Outbound_Channel
  --c1.0 optoro changes end--
  )


SELECT
  O.ActivityOrderId,
  O.ActivityName,
  NVL(O.ServiceMode, 'UNASSIGNED') as ShipmentMode,
  COUNT(OL.UPS_ORDER_NUMBER) AS LinesCount,
  CAST(SUM(OL.ORDER_LINE_QUANTITY) AS INT) AS UnitsCount,
  count(
    distinct case
      when O.IS_ASN is null then cast(O.SourceSystemKey as string) || '|' || O.UPSOrderNumber  || '|' ||  O.ActivityName
    end
  ) as count,
  count(
    distinct cast(O.SourceSystemKey as string) || '|' || O.UPSOrderNumber  || '|' ||  O.ActivityName 
  ) as count_listing,
  --c1.0 optoro changes start--
  count(
      distinct case when O.SourceSystemKey=1031 then O.UPSOrderNumber end
  ) as optoro_units_count,
  count(
      distinct case when O.SourceSystemKey=1031 then O.Optoro_SKU end
  ) as optoro_SKU_count,
  O.Outbound_Shipment_Identifier,
  O.Optoro_Company,
  O.Outbound_ASN_Number,
  O.Optoro_Tracking_number,
  O.to_disposition,
  O.Outbound_Channel,
  --c1.0 optoro changes end--
  O.warehouseCode,
  O.DateShipped,
  O.DateReceived,
  O.is_shipped,
  O.AccountId,
  O.DP_SERVICELINE_KEY,
  O.FacilityId,
  O.OrderType,
  O.COLD_CHAIN_INDICATOR,
  O.ScheduleShipmentDate,
  O.CurrentMilestone,
  trim(O.shipmentServiceLevel) as shipmentServiceLevel,
  0 as is_deleted
FROM
  SMRYORDER O
  LEFT JOIN {fact_order_line} OL ON O.UPSOrderNumber = OL.UPS_ORDER_NUMBER
  AND O.SourceSystemKey = OL.SOURCE_SYSTEM_KEY
GROUP BY
  O.ActivityOrderId,
  O.ActivityName,
  O.ServiceMode,
  O.warehouseCode,
  O.DateShipped,
  O.DateReceived,
  O.is_shipped,
  O.AccountId,
  O.DP_SERVICELINE_KEY,
  O.FacilityId,
  O.OrderType,
  O.COLD_CHAIN_INDICATOR,
  O.ScheduleShipmentDate,
  O.CurrentMilestone,
  O.shipmentServiceLevel,
  --c1.0 optoro changes start--
  O.Outbound_Shipment_Identifier,
  O.Optoro_Company,
  O.Outbound_ASN_Number,
  O.Optoro_Tracking_number,
  O.to_disposition,
  O.Outbound_Channel
  --c1.0 optoro changes end--
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key)
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

q7 = """ 
select
src.ActivityOrderId ,
src.ActivityName ,
src.ShipmentMode  ,
src.LinesCount ,
src.UnitsCount,
src.count ,
src.count_listing ,
src.warehouseCode  ,
src.DateShipped  ,
src.DateReceived  ,
src.is_shipped ,
src.AccountId  ,
src.DP_SERVICELINE_KEY  ,
src.FacilityId  ,
src.OrderType  ,
src.COLD_CHAIN_INDICATOR  ,
src.ScheduleShipmentDate  ,
src.CurrentMilestone  ,
src.shipmentServiceLevel  ,
src.is_deleted ,
src.hash_key  ,
--c1.0 optoro changes start--
src.optoro_units_count ,
src.optoro_SKU_count ,
src.Outbound_Shipment_Identifier ,
src.Optoro_Company ,
src.Outbound_ASN_Number ,
src.Optoro_Tracking_number ,
src.to_disposition ,
src.Outbound_Channel
--c1.0 optoro changes end--

from src_data src


union

select 
tgt.ActivityOrderId ,
tgt.ActivityName ,
tgt.ShipmentMode  ,
tgt.LinesCount ,
tgt.UnitsCount,
tgt.count ,
tgt.count_listing ,
tgt.warehouseCode  ,
tgt.DateShipped  ,
tgt.DateReceived  ,
tgt.is_shipped ,
tgt.AccountId  ,
tgt.DP_SERVICELINE_KEY  ,
tgt.FacilityId  ,
tgt.OrderType  ,
tgt.COLD_CHAIN_INDICATOR  ,
tgt.ScheduleShipmentDate  ,
tgt.CurrentMilestone  ,
tgt.shipmentServiceLevel  ,
1 is_deleted ,
tgt.hash_key ,
--c1.0 optoro changes start--
tgt.optoro_units_count ,
tgt.optoro_SKU_count ,
tgt.Outbound_Shipment_Identifier ,
tgt.Optoro_Company ,
tgt.Outbound_ASN_Number ,
tgt.Optoro_Tracking_number ,
tgt.to_disposition ,
tgt.Outbound_Channel
--c1.0 optoro changes end--
from {wip_activity_agg} tgt 
       left join src_data src
       on ( tgt.hash_key =src.hash_key)
       where src.hash_key is null
""".format(**source_tables)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'wip_activity_agg'
    target_table = f'{schema}.{table_name}'
    source=schema
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_wip_activity_agg' ####Notebook name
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
        
        
        
        ############################ Get Delta ###################################################
        logger.info('Getting source query')
        q0 = get_delta_query(hwm,days_back)
        source_query=spark.sql(q0)
        ##################################################################################################
        
        stg_df = spark.sql(get_query(hwm,days_back))
        logger.info('Getting source query')
        
        
        ############################ GET source partitions ###############################################
        part_key = ''
        ##################################################################################################
        
        ###################### generating hash key  #############################
        columns = stg_df.schema.fieldNames()
        logger.debug("columns: {columns}".format(columns=columns))
        hash_exclude_col = ["is_deleted","LinesCount","UnitsCount","count","count_listing"]
        logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        hash_key_columns = subtract_list(columns,hash_exclude_col)
        logger.debug(f"hash_key_columns: {hash_key_columns}")
        stg_df = stg_df.withColumn("hash_key", sha1_concat(hash_key_columns))

        stg_df.createOrReplaceTempView("src_data")

        src_df = spark.sql(q7)
        ##################################################################################################
        
        
        
        ############################ SCD1 Preparation ####################################################
        ## SCD1 dl_hash
        logger.debug("Generating dl_hash")
        columns = src_df.schema.fieldNames()
        logger.debug("columns: {columns}".format(columns=columns))
        hash_exclude_col = []
        logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        hash_col = subtract_list(columns,hash_exclude_col)
        logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))
        logger.debug("Adding hash")
        src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        
        ## SCD1 primary keys
        primary_keys = ['hash_key']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                

        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToDelta(src_df,target_table,primary_keys)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)

        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')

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
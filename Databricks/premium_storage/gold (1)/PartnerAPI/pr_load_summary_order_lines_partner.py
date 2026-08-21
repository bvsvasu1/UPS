# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC <br>0.1 - Initial Version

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

# COMMAND ----------

# DBTITLE 1,delta
def get_delta(hwm,days_back, source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
CREATE OR replace TEMP VIEW delta AS (

SELECT CAST(C.partnerId AS INT) AS source_system_key
      ,C.shipmentNumber as ups_order_Number
      ,'PartnerData' as DataType
  FROM sc360_uat.bronze_partner.partner_orders C
  WHERE C.dl_update_timestamp >= '{hwm}' 
  AND CAST(C.partnerId AS INT) in {source_system_key}

UNION

SELECT CAST(OL.partnerId AS INT) AS source_system_key
      ,OL.shipmentNumber as ups_order_Number
      ,'OL_PartnerData' as DataType
  FROM sc360_uat.bronze_partner.partner_order_line OL
  WHERE OL.dl_update_timestamp >= '{hwm}' 
  AND CAST(OL.partnerId AS INT) in {source_system_key}
)
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key ))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source Query
def get_query_cosmos(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
WITH OLVendorDetail AS (
	SELECT 
    OL.shipmentNumber UPSOrderNumber
		,OL.partnerId SourceSystemKey                 
		,OL.itemNumber
		,OL.LineNumber
		,named_struct(
      'VSN', array_sort(collect_set(element_at(OL.itemDetails, 1).vendorSerialNumber))
      ,'VCL', array_sort(collect_set(element_at(OL.itemDetails, 1).vendorLotNumber))
      ,'LPN', array_sort(collect_set(element_at(element_at(OL.itemDetails, 1).lpn, 1)))
      ,'Designator', array_sort(collect_set(element_at(element_at(OL.itemDetails, 1).designator, 1))))
		AS OrderLineVendorDetail_search
	FROM sc360_uat.bronze_partner.partner_order_line OL
	GROUP BY OL.shipmentNumber
		,OL.partnerId                 
		,OL.itemNumber
		,OL.LineNumber
	),

OLDetail AS (
	SELECT 
    OL.shipmentNumber UPSOrderNumber
		,OL.partnerId SourceSystemKey                
		,OL.LineNumber
		,collect_list(named_struct(
      'itemNumber', OL.ItemNumber
      ,'vendorLotNumber', element_at(OL.itemDetails, 1).vendorLotNumber
      ,'vendorSerialNumber', element_at(OL.itemDetails, 1).vendorSerialNumber
      ,'expirationDate', CAST(date_format(substr(OL.expirationDateTime from 1 for 23), 'yyyy-MM-dd HH:mm:ss.SSS') AS string)
      ,'ShippedQuantity', OL.shippedQuantity 
      ,'VSN', array_sort(array(coalesce(element_at(OL.itemDetails, 1).vendorSerialNumber,'')))
      ,'VCL', array_sort(array(coalesce(element_at(OL.itemDetails, 1).vendorLotNumber, '')))
      ,'LPN', array_sort(array(coalesce(element_at(element_at(OL.itemDetails, 1).lpn, 1), '')))
      ,'Designator', array_sort(array(coalesce(element_at(element_at(OL.itemDetails, 1).designator, 1), '')))
      ,'UTC_expirationDate', CAST(date_format(OL.expirationDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') AS string )
      ,'TZ_OFFSET_expirationDate', OL.expirationDateTimeUtcOffset 
      )) 
    AS orderlinedetail
    ,array_sort(collect_set(nvl((OL.orderNumber), ""))) AS OrderNumber
	FROM sc360_uat.bronze_partner.partner_order_line OL
	GROUP BY OL.shipmentNumber
		,OL.partnerId
		,OL.LineNumber                 
	),
  
ILVendorDetail AS (
	SELECT 
    IL.shipmentNumber UPSOrderNumber
		,IL.partnerId SourceSystemKey                 
		,IL.itemNumber
		,IL.LineNumber
		,named_struct(
      'VSN', array_sort(collect_set(element_at(IL.itemDetails, 1).vendorSerialNumber))
      ,'VCL', array_sort(collect_set(element_at(IL.itemDetails, 1).vendorLotNumber))
      ,'LPN', array_sort(collect_set(element_at(element_at(IL.itemDetails, 1).lpn, 1)))
      ,'Designator', array_sort(collect_set(element_at(element_at(IL.itemDetails, 1).designator, 1))))
		AS OrderLineVendorDetail_search
	FROM sc360_uat.bronze_partner.partner_order_line IL
	GROUP BY IL.shipmentNumber
		,IL.partnerId
		,IL.itemNumber
		,IL.LineNumber
	)

SELECT
md5(concat(nvl(o.PartnerId,''),nvl(a.Account_Id,''),nvl(o.OrderNumber,''),nvl(o.LineNumber,''),nvl(o.ItemNumber,''))) AS id, 
o.OrderNumber AS UpsOrderNumber,
cast(o.PartnerId as int) AS SourceSystemKey,
a.ACCOUNT_ID AS AccountId,
a.SERVICELINE_KEY AS DP_SERVICELINE_KEY,
a.SERVICELINE_KEY AS SERVICELINE_KEY,
NULL AS DP_ORGENTITY_KEY,
CASE WHEN lower(o.DocFlow) = 'inbound' THEN 1 ELSE 0 END AS IS_INBOUND,
o.LineNumber AS LineNumber,
o.ItemNumber AS SKU,
ItemDescription AS SKUDescription,
RequestedQuantity AS SKUQuantity,
ShippedQuantity AS SKUShippedQuantity,
ItemWeight AS SKUWeight,

concat(CAST(round(itemDimensions_Length,2) as VARCHAR(100)),'*',CAST(round(itemDimensions_Width,2) as VARCHAR(100)),'*',CAST(round(itemDimensions_Height,2) as VARCHAR(100) )) AS SKUDimensions,

ItemWeightUOM AS SKUWeight_UOM,
itemDimensions_DimensionUOM AS SKUDimensions_UOM,

lineReferences[0] AS lineReferenceNumber1,
lineReferences[1] AS lineReferenceNumber2,
lineReferences[2] AS lineReferenceNumber3,
lineReferences[3] AS lineReferenceNumber4,
lineReferences[4] AS lineReferenceNumber5,
lineReferences[5] AS lineReferenceNumber6,
lineReferences[6] AS lineReferenceNumber7,
lineReferences[7] AS lineReferenceNumber8,
lineReferences[8] AS lineReferenceNumber9,
lineReferences[9] AS lineReferenceNumber10,
lineReferences[10] AS lineReferenceNumber11,
lineReferences[11] AS lineReferenceNumber12,
lineReferences[12] AS lineReferenceNumber13,
lineReferences[13] AS lineReferenceNumber14,
lineReferences[14] AS lineReferenceNumber15,

OLD.orderlinedetail AS OrderLineDetail,

CASE WHEN lower(o.DocFlow) = 'inbound' 
THEN ILVD.OrderLineVendorDetail_search 
ELSE OLVD.OrderLineVendorDetail_search 
END OrderLineVendorDetail,

CASE WHEN lower(o.DocFlow) = 'inbound' 
THEN ILVD.OrderLineVendorDetail_search 
ELSE OLVD.OrderLineVendorDetail_search 
END OrderLineVendorDetail_search,

CarrierCode AS CarrierCode,
LineCancelledReason AS lineCancelledReason,
date_format(LineCancelledDateTime, 'yyyy-MM-dd HH:mm:ss') AS lineCancelledDateTime,
lineCancelledDateTimeZone AS lineCancelledDateTimeZone,

CAST(concat(o.OrderNumber,' || ', o.CustomerAccountNumber) as string) order_sduk,
CAST(concat(o.OrderNumber,' || ', o.LineNumber,' || ', o.CustomerAccountNumber) as string) order_line_sduk,

w.warehouseInformation_warehouseCode AS FacilityId, 
w.warehouseInformation_warehouseCode AS FacilityCode, 

w.address_city AS city,
w.address_country AS country,

CustomerPONumber AS CustomerPONumber,
o.customerAccountNumber AS CLIENT_SDUK,

CASE WHEN LOWER(o.DocFlow) = 'inbound' THEN NVL(o.ClientAsnNumber,o.OrderNumber) ELSE null END as ClientAsnNumber,
CASE WHEN LOWER(o.DocFlow) = 'inbound' THEN NVL(o.AsnNumber,o.OrderNumber) ELSE null END as AsnNumber,

element_at(o.itemDetails, 1).receiptNumber AS ReceiptNumber,

-- NVL(UTC_IL_FIRST_RCVD_DATE,UTC_INBND_LINE_CREATION_DATE) as CreationDateTime_rcpt,
NULL AS CreationDateTime_rcpt,

date_format(o.ShipmentPlacedDate, 'yyyy-MM-dd HH:mm:ss') AS CreationDateTime,
date_format(o.ShipmentPlacedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS CreationDateTime_ms,
date_format(o.ShipmentPlacedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeReceived,
date_format(o.ShipmentShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS') AS SummaryDateTimeShipped,

CASE WHEN LOWER(o.DocFlow) = 'inbound' THEN 1 ELSE 0 END AS IS_ASN,

OLD.OrderNumber AS OrderNumber,

0 AS is_deleted,

FTTR.SHIPMENT_ORDER_NUMBER AS shipmentOrderNumber,
FTTR.LOAD_ID AS LoadID,

TO_DATE('1900-01-01') AS CREATION_DATE_KEY,
'1900-01' AS CREATION_MONTH_KEY,

--8640000 AS ttl,

CASE WHEN nvl(OrderCancelledReason,'') = '' THEN 'N' ELSE 'Y' END AS Nvl_OrderCancelledFlag,
CASE WHEN nvl(LineCancelledReason,'') = '' THEN 'N' ELSE 'Y' END AS Nvl_OrderLineCancelledFlag,

allocatedQuantity AS allocationQuantity,
cancelQuantity AS cancelQuantity,
backOrderedQuantity AS backOrderQuantity,
NULL AS DOM_ORDER_NO,

date_format(o.LineCancelledDateTime, 'yyyy-MM-dd HH:mm:ss')  AS UTC_lineCancelledDateTime,
nvl(concat(left(right(o.LineCancelledDateTime,6),1), try_cast(left(right(o.LineCancelledDateTime,5),2) as int) + try_cast(right(o.LineCancelledDateTime,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_lineCancelledDateTime,

-- NVL(UTC_IL_FIRST_RCVD_DATE,UTC_INBND_LINE_CREATION_DATE) UTC_CreationDateTime_rcpt,
NULL AS UTC_CreationDateTime_rcpt,
0 AS TZ_OFFSET_CreationDateTime_rcpt,

date_format(ShipmentPlacedDate, 'yyyy-MM-dd HH:mm:ss.SSS')  AS UTC_CreationDateTime,
nvl(concat(left(right(ShipmentPlacedDate,6),1), try_cast(left(right(ShipmentPlacedDate,5),2) as int) + try_cast(right(ShipmentPlacedDate,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_CreationDateTime,

date_format(ShipmentPlacedDate, 'yyyy-MM-dd HH:mm:ss.SSS')  AS UTC_CreationDateTime_ms,
nvl(concat(left(right(ShipmentPlacedDate,6),1), try_cast(left(right(ShipmentPlacedDate,5),2) as int) + try_cast(right(ShipmentPlacedDate,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_CreationDateTime_ms,

date_format(ShipmentPlacedDate, 'yyyy-MM-dd HH:mm:ss.SSS')  AS UTC_SummaryDateTimeReceived,
nvl(concat(left(right(ShipmentPlacedDate,6),1), try_cast(left(right(ShipmentPlacedDate,5),2) as int) + try_cast(right(ShipmentPlacedDate,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_SummaryDateTimeReceived,

date_format(ShipmentShippedDate, 'yyyy-MM-dd HH:mm:ss.SSS')  AS UTC_SummaryDateTimeShipped,
nvl(concat(left(right(ShipmentShippedDate,6),1), try_cast(left(right(ShipmentShippedDate,5),2) as int) + try_cast(right(ShipmentShippedDate,2)/60 as decimal(4,2))),0) AS TZ_OFFSET_SummaryDateTimeShipped,

dispositionCode AS DISPOSITION_CODE

FROM sc360_uat.bronze_partner.partner_order_line o
  INNER JOIN delta FTV ON o.PartnerId = FTV.source_system_key AND o.shipmentNumber = FTV.UPS_ORDER_NUMBER
    AND (o.ShipmentPlacedDate between case when date('{hwm}') = '1900-01-01' then current_date else date('{hwm}') end - {days_back} 
        and case when date('{hwm}') = '1900-01-01' then current_date else date('{hwm}') end + {days_back}
        or
        case when date('1900-01-01 00:00:00') = '1900-01-01' then false else o.ShipmentPlacedDate is null end
        )  
  INNER JOIN sc360_uat.sc360_metadata.account_system_serviceline a ON upper(a.ACCOUNT_NUMBER) = upper(o.customerAccountNumber)
  INNER JOIN sc360_uat.bronze_partner.partner_warehouse w ON w.customerAccountNumber = o.customerAccountNumber AND w.partnerId = o.PartnerId

  LEFT JOIN OLDetail OLD
    ON o.shipmentNumber = OLD.UPSOrderNumber
    AND o.PartnerId = OLD.SourceSystemKey
    AND o.LineNumber = OLD.LineNumber                                         
  
  LEFT JOIN OLVendorDetail OLVD 
    ON o.shipmentNumber = OLVD.UPSOrderNumber
    AND o.PartnerId = OLVD.SourceSystemKey
    AND o.LineNumber = OLVD.LineNumber

  LEFT JOIN ILVendorDetail ILVD 
    ON o.shipmentNumber = ILVD.UPSOrderNumber
		AND o.PartnerId = ILVD.SourceSystemKey                                      
		AND o.LineNumber = ILVD.LineNumber
		AND o.itemNumber = ILVD.itemNumber

  LEFT JOIN sc360_uat.sc360_silver.fact_transportation FTTR 
    ON (
      CASE WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
          THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,CAST(o.partnerId AS INT))
          ELSE FTTR.SOURCE_SYSTEM_KEY
          END in (CAST(o.partnerId AS INT),1009)
      AND 
      CASE WHEN FTTR.TRANS_ONLY_FLAG = 'NON_TRANS'
          THEN FTTR.UPS_WMS_ORDER_NUMBER
          ELSE FTTR.UPS_ORDER_NUMBER
          END = o.shipmentNumber
        )

  LEFT JOIN sc360_uat.sc360_silver.fact_transport_details FTD  
    ON ( o.PartnerId = FTD.SOURCE_SYSTEM_KEY AND o.shipmentNumber = FTD.UPS_ORDER_NUMBER )

  where CAST(o.partnerId AS INT) in {source_system_key}
  and o.dl_update_timestamp > '{hwm}'
  AND a.SYSTEM_NAME = 'PARTNER'
  QUALIFY ROW_NUMBER() OVER ( PARTITION BY o.PartnerId, o.shipmentNumber, o.itemNumber, CASE WHEN lower(DocFlow) = 'inbound' THEN 1 ELSE 0 END ORDER BY o.shipmentNumber DESC ) = 1

    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

gold_db='sc360_uat.sc360_gold_partner'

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
        delta =spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        # if hwm!='1900-01-01 00:00:00':
        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
        #         return
        #     # unique_partitions = partition_key_string(part_df,'["SOURCESYSTEMKEY","CREATION_DATE_KEY"]') #c3.0
        #     unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        #     unique_partitions = partition_key_string(part_df,'["Source_system_key","CREATION_DATE_KEY"]') #c3.0
        #     unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey","CREATION_DATE_KEY"]') #c3.0
        #     part_key = unique_month_partitions.replace('t.','')
        # else:
        #     part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
        #     part_df.cache()
        #     check = part_df.first()
        #     if check == None:
        #         logger.info(f'Processed Skipped as no data to process.')
        #         return
        #     #unique_partitions=partition_key_string(part_df,'["SOURCESYSTEMKEY"]') #c3.0
        #     unique_partitions=partition_key_string(part_df,'["Source_system_key"]')  #c3.0
        #     unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')  #c3.0
        #     part_key = unique_partitions.replace('t.','') #c3.0
        #     #part_key ="CREATION_DATE_KEY >= '1900-01-01' and "
        # logger.info(f'part_key: {part_key}') 

          
        ##################################################################################################
        part_key = ''
        
        logger.info('Getting source query')
        source_query = get_query_cosmos(hwm,days_back,part_key,source_system_key)

        logger.info('Reading source data ...')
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
        # partition_keys_value_string = unique_partitions_target
        # partition_keys_value_string = source_system_key_part + partition_keys_value_string
        partition_keys_value_string =''
        logger.info(f'partition_key_string: {partition_keys_value_string}') #c3.0
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')
        # src_df.display()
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
        # optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}") #c3.0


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
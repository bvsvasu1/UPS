# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC <br> c1.0 Kandregula Sagar As part of CL UPSGLD-26667 added Nvl_OrdercancelledFlag and Nvl_OrderLineCancelledFlag </br>
# MAGIC <br> T1.0 DOM changes -- Dipen Shah GD000004439
# MAGIC <br> T1.1 Parameterizing source system key - Ruby Agarwal
# MAGIC <br> T2.0 Timezone Changes - Kiran
# MAGIC <br> PS1.2 Adding ttl logic - Shweta Suman - CW000005747
# MAGIC <br> c1.1 Added new fields AccountRegion,AccountType,AccountName,AccountNumber for customer onboarding.
# MAGIC <br> c1.2 Added new fields nvl_servicemode, nvl_shipmentcarrier for 131887
# MAGIC <br> c1.3 Venkata Ramayanam: Added new field Nvl_Servicelevel for 131887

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

# DBTITLE 1,Cosmos connection
#Cosmos connection
cosmosContainerName = "digital_summary_order_lines"

cfg = {
  "spark.cosmos.accountEndpoint" : cosmosEndpoint,
  "spark.cosmos.accountKey" : cosmosMasterKey,
  "spark.cosmos.database" : cosmosDatabaseName,
  "spark.cosmos.container" : cosmosContainerName
}



# COMMAND ----------

# DBTITLE 1,Parameters
"""
Global Parameters
"""

dbutils.widgets.text("cosmos_summary_order_lines_override_hwm", "","")
dbutils.widgets.get("cosmos_summary_order_lines_override_hwm")
override_hwm = getArgument("cosmos_summary_order_lines_override_hwm").strip()
logger.debug("cosmos_summary_order_lines_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

#T1.1 start 
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("hwm_reference_cosmos", "","")
dbutils.widgets.get("hwm_reference_cosmos")
hwm_reference_cosmos = getArgument("hwm_reference_cosmos").strip()
logger.debug("hwm_reference_cosmos: " + hwm_reference_cosmos)
#T1.1 end


# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,source_system_key, part_key=None):
    logger.debug("hwm: " + str(hwm))
    query =("""
    select 
id,
UpsOrderNumber,
SourceSystemKey,
AccountId,
DP_SERVICELINE_KEY,
SERVICELINE_KEY,
DP_ORGENTITY_KEY,
is_inbound,
LineNumber,
SKU,
SKUDescription,
SKUQuantity,
SKUShippedQuantity,
SKUWeight,
SKUDimensions,
SKUWeight_UOM,
SKUDimensions_UOM,
lineReferenceNumber1,
lineReferenceNumber2,
lineReferenceNumber3,
lineReferenceNumber4,
lineReferenceNumber5,
lineReferenceNumber6,
lineReferenceNumber7,
lineReferenceNumber8,
lineReferenceNumber9,
lineReferenceNumber10,
lineReferenceNumber11,
lineReferenceNumber12,
lineReferenceNumber13,
lineReferenceNumber14,
lineReferenceNumber15,
OrderLineDetail,
OrderLineVendorDetail,
OrderLineVendorDetail_search,
CarrierCode,
lineCancelledReason,
lineCancelledDateTime,
lineCancelledDateTimeZone,
order_sduk,
order_line_sduk,
FacilityId,
FacilityCode,
city,
country,
CustomerPONumber,
asnNumber,
ClientASNNumber,
ReceiptNumber,
CreationDateTime_rcpt,
CreationDateTime,
CreationDateTime_ms,
SummaryDateTimeReceived,
SummaryDateTimeShipped,
IS_ASN,
OrderNumber,
is_deleted,
CASE WHEN o.is_deleted = 0 THEN
    GREATEST(({days_back}+1 - DATEDIFF(CURRENT_DATE, o.SummaryDateTimeReceived))*24*60*60,86400)
  ELSE 86400 END AS ttl,    --PS1.2
Nvl_OrderLineCancelledFlag, --c1.0
Nvl_OrderCancelledFlag, --c1.0
allocationQuantity,  --T1.0
cancelQuantity,      --T1.0
backOrderQuantity,   --T1.0
DOM_ORDER_NO,        --T1.0
date_format(UTC_lineCancelledDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_lineCancelledDateTime, --T2.0
TZ_OFFSET_lineCancelledDateTime, --T2.0
date_format(UTC_CreationDateTime_rcpt, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_CreationDateTime_rcpt, --T2.0
TZ_OFFSET_CreationDateTime_rcpt, --T2.0
date_format(UTC_CreationDateTime, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_CreationDateTime, --T2.0
TZ_OFFSET_CreationDateTime, --T2.0
date_format(UTC_CreationDateTime_ms, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_CreationDateTime_ms, --T2.0
TZ_OFFSET_CreationDateTime_ms, --T2.0
date_format(UTC_SummaryDateTimeReceived, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_SummaryDateTimeReceived, --T2.0
TZ_OFFSET_SummaryDateTimeReceived, --T2.0
date_format(UTC_SummaryDateTimeShipped, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_SummaryDateTimeShipped, --T2.0
TZ_OFFSET_SummaryDateTimeShipped, --T2.0
AccountRegion,     ---c1.1
AccountType, --c1.1
AccountName,     --c1.1
AccountNumber, --c1.1
nvl_servicemode, --c1.2
nvl_shipmentcarrier, --c1.2
nvl_servicelevel --c1.3
from {digital_summary_order_lines} o
where  o.dl_update_timestamp>='{hwm}' 
         and (o.SummaryDateTimeReceived between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         o.is_deleted =  case when date('{hwm}') = '1900-01-01' then -1 else  1 end
         )
         and o.SourceSystemKey in {source_system_key} -- T1.1
        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema= f'{hwm_reference_cosmos}'
    table_name = 'cosmos_digital_summary_order_lines'
    target_table = f'{schema}.{table_name}'
    source=schema
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'cosmos_summary_order_lines' ####Notebook name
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
        

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,source_system_key) #T1.1

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        
        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
        
        logger.info("Counting delta records...")
        cnt=src_df.count()
        logger.info('count is {cnt}'.format(cnt=cnt))
                
       
        ############################ Cosmos Write #####################################################
        logger.info('Writing to Cosmos: {container_name}'.format(container_name=cosmosContainerName))
        src_df.write.format("cosmos.oltp").options(**cfg).mode("APPEND").save()
        audit_result['numTargetRowsInserted'] = cnt
        logger.info(f'Write Finished')
        ##################################################################################################
                

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid,30)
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
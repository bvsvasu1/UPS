# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC </br>T1.0  Change for DOM project GD000004439
# MAGIC </br>T1.1  Adding sourcesystemkey as parameter - Ruby
# MAGIC </br>PS1.1  Adding Columns for EC - Vybhav Uttarkar - CW000002133
# MAGIC </br>c1.0  Nihanth-Added logic to display all the legs for SPLUS-EC
# MAGIC </br>T2.0  Timezone Changes - Kiran
# MAGIC </br>PS1.2 Adding ttl logic - Shweta Suman - CW000005747
# MAGIC </br>c1.1 Added new fields AccountRegion,AccountType,AccountNumber &AccountName for customer onboarding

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
cosmosContainerName = "digital_summary_milestone_activity"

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

dbutils.widgets.text("cosmos_milestone_activity_override_hwm", "","")
dbutils.widgets.get("cosmos_milestone_activity_override_hwm")
override_hwm = getArgument("cosmos_milestone_activity_override_hwm").strip()
logger.debug("cosmos_milestone_activity_override_hwm: " + override_hwm)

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
def get_query(hwm,days_back,source_system_key,part_key=None):
    logger.debug("hwm: " + str(hwm))
    query =("""
    select 
    id
,UpsOrderNumber
,SourceSystemKey
,is_inbound
,DP_SERVICELINE_KEY
,AccountId
,FacilityId
,MilestoneOrder
,MilestoneName
,MilestoneCompletionFlag
,MilestoneDate
,ActivityCode
,ActivityName
,ActivityDate
,ActivityDateShort
,ACTIVITY_NOTES
,ActivityCompletionFlag
,CARRIER_TYPE
,FTZStatus
,LOGI_NEXT_FLAG
,PROOF_OF_DELIVERY_NAME
,PlannedMilestoneDate
,SEGMENT_ID
,TimeZone
,TrackingNumber
,UPSASNNumber
,VENDOR_NAME
,TransactionTypeId
,TransactionTypeName
,LOAD_TRACK_SDUK
,CarrierServiceDetails
,is_deleted
,CASE WHEN m.is_deleted = 0 THEN
    GREATEST(({days_back}+1 - DATEDIFF(CURRENT_DATE, m.ActivityDate))*24*60*60,86400)
  ELSE 86400 
END AS ttl    --PS1.2
,PROOF_OF_DELIVERY_LOCATION
,PROOF_OF_DELIVERY_DATE_TIME
,LATITUDE
,LONGITUDE
,DOM_ORDER_NO   --T1.0
,CAST(estimatedDeparture AS STRING) estimatedDeparture --PS1.1
,CAST(actualDeparture AS STRING) actualDeparture --PS1.1
,departureStatus --PS1.1
,CAST(estimatedArrival AS STRING) estimatedArrival --PS1.1
,CAST(actualArrival AS STRING) actualArrival --PS1.1
,arrivalStatus --PS1.1
,VENDOR_SERVICE_NM --PS1.1
,PICKUP_TIMEZONE_NM --PS1.1
,DROPOFF_TIMEZONE_NM --PS1.1
,PICKUP_LOCATION_ID --PS1.1
,DROPOFF_LOCATION_ID --PS1.1
,origin --PS1.1
,destination --PS1.1
,masterBill --PS1.1
,transportationMode --PS1.1
,flightVoyageNumber --PS1.1
,IS_EC_FLAG --PS1.1
,date_format(UTC_PlannedMilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_PlannedMilestoneDate --T2.0
,TZ_OFFSET_PlannedMilestoneDate --T2.0
,date_format(UTC_MilestoneDate, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_MilestoneDate --T2.0
,TZ_OFFSET_MilestoneDate --T2.0
,date_format(UTC_PROOF_OF_DELIVERY_DATE_TIME, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_PROOF_OF_DELIVERY_DATE_TIME --T2.0
,TZ_OFFSET_PROOF_OF_DELIVERY_DATE_TIME --T2.0
,date_format(UTC_ActivityDate, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ActivityDate --T2.0
,TZ_OFFSET_ActivityDate --T2.0
,date_format(UTC_ActivityDateShort, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_ActivityDateShort --T2.0
,TZ_OFFSET_ActivityDateShort --T2.0
,date_format(UTC_estimatedDeparture, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_estimatedDeparture --T2.0
,TZ_OFFSET_estimatedDeparture --T2.0
,date_format(UTC_actualDeparture, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_actualDeparture --T2.0
,TZ_OFFSET_actualDeparture --T2.0
,date_format(UTC_estimatedArrival, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_estimatedArrival --T2.0
,TZ_OFFSET_estimatedArrival --T2.0
,date_format(UTC_actualArrival, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_actualArrival --T2.0
,TZ_OFFSET_actualArrival --T2.0
,AccountRegion     ---c1.1
,AccountType ---c1.1
,AccountName     ---c1.1
,AccountNumber ---c1.1
from {digital_summary_milestone_activity} m
where  m.dl_update_timestamp>='{hwm}' 
         and (m.ActivityDate between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back}
         or
         m.is_deleted =  case when date('{hwm}') = '1900-01-01' then -1 else  1 end
         or case when (m.SourceSystemKey=1013 and m.ActivityCode like 'VT%') then m.ActivityDate is null else false end --c1.0 
         )
         and m.SourceSystemKey in {source_system_key} -- T1.1
        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema = f'{hwm_reference_cosmos}'
    table_name = 'cosmos_digital_summary_milestone_activity'
    target_table = f'{schema}.{table_name}'
    source=schema
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'cosmos_summary_milestone_activity' ####Notebook name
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
        source_query = get_query(hwm,days_back,source_system_key)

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
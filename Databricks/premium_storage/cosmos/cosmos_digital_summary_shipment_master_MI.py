# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC C0.1  Kandregula Sagar This notebook only process the data for Mailinnovation 1030 source sysem key data as it is moved to Sc360_Gold_PS Schema<br>
# MAGIC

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
cosmosContainerName = "digital_summary_shipment_master"

cfg = {
  "spark.cosmos.accountEndpoint" : cosmosEndpoint,
  "spark.cosmos.accountKey" : cosmosMasterKey,
  "spark.cosmos.database" : cosmosDatabaseName,
  "spark.cosmos.container" : cosmosContainerName,
  "WritingBatchSize" : 250
}



# COMMAND ----------

# DBTITLE 1,Parameters
"""
Global Parameters
"""
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("cosmos_shipment_master_override_hwm", "","")
dbutils.widgets.get("cosmos_shipment_master_override_hwm")
override_hwm = getArgument("cosmos_shipment_master_override_hwm").strip()
logger.debug("cosmos_shipment_master_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("hwm_reference_cosmos", "","")
dbutils.widgets.get("hwm_reference_cosmos")
hwm_reference_cosmos = getArgument("hwm_reference_cosmos").strip()
logger.debug("hwm_reference_cosmos: " + hwm_reference_cosmos)


# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,ssk,part_key=None):
    logger.debug("hwm: " + str(hwm))
    query =(""" select distinct 
md5(nvl(AccountId,'NA')||nvl(FacilityId,'NA')||nvl(SourceSystemKey,'NA')||nvl(Upper_OriginCity,'NA')||nvl(Upper_DestinationCity,'NA')||nvl(OrderType,'NA')
||nvl(Consignee,'NA')||nvl(is_inbound,'NA')||nvl(Upper_OriginCountry,'NA')||nvl(Upper_DestinationCountry,'NA')||nvl(IS_MAILINNOVATIONS_FLAG,'NA')||nvl(IS_MANAGED,'NA')||nvl(IS_RETURNS_FLAG,'NA')||nvl(IS_STANDALONE_COYOTE_FLAG,'NA')||nvl(IS_STANDALONE_SMALLPACK_FLAG,'NA')||nvl(IS_SMALLPACK_FLAG,'NA')||nvl(IS_EC_FLAG,'NA')||nvl(is_healthcare,'NA')||nvl(IS_COYOTE_FLAG,'NA')) as id
,AccountId
,DP_SERVICELINE_KEY
,FacilityId
,SourceSystemKey
,OriginCountry
,DestinationCountry
,OriginCity
,DestinationCity
,SourceSystemName
,orderType
,Upper_OriginCity
,Upper_DestinationCity
,Upper_OriginCountry
,Upper_DestinationCountry
,Concat_origin_City_Country
,Concat_destination_City_Country
,is_deleted
,consignee
,is_inbound
,IS_MAILINNOVATIONS_FLAG 
,IS_MANAGED
,IS_RETURNS_FLAG
,IS_SMALLPACK_FLAG
,IS_STANDALONE_COYOTE_FLAG
,IS_STANDALONE_SMALLPACK_FLAG
,is_healthcare
,IS_EC_FLAG
,IS_COYOTE_FLAG
,current_timestamp() dl_update
,MaxDateTimeReceived
,Greatest((91-DateDiff(current_date(),MaxDateTimeReceived))*24*60*60,84600) as ttl
from (
select 
AccountId
,DP_SERVICELINE_KEY
,FacilityId
,o.SourceSystemKey
,OriginCountry
,DestinationCountry
,OriginCity
,DestinationCity
,o.SourceSystemName
,orderType
,Upper_OriginCity
,Upper_DestinationCity
,Upper_OriginCountry
,Upper_DestinationCountry
,Concat_origin_City_Country
,Concat_destination_City_Country
,0 as is_deleted
,rtrim(regexp_replace(consignee, '[^A-Za-z0-9]+', ' ')) as consignee  -- CH1.0
,is_inbound
,IS_MAILINNOVATIONS_FLAG 
,IS_MANAGED
,0 as IS_RETURNS_FLAG
,IS_SMALLPACK_FLAG
,IS_STANDALONE_COYOTE_FLAG
,IS_STANDALONE_SMALLPACK_FLAG
,0 as is_healthcare
,IS_EC_FLAG
,IS_COYOTE_FLAG
,max(DateTimeReceived) MaxDateTimeReceived
from  {digital_summary_orders} o 
--inner join gold.digital_summary_onboarded_systems b on o.sourcesystemkey = b.sourcesystemkey
inner join {account_system_sl} acc
on o.AccountId = acc.Account_Id and acc.is_active = 1
where  o.dl_update_timestamp>='{hwm}' and o.is_deleted = 0
and o.SourceSystemKey in {ssk}
group by AccountId,DP_SERVICELINE_KEY,FacilityId,o.SourceSystemKey,OriginCountry,DestinationCountry,OriginCity
,DestinationCity,o.SourceSystemName,orderType,Upper_OriginCity,Upper_DestinationCity,Upper_OriginCountry,Upper_DestinationCountry
,Concat_origin_City_Country,Concat_destination_City_Country,consignee,is_inbound,IS_MAILINNOVATIONS_FLAG ,IS_MANAGED
,IS_SMALLPACK_FLAG,IS_STANDALONE_COYOTE_FLAG,IS_STANDALONE_SMALLPACK_FLAG,IS_EC_FLAG,IS_COYOTE_FLAG
)  """.format(**source_tables,hwm=hwm,ssk = ssk,days_back=days_back,part_key=part_key))
    
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')

    #### and (o.DateTimeReceived between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} 
####and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back})
        #### or         o.is_deleted =  case when date('{hwm}') = '1900-01-01' then -1 else  1 end 
    
    ############################ notebook Variable #################################################
    schema=f'{hwm_reference_cosmos}'
    table_name = 'cosmos_digital_summary_shipment_master'
    target_table = f'{schema}.{table_name}'
    source=schema
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'cosmos_summary_shipment_master' ####Notebook name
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
        
        ############################ GET SourceSystemKey #########################################################
        logger.info('getting sourcesystemkey')
        
        if  source_system_key == '' :
            logger.info('getting ssk')
            ssk = '(1030)'
            
        else:
            ssk = source_system_key
            
        ##################################################################################################

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,ssk)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        
        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
        
        logger.info("Counting delta records...")
        cnt=src_df.count()
        logger.info('count is {cnt}'.format(cnt=cnt))
        
        cosmosContainerName = "digital_summary_shipment_master"
       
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
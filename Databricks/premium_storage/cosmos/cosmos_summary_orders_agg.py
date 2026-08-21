# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC </br>T0.1 Parameterizing source system key - Ruby
# MAGIC </br>C1.0 Added case statement to generate unique id for swarosvki
# MAGIC </br>C2.0 cw000001915 Added AccountNumber, AccountName, AccountRegion & AccountType for customer configuration changes
# MAGIC </br>T0.2 Bug 179277 fix - Added AccountNumber & Warehouse Code in hash calculation
# MAGIC </br>c3.0 Added new HWM logic changes
# MAGIC </br> c4.0 offboarding changes and duplicate issue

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
cosmosContainerName = "digital_summary_inventory_aggregated"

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

dbutils.widgets.text("cosmos_summary_orders_agg_override_hwm", "","")
dbutils.widgets.get("cosmos_summary_orders_agg_override_hwm")
override_hwm = getArgument("cosmos_summary_orders_agg_override_hwm").strip()
logger.debug("cosmos_summary_orders_agg_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

#T0.1 start 
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("hwm_reference_cosmos", "","")
dbutils.widgets.get("hwm_reference_cosmos")
hwm_reference_cosmos = getArgument("hwm_reference_cosmos").strip()
logger.debug("hwm_reference_cosmos: " + hwm_reference_cosmos)
#T0.1 end

##hwm changes added c3.0 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c3.0 --end


# COMMAND ----------

def get_delta_query(hwm):
  logger.debug("hwm: " + str(hwm))
  query ="""
        create or replace temp view delta_fetch_tv 
        as
          select distinct o.cust_GLD_ACCOUNT_MAPPED_KEY as AccountId from {fact_order} o where  o.dl_update_timestamp>='{hwm}' 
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
def get_query(hwm,days_back,source_system_key,part_key=None):
    logger.debug("hwm: " + str(hwm))
    query =("""
with cte as 
(
    select
case when a.source_system_key=1017 then md5(concat(nvl(a.AccountId,''),nvl(a.DP_SERVICELINE_KEY,''),nvl(a.warehouseId,''),a.source_system_key,'orders')) else md5(concat(nvl(a.AccountId,''),nvl(a.DP_SERVICELINE_KEY,''),nvl(a.warehouseId,''),nvl(a.AccountNumber,''),nvl(a.wse_warehouseCode,''),'orders',nvl(a.client_sduk,''))) end as id --c1.0 --T0.2  --c4.0
,'orders' type
,a.AccountId
,a.DP_SERVICELINE_KEY
,a.warehouseId
,a.wse_warehouseCode
,a.addressLine1
,a.addressLine2
,a.city
,a.stateProvince
,a.postalCode
,a.country
,a.AccountRegion  --c2.0
,a.AccountType  --c2.0
,a.AccountName  --c2.0
,a.AccountNumber  --c2.0
,a.client_sduk                           --c4.0
,a.source_system_key as SourceSystemKey  -- c4.0 
,min(a.is_deleted) as IS_DELETED         -- c4.0
,collect_set(named_struct('DateTimeReceived' , nvl(DateTimeReceived, '') ,'IS_ASN' , IS_ASN , 'IS_INBOUND' , IS_INBOUND, 'ShipmentCount' , ShipmentCount,'IS_DELETED',IS_DELETED)) AS date_list  -- c4.0
from
(
SELECT
o.source_system_key --c1.0
,o.cust_GLD_ACCOUNT_MAPPED_KEY as AccountId --changed
,o.cust_DP_SERVICELINE_KEY as DP_SERVICELINE_KEY
,case when upper(o.warehosue_GLD_WAREHOUSE_MAPPED_KEY)='NOT AVAILABLE' then dw.GLD_WAREHOUSE_MAPPED_KEY
 else o.warehosue_GLD_WAREHOUSE_MAPPED_KEY end  as  warehouseId   --c4.0 
,date_format(o.ORDER_PLACED_DATE, 'yyyy-MM-dd') as DateTimeReceived --DateTimeReceived changed
,nvl(o.IS_ASN,0) IS_ASN
,o.IS_INBOUND
,CASE
      WHEN o.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' THEN o.warehosue_BUILDING_CODE 
      ELSE o.warehosue_WAREHOUSE_CODE 
    END wse_warehouseCode --needs to check
,o.warehosue_WAREHOUSE_TIME_ZONE warehouseTimeZone
,dw.ADDRESS_LINE_1 addressLine1   --c4.0
,dw.ADDRESS_LINE_2 addressLine2   --c4.0
,dw.CITY city                     --c4.0
,dw.PROVINCE stateProvince        --c4.0
,dw.POSTAL_CODE postalCode        --c4.0
,dw.COUNTRY country               --c4.0
,count(UPS_ORDER_NUMBER) ShipmentCount
,nvl(C.COUNTRY, 'Not Available') as AccountRegion  --c2.0 --c4.0  
,nvl(C.ACCOUNT_TYPE, 'Not Available') as AccountType   --c2.0 --c4.0  
,nvl(C.CUSTOMER_ACCOUNT_NAME, 'Not Available') as AccountName    --c2.0  --c4.0  
,nvl(C.EXT_CUSTOMER_ACCOUNT_NUMBER, 'Not Available') as AccountNumber  --c2.0 --c4.0 
,o.client_sduk           --c4.0
,greatest(o.is_deleted, case when nvl(o.ORDER_CANCELLED_FLAG,'N') = 'Y' then 1 else 0 end) as IS_DELETED    --c4.0
FROM {fact_order} o
join delta_fetch_tv d
on o.cust_GLD_ACCOUNT_MAPPED_KEY = d.AccountId

join {dim_warehouse} dw        --c4.0
on dw.SOURCE_SYSTEM_KEY=o.SOURCE_SYSTEM_KEY and 
((CASE
      WHEN o.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%'  THEN o.warehosue_BUILDING_CODE
      end  = dw.BUILDING_CODE) or (CASE
      WHEN o.SOURCE_SYSTEM_NAME not LIKE '%SOFTEON%'  THEN o.warehosue_WAREHOUSE_CODE
      end  = dw.WAREHOUSE_CODE
))

join {dim_customer} c on c.SOURCE_SYSTEM_KEY=o.SOURCE_SYSTEM_KEY and c.CUSTOMER_ACCOUNT_SDUK=o.CLIENT_SDUK     --c4.0

WHERE 
--nvl(o.ORDER_CANCELLED_FLAG,'N') <> 'Y' and  --c4.0
o.IS_INBOUND in (0,1)
AND o.warehosue_GLD_WAREHOUSE_MAPPED_KEY is not null --changed from facilityid to warehosue_GLD_WAREHOUSE_MAPPED_KEY
AND dw.GLD_WAREHOUSE_MAPPED_KEY is not null  --c4.0
AND  o.ORDER_PLACED_DATE >= case when date('{hwm}') = date('1900-01-01') then current_date else  date('{hwm}') end - {days_back}
AND  o.onboarded_customer_flag = 1
            AND NOT (
            NVL(o.SOURCE_ORDER_TYPE, 'NULL') = 'Transportation'
            AND o.SOURCE_SYSTEM_KEY = 1002
            )
  -- and o.is_deleted=0   --c4.0
   and o.SOURCE_SYSTEM_KEY in {source_system_key}
GROUP BY
o.source_system_key  --c1.0
,o.cust_GLD_ACCOUNT_MAPPED_KEY
,o.cust_DP_SERVICELINE_KEY
,case when upper(o.warehosue_GLD_WAREHOUSE_MAPPED_KEY)='NOT AVAILABLE' then dw.GLD_WAREHOUSE_MAPPED_KEY
 else o.warehosue_GLD_WAREHOUSE_MAPPED_KEY end  --c4.0
,date_format(o.ORDER_PLACED_DATE, 'yyyy-MM-dd')
,nvl(o.IS_ASN,0)
,o.IS_INBOUND
,CASE
      WHEN o.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' THEN o.warehosue_BUILDING_CODE 
      ELSE o.warehosue_WAREHOUSE_CODE 
    END 
,o.warehosue_WAREHOUSE_TIME_ZONE
,o.client_sduk           --c4.0
,dw.ADDRESS_LINE_1       --c4.0
,dw.ADDRESS_LINE_2       --c4.0
,dw.CITY                 --c4.0
,dw.PROVINCE             --c4.0
,dw.POSTAL_CODE          --c4.0
,dw.COUNTRY              --c4.0
,nvl(C.COUNTRY, 'Not Available')  --c4.0
,nvl(C.ACCOUNT_TYPE, 'Not Available')  --c4.0
,nvl(C.CUSTOMER_ACCOUNT_NAME, 'Not Available')   --c4.0
,nvl(C.EXT_CUSTOMER_ACCOUNT_NUMBER, 'Not Available')   --c4.0
,greatest(o.is_deleted, case when nvl(o.ORDER_CANCELLED_FLAG,'N') = 'Y' then 1 else 0 end)    --c4.0
) a

group by 
a.source_system_key --c1.0
,'orders'
,a.AccountId
,a.DP_SERVICELINE_KEY
,a.warehouseId
,a.wse_warehouseCode
,a.addressLine1
,a.addressLine2
,a.city
,a.stateProvince
,a.postalCode
,a.country
,a.AccountRegion  --c2.0
,a.AccountType  --c2.0
,a.AccountName  --c2.0
,a.AccountNumber  --c2.0
,a.client_sduk  --c4.0
)
-- c4.0 start
select 
id, 
type,
AccountId,
DP_SERVICELINE_KEY,
warehouseId,
wse_warehouseCode,
addressLine1,
addressLine2,
city,
stateProvince,
postalCode,
country,
AccountRegion , 
AccountType,  
AccountName,  
AccountNumber,  
client_sduk,                           
SourceSystemKey,  
IS_DELETED,          
date_list,
case when IS_DELETED=1 then 75600 else -1 end as ttl
from CTE
-- c4.0 end

        """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=f'{hwm_reference_cosmos}'
    table_name = 'cosmos_digital_summary_orders_agg'
    target_table = f'{schema}.{table_name}'
    source=schema
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'cosmos_summary_orders' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        ##hwm changes added c3.0 -- start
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
        ##hwm changes added c3.0 -- end
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################
        

        logger.info('Getting source query')
        delta_fetch = get_delta_query(hwm)
        source_query = get_query(hwm,days_back,source_system_key)

        logger.info('Reading source data...')
        delta = spark.sql(delta_fetch)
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
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
        
        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added c3.0
                      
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
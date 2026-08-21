# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1 TCS
# MAGIC <br>
# MAGIC v0.2 TCS - Added common UDF to extract postal code  
# MAGIC

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

# DBTITLE 1,Importing softeon common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

#%run "../../includes/common_variables_dom"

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

dbutils.widgets.text("postal_codes_extract_mailinnovations_override_hwm", "","")
dbutils.widgets.get("postal_codes_extract_mailinnovations_override_hwm")
override_hwm = getArgument("postal_codes_extract_mailinnovations_override_hwm").strip()
logger.debug("postal_codes_extract_mailinnovations_override_hwm: " + override_hwm)

#v0.2 starts
#dbutils.widgets.text("No_Of_Rows_Per_Partition", "500","")
#dbutils.widgets.get("No_Of_Rows_Per_Partition")
#No_Of_Rows_Per_Partition = getArgument("No_Of_Rows_Per_Partition").strip()
#logger.debug("No_Of_Rows_Per_Partition: " + No_Of_Rows_Per_Partition)
#v0.2 ends

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

#V0.2
dbutils.widgets.text("source_system_name", "","")
dbutils.widgets.get("source_system_name")
source_system_name = getArgument("source_system_name").strip()
logger.debug("source_system_name: " + source_system_name)

#V0.2
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)


# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm):
  logger.debug("hwm: " + str(hwm))
  query =(""" 
with cte as 
(
select *,row_number() over (order by null) row_id from (

select 
distinct 
null as Timestamp
,'' as Street_Address
,nvl(m.Scan_Event_City,'') as City
,nvl(left(m.Scan_Event_ZIP,5),'') as Postal_Code
,nvl(m.Scan_Event_State,'') as State
,nvl(m.Scan_Event_Country,'') as Country
,'' as Latitude
,'' as Longitude
from {mailinnovations_pic_trk_v3} m
LEFT JOIN {country_timezone} cu_scan on cu_scan.Country_CD = m.Scan_Event_Country
LEFT JOIN {state_timezone} st_scan
            ON st_scan.COUNTRY_CD = m.Scan_Event_Country
              AND st_scan.STATE_CD = upper(m.Scan_Event_State)
LEFT JOIN {city_timezone} ct_scan
            ON ct_scan.CITY_NM = upper(m.Scan_Event_City)
              AND ct_scan.STATE_CD = upper(m.Scan_Event_State)
              AND ct_scan.COUNTRY_CD = m.Scan_Event_Country
LEFT JOIN {postal_code_timezone} pc_scan --As per Travis we should use event lat, long for this table
            ON pc_scan.POSTAL_CD = upper(m.Scan_Event_ZIP)
            and pc_scan.COUNTRY_CD = m.Scan_Event_Country      
LEFT JOIN {day_light_saving_dates} dst_LDD
            ON dst_LDD.COUNTRY_CD = m.Scan_Event_Country
              AND dst_LDD.YEAR = left(ORDER_PLACED_DATE,4)
              AND cast(ORDER_PLACED_DATE as timestamp) BETWEEN dst_LDD.DST_START_DT AND dst_LDD.DST_END_DT
where 
m.DL_UPDATE_TIMESTAMP > '{hwm}' and
CASE WHEN st_scan.STATE_CD IS NOT NULL
THEN
    NVL2(dst_LDD.DST_START_DT,NVL(st_scan.DST_OFFSET,0),NVL(st_scan.NORMAL_OFFSET,0))
ELSE
    CASE WHEN ct_scan.CITY_NM IS NOT NULL
            THEN
              NVL2(dst_LDD.DST_START_DT,NVL(ct_scan.DST_OFFSET,0),NVL(ct_scan.NORMAL_OFFSET,0))
            ELSE
                CASE WHEN pc_scan.postal_cd_tz IS NOT NULL
                        THEN
                            NVL2(dst_LDD.DST_START_DT,NVL(pc_scan.DST_OFFSET,0),NVL(pc_scan.NORMAL_OFFSET,0))
                        ELSE
                            NULL
                END
        END
END is null

UNION

  select 
distinct 
current_timestamp() as Timestamp
,'' as Street_Address
,nvl(m.shipper_City,'') as City
,nvl(left(m.shipper_ZIP,5),'') as Postal_Code
,nvl(m.shipper_State,'') as State
,nvl(m.shipper_Country,'US') as Country
,'' as Latitude
,'' as Longitude
from {mailinnovations_pic_trk_v3} m
LEFT JOIN {country_timezone} cu_shipper on cu_shipper.Country_CD = CASE WHEN NVL(m.shipper_Country,'') = '' THEN 'US' ELSE m.shipper_Country END
LEFT JOIN {state_timezone} st_shipper
            ON st_shipper.COUNTRY_CD = CASE WHEN NVL(m.shipper_Country,'') = '' THEN 'US' ELSE m.shipper_Country END
              AND st_shipper.STATE_CD = upper(m.shipper_State)  
LEFT JOIN {city_timezone} ct_shipper
            ON ct_shipper.CITY_NM = upper(m.shipper_City)
              AND ct_shipper.STATE_CD = upper(m.shipper_State)
              AND ct_shipper.COUNTRY_CD = CASE WHEN NVL(m.shipper_Country,'') = '' THEN 'US' ELSE m.shipper_Country END
LEFT JOIN {postal_code_timezone} pc_shipper --As per Travis we should use event lat, long for this table
            ON pc_shipper.POSTAL_CD = upper(m.shipper_ZIP)
            and pc_shipper.COUNTRY_CD = CASE WHEN NVL(m.shipper_Country,'') = '' THEN 'US' ELSE m.shipper_Country END     
LEFT JOIN {day_light_saving_dates} dst_LDD
            ON dst_LDD.COUNTRY_CD = CASE WHEN NVL(m.shipper_Country,'') = '' THEN 'US' ELSE m.shipper_Country END
              AND dst_LDD.YEAR = left(ORDER_PLACED_DATE,4)
              AND cast(ORDER_PLACED_DATE as timestamp) BETWEEN dst_LDD.DST_START_DT AND dst_LDD.DST_END_DT
where 
m.DL_UPDATE_TIMESTAMP > '{hwm}' and
CASE WHEN st_shipper.STATE_CD IS NOT NULL
THEN
    NVL2(dst_LDD.DST_START_DT,NVL(st_shipper.DST_OFFSET,0),NVL(st_shipper.NORMAL_OFFSET,0))
ELSE
    CASE WHEN ct_shipper.CITY_NM IS NOT NULL
            THEN
              NVL2(dst_LDD.DST_START_DT,NVL(ct_shipper.DST_OFFSET,0),NVL(ct_shipper.NORMAL_OFFSET,0))
            ELSE
                CASE WHEN pc_shipper.postal_cd_tz IS NOT NULL
                        THEN
                            NVL2(dst_LDD.DST_START_DT,NVL(pc_shipper.DST_OFFSET,0),NVL(pc_shipper.NORMAL_OFFSET,0))
                        ELSE
                            NULL
                END
        END
END is null
UNION


select 
distinct 
null as Timestamp
,'' as Street_Address
,nvl(m.consignee_City,'') as City
,nvl(left(m.consignee_ZIP,5),'') as Postal_Code
,nvl(m.consignee_State,'') as State
,nvl(m.consignee_Country,'') as Country
,'' as Latitude
,'' as Longitude
from {mailinnovations_pic_trk_v3} m
LEFT JOIN {country_timezone} cu_consignee on cu_consignee.Country_CD = CASE WHEN NVL(m.consignee_Country,'') = '' THEN 'US' ELSE m.consignee_Country END
LEFT JOIN {state_timezone} st_consignee
            ON st_consignee.COUNTRY_CD = CASE WHEN NVL(m.consignee_Country,'') = '' THEN 'US' ELSE m.consignee_Country END
              AND st_consignee.STATE_CD = upper(m.consignee_State) 
LEFT JOIN {city_timezone} ct_consignee
            ON ct_consignee.CITY_NM = upper(m.consignee_City)
              AND ct_consignee.STATE_CD = upper(m.consignee_State)
              AND ct_consignee.COUNTRY_CD = CASE WHEN NVL(m.consignee_Country,'') = '' THEN 'US' ELSE m.consignee_Country END
LEFT JOIN {postal_code_timezone} pc_consignee --As per Travis we should use event lat, long for this table
            ON pc_consignee.POSTAL_CD = upper(m.consignee_ZIP)
            and pc_consignee.COUNTRY_CD = CASE WHEN NVL(m.consignee_Country,'') = '' THEN 'US' ELSE m.consignee_Country END      
LEFT JOIN {day_light_saving_dates} dst_LDD
            ON dst_LDD.COUNTRY_CD = CASE WHEN NVL(m.consignee_Country,'') = '' THEN 'US' ELSE m.consignee_Country END
              AND dst_LDD.YEAR = left(ORDER_PLACED_DATE,4)
              AND cast(ORDER_PLACED_DATE as timestamp) BETWEEN dst_LDD.DST_START_DT AND dst_LDD.DST_END_DT
where 
m.DL_UPDATE_TIMESTAMP > '{hwm}' and
CASE WHEN st_consignee.STATE_CD IS NOT NULL
THEN
    NVL2(dst_LDD.DST_START_DT,NVL(st_consignee.DST_OFFSET,0),NVL(st_consignee.NORMAL_OFFSET,0))
ELSE
    CASE WHEN ct_consignee.CITY_NM IS NOT NULL
            THEN
              NVL2(dst_LDD.DST_START_DT,NVL(ct_consignee.DST_OFFSET,0),NVL(ct_consignee.NORMAL_OFFSET,0))
            ELSE
                CASE WHEN pc_consignee.postal_cd_tz IS NOT NULL
                        THEN
                            NVL2(dst_LDD.DST_START_DT,NVL(pc_consignee.DST_OFFSET,0),NVL(pc_consignee.NORMAL_OFFSET,0))
                        ELSE
                            NULL
                END
        END
END is null

)
--LIMIT 1100
)
select current_timestamp() as Timestamp,
    Street_Address,
    City,
    Postal_Code,
    State,
    Country,
    Latitude,
    Longitude
    from cte  
    --where not exists (select 1 from api_err_out ao where upper(ao.postal_code) = upper(f.Postal_Code) --v0.2
    --and upper(ao.Country)=upper(f.Country)) --v0.2  
    qualify row_number() over (partition by Postal_Code,Country order by null ) = 1
        """.format(**source_tables,hwm=hwm))
  logger.info("query : " + query)
  return(query)

# COMMAND ----------

import math

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    source='csv_extract_mailinnovations'
    table_name='postal_codes_mi'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'csv_extract_mailinnovations' ####Notebook name
    audit_result['process_type'] = source
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        # ############################ GET HWM #########################################################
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
        
        #V0.2 starts - Replacing file extraction with common UDF
        # ##################################################################################################
        #error_df = spark.read.format("json").load(f'dbfs:/mnt/sail/timezone/Error/').select('*','_metadata.file_name')
        #error_df.createOrReplaceTempView('api_err_out')
                
        # logger.info('Getting source query')
        # CsvData = spark.sql(get_query(hwm))
        # CsvData.createOrReplaceTempView('Csv_source_view') #v0.2
        
        # finalData_df=spark.sql('select distinct Timestamp,Street_Address,City,Postal_Code,State,Country,Latitude,Longitude from Csv_source_view f where not exists (select 1 from {postalcode_api_interface} ao where upper(nvl(ao.postal_code,"")) = upper(nvl(f.Postal_Code,"")) and upper(nvl(ao.Country,""))=upper(nvl(f.Country,"")))') #v0.2
        #and upper(nvl(ao.State,'')) =upper(nvl(f.State,''))
        #and upper(nvl(ao.City,''))=upper(nvl(f.City,'')) 

        # srccount = finalData_df.count() #v0.2
        ############################ SCD1 processing #####################################################

        
        #calculate partitions
        # if srccount == 0:
        #     logger.info('No new records present')
        # else:
        #     no_rows=int(No_Of_Rows_Per_Partition)
        #     temp_file_path='mnt/sail/timezone/temp/mailinnovations/new'
        #     final_file_path = 'mnt/sail/timezone/Input'
        #     finalData_df.repartition(1).write.option("maxRecordsPerFile", no_rows).mode("overwrite").option("header","true").csv(f'/mnt/sail/timezone/temp/mailinnovations/new') #v0.2
        #     filenames=dbutils.fs.ls(f'/mnt/sail/timezone/temp/mailinnovations/new/')
        #     for filename in filenames:
        #         if filename.name.endswith('.csv'):
        #             name=filename.name
        #             timestamp=datetime.now().strftime("%Y.%m.%d.%H.%M.%S.%f")
        #             output_file=f'1030_NewPostalCode_{timestamp}.csv'
        #             dbutils.fs.cp(f'/mnt/sail/timezone/temp/mailinnovations/new/' + name, f'/mnt/sail/timezone/Input/' + output_file)
        
        #Calling common UDF

        logger.info('Calling file extraction UDF') 

        input_df = spark.sql(get_query(hwm))
        extract_postal_code(input_df,source_system_name,source_system_key)

         #V0.2 ends

        # Setting HWM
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
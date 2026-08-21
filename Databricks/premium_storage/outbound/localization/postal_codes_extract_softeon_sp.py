# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1 TCS
# MAGIC <br>
# MAGIC v0.2 TCS - Added common UDF to extract postal code  

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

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

dbutils.widgets.text("postal_codes_extract_softeon_override_hwm", "","")
dbutils.widgets.get("postal_codes_extract_softeon_override_hwm")
override_hwm = getArgument("postal_codes_extract_softeon_override_hwm").strip()
logger.debug("postal_codes_extract_softeon_override_hwm: " + override_hwm)

#v0.2
# dbutils.widgets.text("No_Of_Rows_Per_Partition", "500","")
# dbutils.widgets.get("No_Of_Rows_Per_Partition")
# No_Of_Rows_Per_Partition = getArgument("No_Of_Rows_Per_Partition").strip()
# logger.debug("No_Of_Rows_Per_Partition: " + No_Of_Rows_Per_Partition)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

#v0.2
dbutils.widgets.text("source_system_name", "","")
dbutils.widgets.get("source_system_name")
source_system_name = getArgument("source_system_name").strip()
logger.debug("source_system_name: " + source_system_name)

dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,source_system_key):
  logger.debug("hwm: " + str(hwm))
  query =(""" 
with 
 cte_softeon as (
  select 
    current_timestamp() Timestamp,
    Street_Address,
    City,
    Postal_Code,
    State,
    Country,
    Latitude,
    Longitude
  from
    (
    
    select  
null as Timestamp
,'' as Street_Address
,nvl(origin_CITY,'') as City
,case when origin_COUNTRY = 'US' THEN left(origin_POSTAL_CODE,5) ELSE upper(origin_POSTAL_CODE) END as Postal_Code
,nvl(origin_PROVINCE,'') as State
,nvl(origin_COUNTRY,'') as Country
,'' as Latitude
,'' as Longitude
 from {fact_order} fos
        LEFT JOIN {country_timezone} cy_org 
                ON cy_org.Country_CD = origin_COUNTRY
        LEFT JOIN {state_timezone} st_org 
                ON st_org.Country_CD = origin_COUNTRY
                AND st_org.STATE_CD = origin_PROVINCE
        LEFT JOIN {city_timezone} ct_org
                ON ct_org.CITY_NM = upper(origin_CITY)  
                AND ct_org.STATE_CD = origin_PROVINCE 
                AND ct_org.COUNTRY_CD = origin_COUNTRY 
        LEFT JOIN {single_country_city_timezone} ct_org_single   
                ON ct_org_single.CITY_NM = upper(origin_CITY)     
                AND ct_org_single.COUNTRY_CD = origin_COUNTRY          
        LEFT JOIN {postal_code_timezone} zt_org
                ON zt_org.POSTAL_CD = case when origin_COUNTRY = 'US' THEN left(origin_POSTAL_CODE,5) ELSE upper(origin_POSTAL_CODE) END 
                AND zt_org.COUNTRY_CD = origin_COUNTRY 
        LEFT JOIN {day_light_saving_dates} dst_TTD_org
                ON dst_TTD_org.COUNTRY_CD = origin_COUNTRY
                AND dst_TTD_org.YEAR = YEAR(FOS.ORDER_PLACED_DATE)
                AND FOS.ORDER_PLACED_DATE BETWEEN dst_TTD_org.DST_START_DT AND dst_TTD_org.DST_END_DT
where
fos.SOURCE_SYSTEM_KEY in {source_system_key} and
fos.dl_update_timestamp > '{hwm}' and
TRY_CAST (
                  CASE WHEN cy_org.Country_CD IS NOT NULL
                            THEN
                                     NVL2(dst_TTD_ORG.DST_START_DT,NVL(cy_org.DST_OFFSET,0),NVL(cy_org.NORMAL_OFFSET,0))
                        else
                              CASE WHEN ST_ORG.STATE_CD IS NOT NULL
                                    THEN
                                          NVL2(dst_TTD_ORG.DST_START_DT,NVL(ST_ORG.DST_OFFSET,0),NVL(ST_ORG.NORMAL_OFFSET,0))
                                    ELSE
                                          CASE WHEN CT_ORG.CITY_NM IS NOT NULL
                                                THEN
                                                      NVL2(dst_TTD_ORG.DST_START_DT,NVL(CT_ORG.DST_OFFSET,0),NVL(CT_ORG.NORMAL_OFFSET,0))
                                                ELSE
                                                    CASE WHEN ct_org_single.CITY_NM IS NOT NULL   --v5.0
                                                          THEN
                                                                NVL2(dst_TTD_ORG.DST_START_DT,NVL(ct_org_single.DST_OFFSET,0),NVL(ct_org_single.NORMAL_OFFSET,0))   --v5.0
                                                          ELSE    --v5.0

                                                                CASE WHEN ZT_ORG.postal_cd_tz IS NOT NULL
                                                                      THEN
                                                                            NVL2(dst_TTD_ORG.DST_START_DT,NVL(ZT_ORG.DST_OFFSET,0),NVL(ZT_ORG.NORMAL_OFFSET,0))
                                                                      ELSE
                                                                            NULL
                                                                END
                                                      END   --v5.0
                                                END
                                    END
                        END
      as decimal(4,2)) IS NULL
union
select  
null as Timestamp
,'' as Street_Address
,nvl(DESTINATION_CITY,'') as City
,case when DESTINATION_COUNTRY = 'US' THEN left(DESTINATION_POSTAL_CODE,5) ELSE upper(DESTINATION_POSTAL_CODE) END as Postal_Code
,nvl(DESTINATION_PROVINCE,'') as State
,nvl(DESTINATION_COUNTRY,'') as Country
,'' as Latitude
,'' as Longitude
 from {fact_order} fos
  LEFT JOIN {country_timezone} cy_dest 
          ON cy_dest.Country_CD = DESTINATION_COUNTRY
  LEFT JOIN {state_timezone} st_dest 
          ON st_dest.Country_CD = DESTINATION_COUNTRY
          AND st_dest.STATE_CD = DESTINATION_PROVINCE
  LEFT JOIN {city_timezone} ct_dest
          ON ct_dest.CITY_NM = upper(DESTINATION_CITY)  
          AND ct_dest.STATE_CD = DESTINATION_PROVINCE 
          AND ct_dest.COUNTRY_CD = DESTINATION_COUNTRY
  LEFT JOIN {single_country_city_timezone} ct_dest_single   
          ON ct_dest_single.CITY_NM = upper(DESTINATION_CITY)               
          AND ct_dest_single.COUNTRY_CD = DESTINATION_COUNTRY          
  LEFT JOIN {postal_code_timezone} zt_dest
          ON zt_dest.POSTAL_CD = case when DESTINATION_COUNTRY = 'US' THEN left(DESTINATION_POSTAL_CODE,5) ELSE upper(DESTINATION_POSTAL_CODE) END
          AND zt_dest.COUNTRY_CD = DESTINATION_COUNTRY 
  LEFT JOIN {day_light_saving_dates} dst_TTD_dest
          ON dst_TTD_dest.COUNTRY_CD = DESTINATION_COUNTRY
          AND dst_TTD_dest.YEAR = YEAR(FOS.ORDER_PLACED_DATE)
          AND FOS.ORDER_PLACED_DATE BETWEEN dst_TTD_dest.DST_START_DT AND dst_TTD_dest.DST_END_DT
where
fos.SOURCE_SYSTEM_KEY in {source_system_key} and
fos.dl_update_timestamp > '{hwm}' and
TRY_CAST (
                   CASE WHEN cy_dest.Country_CD IS NOT NULL
                            THEN
                                     NVL2(dst_TTD_DEST.DST_START_DT,NVL(cy_dest.DST_OFFSET,0),NVL(cy_dest.NORMAL_OFFSET,0))
                        else
                              CASE WHEN ST_DEST.STATE_CD IS NOT NULL
                                    THEN
                                          NVL2(dst_TTD_DEST.DST_START_DT,NVL(ST_DEST.DST_OFFSET,0),NVL(ST_DEST.NORMAL_OFFSET,0))
                                    ELSE
                                          CASE WHEN CT_DEST.CITY_NM IS NOT NULL
                                                THEN
                                                      NVL2(dst_TTD_DEST.DST_START_DT,NVL(CT_DEST.DST_OFFSET,0),NVL(CT_DEST.NORMAL_OFFSET,0))
                                                ELSE
                                                    CASE WHEN ct_dest_single.CITY_NM IS NOT NULL    --v5.0
                                                          THEN  --v5.0
                                                                NVL2(dst_TTD_DEST.DST_START_DT,NVL(ct_dest_single.DST_OFFSET,0),NVL(ct_dest_single.NORMAL_OFFSET,0))  --v5.0
                                                          ELSE  --v5.0                                               

                                                                CASE WHEN ZT_DEST.postal_cd_tz IS NOT NULL
                                                                      THEN
                                                                            NVL2(dst_TTD_DEST.DST_START_DT,NVL(ZT_DEST.DST_OFFSET,0),NVL(ZT_DEST.NORMAL_OFFSET,0))
                                                                      ELSE
                                                                            NULL
                                                                END
                                                      END --v5.0
                                                END
                                    END
                        END
      as decimal(4,2)) is null  
)
),
 FINAL AS 
(
  select
  Timestamp,
  Street_Address,
  City,
  Postal_Code,
  State,
  Country,
  Latitude,
  Longitude
from
  cte_softeon 
qualify row_number() over (partition by Postal_Code,Country order by null ) = 1
)
select
  current_timestamp() Timestamp,
    '' as Street_Address,
    City,
    Postal_Code,
    State,
    Country,
    Latitude,
    Longitude
from FINAL f
--where not exists (select 1 from api_err_out ao where upper(ao.postal_code) = upper(f.Postal_Code) --v0.2
  --and upper(ao.Country)=upper(f.Country)) --v0.2
qualify row_number() over (partition by Postal_Code,Country order by null ) = 1
        """.format(**source_tables,hwm=hwm,source_system_key=source_system_key))
  logger.info("query : " + query)
  return(query)

# COMMAND ----------

import math

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    source='csv_extract_softeon'
    table_name='postal_codes_mi'   
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'csv_extract_softeon' ####Notebook name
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
        
        #V0.2 starts
        # ##################################################################################################
        # error_df = spark.read.format("json").load(f'dbfs:/mnt/sail/timezone/Error/').select('*','_metadata.file_name')
        # error_df.createOrReplaceTempView('api_err_out')
        
        # logger.info('Getting source query')
        # CsvData = spark.sql(get_query(hwm,source_system_key))

        # srccount = CsvData.count()
        ############################ SCD1 processing #####################################################

        
        #calculate partitions
        # if srccount == 0:
        #     logger.info('No new records present')
        # else:
        #     no_rows=int(No_Of_Rows_Per_Partition)
        #     temp_file_path='mnt/sail/timezone/temp/softeon/new'
        #     final_file_path = 'mnt/sail/timezone/Input'
        #     finalData_SFT.repartition(1).write.option("maxRecordsPerFile", no_rows).mode("overwrite").option("header","true").csv(f'/mnt/sail/timezone/temp/softeon/new') #v0.2
        #     filenames=dbutils.fs.ls(f'/mnt/sail/timezone/temp/softeon/new/')
        #     for filename in filenames:
        #         if filename.name.endswith('.csv'):
        #             name=filename.name
        #             timestamp=datetime.now().strftime("%Y.%m.%d.%H.%M.%S.%f")
        #             output_file=f'{source_system_key}_NewPostalCode_{timestamp}.csv'
        #             dbutils.fs.cp(f'/mnt/sail/timezone/temp/softeon/new/' + name, f'/mnt/sail/timezone/Input/' + output_file)

        #Calling common UDF

        logger.info('Calling file extraction UDF') 

        input_df = spark.sql(get_query(hwm,source_system_key))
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
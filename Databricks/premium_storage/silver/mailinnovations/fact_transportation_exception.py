# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0  CW000003680@ups.com - Nandhini S - created fact_transportation_exception notebook for mailinnovations silver load
# MAGIC <br> Timezone-- Sourav

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

dbutils.widgets.text("log_debug_mode", "","")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
  logger = _get_logger(time_zone,logging.DEBUG)
else:
  logger = _get_logger(time_zone,logging.INFO)

# COMMAND ----------

"""
Global Parameters
"""

dbutils.widgets.text("silver_fact_transportation_exception_hwm", "","")
dbutils.widgets.get("silver_fact_transportation_exception_hwm")
override_hwm = getArgument("silver_fact_transportation_exception_hwm").strip()
logger.debug("silver_fact_transportation_exception_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

def get_query(hwm, days_back, part_key):
    logger.debug("hwm: " + str(hwm))
    query = """
            WITH CTE_ODS AS 
            (
                SELECT
                    DISTINCT OD.SOURCE_SYSTEM_KEY AS SOURCE_SYSTEM_KEY,
                    OD.ORDER_NUMBER AS UPS_ORDER_NUMBER,
                    SA.SHIPMENT_ACTIVITIES_SDUK AS TRANSPORTATION_EXCEPTION_SDUK,
                    EC.Ups_Com_Display AS EXCEPTION_REASON,
                    concat(CRD_Event_Code, ' - ', EC.Ups_Com_Display) AS EXCEPTION_DESCRIPTION,
                    OD.CUSTOMER_ACCOUNT_NUMBER as CLIENT_SDUK,
                    CAST(SA.LOCAL_DATE_TIME AS timestamp) as EXCEPTION_CREATED_DATE_OTZ,
                    EC.EventDataSource_Name AS EXCEPTION_EVENT,
                    CAST(0 as int) as is_deleted,
                    'NOT AVAILABLE' AS WAREHOUSE_SDUK,
                    CAST(NULL AS string) AS UPS_WMS_SOURCE_SYSTEM_KEY,
                    CAST(NULL AS string) AS UPS_WMS_ORDER_NUMBER,
                    CAST(NULL AS TIMESTAMP) as UTC_EXCEPTION_CREATED_DATE,
                    EC.Event_Status AS EXCEPTION_REASON_TYPE,
                    CAST(SA.LOCAL_DATE_TIME AS timestamp) as LOFST_EXCEPTION_CREATED_DATE_OTZ,
                    CAST(SA.LOCAL_DATE_TIME AS timestamp) as EXCEPTION_CREATED_DATE_DTZ,
                    CAST(SA.LOCAL_DATE_TIME AS timestamp) as LOFST_EXCEPTION_CREATED_DATE_DTZ,
                    EC.EventDataSource_Name as EXCEPTION_CATEGORY,
                    CAST(NULL AS string) as RESPONSIBLE_PARTY,
                    CAST(NULL AS DECIMAL) as EXCEPTION_PRIMARY_INDICATOR,
                    CAST(NULL AS int) as EXCEPTION_COUNT
                    ,TRY_CAST (
                    CASE WHEN SA.LOCAL_DATE_TIME IS NOT NULL
                     THEN
                            CASE WHEN ST.STATE_CD IS NOT NULL
                                    THEN
                                        NVL2(dst_TTD.DST_START_DT,NVL(ST.DST_OFFSET,0),NVL(ST.NORMAL_OFFSET,0))
                                    ELSE
                                        CASE WHEN CT.CITY_NM IS NOT NULL
                                                THEN
                                                NVL2(dst_TTD.DST_START_DT,NVL(CT.DST_OFFSET,0),NVL(CT.NORMAL_OFFSET,0))
                                                ELSE
                                                    CASE WHEN ZT.postal_cd_tz IS NOT NULL
                                                            THEN
                                                                NVL2(dst_TTD.DST_START_DT,NVL(ZT.DST_OFFSET,0),NVL(ZT.NORMAL_OFFSET,0))
                                                            ELSE
                                                                NULL
                                                    END
                                        END
                            END
                     ELSE NULL 
                    END
                      as decimal(4,2)) AS TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ -- Timezone
                    ,TRY_CAST (CONCAT(CAST(SA.LOCAL_DATE_TIME as string),' '
                          ,CASE WHEN ST.STATE_CD IS NOT NULL
                                THEN
                                    NVL2(dst_TTD.DST_START_DT,NVL(ST.DST_OFFSET_STR,'+00:00'),NVL(ST.NORMAL_OFFSET_STR,'+00:00'))
                                ELSE
                                    CASE WHEN CT.CITY_NM IS NOT NULL
                                            THEN
                                              NVL2(dst_TTD.DST_START_DT,NVL(CT.DST_OFFSET_STR,'+00:00'),NVL(CT.NORMAL_OFFSET_STR,'+00:00'))
                                            ELSE
                                                CASE WHEN ZT.postal_cd_tz IS NOT NULL
                                                        THEN
                                                            NVL2(dst_TTD.DST_START_DT,NVL(ZT.DST_OFFSET_STR,'+00:00'),NVL(ZT.NORMAL_OFFSET_STR,'+00:00'))
                                                        ELSE
                                                            NULL
                                                END
                                        END
                            END
                      )as timestamp)
                        AS UTC_EXCEPTION_CREATED_DATE_OTZ  -- Timezone
                , SA.POSTAL_CODE AS TZ_POSTAL_CD
                , cast('US' as string) AS TZ_COUNTRY_CD
                FROM {mailinnovations_shipment_activities} SA
                JOIN {mailinnovations_event_codes} EC on EC.CRD_Event_Code = SA.ACTIVITY_SUBTYPE
                JOIN {mailinnovations_shipment_details} SD on SD.SHIPMENT_DETAILS_SDUK = SA.SHIPMENT_DETAILS_SDUK
                JOIN {mailinnovations_order_details} OD on OD.ORDER_DETAILS_SDUK = SD.SHIPMENT_DETAILS_SDUK
                AND EC.Symphony_Milestone = 'Exception' 
                AND 
                (
                    SA.DL_UPDATE_TIMESTAMP >= '{hwm}'
                    OR 
                    SD.DL_UPDATE_TIMESTAMP >= '{hwm}'
                )
                AND OD.SOURCE_SYSTEM_KEY = 1030 
                LEFT JOIN  {state_timezone}  ST  
                        ON ST.Country_CD = CASE WHEN NVL(SA.COUNTRY,'') = '' THEN 'US' ELSE SA.COUNTRY END
                        AND ST.State_CD = upper(SA.STATE_PROVINCE) 
                LEFT JOIN {city_timezone} CT
                        ON CT.CITY_NM = upper(SA.CITY)
                        AND CT.STATE_CD = upper(SA.STATE_PROVINCE)
                        AND CT.COUNTRY_CD = CASE WHEN NVL(SA.COUNTRY,'') = '' THEN 'US' ELSE SA.COUNTRY END
                LEFT JOIN {postal_code_timezone} zt            
                        ON zt.POSTAL_CD = SA.POSTAL_CODE
                        AND zt.COUNTRY_CD = CASE WHEN NVL(SA.COUNTRY,'') = '' THEN 'US' ELSE SA.COUNTRY END
                LEFT JOIN {day_light_saving_dates} dst_TTD  
                        ON dst_TTD.COUNTRY_CD = CASE WHEN NVL(SA.COUNTRY,'') = '' THEN 'US' ELSE SA.COUNTRY END
                        AND dst_TTD.YEAR = YEAR(SA.LOCAL_DATE_TIME) 
                        AND SA.LOCAL_DATE_TIME BETWEEN dst_TTD.DST_START_DT AND dst_TTD.DST_END_DT  
            )
                SELECT
                    SOURCE_SYSTEM_KEY,
                    UPS_ORDER_NUMBER,
                    TRANSPORTATION_EXCEPTION_SDUK,
                    EXCEPTION_REASON,
                    EXCEPTION_DESCRIPTION,
                    CLIENT_SDUK,
                    EXCEPTION_CREATED_DATE_OTZ,
                    EXCEPTION_EVENT,
                    is_deleted,
                    WAREHOUSE_SDUK,
                    UPS_WMS_SOURCE_SYSTEM_KEY,
                    UPS_WMS_ORDER_NUMBER,
                    UTC_EXCEPTION_CREATED_DATE,
                    EXCEPTION_REASON_TYPE,
                    LOFST_EXCEPTION_CREATED_DATE_OTZ,
                    EXCEPTION_CREATED_DATE_DTZ,
                    LOFST_EXCEPTION_CREATED_DATE_DTZ,
                    EXCEPTION_CATEGORY,
                    RESPONSIBLE_PARTY,
                    EXCEPTION_PRIMARY_INDICATOR,
                    EXCEPTION_COUNT,
                    TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ,
                    TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ AS TZ_OFFSET_EXCEPTION_CREATED_DATE_DTZ,
                    UTC_EXCEPTION_CREATED_DATE_OTZ,
                    UTC_EXCEPTION_CREATED_DATE_OTZ AS UTC_EXCEPTION_CREATED_DATE_DTZ,
                    TZ_COUNTRY_CD,
                    TZ_POSTAL_CD
                FROM CTE_ODS
                
    """.format(**source_tables, hwm = hwm)
    logger.info("query : " + query)
    return query

# COMMAND ----------

def get_updated_tz_info(hwm):
    query =("""
                SELECT 
                  t.SOURCE_SYSTEM_KEY
                , t.TRANSPORTATION_EXCEPTION_SDUK
                , cast(CONCAT(CAST(t.EXCEPTION_CREATED_DATE_OTZ as string),' ',NVL2(dst.DST_START_DT,NVL(pc.DST_OFFSET_STR,'+00:00'),NVL(pc.NORMAL_OFFSET_STR,'+00:00'))) as TIMESTAMP) as   UTC_EXCEPTION_CREATED_DATE_OTZ
                , cast(NVL2(dst.DST_START_DT,NVL(pc.DST_OFFSET,0),NVL(pc.NORMAL_OFFSET,0)) as decimal(4,2)) TZ_OFFSET_EXCEPTION_CREATED_DATE_OTZ
                , cast(CONCAT(CAST(t.EXCEPTION_CREATED_DATE_DTZ as string),' ',NVL2(dst.DST_START_DT,NVL(pc.DST_OFFSET_STR,'+00:00'),NVL(pc.NORMAL_OFFSET_STR,'+00:00'))) as TIMESTAMP) as   UTC_EXCEPTION_CREATED_DATE_DTZ
                , cast(NVL2(dst.DST_START_DT,NVL(pc.DST_OFFSET,0),NVL(pc.NORMAL_OFFSET,0)) as decimal(4,2)) TZ_OFFSET_EXCEPTION_CREATED_DATE_DTZ                
                FROM {fact_transportation_exception} t
                INNER JOIN {postal_code_timezone} pc 
                        ON pc.POSTAL_CD = left(t.TZ_POSTAL_CD,5)
                        and pc.COUNTRY_CD = CASE WHEN NVL(t.TZ_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_COUNTRY_CD END
                LEFT JOIN {day_light_saving_dates} dst
                        ON dst.COUNTRY_CD = CASE WHEN NVL(t.TZ_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_COUNTRY_CD END
                        AND dst.YEAR = YEAR(t.EXCEPTION_CREATED_DATE_OTZ)
                        AND t.EXCEPTION_CREATED_DATE_OTZ BETWEEN dst.DST_START_DT AND dst.DST_END_DT
                WHERE t.SOURCE_SYSTEM_KEY = 1030
                AND t.EXCEPTION_CREATED_DATE_OTZ IS NOT NULL
                AND t.UTC_EXCEPTION_CREATED_DATE_OTZ IS NULL
                AND pc.dl_update_timestamp > '{hwm}' and pc.created_by = 'Google_API'
        """.format(**source_tables,hwm=hwm))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

def perform_tz_reprocessing(target_table,primary_keys,partition_keys_value_string,pid,hwm,start_time,tz_query):
    # pct_source = 'MGATE_TZ'
    # pct_table_name = 'fact_transportation_exception'
    
    # logger.info('Performing TZ Re-processing...')

    # # Get HWM for Postal Code Lookup
    # logger.info('Getting HWM for Postal code lookup from SQL Server')
    # hwm_pct = get_hwm(pct_source, pct_table_name)
    # logger.info(f'hwm_pct: {hwm_pct}')

    hwm_pct = hwm

    # Check if any new postal code has been added to the lookup table
    logger.info('Checking for any new postal codes added to the lookup table')
    new_postal_cd_count_df = spark.sql(f"""select count(1) from sc360_uat.sc360_metadata.postal_code_timezone WHERE COUNTRY_CD = 'US' and dl_insert_timestamp > '{hwm_pct}' and created_by = 'Google_API'""")
    # check_zip = new_postal_cd_count_df.first()
    new_postal_cd_count = new_postal_cd_count_df.head()[0]

    if new_postal_cd_count == 0:
        logger.info('No new postal codes added in the lookup')
    else:
        # Get Updated TZ Info for records to re-process
        logger.info('Getting source query')
        tz_sql = tz_query.format(hwm=hwm_pct)
        logger.info(tz_sql)
        tz_updates_df = spark.sql(tz_sql)

        num_of_records = tz_updates_df.count()
        logger.info(f'Count of records to re-process = {num_of_records}')
        # tz_updates_df.createOrReplaceTempView("tz_updates")  # this view is just for testing purpose
        if num_of_records == 0:
            logger.info('No new postal codes added in the lookup')
        else:
            # SCD1 dl_hash for tz_updates_df
            logger.debug('Generating hash')
            columns = tz_updates_df.schema.fieldNames()
            logger.debug('columns: {columns}'.format(columns=columns))
            hash_exclude_col = []
            logger.debug('hash_exclude_col: {hash_exclude_col}'.format(hash_exclude_col=hash_exclude_col))
            hash_col = subtract_list(columns, hash_exclude_col)
            logger.debug('hash_col: {hash_col}'.format(hash_col=hash_col))
            logger.debug('Adding hash')
            tz_updates_df = tz_updates_df.withColumn('dl_hash', sha1_concat(hash_col))

            # Adding Audit columns to tz_updates_df
            logger.debug('Adding audit columns')
            tz_updates_df = add_audit_columns(tz_updates_df, pid, datetime.now(), datetime.now())

            # Perform Merge for records to re-process to update TZ Info
            logger.info(f'Merging to delta table for TZ re-processing: {target_table}')
            mergeToPartitionedDelta(tz_updates_df, target_table, primary_keys, partition_keys_value_string)
            logger.info(f'Merging to delta table finished for TZ re-processing: {target_table}')
        # ## Setting HWM
        # logger.info('setting hwm')
        # res=set_hwm(pct_source,pct_table_name,start_time,pid)

    logger.info('TZ Re-processing completed.')

# COMMAND ----------

def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_transportation_exception'
    target_table = f'{schema}.{table_name}'
    source='MAILINNOVATIONS'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'mailinnovations_fact_transportation_exception' ####Notebook name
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
        
        
        
        ############################ GET source partitions ###############################################
        part_key = ''
        ##################################################################################################
        

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key)
               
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
        primary_keys = ['SOURCE_SYSTEM_KEY','TRANSPORTATION_EXCEPTION_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1030 and '
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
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
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)

        ############################ NULL TIMEZONE processing #####################################################
        tz_query = get_updated_tz_info(hwm)
        perform_tz_reprocessing(target_table,primary_keys,source_system_key_part,pid,hwm,start_time,tz_query)
        ###########################################################################################################

        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')

        #optimize
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1030')
        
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
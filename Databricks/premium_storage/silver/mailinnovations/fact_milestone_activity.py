# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0  GD000012355@ups.com - Kandregula Sagar - created fact_milestone_activity notebook for MailInnovations silver load
# MAGIC <br> s1.0 Sanjay Singh CW000006256
# MAGIC <br> Timezone --- Sourav
# MAGIC <br> v1.0 Null Zip code update -- Sourav 
# MAGIC <br> v1.1 Defect 124525 (SKIMS Data) fix  -- TCS 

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

dbutils.widgets.text("silver_fact_milestone_activity_override_hwm", "","")
dbutils.widgets.get("silver_fact_milestone_activity_override_hwm")
override_hwm = getArgument("silver_fact_milestone_activity_override_hwm").strip()
logger.debug("silver_fact_milestone_activity_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select SA.CREATION_MONTH_KEY FROM {mailinnovations_shipment_activities} SA WHERE SA.DL_UPDATE_TIMESTAMP >= '{hwm}'
               UNION 
               select SD.CREATION_MONTH_KEY FROM {mailinnovations_shipment_details} SD WHERE SD.DL_UPDATE_TIMESTAMP >= '{hwm}'
               UNION 
               select NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM')) AS STRING),'1900-01') AS CREATION_MONTH_KEY FROM {mailinnovations_order_details} OD WHERE OD.DL_UPDATE_TIMESTAMP >= '{hwm}'
            """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query ="""
        WITH CTE_ODS AS 
            (
                SELECT
                    DISTINCT SD.SOURCE_SYSTEM_KEY,
                    CAST(OD.ORDER_NUMBER AS STRING) AS UPS_ORDER_NUMBER,
                    CAST(
                    (
                        CONCAT(
                            OD.ORDER_NUMBER,
                            "|",
                            SA.ACTIVITY_SUBTYPE_DESCRIPTION,
                             "|",
                            SA.ACTIVITY_SUBTYPE
                        )
                    ) AS STRING
                    ) AS LOAD_TRACK_SDUK,
                    CAST(OD.ORDER_NUMBER AS STRING) AS SHIPMENT_SDUK,
                    CAST(OD.ORDER_NUMBER AS STRING) AS LOAD_ID,
                    CAST(OD.CUSTOMER_ACCOUNT_NUMBER AS STRING) AS CLIENT_SDUK,
                    --CAST(SD.TRANSPORTATION_MODE AS STRING) AS CARRIER_TYPE,
                    CAST(case when MEC.EventDataSource_Name = 'Post Office' THEN 'USPS' else UPPER(MEC.EventDataSource_Name) END AS STRING) AS CARRIER_TYPE,
                    CAST(SA.ACTIVITY_SUBTYPE AS STRING) AS ACTIVITY_CODE,
                    CAST(
                            concat
                            (
                                 case when NVL(SA.CITY, '') != '' then concat(NVL(SA.CITY, ''), ', ')  else '' end
                                ,case when NVL(SA.STATE_PROVINCE, '') != '' then concat(NVL(SA.STATE_PROVINCE, ''), ', ') else '' end
                                ,nvl(SA.COUNTRY, '')
                            )
                        AS STRING
                    ) AS ACTIVITY_NOTES,
                    CAST(SA.GMT_DATE_TIME AS TIMESTAMP) AS UTC_ACTIVITY_DATE,
                    SA.LATITUDE AS ACTIVITYSCANLATITUDE,
                    SA.LONGITUDE AS ACTIVITYSCANLONGITUDE,
                    CAST(NULL AS STRING) TRACKING_NUMBER,
                    CAST(SA.LOCAL_DATE_TIME AS TIMESTAMP) AS ACTIVITY_DATE,
                    CAST(NULL AS STRING) AS WAREHOUSE_SDUK,
                    CAST(NULL AS int) AS UPS_WMS_SOURCE_SYSTEM_KEY,
                    CAST(NULL AS STRING) AS UPS_WMS_ORDER_NUMBER,
                    CAST(SA.POD_SIGNATURE_TEXT AS STRING) AS PROOF_OF_DELIVERY_NAME,
                    CAST(OD.CUSTOMER_ACCOUNT_NUMBER AS STRING) AS CUSTOMER_ACCOUNT_SDUK,
                    CAST(SA.ACTUAL_DELIVERY_DATE_TIME AS TIMESTAMP) AS PROOF_OF_DELIVERY_DATE_TIME,
                    CAST(SA.ACTIVITY_SUBTYPE_DESCRIPTION AS STRING) AS ACTIVITY_DESCRIPTION,
                    NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM-dd')) AS STRING),'1900-01-01') AS CREATION_DATE_KEY,
                    NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM')) AS STRING),'1900-01-01') AS CREATION_MONTH_KEY
                    ,SA.POSTAL_CODE AS POSTAL_CODE
                    ,SA.CITY AS PICKUP_CITY --s1.0
                    ,SA.STATE_PROVINCE AS PICKUP_PROVINCE --s1.0
                    ,SA.COUNTRY AS PICKUP_COUNTRY --s1.0
                    ,SA.COUNTRY AS TZ_COUNTRY_CD
                    ,SA.POSTAL_CODE AS TZ_POSTAL_CD
                    ,ci.PUZip CI_ZIP --v1.1                    
                FROM {mailinnovations_shipment_activities} AS SA
                INNER JOIN {mailinnovations_shipment_details} AS SD ON SD.SHIPMENT_DETAILS_SDUK = SA.SHIPMENT_DETAILS_SDUK
                INNER JOIN {mailinnovations_order_details} AS OD ON OD.ORDER_DETAILS_SDUK = SD.ORDER_DETAILS_SDUK
                LEFT JOIN {mailinnovations_event_codes} mec on mec.CRD_Event_Code = sa.ACTIVITY_SUBTYPE
                LEFT JOIN {dim_customer} C ON C.CUSTOMER_ACCOUNT_SDUK = OD.CUSTOMER_ACCOUNT_NUMBER --v1.1
                LEFT JOIN {mailinnovations_customer_info} ci ON C.EXT_CUSTOMER_ACCOUNT_NUMBER = ci.CustomerID --v1.1               
                WHERE SA.TYPE IS NOT NULL
                AND (
                        SA.DL_UPDATE_TIMESTAMP >= '{hwm}' 
                        OR 
                        SD.DL_UPDATE_TIMESTAMP >= '{hwm}'
                    )
                AND CONCAT(SA.SHIPMENT_NUMBER, ' | ', SA.ACTIVITY_SUBTYPE) IS NOT NULL
                AND mec.Symphony_Milestone not in ('Exception','Internal')
            )
            select
                t2.ACTIVITY_CODE,
                t2.ACTIVITY_DESCRIPTION,
                t2.ACTIVITY_DATE,
                t2.ACTIVITY_NOTES,
                t2.CARRIER_TYPE,
                t2.CLIENT_SDUK,
                t2.CUSTOMER_ACCOUNT_SDUK,
                t2.DESTINATION_LOCATION_SDUK,
                t2.ITEM_SDUK,
                t2.LOAD_TRACK_SDUK,
                t2.LOGI_NEXT_FLAG,
                t2.ORIGIN_LOCATION_SDUK,
                t2.PROOF_OF_DELIVERY_LOCATION,
                t2.PROOF_OF_DELIVERY_NAME,
                t2.PROOF_OF_DELIVERY_DATE_TIME,
                t2.RANK,
                t2.SEGMENT_ID,
                t2.SERVICE_SDUK,
                t2.SOURCE_SYSTEM_KEY,
                t2.TIME_ZONE,
                t2.TRACKING_NUMBER,
                t2.UPS_ORDER_NUMBER,
                t2.VENDOR_NAME,
                t2.WAREHOUSE_SDUK,
                t2.CREATION_DATE_KEY,
                t2.CREATION_MONTH_KEY,
                t2.ACTIVITYSCANLATITUDE,
                t2.ACTIVITYSCANLONGITUDE,
                t2.is_deleted,
                t2.PICKUP_COUNTRY, --s1.0
                t2.PICKUP_CITY, --s1.0
                t2.PICKUP_PROVINCE --s1.0
                ,t2.TZ_OFFSET_ACTIVITY_DATE
                ,t2.UTC_ACTIVITY_DATE
                ,t2.TZ_COUNTRY_CD -- v1.0
                ,t2.TZ_POSTAL_CD -- v1.0
            from
            (
                select
                    t1.ACTIVITY_CODE,
                    t1.ACTIVITY_DESCRIPTION,
                    t1.ACTIVITY_DATE,
                    t1.ACTIVITY_NOTES,
                    t1.CARRIER_TYPE,
                    CAST(t1.CUSTOMER_ACCOUNT_SDUK AS STRING) AS CLIENT_SDUK,
                    t1.CUSTOMER_ACCOUNT_SDUK,
                    CAST(
                        CONCAT_WS(
                        ' | ',
                        nvl(SC2.name, ''),
                        nvl(SC2.type, ''),
                        nvl(SC2.POSTAL_CODE, '')
                        ) AS STRING
                    ) AS DESTINATION_LOCATION_SDUK,
                    CAST(NULL AS STRING) AS ITEM_SDUK,
                    t1.LOAD_TRACK_SDUK,
                    CAST(NULL AS STRING) AS LOGI_NEXT_FLAG,
                    CAST(
                        CONCAT_WS(
                        ' | ',
                        nvl(SC1.name, ''),
                        nvl(SC1.type, ''),
                        nvl(SC1.POSTAL_CODE, '')
                        ) AS STRING
                    ) AS ORIGIN_LOCATION_SDUK,
                    CAST(NULL AS STRING) AS PROOF_OF_DELIVERY_LOCATION,
                    t1.PROOF_OF_DELIVERY_NAME,
                    t1.PROOF_OF_DELIVERY_DATE_TIME,
                    CAST(NULL AS int) AS SEGMENT_ID,
                    CAST(NULL AS STRING) AS SERVICE_SDUK,
                    t1.SOURCE_SYSTEM_KEY,
                    CAST(NULL AS STRING) AS TIME_ZONE,
                    t1.TRACKING_NUMBER,
                    t1.UPS_ORDER_NUMBER,
                    CAST(NULL AS STRING) AS VENDOR_NAME,
                    t1.WAREHOUSE_SDUK,
                    t1.CREATION_DATE_KEY,
                    t1.CREATION_MONTH_KEY,
                    t1.ACTIVITYSCANLATITUDE,
                    t1.ACTIVITYSCANLONGITUDE,
                    CAST(0 AS INT) AS is_deleted,
                    row_number() OVER (PARTITION BY t1.LOAD_TRACK_SDUK, t1.ACTIVITY_CODE ORDER BY t1.ACTIVITY_DATE DESC) as RANK,
                    t1.PICKUP_CITY, --s1.0
                    t1.PICKUP_PROVINCE, --s1.0
                    t1.PICKUP_COUNTRY, --s1.0
                    TRY_CAST (
                        CASE WHEN t1.ACTIVITY_DATE IS NOT NULL
                                THEN 
                                   
                                CASE WHEN ST.STATE_CD IS NOT NULL
                                        THEN
                                            NVL2(dst_TTD.DST_START_DT,NVL(ST.DST_OFFSET,0),NVL(ST.NORMAL_OFFSET,0))
                                        ELSE
                                            CASE WHEN ct_LTDShipTo.CITY_NM IS NOT NULL
                                                    THEN
                                                    NVL2(dst_TTD.DST_START_DT,NVL(ct_LTDShipTo.DST_OFFSET,0),NVL(ct_LTDShipTo.NORMAL_OFFSET,0))
                                                    ELSE
                                                        CASE WHEN ZT.postal_cd_tz IS NOT NULL
                                                                THEN
                                                                    NVL2(dst_TTD.DST_START_DT,NVL(ZT.DST_OFFSET,0),NVL(ZT.NORMAL_OFFSET,0))
                                                                ELSE
                                                                    CASE WHEN zt_ci.postal_cd_tz IS NOT NULL --v1.1
                                                                         THEN
                                                                              NVL2(dst_TTD.DST_START_DT,NVL(zt_ci.DST_OFFSET,0)
                                                                              ,NVL(zt_ci.NORMAL_OFFSET,0))
                                                                          ELSE                                                        
                                                                              NULL
                                                                    END		                                                                
                                                        END
                                                END
                                    END
                                ELSE NULL END
                                as decimal(4,2)) TZ_OFFSET_ACTIVITY_DATE  -- Timezone  -- Timezone
                    ,TRY_CAST (CONCAT(t1.ACTIVITY_DATE,' '
              ,CASE WHEN ST.STATE_CD IS NOT NULL
                                THEN
                                    NVL2(dst_TTD.DST_START_DT,NVL(ST.DST_OFFSET_STR,'+00:00'),NVL(ST.NORMAL_OFFSET_STR,'+00:00'))
                                ELSE
                                    CASE WHEN ct_LTDShipTo.CITY_NM IS NOT NULL
                                            THEN
                                              NVL2(dst_TTD.DST_START_DT,NVL(ct_LTDShipTo.DST_OFFSET_STR,'+00:00'),NVL(ct_LTDShipTo.NORMAL_OFFSET_STR,'+00:00'))
                                            ELSE
                                                CASE WHEN ZT.postal_cd_tz IS NOT NULL
                                                        THEN
                                                            NVL2(dst_TTD.DST_START_DT,NVL(ZT.DST_OFFSET_STR,'+00:00'),NVL(ZT.NORMAL_OFFSET_STR,'+00:00'))
                                                        ELSE
                                                            CASE WHEN zt_ci.postal_cd_tz IS NOT NULL --v1.1
                                                                 THEN
                                                                      NVL2(dst_TTD.DST_START_DT,NVL(zt_ci.DST_OFFSET_STR,'+00:00')
                                                                            ,NVL(zt_ci.NORMAL_OFFSET_STR,'+00:00'))
                                                                  ELSE                                                        
                                                                      NULL
                                                            END	                                                            
                                                END
                                        END
                            END) as timestamp) AS UTC_ACTIVITY_DATE  --Timezone
                            ,t1.TZ_COUNTRY_CD -- v1.0
                            ,t1.TZ_POSTAL_CD -- v1.0
                FROM
                CTE_ODS as t1
                LEFT JOIN 
                (
                    SELECT
                        SHIPMENT_NUMBER,
                        NAME,
                        TYPE,
                        POSTAL_CODE,
                        SHIPMENT_CONTACTS_SDUK
                    FROM {mailinnovations_shipment_contacts}
                    WHERE TYPE = 'Shipper'
                ) SC1 ON SC1.SHIPMENT_NUMBER = t1.UPS_ORDER_NUMBER
                LEFT JOIN  {state_timezone}  ST  -- Timezone
                    ON ST.Country_CD = CASE WHEN NVL(t1.PICKUP_COUNTRY,'') = '' THEN 'US' ELSE t1.PICKUP_COUNTRY END 
                        AND ST.State_CD = upper(t1.PICKUP_PROVINCE)  -- Timezone
                LEFT JOIN {city_timezone} ct_LTDShipTo
                ON ct_LTDShipTo.CITY_NM = upper(t1.PICKUP_CITY)
                AND ct_LTDShipTo.STATE_CD = upper(t1.PICKUP_PROVINCE)
                AND ct_LTDShipTo.COUNTRY_CD = CASE WHEN NVL(t1.PICKUP_COUNTRY,'') = '' THEN 'US' ELSE t1.PICKUP_COUNTRY END
                LEFT JOIN {postal_code_timezone} zt  -- Timezone
                        ON zt.POSTAL_CD = t1.POSTAL_CODE   -- Timezone
                        AND zt.COUNTRY_CD = CASE WHEN NVL(t1.PICKUP_COUNTRY,'') = '' THEN 'US' ELSE t1.PICKUP_COUNTRY END
                LEFT JOIN {postal_code_timezone} zt_ci --v1.1 
                        ON zt_ci.POSTAL_CD=t1.CI_ZIP
                       AND zt_ci.COUNTRY_CD = CASE WHEN NVL(t1.PICKUP_COUNTRY,'') = '' THEN 'US' ELSE t1.PICKUP_COUNTRY END                         
                LEFT JOIN {day_light_saving_dates} dst_TTD  -- Timezone
                        ON dst_TTD.COUNTRY_CD = CASE WHEN NVL(t1.PICKUP_COUNTRY,'') = '' THEN 'US' ELSE t1.PICKUP_COUNTRY END
                        AND dst_TTD.YEAR = YEAR(t1.ACTIVITY_DATE)  -- Timezone
                        AND t1.ACTIVITY_DATE BETWEEN dst_TTD.DST_START_DT AND dst_TTD.DST_END_DT  -- Timezone
                LEFT JOIN 
                (
                    SELECT
                        SHIPMENT_NUMBER,
                        NAME,
                        TYPE,
                        POSTAL_CODE,
                        SHIPMENT_CONTACTS_SDUK
                    FROM {mailinnovations_shipment_contacts}
                    WHERE TYPE = 'Consignee'
                ) SC2 ON SC2.SHIPMENT_NUMBER = t1.UPS_ORDER_NUMBER
            ) t2
            WHERE t2.RANK = 1
        """.format(**source_tables, hwm=hwm)
    logger.info("query : " + query)
    return query

# COMMAND ----------

def get_updated_tz_info(hwm):
  query = (""" 
    SELECT 
    t.SOURCE_SYSTEM_KEY,
    t.LOAD_TRACK_SDUK,
    TRY_CAST(CONCAT(CAST(t.ACTIVITY_DATE AS STRING), ' ',
          NVL2(dst_TTD.DST_START_DT,NVL(pct.DST_OFFSET_STR,'+00:00'),NVL(pct.NORMAL_OFFSET_STR,'+00:00'))) AS TIMESTAMP) AS UTC_ACTIVITY_DATE,
        try_cast(NVL2(dst_TTD.DST_START_DT,NVL(pct.DST_OFFSET,0),NVL(pct.NORMAL_OFFSET,0)) as decimal(4,2)) 
       AS TZ_OFFSET_ACTIVITY_DATE 
      FROM {fact_milestone_activity} t 
      JOIN {postal_code_timezone} pct 
        ON pct.POSTAL_CD = t.TZ_POSTAL_CD AND pct.COUNTRY_CD = CASE WHEN NVL(t.TZ_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_COUNTRY_CD END
      LEFT JOIN {day_light_saving_dates} dst_TTD  
        ON dst_TTD.COUNTRY_CD = CASE WHEN NVL(t.TZ_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_COUNTRY_CD END AND dst_TTD.YEAR = YEAR(t.ACTIVITY_DATE) 
        AND t.ACTIVITY_DATE BETWEEN dst_TTD.DST_START_DT AND dst_TTD.DST_END_DT 
        WHERE 
        t.SOURCE_SYSTEM_KEY = 1030 AND t.ACTIVITY_DATE IS NOT NULL AND T.UTC_ACTIVITY_DATE IS NULL AND pct.dl_insert_timestamp >= '{hwm}' and pct.created_by = 'Google_API' 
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
    new_postal_cd_count_df = spark.sql(f"""select count(1) from sc360_uat.sc360_metadata.postal_code_timezone WHERE dl_insert_timestamp > '{hwm_pct}' and created_by = 'Google_API'""")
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

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema = silver_db
    table_name = 'fact_milestone_activity'
    target_table = f'{schema}.{table_name}'
    source = 'MAILINNOVATIONS'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'mailinnovations_fact_milestone_activity' ####Notebook name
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
        part_df = spark.sql(get_query_part(hwm,days_back))
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')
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
        
        # SCD1 primary keys
        primary_keys = ['SOURCE_SYSTEM_KEY','LOAD_TRACK_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1030 and '
        partition_keys_value_string = '' #New partition created for smallpack with blank value
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ###################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
        
        
        ########################### SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                
        ### Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)

        ############################ NULL TIMEZONE processing #####################################################
        tz_query = get_updated_tz_info(hwm)
        perform_tz_reprocessing(target_table,primary_keys,source_system_key_part,pid,hwm,start_time,tz_query)
        ###########################################################################################################
       
        ### Audit success
        audit_result['status'] = 'success'
        logger.info('Process finished successfully.')
        
        #optimize
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1030')
        
    except Exception as e:
        ### Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)

# COMMAND ----------

main()
# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC <br> T1.1 : SOFTON DOM Changes -- Dipen Shah (GW000004439)
# MAGIC <br>version c10.0 :CR_1026 MGATE Dechra changes for Transportation only customer with MGATE Multileg loads for Cross border shipping service in Europe.
# MAGIC <br> T1.2 restricting data for not to process splus - Ruby
# MAGIC <br> T1.3 added client sduk for soften postsales - Ruby
# MAGIC <br> C1.4 added Coyote Changes - Mani
# MAGIC <br> CH1.0 : Removed fourkites temperature filter - Sanjeev (CW000004049)
# MAGIC <br> T1.4: Timezone Changes  -- Sourav
# MAGIC <br> CH1.1 : Modified get_query_part query, added partition key parameter in Merge operation and part_key parameter in fact_order_summary cte and removed dechra union queries to stop processing 1022 records- Vismay (CW000003986)
# MAGIC <br> CH1.2 : Added SourceName column for temperarutre excursion - Meena (CW000004217)
# MAGIC <br> T1.5: removing the slowline code and adding the TZ offset to the TZ_OFFSET_TemperatureDateTime and TZ_OFFSET_COMPLETE_DATE -- Manikanta(cw000003356)
# MAGIC <br> T1.6 : Softeon EU shipment consolidation
# MAGIC <br> C1.5 New HWM Logic changes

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

dbutils.widgets.text("summary_transportation_callcheck_override_hwm", "","")
dbutils.widgets.get("summary_transportation_callcheck_override_hwm")
override_hwm = getArgument("summary_transportation_callcheck_override_hwm").strip()
logger.debug("summary_transportation_callcheck_override_hwm: " + override_hwm)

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

##hwm changes added C1.5 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added C1.5 --end

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
CREATE OR replace TEMP VIEW delta AS
    select UPS_ORDER_NUMBER, SOURCE_SYSTEM_KEY,
            client_sduk --T1.3
            from {fact_order} 
            where dl_update_timestamp>='{hwm}'
             and Source_System_key in {source_system_key} --Added as part of C1.4
             AND onboarded_customer_flag = 1 
            --and SOURCE_SYSTEM_KEY = 1011  --commented as part of C1.4
        union 
          select CASE  WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                            THEN FTTR.UPS_WMS_SOURCE_SYSTEM_KEY
                        ELSE FTTR.SOURCE_SYSTEM_KEY
                        END AS SOURCE_SYSTEM_KEY
               ,CASE  WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                            THEN FTTR.UPS_WMS_ORDER_NUMBER
                        ELSE FTTR.UPS_ORDER_NUMBER
                        END AS UPS_ORDER_NUMBER
                ,client_sduk --T1.3
          from {fact_transportation} FTTR
          where  dl_update_timestamp>='{hwm}'
            and Source_System_key in {source_system_key} --Added as part of C1.4
          --and SOURCE_SYSTEM_KEY = 1011 --commented as part of C1.4
       union
         select UPS_ORDER_NUMBER, SOURCE_SYSTEM_KEY, 
         client_sduk  --T1.3
         from {fact_transportation_callcheck} -- T1.5
         where dl_update_timestamp>='{hwm}' and SOURCE_SYSTEM_KEY in(1011,1025)

/*T1.5 started--
      #   --Added as part of C1.4 --start
      #  union
      #    select UPS_ORDER_NUMBER, SOURCE_SYSTEM_KEY, 
      #    client_sduk  
      #    from {fact_transportation_callcheck}
      #    where dl_update_timestamp>='{hwm}' and SOURCE_SYSTEM_KEY = 1025
      #  -- C1.4 --end
--- T1.5 End */
 """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 0,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
         ------CH1.1 Start-------
         --select ups_order_number  from silver.fact_transportation_callcheck   where dl_update_timestamp>'{hwm}' and --SOURCE_SYSTEM_KEY = 1011
        --union 
        --select ups_order_number  from {fact_transportation_callcheck}   -- Added as part of C1.4
        --where dl_update_timestamp>'{hwm}' and SOURCE_SYSTEM_KEY = 1025  -- Added as part of C1.4
    /* T1.5 starts----
        # select distinct source_system_key as SourceSystemKey,Source_system_key from sc360_silver.fact_transportation_callcheck where dl_update_timestamp>'{hwm}' and SOURCE_SYSTEM_KEY = 1011 
        # union 
        ------- T1.5 ends*/
        select distinct source_system_key as SourceSystemKey,Source_system_key from {fact_transportation_callcheck}
        where dl_update_timestamp>'{hwm}' and SOURCE_SYSTEM_KEY in(1011,1025)
        ------CH1.1 End-------
 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Cosmos query
def get_query(hwm,days_back,part_key,source_system_key ):
    logger.debug("hwm: " + str(hwm))
    query =("""
    WITH fact_order_summary
    as ( SELECT 
        FTO.UPS_ORDER_NUMBER,
        FTO.cust_GLD_ACCOUNT_MAPPED_KEY,            
        FTO.cust_DP_SERVICELINE_KEY,
        --FTO.DP_ORGENTITY_KEY,
        --FTO.FacilityId,             
        FTO.SOURCE_SYSTEM_KEY,             
        FTO.SOURCE_SYSTEM_NAME,               
        FTTR.UPS_ORDER_NUMBER AS UPS_TRANSPORT_ORDER_NUMBER, 
        FTTR.SOURCE_SYSTEM_KEY AS UPS_TRANSPORT_SOURCE_SYSTEM_KEY,
        FTO.TRANSACTION_TYPE_ID AS TransactionTypeId,
        FTO.IS_MANAGED,
        FTO.IS_INBOUND,
        concat(FTO.source_system_key,'||',FTO.order_sduk) as ORDER_SDUK,
        concat(NVL(FTTRC.SOURCE_SYSTEM_KEY,FTTR.SOURCE_SYSTEM_KEY),'||',NVL(FTTRC.TRANSPORTATION_SDUK,FTTR.TRANSPORTATION_SDUK)) as TRANSPORTATION_SDUK, --T1.6
        FTO.CLIENT_SDUK --T1.3
    FROM {fact_order} FTO
    INNER JOIN delta d on FTO.{part_key} (d.ups_order_number= FTO.UPS_ORDER_NUMBER AND d.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY) --CH1.1
    LEFT JOIN {fact_transportation} FTTR  ON (
        CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FTO.SOURCE_SYSTEM_KEY)  ELSE FTTR.SOURCE_SYSTEM_KEY END = FTO.SOURCE_SYSTEM_KEY  --- CR_1026 Correcting 'TRANS ONLY'
        AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = FTO.UPS_ORDER_NUMBER) --- CR_1026 Correcting 'TRANS ONLY'
    --T1.6 start
	LEFT JOIN {fact_transportation} FTTRC ON (FTTRC.SOURCE_SYSTEM_KEY = 1011
		 AND FTTRC.CNSLDTD_SHIPMENT_FLAG = 'TRUE'
  		 AND FTTRC.UPS_WMS_ORDER_NUMBER = FTO.PICKUP_NO
		 AND FTO.SOURCE_SYSTEM_KEY = 1016 
         AND length(FTO.PICKUP_NO) > 1
    )
    --T1.6 end          
    where FTO.onboarded_customer_flag = 1
    and FTO.SOURCE_SYSTEM_KEY in {source_system_key}  ) -- T1.2
    ----CH1.0----
    --,fact_transporation_callcheck_tv 
    --   as 
    --   ( select * from  ( 
    --   select FTC.*,case when FTC.SOURCE_SYSTEM_KEY=1011 and upper(FTC.SourceName) ="FOURKITES"  and (regexp_extract(FTC.STATUSDETAIL,'[Tt][Ee][Mm][Pp]\\\\s+([0-9]+\.?[0-9]*)\\\\s+[Cc]',1) >12.0 or FTC.TemperatureC>12.0)  then 0
    --    else 1 end as fourkites_filter 
    --    from silver.fact_transportation_callcheck FTC  
    --    where FTC.dl_update_timestamp>'{hwm}'    ) 
    --   where fourkites_filter = 1)
    ----CH1.0----
    ,initial_temp_check as (
       /* T1.5 sters
        # SELECT CC.UPS_ORDER_NUMBER, CC.SOURCE_SYSTEM_KEY,  MAX(CC.COMPLETE_DATE) AS COMPLETE_DATE
        # FROM sc360_silver.fact_transportation_callcheck CC ----CH1.0----
        # INNER JOIN delta d on (d.ups_order_number= CC.UPS_ORDER_NUMBER AND d.SOURCE_SYSTEM_KEY = CC.SOURCE_SYSTEM_KEY)
        # WHERE CC.STATUSDETAILTYPE = 'TemperatureTracking'
        # GROUP BY CC.UPS_ORDER_NUMBER,  CC.SOURCE_SYSTEM_KEY
        
        # --Added as part of C1.4 --start
        # union
        -- T1.5 ended */
        SELECT CC.UPS_ORDER_NUMBER, CC.SOURCE_SYSTEM_KEY,  MAX(CC.COMPLETE_DATE) AS COMPLETE_DATE
        FROM {fact_transportation_callcheck} CC
        INNER JOIN delta d on (d.ups_order_number= CC.UPS_ORDER_NUMBER AND d.SOURCE_SYSTEM_KEY = CC.SOURCE_SYSTEM_KEY)
        WHERE CC.STATUSDETAILTYPE = 'TemperatureTracking' and CC.SOURCE_SYSTEM_KEY in (1011,1025)
        GROUP BY CC.UPS_ORDER_NUMBER,  CC.SOURCE_SYSTEM_KEY
        -- C1.4 --end
        )
    ,temp_call_check as (
        /* T1.5 starts
      #  SELECT CC.UPS_ORDER_NUMBER,  CC.COMPLETE_DATE, CC.SOURCE_SYSTEM_KEY, CC.STATUSDETAIL, 'Y' AS IS_LATEST_TEMPERATURE
      #  FROM sc360_silver.fact_transportation_callcheck  CC ----CH1.0----
      #  INNER JOIN initial_temp_check CTE 
      #  ON CTE.COMPLETE_DATE = CC.COMPLETE_DATE AND  CTE.UPS_ORDER_NUMBER = CC.UPS_ORDER_NUMBER AND  CTE.SOURCE_SYSTEM_KEY = CC.SOURCE_SYSTEM_KEY
      #  WHERE CC.STATUSDETAILTYPE = 'TemperatureTracking' 
        
      #  --Added as part of C1.4 --start
      #  union
        T1.5 ended    */
        SELECT CC.UPS_ORDER_NUMBER,  CC.COMPLETE_DATE, CC.SOURCE_SYSTEM_KEY, CC.STATUSDETAIL, 'Y' AS IS_LATEST_TEMPERATURE
        FROM {fact_transportation_callcheck}  CC
        INNER JOIN initial_temp_check CTE 
        ON CTE.COMPLETE_DATE = CC.COMPLETE_DATE AND  CTE.UPS_ORDER_NUMBER = CC.UPS_ORDER_NUMBER AND  CTE.SOURCE_SYSTEM_KEY = CC.SOURCE_SYSTEM_KEY
        WHERE CC.STATUSDETAILTYPE = 'TemperatureTracking' and CC.SOURCE_SYSTEM_KEY in (1011,1025) 
        -- C1.4 --end
        )
/* -- T1.5 start--------
    # select * from (
    #  SELECT  distinct  md5(concat_ws(',', FTO.SOURCE_SYSTEM_KEY, FTO.UPS_ORDER_NUMBER, FTC.CALLCHECK_SDUK)) AS id,
    #     FTC.UPS_ORDER_NUMBER as UPSOrderNumber,
    #     FTC.SOURCE_SYSTEM_KEY as SourceSystemKey,
    #     FTO.cust_GLD_ACCOUNT_MAPPED_KEY as AccountId,
    #     FTO.cust_DP_SERVICELINE_KEY as DP_SERVICELINE_KEY,
    #     FTO.UPS_TRANSPORT_ORDER_NUMBER as UPSTransportShipmentNumber,
    #     FTC.STATUSDETAIL as TemperatureValue,
    #     FTC.CITY as TemperatureCity,
    #     FTC.STATEPROVINCE as TemperatureState,
    #     FTC.COUNTRYCODE as TemperatureCountry,
    #     date_format(FTC.COMPLETE_DATE,'yyyy-MM-dd HH:mm:ss.SSS') AS TemperatureDateTime, 
    #     NULL AS TZ_OFFSET_TemperatureDateTime,  -- Timezone
    #     NULL AS UTC_TemperatureDateTime,  -- Timezone
    #     CASE WHEN NVL(TMP.IS_LATEST_TEMPERATURE,'')='' THEN 'N' ELSE TMP.IS_LATEST_TEMPERATURE END AS Is_Latest_Temperature
    #     ,FTC.Latitude
    #     ,FTC.Longitude
    #     ,FTC.DeviceTagId
    #     ,FTC.LocationMethod
    #     ,FTC.IsMotionDetected
    #     ,FTC.Pressure
    #     ,FTC.IsButtonPushed
    #     ,FTC.TemperatureC as TemperatureInCelsius
    #     ,FTC.TemperatureF as TemperatureInFahrenheit
    #     ,FTC.BatteryPercent
    #     ,FTC.Humidity
    #     ,FTC.Light
    #     ,FTC.IsShockExceeded
    #     ,FTO.is_inbound
    #     ,0 as is_deleted
    #     ,FTC.STATUSDETAILTYPE
    #     ,FTC.IS_TEMPERATURE
    #     ,FTC.COMPLETE_DATE
    #     ,NULL AS TZ_OFFSET_COMPLETE_DATE   -- T1.4
    #     ,NULL AS UTC_COMPLETE_DATE   -- T1.4
    #     ,FTO.CLIENT_SDUK --T1.3
    #     ,FTC.ACTIVITYTYPE  -- Added as part of C1.4
    #     ,FTC.SourceName ---- Added as part of CH1.2
    #     FROM fact_order_summary FTO
    #     INNER JOIN silver.fact_transportation_callcheck  FTC ----CH1.0----
    #          ON FTC.IS_TEMPERATURE='Y' AND FTC.STATUSDETAILTYPE='TemperatureTracking'
    #          AND CASE WHEN IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = FTC.UPS_ORDER_NUMBER 
    #          AND CASE WHEN IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = FTC.SOURCE_SYSTEM_KEY
    #     LEFT JOIN temp_call_check TMP
    #         ON CASE WHEN IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = TMP.UPS_ORDER_NUMBER				
    #          AND CASE WHEN IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = TMP.SOURCE_SYSTEM_KEY	
    #          AND FTC.COMPLETE_DATE = TMP.COMPLETE_DATE

    # -- Added as part of C1.4 --start
    #  UNION  
    #    
      ---- T1.5 end--------    */
     SELECT  distinct  md5(concat_ws(',', FTO.SOURCE_SYSTEM_KEY, FTO.UPS_ORDER_NUMBER, FTC.CALLCHECK_SDUK)) AS id,
        FTC.UPS_ORDER_NUMBER as UPSOrderNumber,
        FTC.SOURCE_SYSTEM_KEY as SourceSystemKey,
        FTO.cust_GLD_ACCOUNT_MAPPED_KEY as AccountId,
        FTO.cust_DP_SERVICELINE_KEY as DP_SERVICELINE_KEY,
        FTO.UPS_TRANSPORT_ORDER_NUMBER as UPSTransportShipmentNumber,
        FTC.STATUSDETAIL as TemperatureValue,
        FTC.CITY as TemperatureCity,
        FTC.STATEPROVINCE as TemperatureState,
        FTC.COUNTRYCODE as TemperatureCountry,
        date_format(FTC.COMPLETE_DATE,'yyyy-MM-dd HH:mm:ss.SSS') AS TemperatureDateTime, 
        -- FTC.TZ_OFFSET_COMPLETE_DATE AS TZ_OFFSET_TemperatureDateTime,  -- T1.4
         nvl(try_cast(substr(right(FTC.TZ_OFFSET_COMPLETE_DATE,6),0,3) as int) + try_cast(substr(right(FTC.TZ_OFFSET_COMPLETE_DATE,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_TemperatureDateTime, -- T1.5
        date_format(FTC.UTC_COMPLETE_DATE,'yyyy-MM-dd HH:mm:ss.SSS') AS UTC_TemperatureDateTime, -- T1.4
        CASE WHEN NVL(TMP.IS_LATEST_TEMPERATURE,'')='' THEN 'N' ELSE TMP.IS_LATEST_TEMPERATURE END AS Is_Latest_Temperature
        ,FTC.Latitude
        ,FTC.Longitude
        ,FTC.DeviceTagId
        ,FTC.LocationMethod
        ,FTC.IsMotionDetected
        ,FTC.Pressure
        ,FTC.IsButtonPushed
        ,FTC.TemperatureC as TemperatureInCelsius
        ,FTC.TemperatureF as TemperatureInFahrenheit
        ,FTC.BatteryPercent
        ,FTC.Humidity
        ,FTC.Light
        ,FTC.IsShockExceeded
        ,FTO.is_inbound
        ,0 as is_deleted
        ,FTC.STATUSDETAILTYPE
        ,FTC.IS_TEMPERATURE
        ,FTC.COMPLETE_DATE
        --,FTC.TZ_OFFSET_COMPLETE_DATE  -- T1.4
        ,nvl(try_cast(substr(right(FTC.TZ_OFFSET_COMPLETE_DATE,6),0,3) as int) + try_cast(substr(right(FTC.TZ_OFFSET_COMPLETE_DATE,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_COMPLETE_DATE -- T1.5
        ,FTC.UTC_COMPLETE_DATE  -- T1.4
        ,FTO.CLIENT_SDUK 
        ,FTC.ACTIVITYTYPE  
        ,FTC.SourceName ---- Added as part of CH1.2
        FROM fact_order_summary FTO
        INNER JOIN {fact_transportation_callcheck}  FTC
             ON CASE WHEN IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = FTC.UPS_ORDER_NUMBER 
             AND CASE WHEN IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = FTC.SOURCE_SYSTEM_KEY
        LEFT JOIN temp_call_check TMP
            ON CASE WHEN IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = TMP.UPS_ORDER_NUMBER				
             AND CASE WHEN IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = TMP.SOURCE_SYSTEM_KEY	
             AND FTC.COMPLETE_DATE = TMP.COMPLETE_DATE

        -- C1.4 end  
       -- ) -- T1.5
        --WHERE fourkites_filter = 1
        
    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'digital_summary_transportation_callcheck'
    target_table = f'{schema}.{table_name}'
    source = f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_transportation_callcheck' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        ##hwm changes added c1.5  -- start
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
        ##hwm changes added c1.5  -- end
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
        part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
        part_df.cache()
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions=partition_key_string(part_df,'["Source_system_key"]') #CH1.1
        unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]') #CH1.1
        part_key = unique_partitions.replace('t.','') #CH1.1
        logger.info(f'part_key: {part_key}')

          
        ##################################################################################################
        
        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)
        
        logger.info('Reading source data ...')
        src_df = spark.sql(source_query)
        # logger.info('source data count... ' + str(src_df.count()))
        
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
        partition_keys_value_string = unique_partitions_target #CH1.1
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')
        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        #Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid,30)
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
        #purge_clause = f"SummaryDateTimeReceived < current_date-({days_back}+10)"
        #audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)
                      
        logger.info('Process finished successfully.')
        
        #optimize
        optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")

        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added updating is_processed flag c1.5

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
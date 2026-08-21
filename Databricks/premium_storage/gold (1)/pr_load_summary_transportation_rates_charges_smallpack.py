# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC <br> c0.1 - Created gold transportation rates charges notebook for Smallpack shipments to orchestrate DBT Financial Data Nihanth(cw000003111@ups.com), Supriyo(GD000002596@ups.com)
# MAGIC <br> c0.2 - Updated delta logic for fact_billing-Nihanth(CW000003111@ups.com)

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "/Workspace/svs-main/ups-scs-sail/Databricks/sc360_uc/includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "/Workspace/svs-main/ups-scs-sail/Databricks/sc360_uc/includes/common_udfs"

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

dbutils.widgets.text("summary_transportation_rates_charges_override_hwm", "","")
dbutils.widgets.get("summary_transportation_rates_charges_override_hwm")
override_hwm = getArgument("summary_transportation_rates_charges_override_hwm").strip()
logger.debug("summary_transportation_rates_charges_override_hwm: " + override_hwm)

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

dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)

dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
    CREATE OR replace TEMP VIEW delta AS
        select UPS_ORDER_NUMBER,SOURCE_SYSTEM_KEY,CLIENT_SDUK
        from {fact_order} 
        where dl_update_timestamp >= '{hwm}'
        AND onboarded_customer_flag = 1
        and SOURCE_SYSTEM_KEY in {source_system_key}
        
        union 
        
        --c0.2 starts--

        select FTB.UPS_ORDER_NUMBER, FTO.SOURCE_SYSTEM_KEY,FTB.CLIENT_SDUK
        from {fact_order} FTO
        inner join {fact_billing} FTB on FTO.UPS_ORDER_NUMBER = FTB.UPS_ORDER_NUMBER
        AND FTB.CLIENT_SDUK = FTO.CLIENT_SDUK
        and FTB.UPS_ORDER_NUMBER LIKE '1Z%'
        where FTB.dl_update_timestamp >='{hwm}'
        AND onboarded_customer_flag = 1
        AND FTO.SOURCE_SYSTEM_KEY in {source_system_key}

        --c0.2 ends--
 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key= source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 0,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    select distinct 
      FTO.source_system_key as SourceSystemKey, 
      FTO.Source_system_key 
    from {fact_order} FTO
    inner join delta d 
    on FTO.CLIENT_SDUK = d.CLIENT_SDUK 
    and FTO.ups_order_Number = d.ups_order_Number 
    where 
    (FTO.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' 
    then current_date else date('{hwm}') end - {days_back} 
    and case when date('{hwm}') = '1900-01-01' then current_date else date('{hwm}') end + {days_back}) 
    AND FTO.SOURCE_SYSTEM_KEY in {source_system_key}
     """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Soft Delete query
def soft_delete_query(source_system_key):
    query=("""
    MERGE INTO {digital_summary_transportation_rates_charges} AS tgt
    USING src_data AS src
      ON src.upsordernumber = tgt.upsordernumber 
      AND src.sourcesystemkey = tgt.sourcesystemkey 
      AND src.client_sduk = tgt.client_sduk 
      AND src.id <> tgt.id
      AND tgt.sourcesystemkey IN {source_system_key}
      AND tgt.is_deleted=0
    WHEN MATCHED THEN 
      UPDATE SET 
        tgt.is_Deleted = 1,
        tgt.dl_update_timestamp = current_timestamp(),
        tgt.dl_hash = '-1'
    """).format(**source_tables,source_system_key=source_system_key)
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
        with fact_order_cte as (
      select
        FTO.UPS_ORDER_NUMBER,
        FTO.cust_GLD_ACCOUNT_MAPPED_KEY,
        FTO.cust_DP_SERVICELINE_KEY,
        FTO.SOURCE_SYSTEM_KEY,
        FTO.SOURCE_SYSTEM_NAME,
        FTO.IS_INBOUND,
        FTO.IS_DELETED,
        FTO.CLIENT_SDUK,
        FTO.IS_MANAGED,
        FTO.ORDER_PLACED_DATE,
        'N' AS IS_MANAGED_SMALLPACK
      FROM
        {fact_order} FTO
          INNER JOIN delta FTV
            on FTO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER
            and FTV.SOURCE_SYSTEM_KEY = FTO.SOURCE_SYSTEM_KEY
            and FTV.CLIENT_SDUK = FTO.CLIENT_SDUK
      WHERE
        FTO.SOURCE_SYSTEM_KEY in {source_system_key}
        AND NOT EXISTS (
          SELECT
            1
          FROM
            {fact_order} o
              INNER JOIN {fact_shipment} f
                ON o.UPS_ORDER_NUMBER = f.UPS_ORDER_NUMBER
                AND o.CLIENT_SDUK = f.CLIENT_SDUK
          WHERE
            o.SOURCE_SYSTEM_KEY <> 1024
            AND f.TRACKING_NUMBER LIKE '1Z%'
            AND o.is_managed = 1
            AND f.TRACKING_NUMBER = FTO.UPS_ORDER_NUMBER
        )
        AND FTO.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' then current_date else 
        date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  
        date('{hwm}') end + {days_back}
    ),
    rates_charges as (
      select
        RC.UPS_ORDER_NUMBER,
        RC.LED_UPS_ORDER_NUMBER,
        RC.IS_MULTI_PART_SHIPMENT,
        RC.SOURCE_SYSTEM_KEY,
        RC.ZONE_NUMBER,
        RC.CHARGE_type,
        RC.CHARGE_DESC,
        RC.NET_CHARGE,
        RC.GROSS_CHARGE,
        RC.DISCOUNT,
        RC.DISCOUNT_PERCENT,
        RC.CURRENCY_CODE,
        RC.INVOICE_Date,
        RC.BILLED_WEIGHT_KG,
        RC.BILLED_WEIGHT_LB,
        RC.BILLED_WEIGHT_UOM,
        RC.BILLED_WEIGHT_TYPE,
        RC.PAYMENT_MODE,
        RC.CLIENT_SDUK
      FROM
        fact_order_cte FTO
          INNER JOIN {fact_billing} RC
            ON RC.UPS_ORDER_NUMBER = FTO.UPS_ORDER_NUMBER
            AND RC.CLIENT_SDUK = FTO.CLIENT_SDUK
            and RC.UPS_ORDER_NUMBER LIKE '1Z%'
    ),
    costbreak as (
      select
        UPS_ORDER_NUMBER,
        SOURCE_SYSTEM_KEY,
        sum(totalCustomerCharge) as totalCustomerCharge,
        max(totalCustomerChargeCurrency) as totalCustomerChargeCurrency,
        collect_list(val) AS CostBreakdown
      from
        (
          select
            UPS_ORDER_NUMBER,
            named_struct(
              'CostBreakdownType',CHARGE_DESC,
              'CurrencyCode',CURRENCY_CODE,
              'GROSSCHARGE',NVL(sum(try_cast(GROSS_CHARGE as decimal(10, 2))), 0.00),
              'DISCOUNT',NVL(sum(try_cast(DISCOUNT as decimal(10, 2))), 0.00),
              'DISCOUNT_PERCENT',NVL(round(
                  try_divide(
                    sum(try_cast(DISCOUNT as decimal(10, 2))),
                    sum(try_cast(GROSS_CHARGE as decimal(10, 2))))* 100,2),0.00),
              'CostBreakdownValue',NVL(sum(try_cast(NET_CHARGE as decimal(10, 2))), 0.00)
            ) as val,
            NVL(sum(try_CAST(NET_CHARGE as decimal(10, 2))), 0.00) AS totalCustomerCharge,
            MAX(CURRENCY_CODE) AS totalCustomerChargeCurrency,
            SOURCE_SYSTEM_KEY
          from
            rates_charges
          group by
            SOURCE_SYSTEM_KEY,
            UPS_ORDER_NUMBER,
            CHARGE_DESC,
            CURRENCY_CODE
        )
      group by
        SOURCE_SYSTEM_KEY,
        UPS_ORDER_NUMBER
    ),
    WEIGHT_CTE AS (
      SELECT
        UPS_ORDER_NUMBER,
        SOURCE_SYSTEM_KEY,
        case
          when
            (count(distinct LED_UPS_ORDER_NUMBER) > 1)
          then
            max(
              case
                when IS_MULTI_PART_SHIPMENT = 'Y' then LED_UPS_ORDER_NUMBER
              end
            )
          else max(LED_UPS_ORDER_NUMBER)
        end as LED_UPS_ORDER_NUMBER,
        case
          when count(distinct IS_MULTI_PART_SHIPMENT) > 1 then 'Y'
          else max(IS_MULTI_PART_SHIPMENT)
        end as IS_MULTI_PART_SHIPMENT,
        max(INVOICE_Date) INVOICE_Date,
        sum(BILLED_WEIGHT_KG) AS BILLED_WEIGHT_KG,
        sum(BILLED_WEIGHT_LB) AS BILLED_WEIGHT_LB,
        MAX(
              CASE
                WHEN CHARGE_DESC = 'FREIGHT' THEN BILLED_WEIGHT_UOM
                WHEN BILLED_WEIGHT_KG IS NOT NULL THEN BILLED_WEIGHT_UOM
              END
            ) AS BILLED_WEIGHT_UOM,
        CASE
          WHEN Count(distinct ZONE_NUMBER) = 1 THEN MAX(ZONE_NUMBER)
          WHEN
            Count(distinct ZONE_NUMBER) > 1
            AND COUNT(
              CASE
                WHEN BILLED_WEIGHT_KG IS NOT NULL THEN ZONE_NUMBER
              END
            ) >= 1
          THEN
            MAX(
              CASE
                WHEN CHARGE_DESC = 'FREIGHT' THEN ZONE_NUMBER
                WHEN BILLED_WEIGHT_KG IS NOT NULL THEN ZONE_NUMBER
              END
            )
          WHEN
            Count(distinct ZONE_NUMBER) > 1
            AND SUM(BILLED_WEIGHT_KG) IS NULL
          THEN
            MAX(
              CASE
                WHEN CHARGE_DESC = 'FREIGHT' THEN ZONE_NUMBER
                WHEN ZONE_NUMBER <> '@@' THEN ZONE_NUMBER
              END
            )
          ELSE MAX(ZONE_NUMBER)
        END AS ZONE_NUMBER,
        case
          when count(distinct BILLED_WEIGHT_TYPE) = 1 then max(BILLED_WEIGHT_TYPE)
          when
            count(distinct BILLED_WEIGHT_TYPE) > 1
            and COUNT(
              CASE
                WHEN BILLED_WEIGHT_KG IS NOT NULL THEN BILLED_WEIGHT_TYPE
              END
            ) >= 1
          THEN
            MAX(
              CASE
                WHEN CHARGE_DESC = 'FREIGHT' THEN BILLED_WEIGHT_TYPE
                WHEN BILLED_WEIGHT_KG IS NOT NULL THEN BILLED_WEIGHT_TYPE
              END
            )
          WHEN
            Count(distinct BILLED_WEIGHT_TYPE) > 1
            AND SUM(BILLED_WEIGHT_KG) IS NULL
          THEN
            MAX(
              CASE
                WHEN CHARGE_DESC = 'FREIGHT' THEN BILLED_WEIGHT_TYPE
                WHEN BILLED_WEIGHT_TYPE <> 'NOT APPLICABLE' THEN BILLED_WEIGHT_TYPE
              END
            )
          ELSE MAX(BILLED_WEIGHT_TYPE)
        end as BILLED_WEIGHT_TYPE,
        MAX(
              CASE
                WHEN CHARGE_DESC = 'FREIGHT' THEN PAYMENT_MODE
                WHEN BILLED_WEIGHT_KG IS NOT NULL THEN PAYMENT_MODE
              END
            ) AS PAYMENT_MODE,
        CLIENT_SDUK
      FROM
        RATES_CHARGES
      GROUP BY
        UPS_ORDER_NUMBER,
        SOURCE_SYSTEM_KEY,
        CLIENT_SDUK
    ),
    final_cte as (
      SELECT
        md5(concat_ws(',', o.SOURCE_SYSTEM_KEY, o.UPS_ORDER_NUMBER, INVOICE_Date)) AS id,
        case
          when cb.SOURCE_SYSTEM_KEY = 1035 then 'Y'
          else 'N'
        end as BILLING_FLAG,
        o.IS_MANAGED_SMALLPACK,
        o.UPS_ORDER_NUMBER as UpsOrderNumber,
        LED_UPS_ORDER_NUMBER LedUpsOrderNumber,
        IS_MULTI_PART_SHIPMENT,
        cb.UPS_ORDER_NUMBER as UPSTransportShipmentNumber,
        o.SOURCE_SYSTEM_KEY as SourceSystemKey,
        o.is_inbound,
        o.cust_GLD_ACCOUNT_MAPPED_KEY as AccountId,
        o.cust_DP_SERVICELINE_KEY as DP_SERVICELINE_KEY,
        W.ZONE_NUMBER,
        o.ORDER_PLACED_DATE as DateTimeReceived,
        try_cast(W.INVOICE_Date as string) as invoiceDateTime,
        try_cast(W.INVOICE_Date as timestamp) as UTC_invoiceDateTime,
        try_cast('+00.00' as decimal(4, 2)) as TZ_OFFSET_invoiceDateTime,
        W.PAYMENT_MODE,
        W.BILLED_WEIGHT_KG,
        W.BILLED_WEIGHT_LB,
        W.BILLED_WEIGHT_UOM,
        W.BILLED_WEIGHT_TYPE,
        o.is_deleted,
        o.CLIENT_SDUK,
        cb.totalCustomerCharge,
        cb.totalCustomerChargeCurrency as totalCustomerChargeCurrency,
        cb.CostBreakdown,
        o.is_managed
      FROM
        fact_order_cte o
          left outer join costbreak cb
            ON o.UPS_ORDER_NUMBER = cb.UPS_ORDER_NUMBER
          LEFT JOIN WEIGHT_CTE W
            ON W.UPS_ORDER_NUMBER = o.UPS_ORDER_NUMBER
            AND W.CLIENT_SDUK = O.CLIENT_SDUK
      where
        (cb.totalCustomerCharge is not null)
        or (
          cb.CostBreakdown is not null
          or cb.totalCustomerChargeCurrency is not null
        )
    )
    select
      *
    from
      final_cte

    """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'digital_summary_transportation_rates_charges'
    target_table = f'{schema}.{table_name}'
    source = f'{hwm_reference}'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_transportation_rates_charges' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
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
        
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################

        ############################ Get Delta ###################################################
        delta = spark.sql(get_delta(hwm,days_back,source_system_key))
        ##################################################################################################

        ############################ GET source partitions ###############################################
        part_df =spark.sql(get_query_part(hwm,days_back,source_system_key))
        part_df.cache()
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions=partition_key_string(part_df,'["Source_system_key"]')
        unique_partitions_target=partition_key_string(part_df,'["SourceSystemKey"]')
        part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')

        ##################################################################################################
        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)
        
        logger.info('Reading source data ...')
        src_df = spark.sql(source_query)
        src_df.createOrReplaceTempView('src_data')

        logger.info('Soft Delete Starts ...')
        spark.sql(soft_delete_query(source_system_key))
        logger.info('Soft Delete ends ...')
        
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
        partition_keys_value_string = unique_partitions_target
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                       
        ############################# SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
            
        # #Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid,30)
        logger.info(res)
       
        # ## Audit success
        audit_result['status'] = 'success'
        purge_clause = f"DateTimeReceived < current_date-({days_back}+10)"
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause)
                      
        logger.info('Process finished successfully.')
        
        #optimize
        # optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")

        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)

    except Exception as e:
        ## Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)
        pass

# COMMAND ----------

main()
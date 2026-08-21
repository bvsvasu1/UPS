# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC <br> T2.0 : MGate Changes -- Dipen Shah (GW000004439)
# MAGIC <br> T2.1 : Restricting SPLUS data - Ruby
# MAGIC <br> T2.2 : Timezone changes - Kajol
# MAGIC <br> T2.3 : Adding Partition key = Dipen
# MAGIC <br> T2.4 : Softeon EU shipment consolidation
# MAGIC <br> c0.1 : New hwm changes 
# MAGIC <br> c0.2 : added client sduk column
# MAGIC <br> c0.3 : Pick 90 Days data logic based on ORDER_PLACED_DATE as DateTimeReceived and Purgic Logic to delete older than 90 Days from current date
# MAGIC <br> c0.4 : Modifying the existing struct column (costbreakdown)
# MAGIC <br> c0.5 : Modifying the unique_partitions as caused duplicates --Karthik (CW000004466@ups.com)
# MAGIC <br> c0.6 : Updated the delta logic for fact_transportation_rates_charges --Nihanth(CW000003111@ups.com)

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

##hwm changes added c0.1 --start
dbutils.widgets.text("v_job_name", "","")
dbutils.widgets.get("v_job_name")
v_job_name = getArgument("v_job_name").strip()
logger.debug("v_job_name: " + v_job_name)


dbutils.widgets.text("v_task_name", "","")
dbutils.widgets.get("v_task_name")
v_task_name = getArgument("v_task_name").strip()
logger.debug("v_task_name: " + v_task_name)
##hwm changes added c0.1 --end

# COMMAND ----------

# DBTITLE 1,Get changed transactions
def get_delta(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =(""" 
    CREATE OR replace TEMP VIEW delta AS
        select UPS_ORDER_NUMBER,SOURCE_SYSTEM_KEY 
        from {fact_order} 
        where dl_update_timestamp >= '{hwm}'
        AND onboarded_customer_flag = 1 
        
        union 
          select  CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                            THEN FTTR.UPS_WMS_SOURCE_SYSTEM_KEY
                        ELSE FTTR.SOURCE_SYSTEM_KEY
                        END AS SOURCE_SYSTEM_KEY
                 ,CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
                            THEN FTTR.UPS_WMS_ORDER_NUMBER
                        ELSE FTTR.UPS_ORDER_NUMBER
                        END AS UPS_ORDER_NUMBER
          from {fact_transportation} FTTR
          where dl_update_timestamp >='{hwm}' 
        union
        
        --c0.6 starts--

        select CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
			THEN FTTR.UPS_WMS_SOURCE_SYSTEM_KEY
            ELSE FTTR.SOURCE_SYSTEM_KEY 
			END AS SOURCE_SYSTEM_KEY
		,CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'
			THEN FTTR.UPS_WMS_ORDER_NUMBER
			ELSE FTTR.UPS_ORDER_NUMBER
			END AS UPS_ORDER_NUMBER
        from {fact_transportation_rates_charges} FTTRC
	        inner join {fact_transportation} FTTR
	        on FTTRC.UPS_ORDER_NUMBER=FTTR.UPS_ORDER_NUMBER
	        AND FTTRC.SOURCE_SYSTEM_KEY=FTTR.SOURCE_SYSTEM_KEY
        where FTTRC.dl_update_timestamp >='{hwm}'

        --c0.6 ends--
 """.format(**source_tables,hwm=hwm,days_back=days_back, source_system_key= source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 0,Identify Partitions
def get_query_part(hwm,days_back,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
           select distinct source_system_key as SourceSystemKey, Source_system_key from {fact_transportation_rates_charges} where dl_update_timestamp>='{hwm}' and SOURCE_SYSTEM_KEY in {source_system_key}
     """.format(**source_tables,hwm=hwm,days_back=days_back,source_system_key = source_system_key))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Cosmos query
def get_query(hwm,days_back,part_key,source_system_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
    WITH var_fact_order_summary_tv AS (
    SELECT 
        FTO.UPS_ORDER_NUMBER,
        FTO.cust_GLD_ACCOUNT_MAPPED_KEY,            
        FTO.cust_DP_SERVICELINE_KEY,
        --FTO.DP_ORGENTITY_KEY,
        FTO.SOURCE_SYSTEM_KEY,             
        FTO.SOURCE_SYSTEM_NAME,               
        NVL(FTTRC.UPS_ORDER_NUMBER,FTTR.UPS_ORDER_NUMBER) AS UPS_TRANSPORT_ORDER_NUMBER, --T2.4
        NVL(FTTRC.SOURCE_SYSTEM_KEY,FTTR.SOURCE_SYSTEM_KEY) AS UPS_TRANSPORT_SOURCE_SYSTEM_KEY, --T2.4
        --FTO.TRANSACTION_TYPE_ID AS TransactionTypeId,
        FTO.IS_MANAGED,
        FTO.IS_INBOUND,
        --concat(FTO.source_system_key,'||',FTO.order_sduk) as order_sduk,
        --concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK
        FTO.ORDER_REC_CREATED_DATE,
        FTO.UTC_ORDER_REC_CREATED_DATE as UTC_ORDER_REC_CREATED_DATE, -- T2.2
        FTO.TZ_OFFSET_ORDER_REC_CREATED_DATE, -- T2.2
        FTO.IS_DELETED,
        FTO.CLIENT_SDUK,   --c0.2
        FTO.ORDER_PLACED_DATE AS ORDER_PLACED_DATE --c0.3
        FROM {fact_order}  FTO  
        INNER JOIN delta FTV on (FTO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER) and FTV.SOURCE_SYSTEM_KEY=FTO.SOURCE_SYSTEM_KEY

        and FTO.SOURCE_SYSTEM_KEY in (1002,1013,1027,1028,1011,1024,1025,1030,1016,1017,1009,1023,1029,1012,1014)
        and (FTO.ORDER_PLACED_DATE between case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end - {days_back} and case when date('{hwm}') = '1900-01-01' then current_date else  date('{hwm}') end + {days_back} --c0.3
         or
         case when date('1900-01-01 00:00:00') = '1900-01-01' then false else  FTO.ORDER_PLACED_DATE is null end
         )
        
        LEFT JOIN {fact_transportation} FTTR  ON 
                (CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FTO.SOURCE_SYSTEM_KEY)  
                ELSE FTTR.SOURCE_SYSTEM_KEY END = FTO.SOURCE_SYSTEM_KEY 
                AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER 
                ELSE FTTR.UPS_ORDER_NUMBER END = FTO.UPS_ORDER_NUMBER)
        --T2.4 start
		LEFT JOIN {fact_transportation} FTTRC ON (FTTRC.SOURCE_SYSTEM_KEY = 1011
			AND FTTRC.CNSLDTD_SHIPMENT_FLAG = 'TRUE'
  			AND FTTRC.UPS_WMS_ORDER_NUMBER = FTO.PICKUP_NO
			AND FTO.SOURCE_SYSTEM_KEY = 1016 
            AND length(FTO.PICKUP_NO) > 1
     		)
        --T2.4 end                
        where FTO.onboarded_customer_flag = 1  and FTO.SOURCE_SYSTEM_KEY in {source_system_key} --T2.1              
        and FTO.IS_INBOUND in (0,1,2)
        QUALIFY ROW_NUMBER() OVER( PARTITION BY FTO.UPS_ORDER_NUMBER ORDER BY NVL(FTTRC.ORDER_REC_CREATED_DATE,FTTR.ORDER_REC_CREATED_DATE) DESC) = 1 --T2.4           
     )
    ,rates_charges AS (
        SELECT
        RC.UPS_ORDER_NUMBER,-- As UpsOrderNumber ,
        RC.SOURCE_SYSTEM_KEY,-- As SourceSystemKey,
        --RC.LOAD_ID,-- As LOAD_ID,
        --RC.SEQUENCE_NUMBER,-- As SequenceNumber,
        --RC.CHARGE_TYPE,-- As ChargeType,
        --RC.RATE,-- As Rate,
        --RC.RATE_QUALIFER,-- As RateQualifer,
        RC.CHARGE,-- As Charge,
        RC.CHARGE_DESCRIPTION,-- As ChargeDescription,
        RC.CHARGE_LEVEL,-- As ChargeLevel,  
        --RC.EDI_CODE,-- As EdiCode,
        --RC.FREIGHT_CLASS,-- as FreightClass,
        --RC.FAK_FREIGHT_CLASS,-- as FAKFreightClass,
        --RC.CONTRACT_NAME,-- as ContractName,
        RC.CURRENCY_CODE,-- as CurrencyCode,
        RC.INVOICE_NUMBER,-- as InvoiceNumber,
        --FTO.order_sduk,
        --FTO.TRANSPORTATION_SDUK,
        --concat(RC.source_system_key,'||',RC.CHARGE_SDUK) as CHARGE_SDUK,
        RC.is_deleted is_deleted
        FROM var_fact_order_summary_tv FTO
        INNER JOIN {fact_transportation_rates_charges} RC
        ON RC.is_deleted = 0 
        and CASE WHEN IS_INBOUND IN (1,2) THEN FTO.UPS_ORDER_NUMBER ELSE FTO.UPS_TRANSPORT_ORDER_NUMBER END = RC.UPS_ORDER_NUMBER				 
        AND CASE WHEN IS_INBOUND IN (1,2) THEN FTO.SOURCE_SYSTEM_KEY ELSE  FTO.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = RC.SOURCE_SYSTEM_KEY
    ),
    costbreak as (
        select UPS_ORDER_NUMBER, 
        SOURCE_SYSTEM_KEY,
        sum(totalCustomerCharge) as totalCustomerCharge,
        max(totalCustomerChargeCurrency) as totalCustomerChargeCurrency,
        collect_list(val) AS CostBreakdown
        from
        (select UPS_ORDER_NUMBER,
            named_struct('CostBreakdownType',CHARGE_DESCRIPTION,
                        'CurrencyCode',CURRENCY_CODE,
                        'GROSSCHARGE',try_cast('' as decimal(20,2)),         -- C0.4
                        'DISCOUNT',try_cast('' as decimal(20,2)),            -- C0.4
                        'DISCOUNT_PERCENT',try_cast('' as decimal(20,2)),    -- C0.4
                        'CostBreakdownValue',
                        sum(cast(CHARGE as decimal(10,2)))) as val,
            sum(CAST(CHARGE as decimal(10,2))) AS totalCustomerCharge,
            MAX(CURRENCY_CODE) AS totalCustomerChargeCurrency,
            SOURCE_SYSTEM_KEY
            from rates_charges
            where CHARGE_LEVEL = 'CUSTOMER_RATES'
            group by SOURCE_SYSTEM_KEY,UPS_ORDER_NUMBER,CHARGE_DESCRIPTION,CURRENCY_CODE)
         group by SOURCE_SYSTEM_KEY, UPS_ORDER_NUMBER
    ), 
    inv_currency_code AS (
    SELECT UPS_ORDER_NUMBER, SOURCE_SYSTEM_KEY, MAX(CURRENCY_CODE) as inv_curr_code
        from rates_charges
        where CHARGE_LEVEL = 'CUSTOMER_INVOICE'
        group by UPS_ORDER_NUMBER, SOURCE_SYSTEM_KEY
    )

    SELECT 
        md5(concat_ws(',',o.SOURCE_SYSTEM_KEY,o.UPS_ORDER_NUMBER,date_format(o.ORDER_REC_CREATED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS'))) AS id,
        o.UPS_ORDER_NUMBER as UpsOrderNumber,
        o.UPS_TRANSPORT_ORDER_NUMBER as UPSTransportShipmentNumber,
        o.SOURCE_SYSTEM_KEY as SourceSystemKey,
        o.is_inbound,
        o.cust_GLD_ACCOUNT_MAPPED_KEY as AccountId,
        o.cust_DP_SERVICELINE_KEY as DP_SERVICELINE_KEY,
        date_format(o.ORDER_REC_CREATED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') as invoiceDateTime,
        date_format(o.UTC_ORDER_REC_CREATED_dATE, 'yyyy-MM-dd HH:mm:ss.SSS') as UTC_invoiceDateTime, -- T2.2
        o.TZ_OFFSET_ORDER_REC_CREATED_dATE as TZ_OFFSET_InvoiceDateTime,  -- T2.2
        o.is_deleted,
        o.IS_MANAGED,
        o.CLIENT_SDUK,  --c0.2
        cb.totalCustomerCharge,
        case when o.is_inbound in (1,2) and ic.inv_curr_code is not null then ic.inv_curr_code else cb.totalCustomerChargeCurrency end as totalCustomerChargeCurrency,
        date_format(ORDER_PLACED_DATE, 'yyyy-MM-dd HH:mm:ss.SSS') as DateTimeReceived, --c0.3
        cb.CostBreakdown
    FROM var_fact_order_summary_tv o 
    left outer join costbreak cb
        ON CASE WHEN o.IS_INBOUND IN (1,2) THEN o.UPS_ORDER_NUMBER ELSE o.UPS_TRANSPORT_ORDER_NUMBER END = cb.UPS_ORDER_NUMBER				 
        AND CASE WHEN o.IS_INBOUND IN (1,2) THEN o.SOURCE_SYSTEM_KEY ELSE  o.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = cb.SOURCE_SYSTEM_KEY
    left outer join inv_currency_code ic 
        ON CASE WHEN o.IS_INBOUND IN (1,2) THEN o.UPS_ORDER_NUMBER ELSE o.UPS_TRANSPORT_ORDER_NUMBER END = ic.UPS_ORDER_NUMBER				 
        AND CASE WHEN o.IS_INBOUND IN (1,2) THEN o.SOURCE_SYSTEM_KEY ELSE  o.UPS_TRANSPORT_SOURCE_SYSTEM_KEY END = ic.SOURCE_SYSTEM_KEY
        where (cb.totalCustomerCharge is not null) or (cb.CostBreakdown is not null or cb.totalCustomerChargeCurrency is not null)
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
    source = f'{hwm_reference}' #t0.2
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
        ##hwm changes added c0.1  -- start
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
            ##hwm changes added c0.1  -- end 
        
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
            ##c0.5 -Start
            unique_partitions=''
            #unique_partitions = partition_key_string(part_df,'["SourceSystemKey"]')
            #unique_month_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
            #part_key = unique_month_partitions.replace('t.','')
        else:
            unique_partitions=''
            #part_key ="CREATION_DATE_KEY >= '1900-01-01' and "
        part_key = ""
        ##c0.5 -End
        logger.info(f'part_key: {part_key}')


        ##################################################################################################
        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key,source_system_key)
        
        logger.info('Reading source data ...')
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
        primary_keys = ['id']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        ##partition_keys_value_string = unique_partitions_target ##c0.5
        partition_keys_value_string = unique_partitions ##c0.5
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
        purge_clause = f"DateTimeReceived < current_date-({days_back}+10)" #c0.3
        audit_result['numTargetRowsDeleted']=purge_rolling_window(schema,table_name,purge_clause) #c0.3
                      
        logger.info('Process finished successfully.')
        
        #optimize
        #optimize_gold(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,source=source,sourcesystemkey=f"{source_system_key}")

        update_highwatermark_flag(v_job_name,v_task_name,source_system_key)   ##hwm changes added updating is_processed flag c0.1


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
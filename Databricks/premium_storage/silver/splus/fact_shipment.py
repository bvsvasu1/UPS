# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC <br>v1.0 enable non third party transport only data for SPLUS and manage null value in Shipment SDUK -- Supriyo Haldar GD000002596
# MAGIC <br>Version C1.0 : UPSGLD-32953 -Updated HWM condition
# MAGIC <br>PS-0.3 Nikhil Dhand Added account id filter </br>
# MAGIC <br>c1.1 added offset value cw000001913
# MAGIC <br>UPSIT1.1 Updated optimize function for liquid clustering- Yamini Potturi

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

dbutils.widgets.text("silver_fact_shipment_override_hwm", "","")
dbutils.widgets.get("silver_fact_shipment_override_hwm")
override_hwm = getArgument("silver_fact_shipment_override_hwm").strip()
logger.debug("silver_fact_shipment_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

#PS-0.3
dbutils.widgets.text("Account_id", "","")
dbutils.widgets.get("Account_id")
Account_id = getArgument("Account_id").strip()
Account_id = "','".join(Account_id.split(','))
Account_id = Account_id if Account_id == "" else f"('{Account_id}')"
logger.debug("Account_id: " + Account_id)


# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select
                  distinct C.CREATION_MONTH_KEY
                FROM
                  {splus_nj_enterprise_orders} C
                WHERE
                  C.dl_update_timestamp >= '{hwm}'
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,cond):
    logger.debug("hwm: " + str(hwm))
    query =("""
    SELECT
      DISTINCT 1002 SOURCE_SYSTEM_KEY,
      ENTPRS_PKG.ORDER_ID || ' || ' || SHIP_BILL.PACKAGE_SEQUENCE_ID SHIPMENT_NUMBER,
      ENTPRS_ODRS.ORDER_ID UPS_ORDER_NUMBER,
      ENTPRS_PKG.PACKAGE_SEQ_ID SHIPMENT_SEQUENCE_NUMBER,
      SHIP_BILL.SHIPPING_BILL_NUMBER TRACKING_NUMBER,
      SHIP_BILL.CARRIER_CD CARRIER_CODE,
      SHIP_BILL.CARRIER_LEVEL_OF_SERVICE_CD LEVEL_OF_SERVICE_CODE,
      from_utc_timestamp(ENTPRS_PKG.CREATED_DTM, MTZO.MAPPED_TIME_ZONE_NM) SHIPMENT_CREATION_DATE,
      ENTPRS_PKG.CREATED_DTM UTC_SHIPMENT_CREATION_DATE,
      cast((timestampdiff(minute,ENTPRS_PKG.CREATED_DTM,from_utc_timestamp(ENTPRS_PKG.CREATED_DTM, MTZO.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_SHIPMENT_CREATION_DATE, --c1.1
      ENTPRS_PKG.CREATED_DTM LOFST_SHIPMENT_CREATION_DATE,
      ENTPRS_PKG.ACTUAL_LENGTH SHIPMENT_LENGTH,
      ENTPRS_PKG.ACTUAL_WIDTH SHIPMENT_WIDTH,
      ENTPRS_PKG.ACTUAL_HEIGHT SHIPMENT_HEIGHT,
      ENTPRS_PKG.ACTUAL_WEIGHT SHIPMENT_WEIGHT,
      ENTPRS_PKG.QUANTITY SHIPMENT_QUANTITY,
      NVL(ENTPRS_PKG.ORDER_ID || ' || ' || CARRIER_CD || ' || ' || SHIPPING_BILL_NUMBER || ' || ' || SHIPPING_BILL_OCCURRENCE_ID || ' || ' || FILTERED_SEGMENT_ID || ' || ' || PACKAGE_SEQUENCE_ID ,
      (ENTPRS_PKG.ORDER_ID || ' || ' ||  ENTPRS_PKG.PACKAGE_SEQ_ID)) SHIPMENT_SDUK, ----v1.0
      ENTPRS_ODRS.ORDER_ID ORDER_SDUK,
      nvl(greatest(ENTPRS_PKG.is_deleted,ENTPRS_ODRS.is_deleted,SHIP_BILL.is_deleted),0) as is_deleted,
      ENTPRS_ODRS.CREATION_DATE_KEY,
      ENTPRS_ODRS.CREATION_MONTH_KEY
    FROM
      {splus_nj_enterprise_package} ENTPRS_PKG
      INNER JOIN {splus_nj_enterprise_orders} ENTPRS_ODRS ON (ENTPRS_PKG.ORDER_ID = ENTPRS_ODRS.ORDER_ID)
      LEFT JOIN {splus_nj_enterprise_package_shipping_bill} SHIP_BILL ON (
        ENTPRS_PKG.ORDER_ID = SHIP_BILL.ORDER_ID
        AND ENTPRS_PKG.PACKAGE_SEQ_ID = SHIP_BILL.PACKAGE_SEQUENCE_ID
      )      --v1.0 Added LEFT inplace of INNER
      LEFT JOIN {splus_nj_enterprise_contact} CO ON (ENTPRS_ODRS.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
      LEFT JOIN {map_time_zone} MTZO ON (
        NVL(ENTPRS_ODRS.ORIGIN_TIME_ZONE_NM, CO.TIME_ZONE_NM) = MTZO.TIME_ZONE_NM
      )
      WHERE ENTPRS_ODRS.{part_key}
      (ENTPRS_ODRS.dl_update_timestamp >= '{hwm}' OR SHIP_BILL.dl_update_timestamp >= '{hwm}') --C1.0
      AND {cond} --PS-0.3
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,cond=cond))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_shipment'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_shipment' ####Notebook name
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
        part_df =spark.sql(get_query_part(hwm,days_back))
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')
        ##################################################################################################
        

        logger.info('Getting source query')
        cond = '1=1' if Account_id == '' else '''ENTPRS_ODRS.account_id in (select CUSTOMER_ACCOUNT_SDUK from {dim_customer} ACC where nvl(ACC.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') in {Account_id})'''.format(**source_tables,Account_id = Account_id) #PS-0.3
        source_query = get_query(hwm,days_back,part_key,cond)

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
        primary_keys = ['SOURCE_SYSTEM_KEY','SHIPMENT_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1002 and '
        partition_keys_value_string = unique_partitions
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
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        #optimize
        # optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')
        optimize_clustered_table(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')    #UPSIT1.1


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

# COMMAND ----------


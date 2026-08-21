# Databricks notebook source
# DBTITLE 0,Versions
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0 CW000003680@ups.com - Nandhini - created fact_transportation_callcheck notebook for mailinnovations silver load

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

dbutils.widgets.text("silver_fact_transportation_callcheck_override_hwm", "","")
dbutils.widgets.get("silver_fact_transportation_callcheck_override_hwm")
override_hwm = getArgument("silver_fact_transportation_callcheck_override_hwm").strip()
logger.debug("silver_fact_transportation_callcheck_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

# DBTITLE 1,Source Query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query ="""
        WITH CTE_ODS AS 
        (
            SELECT
                DISTINCT SD.SOURCE_SYSTEM_KEY AS SOURCE_SYSTEM_KEY,
                SD.SOURCE_SYSTEM AS SourceName,
                SD.SHIPMENT_NUMBER AS UPS_ORDER_NUMBER,
                SD.SHIPMENT_NUMBER AS Load_ID,
                OD.CUSTOMER_ACCOUNT_NUMBER AS CLIENT_SDUK,
                OD.CUSTOMER_ACCOUNT_NUMBER AS CUSTOMER_ACCOUNT_SDUK,
                CAST(CONCAT(SD.SHIPMENT_NUMBER, '|', SC.TYPE) as string) AS CALLCHECK_SDUK,
                CAST(
                    CONCAT(SD.CARRIER_CODE, '|', SD.CARRIER_NAME) as string
                ) as CARRIER_LOS_SDUK,
                SA.ACTIVITY_SUBTYPE_DESCRIPTION AS ACTIVITYTYPE,
                case
                    when SC.TYPE = 'Shipper' then CONCAT_WS(
                            ' | ',
                            nvl(SC.NAME, ''),
                            nvl(SC.TYPE, ''),
                            nvl(SC.POSTAL_CODE, '')
                        )
                END AS ORIGIN_LOCATION_SDUK,
                case
                    when SC.TYPE = 'Consignee' then CONCAT_WS(
                            ' | ',
                            nvl(SC.NAME, ''),
                            nvl(SC.TYPE, ''),
                            nvl(SC.POSTAL_CODE, '')
                        )
                END AS DESTINATION_LOCATION_SDUK,
                CAST(0 as int) as is_deleted,
                NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM-dd')) AS STRING),'1900-01-01') AS CREATION_DATE_KEY,
                NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM')) AS STRING),'1900-01') AS CREATION_MONTH_KEY
            FROM {mailinnovations_shipment_details} SD
            LEFT JOIN {mailinnovations_order_details} OD ON OD.ORDER_DETAILS_SDUK = SD.ORDER_DETAILS_SDUK
            LEFT JOIN {mailinnovations_shipment_activities} SA on SA.SHIPMENT_DETAILS_SDUK = SD.SHIPMENT_DETAILS_SDUK
            LEFT JOIN {mailinnovations_shipment_contacts} SC on SC.SHIPMENT_DETAILS_SDUK = SD.SHIPMENT_DETAILS_SDUK
            WHERE
            (
                SD.DL_UPDATE_TIMESTAMP >= '{hwm}'
                OR SA.DL_UPDATE_TIMESTAMP >= '{hwm}'
            )
            AND OD.CUSTOMER_ACCOUNT_NUMBER IS NOT NULL
            AND SD.SHIPMENT_NUMBER IS NOT NULL
            AND OD.SOURCE_SYSTEM_KEY = 1030
        )
        SELECT DISTINCT *
        FROM
        (
            SELECT
                t1.SOURCE_SYSTEM_KEY,
                t1.UPS_ORDER_NUMBER,
                t1.SourceName,
                t1.Load_ID,
                t1.CLIENT_SDUK,
                t1.CALLCHECK_SDUK,
                t1.CARRIER_LOS_SDUK,
                t1.CUSTOMER_ACCOUNT_SDUK,
                t1.ACTIVITYTYPE,
                lead(t1.ORIGIN_LOCATION_SDUK) over(partition by t1.UPS_ORDER_NUMBER,t1.ACTIVITYTYPE order by t1.DESTINATION_LOCATION_SDUK desc) as ORIGIN_LOCATION_SDUK,
                t1.DESTINATION_LOCATION_SDUK,
                t1.is_deleted,
                t1.CREATION_DATE_KEY,
                t1.CREATION_MONTH_KEY
            FROM CTE_ODS t1
            LEFT JOIN {dim_geo_location} OL ON OL.GEO_LOCATION_SDUK = t1.ORIGIN_LOCATION_SDUK
            LEFT JOIN {dim_geo_location} DL ON DL.GEO_LOCATION_SDUK = t1.DESTINATION_LOCATION_SDUK
        )
        WHERE ACTIVITYTYPE = "Depart Consignee" and DESTINATION_LOCATION_SDUK is not null
        UNION
        SELECT DISTINCT *
        FROM
        (
            SELECT
                t2.SOURCE_SYSTEM_KEY,
                t2.UPS_ORDER_NUMBER,
                t2.SourceName,
                t2.Load_ID,
                t2.CLIENT_SDUK,
                t2.CALLCHECK_SDUK,
                t2.CARRIER_LOS_SDUK,
                t2.CUSTOMER_ACCOUNT_SDUK,
                t2.ACTIVITYTYPE,
                t2.ORIGIN_LOCATION_SDUK,
                lead(t2.DESTINATION_LOCATION_SDUK) over(partition by t2.UPS_ORDER_NUMBER,t2.ACTIVITYTYPE order by t2.ORIGIN_LOCATION_SDUK desc) as DESTINATION_LOCATION_SDUK,
                t2.is_deleted,
                t2.CREATION_DATE_KEY,
                t2.CREATION_MONTH_KEY
            FROM CTE_ODS t2
            LEFT JOIN {dim_geo_location} OL ON OL.GEO_LOCATION_SDUK = t2.ORIGIN_LOCATION_SDUK
            LEFT JOIN {dim_geo_location} DL ON DL.GEO_LOCATION_SDUK = t2.DESTINATION_LOCATION_SDUK
        )
        WHERE ACTIVITYTYPE = "Arrive Consignee"
        and ORIGIN_LOCATION_SDUK is not null
    """.format(**source_tables, hwm = hwm)
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main Function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_transportation_callcheck'
    target_table = f'{schema}.{table_name}'
    source='MAILINNOVATIONS'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'mailinnovations_fact_transportation_callcheck' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','CALLCHECK_SDUK']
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
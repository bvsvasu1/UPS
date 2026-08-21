# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0  CW000001913@ups.com - Nilesh  - created dim_geo_location notebook for mailinnovations silver load
# MAGIC <br>T1.0                      - Priyanka - Fix for the null postal codes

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

dbutils.widgets.text("silver_dim_geo_location_override_hwm", "","")
dbutils.widgets.get("silver_dim_geo_location_override_hwm")
override_hwm = getArgument("silver_dim_geo_location_override_hwm").strip()
logger.debug("silver_dim_geo_location_override_hwm: " + override_hwm)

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
def get_query_part():
    query =("""select
                  distinct C.CREATION_MONTH_KEY
                FROM
                  {mailinnovations_shipment_contacts} C
 """.format(**source_tables))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(part_key):
    query = """
            WITH CTE AS
            (
            select
                FIRST_VALUE(SOURCE_SYSTEM_KEY, true) as SOURCE_SYSTEM_KEY,
                CAST(NULL as string) AS LOCATION_ID,
                CAST(NULL as string) AS LOCATION_CODE,
                FIRST_VALUE(LOCATION_NAME, true) as LOCATION_NAME,
                FIRST_VALUE(ADDRESS_LINE_1, true) as ADDRESS_LINE_1,
                FIRST_VALUE(ADDRESS_LINE_2, true) as ADDRESS_LINE_2,
                FIRST_VALUE(ADDRESS_LINE_3, true) as ADDRESS_LINE_3,
                FIRST_VALUE(CITY, true) as CITY,
                FIRST_VALUE(PROVINCE, true) as PROVINCE,
                FIRST_VALUE(POSTAL_CODE, true) as POSTAL_CODE,
                FIRST_VALUE(COUNTRY, true) as COUNTRY,
                FIRST_VALUE(LOCATION_TYPE, true) as LOCATION_TYPE,
                CAST(NULL as string) AS LOCATION_TIME_ZONE,
                FIRST_VALUE(GEO_LOCATION_SDUK, true) as GEO_LOCATION_SDUK,
                FIRST_VALUE(is_deleted, true) as is_deleted,
                FIRST_VALUE(CREATION_DATE_KEY, true) as CREATION_DATE_KEY,
                FIRST_VALUE(CREATION_MONTH_KEY, true) as CREATION_MONTH_KEY,
                SHIPMENT_NUMBER
            from
            (
                SELECT
                    DISTINCT SOURCE_SYSTEM_KEY,
                    CAST(NAME as string) AS LOCATION_NAME,
                    CAST(ADDRESS_LINE1 as string) AS ADDRESS_LINE_1,
                    CAST(ADDRESS_LINE2 as string) AS ADDRESS_LINE_2,
                    CAST(ADDRESS_LINE3 as string) AS ADDRESS_LINE_3,
                    CAST(CITY as string) AS CITY,
                    CAST(STATE_CODE as string) AS PROVINCE,
                    CAST(POSTAL_CODE as string) AS POSTAL_CODE,
                    CAST(COUNTRY_CODE as string) AS COUNTRY,
                    CAST(TYPE as string) AS LOCATION_TYPE,
                    CONCAT_WS(
                        ' | ',
                        nvl(SHIPMENT_NUMBER, ''),
                        nvl(NAME, ''),
                        nvl(TYPE, ''),
                        nvl(POSTAL_CODE, '')
                    ) AS GEO_LOCATION_SDUK,
                    CAST(0 as int) AS is_deleted,
                    CAST(CREATION_DATE_KEY as string) AS CREATION_DATE_KEY,
                    CAST (CREATION_MONTH_KEY as string) AS CREATION_MONTH_KEY,
                    SHIPMENT_NUMBER
                FROM {mailinnovations_shipment_contacts}
                WHERE nvl(nvl(NAME, CITY), COUNTRY_CODE) is not null
                AND SOURCE_SYSTEM_KEY = 1030
                GROUP BY
                    SOURCE_SYSTEM_KEY,
                    TYPE,
                    NAME,
                    SHIPMENT_NUMBER,
                    ADDRESS_LINE_1,
                    ADDRESS_LINE_2,
                    ADDRESS_LINE_3,
                    CITY,
                    STATE_CODE,
                    POSTAL_CODE,
                    COUNTRY_CODE,
                    CREATION_DATE_KEY,
                    CREATION_MONTH_KEY
                    ORDER BY
                    CREATION_MONTH_KEY DESC
            ) as t1
            GROUP BY
                GEO_LOCATION_SDUK,SHIPMENT_NUMBER
        )
        SELECT 
            CTE.SOURCE_SYSTEM_KEY,
            CTE.LOCATION_ID,
            CTE.LOCATION_CODE,
            CTE.LOCATION_NAME,
            CTE.ADDRESS_LINE_1,
            CTE.ADDRESS_LINE_2,
            CTE.ADDRESS_LINE_3,
            nvl(CTE.CITY,OD.SCAN_EVENT_CITY) AS CITY,
            NVL(CTE.PROVINCE,OD.SCAN_EVENT_STATE) AS PROVINCE,
            NVL(CTE.POSTAL_CODE,OD.SCAN_EVENT_ZIP) AS POSTAL_CODE,
            NVL(CTE.COUNTRY,OD.SCAN_EVENT_COUNTRY) AS COUNTRY,
            CTE.LOCATION_TYPE,
            CTE.LOCATION_TIME_ZONE,
            CONCAT_WS(
                        ' | ',
                        nvl(CTE.SHIPMENT_NUMBER, ''),
                        nvl(CTE.LOCATION_NAME, ''),
                        nvl(CTE.LOCATION_TYPE, ''),
                        nvl(NVL(CTE.POSTAL_CODE,OD.SCAN_EVENT_ZIP), '')
                    ) AS GEO_LOCATION_SDUK,
            CTE.is_deleted,
            CTE.CREATION_DATE_KEY,
            CTE.CREATION_MONTH_KEY
        FROM CTE LEFT JOIN {mailinnovations_order_details} OD ON CTE.SHIPMENT_NUMBER=OD.ORDER_NUMBER AND CTE.SOURCE_SYSTEM_KEY=OD.SOURCE_SYSTEM_KEY
    """.format(**source_tables)
        
    logger.info("query : " + query)
    return query

# COMMAND ----------

def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'dim_geo_location'
    target_table = f'{schema}.{table_name}'
    source = 'MAILINNOVATIONS'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'mailinnovations_dim_geo_location' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
        ############################ GET source partitions ###############################################
        part_df =spark.sql(get_query_part())
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')
        ##################################################################################################
        

        logger.info('Getting source query')
        source_query = get_query(part_key)
               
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
        primary_keys = ['SOURCE_SYSTEM_KEY','GEO_LOCATION_SDUK']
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

        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')

        #optimize
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1030')
        
    except Exception as e:
        # Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)

# COMMAND ----------

main()
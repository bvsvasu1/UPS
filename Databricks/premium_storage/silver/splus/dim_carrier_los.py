# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC <br> c0.1 Added TRIM function for SERVICE_NAME - Nilesh cw000001913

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

dbutils.widgets.text("silver_dim_carrier_los_override_hwm", "","")
dbutils.widgets.get("silver_dim_carrier_los_override_hwm")
override_hwm = getArgument("silver_dim_carrier_los_override_hwm").strip()
logger.debug("silver_dim_carrier_los_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
        with MRG_ID AS (
        select
          distinct map.SourceSystemName,
          map.CarrierCode,
          map.LevelOfService,
          mstr.ID
        from
          {map_carrierlevelofservice} map
          inner join {master_carrierlevelofservice} mstr on (
            map.MasterCarrierCode = mstr.CarrierCode
            and map.MasterLevelOfServiceCode = mstr.ServiceLevelCode
          )
      )
      SELECT DISTINCT
        res.*,
        nvl(MRG_ID.ID, -99) as GLD_CARRIER_MAPPED_KEY
      FROM
        (
          SELECT
            nvl(
              cast(V.VENDOR_CD as string),
              cast(V.VENDOR_ID as string)
            ) CARRIER_CODE,
            1002 SOURCE_SYSTEM_KEY,
            cast(C.COMPANY as string) CARRIER_NAME,
            cast(VT.DESCRIPTION as string) CARRIER_TYPE,
            nvl(
              CAST(VS.EXTERNAL_VENDOR_SERVICE_CD as string),
              'N/A'
            ) LEVEL_OF_SERVICE_CODE,
            nvl(CAST(TRIM(VS.SERVICE_NAME) as string), 'N/A') LEVEL_OF_SERVICE_DESC,
            V.VENDOR_ID CARRIER_NUMERIC_ID,
            LTRIM(
              RTRIM(
                cast(V.VENDOR_ID as string) || ' || ' || nvl(CAST(TRIM(VS.SERVICE_NAME) as string), 'N/A')
              )
            ) CARRIER_LOS_SDUK
          FROM
      {splus_nj_enterprise_contact} C
      INNER JOIN {splus_nj_enterprise_vendor} V ON C.CONTACT_ID = V.CONTACT_ID
      INNER JOIN {splus_nj_enterprise_vendor_type} VT ON V.VENDOR_TYPE_CD = VT.VENDOR_TYPE_CD
      LEFT JOIN {splus_nj_enterprise_vendor_service} VS ON V.VENDOR_ID = VS.VENDOR_ID
          WHERE
            VT.VENDOR_TYPE_CD <> 'tpc' and C.dl_update_timestamp >= '{hwm}'
          UNION ALL
          SELECT
            nvl(
              cast(V.VENDOR_CD as string),
              cast(V.VENDOR_ID as string)
            ) CARRIER_CODE,
            1002 SOURCE_SYSTEM_KEY,
            cast(C.COMPANY as string) CARRIER_NAME,
            cast(VT.DESCRIPTION as string) CARRIER_TYPE,
            nvl(CAST(VS.SERVICE_PROVIDER_CD as string), 'N/A') LEVEL_OF_SERVICE_CODE,
            nvl(CAST(TRIM(VS.SERVICE_NM) as string), 'N/A') LEVEL_OF_SERVICE_DESC,
            V.VENDOR_ID CARRIER_NUMERIC_ID,
            LTRIM(
              RTRIM(
                cast(nvl(V.VENDOR_CD, V.VENDOR_ID) as string) || ' || ' || nvl(cast(TRIM(VS.SERVICE_NM) as string), 'N/A')
              )
            ) CARRIER_LOS_SDUK
          FROM
            {splus_nj_enterprise_contact} C
            INNER JOIN {splus_nj_enterprise_vendor} V ON C.CONTACT_ID = V.CONTACT_ID
            INNER JOIN {splus_nj_enterprise_vendor_type} VT ON V.VENDOR_TYPE_CD = VT.VENDOR_TYPE_CD
            LEFT JOIN {splus_nj_route_service_provider_service} VS ON V.VENDOR_CD = VS.SERVICE_PROVIDER_CD
          WHERE
            VT.VENDOR_TYPE_CD = 'tpc' and C.dl_update_timestamp >= '{hwm}'
        ) res
        left join MRG_ID MRG_ID on res.CARRIER_CODE = MRG_ID.CarrierCode
        and res.LEVEL_OF_SERVICE_DESC = MRG_ID.LevelOfService
        AND res.SOURCE_SYSTEM_KEY = 1002
        AND MRG_ID.SourceSystemName = 'SPLUS'
      where
        res.CARRIER_LOS_SDUK NOT IN (
          '18472 || Trust Logistics Pte Ltd',
          'Mainfreight || Economy',
          'Mainfreight || Mainfreight 2 DAY',
          'Mainfreight || Mainfreight Economy',
          'Mainfreight || Mainfreight Next Day'
        )
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'dim_carrier_los'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'dim_carrier_los' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','CARRIER_LOS_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1002 and '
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
        
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')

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
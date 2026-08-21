# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC <br> c0.1 Added TRIM function for SERVICE_NAME - Nilesh cw000001913

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "/Workspace/svs-main/ups-scs-sail/Databricks/sc360_uc/premium_storage/includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "/Workspace/svs-main/ups-scs-sail/Databricks/sc360_uc/premium_storage/includes/common_udfs"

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

# DBTITLE 1,DBSUPPORT Tuned Query
"""
-- DBSUPPORT TUNED QUERY:
with 
mrg_id as (
  select
    distinct map.sourcesystemname,
    map.carriercode,
    map.levelofservice,
    mstr.id
  from
    sc360_uat.sc360_metadata_ps.map_carrierlevelofservice map
    inner join sc360_uat.sc360_metadata_ps.master_carrierlevelofservice mstr on (
      map.mastercarriercode = mstr.carriercode
      and map.masterlevelofservicecode = mstr.servicelevelcode
    )
),
vendor_contact_1 as (
  select
    nvl(
      cast(v.vendor_cd as string),
      cast(v.vendor_id as string)
    ) as carrier_code,
    1002 as source_system_key,
    cast(c.company as string) as carrier_name,
    cast(vt.description as string) as carrier_type,
    nvl(
      cast(vs.external_vendor_service_cd as string),
      'N/A'
    ) as level_of_service_code,
    nvl(cast(trim(vs.service_name) as string), 'N/A') as level_of_service_desc,
    v.vendor_id as carrier_numeric_id,
    ltrim(
      rtrim(
        cast(v.vendor_id as string) || ' || ' || nvl(cast(trim(vs.service_name) as string), 'N/A')
      )
    ) as carrier_los_sduk
  from
    sc360_uat.sc360_bronze_ps.splus_nj_enterprise_contact c
    inner join sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor v on c.contact_id = v.contact_id
    inner join sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor_type vt on v.vendor_type_cd = vt.vendor_type_cd
    left join sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor_service vs on v.vendor_id = vs.vendor_id
  where
    vt.vendor_type_cd <> 'tpc'
),
vendor_contact_2 as (
  select
    nvl(
      cast(v.vendor_cd as string),
      cast(v.vendor_id as string)
    ) as carrier_code,
    1002 as source_system_key,
    cast(c.company as string) as carrier_name,
    cast(vt.description as string) as carrier_type,
    nvl(cast(vs.service_provider_cd as string), 'N/A') as level_of_service_code,
    nvl(cast(trim(vs.service_nm) as string), 'N/A') as level_of_service_desc,
    v.vendor_id as carrier_numeric_id,
    ltrim(
      rtrim(
        cast(nvl(v.vendor_cd, v.vendor_id) as string) || ' || ' || nvl(cast(trim(vs.service_nm) as string), 'N/A')
      )
    ) as carrier_los_sduk
  from
    sc360_uat.sc360_bronze_ps.splus_nj_enterprise_contact c
    inner join sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor v on c.contact_id = v.contact_id
    inner join sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor_type vt on v.vendor_type_cd = vt.vendor_type_cd
    left join sc360_uat.sc360_bronze_ps.splus_nj_route_service_provider_service vs on v.vendor_cd = vs.service_provider_cd
  where
    vt.vendor_type_cd = 'tpc'
),
vendor_contact as (
  select * from vendor_contact_1 union all select * from vendor_contact_2
),
res as (
select distinct
  vc.*,
  nvl(mrg_id.id, -99) as gld_carrier_mapped_key
from
  vendor_contact vc
  left join mrg_id mrg_id on vc.carrier_code = mrg_id.carriercode
  and vc.level_of_service_desc = mrg_id.levelofservice
  and vc.source_system_key = 1002
  and mrg_id.sourcesystemname = 'SPLUS'
where
  vc.carrier_los_sduk not in (
    '18472 || Trust Logistics Pte Ltd',
    'Mainfreight || Economy',
    'Mainfreight || Mainfreight 2 DAY',
    'Mainfreight || Mainfreight Economy',
    'Mainfreight || Mainfreight Next Day'
  )
)
select * from res;
"""

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query = f"""
            with 
            mrg_id as (
              select
                distinct map.sourcesystemname,
                map.carriercode,
                map.levelofservice,
                mstr.id
              from
                sc360_uat.sc360_metadata_ps.map_carrierlevelofservice map
                inner join sc360_uat.sc360_metadata_ps.master_carrierlevelofservice mstr on (
                  map.mastercarriercode = mstr.carriercode
                  and map.masterlevelofservicecode = mstr.servicelevelcode
                )
            ),
            vendor_contact_1 as (
              select
                nvl(
                  cast(v.vendor_cd as string),
                  cast(v.vendor_id as string)
                ) as carrier_code,
                1002 as source_system_key,
                cast(c.company as string) as carrier_name,
                cast(vt.description as string) as carrier_type,
                nvl(
                  cast(vs.external_vendor_service_cd as string),
                  'N/A'
                ) as level_of_service_code,
                nvl(cast(trim(vs.service_name) as string), 'N/A') as level_of_service_desc,
                v.vendor_id as carrier_numeric_id,
                ltrim(
                  rtrim(
                    cast(v.vendor_id as string) || ' || ' || nvl(cast(trim(vs.service_name) as string), 'N/A')
                  )
                ) as carrier_los_sduk
              from
                sc360_uat.sc360_bronze_ps.splus_nj_enterprise_contact c
                inner join sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor v on c.contact_id = v.contact_id
                inner join sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor_type vt on v.vendor_type_cd = vt.vendor_type_cd
                left join sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor_service vs on v.vendor_id = vs.vendor_id
              where
                vt.vendor_type_cd <> 'tpc'
            ),
            vendor_contact_2 as (
              select
                nvl(
                  cast(v.vendor_cd as string),
                  cast(v.vendor_id as string)
                ) as carrier_code,
                1002 as source_system_key,
                cast(c.company as string) as carrier_name,
                cast(vt.description as string) as carrier_type,
                nvl(cast(vs.service_provider_cd as string), 'N/A') as level_of_service_code,
                nvl(cast(trim(vs.service_nm) as string), 'N/A') as level_of_service_desc,
                v.vendor_id as carrier_numeric_id,
                ltrim(
                  rtrim(
                    cast(nvl(v.vendor_cd, v.vendor_id) as string) || ' || ' || nvl(cast(trim(vs.service_nm) as string), 'N/A')
                  )
                ) as carrier_los_sduk
              from
                sc360_uat.sc360_bronze_ps.splus_nj_enterprise_contact c
                inner join sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor v on c.contact_id = v.contact_id
                inner join sc360_uat.sc360_bronze_ps.splus_nj_enterprise_vendor_type vt on v.vendor_type_cd = vt.vendor_type_cd
                left join sc360_uat.sc360_bronze_ps.splus_nj_route_service_provider_service vs on v.vendor_cd = vs.service_provider_cd
              where
                vt.vendor_type_cd = 'tpc'
            ),
            vendor_contact as (
              select * from vendor_contact_1 union all select * from vendor_contact_2
            ),
            res as (
            select distinct
              vc.*,
              nvl(mrg_id.id, -99) as gld_carrier_mapped_key
            from
              vendor_contact vc
              left join mrg_id mrg_id on vc.carrier_code = mrg_id.carriercode
              and vc.level_of_service_desc = mrg_id.levelofservice
              and vc.source_system_key = 1002
              and mrg_id.sourcesystemname = 'SPLUS'
            where
              vc.carrier_los_sduk not in (
                '18472 || Trust Logistics Pte Ltd',
                'Mainfreight || Economy',
                'Mainfreight || Mainfreight 2 DAY',
                'Mainfreight || Mainfreight Economy',
                'Mainfreight || Mainfreight Next Day'
              )
            )
            select * from res;
          """
    logger.info("query : " + query)
    return query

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
        #res=set_hwm(source,table_name,start_time,pid)
        #logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        
        #optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')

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
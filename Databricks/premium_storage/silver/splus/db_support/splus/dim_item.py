# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780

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

dbutils.widgets.text("silver_dim_item_override_hwm", "","")
dbutils.widgets.get("silver_dim_item_override_hwm")
override_hwm = getArgument("silver_dim_item_override_hwm").strip()
logger.debug("silver_dim_item_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

"""
with res as (
  select
    cast(inv_sys.inventory_item_id as string) as item_id,
    1002 as source_system_key,
    inv_sys.segment1 as part_number,
    inv_sys.description as part_description,
    inv_sys.segment2 as customer_account_number,
    qry.primary_acct as primary_customer_account_number,
    inv_sys.attribute1 as item_dimensions,
    inv_sys.dimension_uom_code as item_dimensions_uom,
    cast(inv_sys.unit_length as decimal(22, 4)) as item_length,
    cast(inv_sys.unit_width as decimal(22, 4)) as item_width,
    cast(inv_sys.unit_height as decimal(22, 4)) as item_height,
    cast(inv_sys.unit_weight as decimal(22, 4)) as item_weight,
    inv_sys.weight_uom_code as item_weight_uom,
    inv_sys.list_price_per_unit as item_price,
    cast(null as string) as item_price_uom,
    inv_sys.hazard_class_id as hazmat_code,
    cast(null as string) as hazmat_flag,
    case
      when inv_sys.lot_control_code = 1 then 'serial'
      when inv_sys.lot_control_code = 2 then 'lot'
    end as serial_or_lot,
    cast(null as string) as harmonized_tariff_schedule_number,
    po_num.un_number as un_number,
    inv_sys.inventory_item_id as item_sduk,
    inv_sys.inventory_item_id as item_key,
    po_class.hazard_class as hazmat_class,
    inv_sys.global_attribute15 as strategicgoods_flag,
    nvl(inv_sys.is_deleted, 0) as is_deleted
  from
    sc360_uat.sc360_bronze_ps.splus_inv_mtl_system_items_b as inv_sys
    left join sc360_uat.sc360_bronze_ps.splus_po_po_un_numbers_tl as po_num on (inv_sys.un_number_id = po_num.un_number_id)
    left join sc360_uat.sc360_bronze_ps.splus_po_po_hazard_classes_tl as po_class on inv_sys.hazard_class_id = po_class.hazard_class_id
    left join (
      select
        item_fin.acct_nbr,
        item_fin.bin_bulk,
        item_fin.primary_acct,
        item_fin.row_num
      from
        (
          select
            distinct item_stg.acct_nbr,
            item_stg.bin_bulk,
            case
              when ltrim(rtrim(item_stg.primary_acct)) = '' then item_stg.acct_nbr
              else item_stg.primary_acct
            end as primary_acct,
            row_number() over (
              partition by item_stg.acct_nbr,
              item_stg.bin_bulk
              order by
                item_stg.acct_nbr
            ) as row_num
          from
            (
              select
                spl_tmp.creation_date as creation_date,
                spl_tmp.acct_nbr as acct_nbr,
                spl_tmp.bin_bulk as bin_bulk,
                spl_tmp.primary_acct as primary_acct,
                max(spl_tmp.creation_date) over (partition by spl_tmp.acct_nbr, spl_tmp.bin_bulk) as max_creation_date
              from
                sc360_uat.sc360_bronze_ps.splus_spldat_spl_item_templates as spl_tmp
            ) as item_stg
          where
            item_stg.creation_date = max_creation_date
        ) as item_fin
      where
        row_num = 1
    ) as qry on inv_sys.segment2 = qry.acct_nbr
    and case
      when inv_sys.lot_control_code = 2 then 1
      else 0
    end = qry.bin_bulk
  where
    inv_sys.organization_id = 543
    and inv_sys.dl_update_timestamp > (current_timestamp() - interval 30 days)
)
select * from res
"""

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query = """
            with res as (
              select
                cast(inv_sys.inventory_item_id as string) as item_id,
                1002 as source_system_key,
                inv_sys.segment1 as part_number,
                inv_sys.description as part_description,
                inv_sys.segment2 as customer_account_number,
                qry.primary_acct as primary_customer_account_number,
                inv_sys.attribute1 as item_dimensions,
                inv_sys.dimension_uom_code as item_dimensions_uom,
                cast(inv_sys.unit_length as decimal(22, 4)) as item_length,
                cast(inv_sys.unit_width as decimal(22, 4)) as item_width,
                cast(inv_sys.unit_height as decimal(22, 4)) as item_height,
                cast(inv_sys.unit_weight as decimal(22, 4)) as item_weight,
                inv_sys.weight_uom_code as item_weight_uom,
                inv_sys.list_price_per_unit as item_price,
                cast(null as string) as item_price_uom,
                inv_sys.hazard_class_id as hazmat_code,
                cast(null as string) as hazmat_flag,
                case
                  when inv_sys.lot_control_code = 1 then 'serial'
                  when inv_sys.lot_control_code = 2 then 'lot'
                end as serial_or_lot,
                cast(null as string) as harmonized_tariff_schedule_number,
                po_num.un_number as un_number,
                inv_sys.inventory_item_id as item_sduk,
                inv_sys.inventory_item_id as item_key,
                po_class.hazard_class as hazmat_class,
                inv_sys.global_attribute15 as strategicgoods_flag,
                nvl(inv_sys.is_deleted, 0) as is_deleted
              from
                sc360_uat.sc360_bronze_ps.splus_inv_mtl_system_items_b as inv_sys
                left join sc360_uat.sc360_bronze_ps.splus_po_po_un_numbers_tl as po_num on (inv_sys.un_number_id = po_num.un_number_id)
                left join sc360_uat.sc360_bronze_ps.splus_po_po_hazard_classes_tl as po_class on inv_sys.hazard_class_id = po_class.hazard_class_id
                left join (
                  select
                    item_fin.acct_nbr,
                    item_fin.bin_bulk,
                    item_fin.primary_acct,
                    item_fin.row_num
                  from
                    (
                      select
                        distinct item_stg.acct_nbr,
                        item_stg.bin_bulk,
                        case
                          when ltrim(rtrim(item_stg.primary_acct)) = '' then item_stg.acct_nbr
                          else item_stg.primary_acct
                        end as primary_acct,
                        row_number() over (
                          partition by item_stg.acct_nbr,
                          item_stg.bin_bulk
                          order by
                            item_stg.acct_nbr
                        ) as row_num
                      from
                        (
                          select
                            spl_tmp.creation_date as creation_date,
                            spl_tmp.acct_nbr as acct_nbr,
                            spl_tmp.bin_bulk as bin_bulk,
                            spl_tmp.primary_acct as primary_acct,
                            max(spl_tmp.creation_date) over (partition by spl_tmp.acct_nbr, spl_tmp.bin_bulk) as max_creation_date
                          from
                            sc360_uat.sc360_bronze_ps.splus_spldat_spl_item_templates as spl_tmp
                        ) as item_stg
                      where
                        item_stg.creation_date = max_creation_date
                    ) as item_fin
                  where
                    row_num = 1
                ) as qry on inv_sys.segment2 = qry.acct_nbr
                and case
                  when inv_sys.lot_control_code = 2 then 1
                  else 0
                end = qry.bin_bulk
              where
                inv_sys.organization_id = 543
                and inv_sys.dl_update_timestamp > (current_timestamp() - interval 30 days) -- DBSUPPORT CHANGE
            )
            select * from res
            """
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'dim_item'
    target_table = f'{schema}.{table_name}'
    source= splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'dim_item' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','ITEM_SDUK']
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
        
        #optimize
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
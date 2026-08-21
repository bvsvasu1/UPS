# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780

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

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
            SELECT
              distinct CAST(INV_SYS.INVENTORY_ITEM_ID AS STRING) ITEM_ID,
              1002 SOURCE_SYSTEM_KEY,
              INV_SYS.SEGMENT1 PART_NUMBER,
              INV_SYS.DESCRIPTION PART_DESCRIPTION,
              INV_SYS.SEGMENT2 CUSTOMER_ACCOUNT_NUMBER,
              QRY.PRIMARY_ACCT PRIMARY_CUSTOMER_ACCOUNT_NUMBER,
              INV_SYS.ATTRIBUTE1 ITEM_DIMENSIONS,
              INV_SYS.DIMENSION_UOM_CODE ITEM_DIMENSIONS_UOM,
              CAST(INV_SYS.UNIT_LENGTH as DECIMAL(22, 4)) ITEM_LENGTH,
              CAST(INV_SYS.UNIT_WIDTH AS DECIMAL(22, 4)) ITEM_WIDTH,
              CAST(INV_SYS.UNIT_HEIGHT AS DECIMAL(22, 4)) ITEM_HEIGHT,
              CAST(INV_SYS.UNIT_WEIGHT AS DECIMAL(22, 4)) ITEM_WEIGHT,
              INV_SYS.WEIGHT_UOM_CODE ITEM_WEIGHT_UOM,
              INV_SYS.LIST_PRICE_PER_UNIT ITEM_PRICE,
              cast(NULL as string) ITEM_PRICE_UOM,
              INV_SYS.HAZARD_CLASS_ID HAZMAT_CODE,
              cast(NULL as string) HAZMAT_FLAG,
              CASE
                WHEN INV_SYS.LOT_CONTROL_CODE = 1 THEN 'SERIAL'
                WHEN INV_SYS.LOT_CONTROL_CODE = 2 THEN 'LOT'
              END SERIAL_OR_LOT,
              cast(NULL as string) HARMONIZED_TARIFF_SCHEDULE_NUMBER,
              PO_NUM.UN_NUMBER UN_NUMBER,
              INV_SYS.INVENTORY_ITEM_ID ITEM_SDUK,
              INV_SYS.INVENTORY_ITEM_ID ITEM_KEY,
              PO_CLASS.HAZARD_CLASS HAZMAT_CLASS,
              INV_SYS.GLOBAL_ATTRIBUTE15 STRATEGICGOODS_FLAG ---coalesce(INV_SYS.GLOBAL_ATTRIBUTE15,null) STRATEGICGOODS_FLAG
              ,nvl(INV_SYS.is_deleted, 0) is_deleted
            FROM
              {splus_inv_mtl_system_items_b} INV_SYS
              LEFT JOIN {splus_po_po_un_numbers_tl} PO_NUM ON (INV_SYS.UN_NUMBER_ID = PO_NUM.UN_NUMBER_ID)
              LEFT JOIN {splus_po_po_hazard_classes_tl} PO_CLASS ON INV_SYS.HAZARD_CLASS_ID = PO_CLASS.HAZARD_CLASS_ID
              LEFT JOIN (
               SELECT
                  ITEM_FIN.ACCT_NBR,
                  ITEM_FIN.BIN_BULK,
                  ITEM_FIN.PRIMARY_ACCT,
                 ITEM_FIN.ROW_NUM
                FROM
                  (
                    select
                      distinct ITEM_STG.ACCT_NBR,
                      ITEM_STG.BIN_BULK,case
                        when ltrim(rtrim(ITEM_STG.PRIMARY_ACCT)) = '' then ITEM_STG.ACCT_NBR
                        else ITEM_STG.PRIMARY_ACCT
                      end PRIMARY_ACCT,
                      ROW_NUMBER() OVER (
                        partition BY ITEM_STG.ACCT_NBR,
                        ITEM_STG.BIN_BULK
                        order by
                          ITEM_STG.ACCT_NBR
                      ) AS ROW_NUM
                    from
                      (
                        select              
                          SPL_TMP.CREATION_DATE CREATION_DATE,
                          SPL_TMP.ACCT_NBR ACCT_NBR,
                          SPL_TMP.BIN_BULK BIN_BULK,
                          SPL_TMP.PRIMARY_ACCT PRIMARY_ACCT,
                          max(SPL_TMP.CREATION_DATE) over (partition by SPL_TMP.ACCT_NBR, SPL_TMP.BIN_BULK) MAX_CREATION_DATE
                        from
                          {splus_spldat_spl_item_templates} SPL_TMP
                      ) ITEM_STG
                    where
                      ITEM_STG.CREATION_DATE = MAX_CREATION_DATE
                  ) ITEM_FIN
                WHERE
                  ROW_NUM = 1
              ) qry ON INV_SYS.SEGMENT2 = QRY.ACCT_NBR ---AND IIF(A.LOT_CONTROL_CODE = 2, 1, 0) = QRY.BIN_BULK
              AND CASE
                WHEN INV_SYS.LOT_CONTROL_CODE = 2 THEN 1
                ELSE 0
              END = QRY.BIN_BULK
            WHERE
              INV_SYS.ORGANIZATION_ID = 543
              AND INV_SYS.dl_update_timestamp >= '{hwm}'
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key))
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
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        
        #optimize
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

# COMMAND ----------


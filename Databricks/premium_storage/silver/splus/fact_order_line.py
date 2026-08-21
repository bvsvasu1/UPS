# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC <br>PS-0.2 Nikhil Dhand cw000001745 Added account id filter </br>
# MAGIC <br>c0.1 aaded offset value cw000001913 </br>
# MAGIC <br>c0.2 added missing comma LOFST_OL_CANCELLED_DATE, </br>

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

dbutils.widgets.text("silver_fact_order_line_override_hwm", "","")
dbutils.widgets.get("silver_fact_order_line_override_hwm")
override_hwm = getArgument("silver_fact_order_line_override_hwm").strip()
logger.debug("silver_fact_order_line_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

dbutils.widgets.text("Account_id", "","")
dbutils.widgets.get("Account_id")
Account_id = getArgument("Account_id").strip()
Account_id = "','".join(Account_id.split(','))
Account_id = Account_id if Account_id == "" else f"('{Account_id}')"
logger.debug("Account_id: " + Account_id)


# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,cond):
    logger.debug("hwm: " + str(hwm))
    query =("""
               WITH ORDER_LINE_DATES AS (
                SELECT
                  SOURCE_SYSTEM_KEY,
                  UPS_ORDER_NUMBER,
                  ORDER_LINE_SDUK,
                  ORDER_LINE_CREATED_DATE,
                  UTC_ORDER_LINE_CREATED_DATE,
                  LOFST_ORDER_LINE_CREATED_DATE,
                  TZ_OFFSET_ORDER_LINE_CREATED_DATE,    --c0.1
                  OL_PICK_RELEASED_DATE,
                  UTC_OL_PICK_RELEASED_DATE,
                  LOFST_OL_PICK_RELEASED_DATE AS LOFST_OL_PICK_RELEASED_DATE,
                  TZ_OFFSET_OL_PICK_RELEASED_DATE,  --c0.1
                  OL_PICKED_DATE,
                  UTC_OL_PICKED_DATE,
                  LOFST_OL_PICKED_DATE,
                  TZ_OFFSET_OL_PICKED_DATE, --c0.1
                  OL_SHIPPED_DATE,
                  UTC_OL_SHIPPED_DATE,
                  LOFST_OL_SHIPPED_DATE,
                  TZ_OFFSET_OL_SHIPPED_DATE,    --c0.1
                  OL_CANCELLED_DATE,
                  UTC_OL_CANCELLED_DATE,
                  LOFST_OL_CANCELLED_DATE, --c0.2
                  TZ_OFFSET_OL_CANCELLED_DATE   --c0.1
                FROM
                  (
                    SELECT
                      1002 SOURCE_SYSTEM_KEY,
                      O.ORDER_ID UPS_ORDER_NUMBER,
                      IL.INVENTORY_LINE_ID ORDER_LINE_SDUK,
                      from_utc_timestamp(SRL.CREATION_DATE, MTZO.MAPPED_TIME_ZONE_NM) ORDER_LINE_CREATED_DATE,
                      SRL.CREATION_DATE UTC_ORDER_LINE_CREATED_DATE,
                      SRL.CREATION_DATE LOFST_ORDER_LINE_CREATED_DATE,
                      cast((timestampdiff(minute,SRL.CREATION_DATE,from_utc_timestamp(SRL.CREATION_DATE, MTZO.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_LINE_CREATED_DATE,    --c0.1
                      from_utc_timestamp(SRL.PICK_RELEASED_DATE, MTZO.MAPPED_TIME_ZONE_NM) OL_PICK_RELEASED_DATE,
                      SRL.PICK_RELEASED_DATE UTC_OL_PICK_RELEASED_DATE,
                      SRL.PICK_RELEASED_DATE LOFST_OL_PICK_RELEASED_DATE,
                      cast((timestampdiff(minute,SRL.PICK_RELEASED_DATE,from_utc_timestamp(SRL.PICK_RELEASED_DATE, MTZO.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_OL_PICK_RELEASED_DATE,  --c0.1
                      from_utc_timestamp(SRL.PICKED_DATE, MTZO.MAPPED_TIME_ZONE_NM) OL_PICKED_DATE,
                      SRL.PICKED_DATE UTC_OL_PICKED_DATE,
                      SRL.PICKED_DATE LOFST_OL_PICKED_DATE,
                      cast((timestampdiff(minute,SRL.PICKED_DATE,from_utc_timestamp(SRL.PICKED_DATE, MTZO.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_OL_PICKED_DATE, --c0.1
                      from_utc_timestamp(SRL.SHIPPED_DATE, MTZO.MAPPED_TIME_ZONE_NM) OL_SHIPPED_DATE,
                      SRL.SHIPPED_DATE UTC_OL_SHIPPED_DATE,
                      SRL.SHIPPED_DATE LOFST_OL_SHIPPED_DATE,
                      cast((timestampdiff(minute,SRL.SHIPPED_DATE,from_utc_timestamp(SRL.SHIPPED_DATE, MTZO.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_OL_SHIPPED_DATE,    --c0.1
                      from_utc_timestamp(SRL.CANCELLED_DATE, MTZO.MAPPED_TIME_ZONE_NM) OL_CANCELLED_DATE,
                      SRL.CANCELLED_DATE UTC_OL_CANCELLED_DATE,
                      SRL.CANCELLED_DATE LOFST_OL_CANCELLED_DATE,
                      cast((timestampdiff(minute,SRL.CANCELLED_DATE,from_utc_timestamp(SRL.CANCELLED_DATE, MTZO.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_OL_CANCELLED_DATE,  --c0.1
                      ROW_NUMBER() OVER (
                        PARTITION BY IL.INVENTORY_LINE_ID,
                        IL.ORDER_ID
                        ORDER BY
                          SRL.CREATION_DATE DESC
                      ) RNK
                    FROM
                      {splus_spldat_spl_request_lines_ext} SRL
                      INNER JOIN {splus_nj_enterprise_inventory_line} IL ON (
                        SRL.ORIGINAL_SYSTEM_REFERENCE = IL.ORDER_ID
                        AND SRL.ORIGINAL_SYSTEM_LINE_REFERENCE = IL.INVENTORY_LINE_ID
                      )
                      INNER JOIN {splus_nj_enterprise_orders} O ON (SRL.ORIGINAL_SYSTEM_REFERENCE = O.ORDER_ID)
                      LEFT JOIN {splus_nj_enterprise_contact} CO ON (O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
                      LEFT JOIN {map_time_zone} MTZO ON (
                        COALESCE(O.ORIGIN_TIME_ZONE_NM, CO.TIME_ZONE_NM) = MTZO.TIME_ZONE_NM
                      )
                      WHERE IL.dl_update_timestamp >= '{hwm}'
                  )
                WHERE
                  RNK = 1
              ),
              FOL AS (
                SELECT
                  1002 SOURCE_SYSTEM_KEY,
                  O.ORDER_ID UPS_ORDER_NUMBER,
                  IL.INVENTORY_LINE_ID UPS_ORDER_LINE_NUMBER,
                  O.INVENTORY_ORDER_TYPE DC_FSL_FLAG,
                  IL.INVENTORY_LINE_STATUS_CD SOURCE_ORDER_LINE_STATUS,
                  CAST(NULL AS STRING) SOURCE_ORDER_LINE_SUB_STATUS,
                  CASE
                    WHEN O.CANCELLED_IND = 1 THEN 'Y'
                    ELSE 'N'
                  END ORDER_CANCELLED_FLAG,CASE
                    WHEN IL.INVENTORY_LINE_STATUS_CD = 'cancelled' THEN 'Y'
                    ELSE 'N'
                  END ORDER_LINE_CANCELLED_FLAG,
                  from_utc_timestamp(O.DISPATCHED_DTM, MTZO.MAPPED_TIME_ZONE_NM) ORDER_PLACED_DATE,
                  O.DISPATCHED_DTM UTC_ORDER_PLACED_DATE,
                  date_format(
                    from_utc_timestamp(O.DISPATCHED_DTM, MTZO.MAPPED_TIME_ZONE_NM),
                    'yyyyMMdd'
                  ) ORDER_PLACED_DATE_KEY,
                  hour(
                    from_utc_timestamp(O.DISPATCHED_DTM, MTZO.MAPPED_TIME_ZONE_NM)
                  ) ORDER_PLACED_TIME_KEY,
                  O.DISPATCHED_DTM LOFST_ORDER_PLACED_DATE,
                  cast((timestampdiff(minute,O.DISPATCHED_DTM,from_utc_timestamp(O.DISPATCHED_DTM, MTZO.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_PLACED_DATE,  --c0.1
                  from_utc_timestamp(IL.CREATED_DTM, MTZO.MAPPED_TIME_ZONE_NM) ORDER_LINE_CREATED_DATE,
                  IL.CREATED_DTM UTC_ORDER_LINE_CREATED_DATE,
                  IL.CREATED_DTM LOFST_ORDER_LINE_CREATED_DATE,
                  cast((timestampdiff(minute,IL.CREATED_DTM,from_utc_timestamp(IL.CREATED_DTM, MTZO.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_LINE_CREATED_DATE,    --c0.1
                  date_format(
                    from_utc_timestamp(IL.CREATED_DTM, MTZO.MAPPED_TIME_ZONE_NM),
                    'yyyyMMdd'
                  ) OL_CREATED_DATE_KEY,
                  hour(
                    from_utc_timestamp(IL.CREATED_DTM, MTZO.MAPPED_TIME_ZONE_NM)
                  ) OL_CREATED_TIME_KEY,
                  1 ORDER_LINE_COUNT,
                  IL.QUANTITY ORDER_LINE_QUANTITY,
                  IL.INVENTORY_LINE_ID ORDER_LINE_SDUK,
                  O.ACCOUNT_ID CUSTOMER_ACCOUNT_SDUK,CASE
                    WHEN UPPER(CO.LOCATION_CODE_TYPE_CD) = 'WH' THEN CO.LOCATION_CODE
                    ELSE NULL
                  END WAREHOUSE_SDUK,
                  O.SERVICE_ID SERVICE_SDUK,
                  CO.CONTACT_ID ORIGIN_LOCATION_SDUK,
                  CD.CONTACT_ID DESTINATION_LOCATION_SDUK,
                  IL.INVENTORY_ITEM_ID ITEM_SDUK,
                  CANCEL_REASON CANCEL_REASON,CASE
                    WHEN IL.INVENTORY_LINE_STATUS_CD = 'cancelled' THEN IL.LAST_UPDATED_DTM
                    ELSE NULL
                  END OL_CANCELLED_DATE,CASE
                    WHEN IL.INVENTORY_LINE_STATUS_CD = 'cancelled' THEN from_utc_timestamp(IL.LAST_UPDATED_DTM, "+00:00")
                    ELSE NULL
                  END UTC_OL_CANCELLED_DATE,CASE
                    WHEN IL.INVENTORY_LINE_STATUS_CD = 'cancelled' THEN CAST(IL.LAST_UPDATED_DTM AS TIMESTAMP)
                    ELSE NULL
                  END LOFST_OL_CANCELLED_DATE,
                  cast((timestampdiff(minute,CASE
                    WHEN IL.INVENTORY_LINE_STATUS_CD = 'cancelled' THEN IL.LAST_UPDATED_DTM
                    ELSE NULL
                  END,
                  CASE
                    WHEN IL.INVENTORY_LINE_STATUS_CD = 'cancelled' THEN from_utc_timestamp(IL.LAST_UPDATED_DTM, "+00:00")
                    ELSE NULL
                  END)/60) as decimal(4,2)) AS TZ_OFFSET_OL_CANCELLED_DATE, --c0.1
                  (
                    SELECT
                      MAX(VALUE)
                    FROM
                      {splus_nj_enterprise_inventory_line_reference_field} ILF
                    where
                      IL.INVENTORY_LINE_ID = ILF.INVENTORY_LINE_ID
                      and UPPER(ILF.REFERENCE_FIELD_LABEL) LIKE '%REF%1'
                  ) UPS_ORDER_LINE_REF_VALUE_1,(
                    SELECT
                      MAX(VALUE)
                    FROM
                      {splus_nj_enterprise_inventory_line_reference_field} ILF
                    where
                      IL.INVENTORY_LINE_ID = ILF.INVENTORY_LINE_ID
                      and UPPER(ILF.REFERENCE_FIELD_LABEL) LIKE '%REF%2'
                  ) UPS_ORDER_LINE_REF_VALUE_2,(
                    SELECT
                      MAX(VALUE)
                    FROM
                      {splus_nj_enterprise_inventory_line_reference_field} ILF
                    where
                      IL.INVENTORY_LINE_ID = ILF.INVENTORY_LINE_ID
                      and UPPER(ILF.REFERENCE_FIELD_LABEL) LIKE '%REF%3'
                  ) UPS_ORDER_LINE_REF_VALUE_3,(
                    SELECT
                      MAX(VALUE)
                    FROM
                      {splus_nj_enterprise_inventory_line_reference_field} ILF
                    where
                      IL.INVENTORY_LINE_ID = ILF.INVENTORY_LINE_ID
                      and UPPER(ILF.REFERENCE_FIELD_LABEL) LIKE '%REF%4'
                  ) UPS_ORDER_LINE_REF_VALUE_4,(
                    SELECT
                      MAX(VALUE)
                    FROM
                      {splus_nj_enterprise_inventory_line_reference_field} ILF
                    where
                      IL.INVENTORY_LINE_ID = ILF.INVENTORY_LINE_ID
                      and UPPER(ILF.REFERENCE_FIELD_LABEL) LIKE '%REF%5'
                  ) UPS_ORDER_LINE_REF_VALUE_5,
                  greatest(IL.is_deleted, o.is_deleted) as is_deleted
                FROM
                  {splus_nj_enterprise_inventory_line} IL
                  INNER JOIN {splus_nj_enterprise_orders} O ON (IL.ORDER_ID = O.ORDER_ID)
                  left JOIN {splus_nj_enterprise_account} ACC ON (O.ACCOUNT_ID = ACC.ACCOUNT_ID)
                  LEFT JOIN {splus_nj_enterprise_contact} CO ON (O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
                  LEFT JOIN {splus_nj_enterprise_contact} CD ON (O.DEST_CONTACT_ID = CD.CONTACT_ID)
                  LEFT JOIN {map_time_zone} MTZO ON (
                    IFNULL(O.ORIGIN_TIME_ZONE_NM, CO.TIME_ZONE_NM) = MTZO.TIME_ZONE_NM
                  )
                  LEFT JOIN {map_time_zone} MTZD ON (O.DEST_TIME_ZONE_NM = MTZD.TIME_ZONE_NM)
                  where IL.dl_update_timestamp >= '{hwm}'
              ),
              SHIPPED_QTY AS (
                SELECT
                  1002 SOURCE_SYSTEM_KEY,
                  IL.INVENTORY_LINE_ID ORDER_LINE_SDUK,
                  SUM(ILD.QUANTITY) SHIPPED_QUANTITY
                FROM
                  {splus_nj_enterprise_inventory_line_detail} ILD
                  INNER JOIN {splus_nj_enterprise_inventory_line} IL ON (ILD.INVENTORY_LINE_ID = IL.INVENTORY_LINE_ID)
                WHERE
                  IL.INVENTORY_LINE_STATUS_CD in ("shipped", "partially shipped")
                  AND EXISTS (
                    SELECT
                      1
                    FROM
                      {splus_nj_enterprise_inventory_line_detail} ILDINC
                    WHERE
                      ILD.INVENTORY_LINE_ID = ILDINC.INVENTORY_LINE_ID
                      and ILDINC.dl_update_timestamp >= '{hwm}'
                  )
                GROUP BY
                  IL.INVENTORY_LINE_ID
              )
              SELECT
                FOL.SOURCE_SYSTEM_KEY,
                FOL.UPS_ORDER_NUMBER,
                FOL.UPS_ORDER_LINE_NUMBER,
                FOL.DC_FSL_FLAG,
                FOL.SOURCE_ORDER_LINE_STATUS,
                FOL.SOURCE_ORDER_LINE_SUB_STATUS,
                FOL.ORDER_CANCELLED_FLAG,
                FOL.ORDER_LINE_CANCELLED_FLAG,
                FOL.ORDER_PLACED_DATE,
                FOL.UTC_ORDER_PLACED_DATE,
                date_format(UTC_ORDER_PLACED_DATE, 'yyyyMM') UTC_ORDER_PLACED_MONTH_PART_KEY,
                FOL.ORDER_PLACED_DATE_KEY,
                FOL.ORDER_PLACED_TIME_KEY,
                FOL.LOFST_ORDER_PLACED_DATE,
                FOL.TZ_OFFSET_ORDER_PLACED_DATE,    --c0.1
                NVL(
                  OLD.ORDER_LINE_CREATED_DATE,
                  FOL.ORDER_LINE_CREATED_DATE
                ) ORDER_LINE_CREATED_DATE,
                NVL(
                  OLD.UTC_ORDER_LINE_CREATED_DATE,
                  FOL.UTC_ORDER_LINE_CREATED_DATE
                ) UTC_ORDER_LINE_CREATED_DATE,
                NVL(
                  OLD.LOFST_ORDER_LINE_CREATED_DATE,
                  FOL.LOFST_ORDER_LINE_CREATED_DATE
                ) LOFST_ORDER_LINE_CREATED_DATE,
                NVL(
                  OLD.TZ_OFFSET_ORDER_LINE_CREATED_DATE,
                  FOL.TZ_OFFSET_ORDER_LINE_CREATED_DATE
                ) TZ_OFFSET_ORDER_LINE_CREATED_DATE,    --c0.1
                NVL(
                  date_format(OLD.ORDER_LINE_CREATED_DATE, 'yyyyMMdd'),
                  FOL.OL_CREATED_DATE_KEY
                ) OL_CREATED_DATE_KEY,
                NVL(
                  hour(OLD.ORDER_LINE_CREATED_DATE),
                  FOL.OL_CREATED_TIME_KEY
                ) OL_CREATED_TIME_KEY,
                OLD.OL_PICK_RELEASED_DATE,
                OLD.UTC_OL_PICK_RELEASED_DATE,
                OLD.LOFST_OL_PICK_RELEASED_DATE,
                OLD.TZ_OFFSET_OL_PICK_RELEASED_DATE, --c0.1
                date_format(OLD.OL_PICK_RELEASED_DATE, 'yyyyMMdd') OL_PICK_RELEASED_DATE_KEY,
                hour(OLD.OL_PICK_RELEASED_DATE) OL_PICK_RELEASED_TIME_KEY,
                OLD.OL_PICKED_DATE,
                OLD.UTC_OL_PICKED_DATE,
                OLD.LOFST_OL_PICKED_DATE,
                OLD.TZ_OFFSET_OL_PICKED_DATE,   --c0.1
                date_format(OLD.OL_PICKED_DATE, 'yyyyMMdd') OL_PICKED_DATE_KEY,
                hour(OLD.OL_PICKED_DATE) OL_PICKED_TIME_KEY,
                OLD.OL_SHIPPED_DATE,
                OLD.UTC_OL_SHIPPED_DATE,
                OLD.LOFST_OL_SHIPPED_DATE,
                OLD.TZ_OFFSET_OL_SHIPPED_DATE,  --c0.1
                date_format(OLD.OL_SHIPPED_DATE, 'yyyyMMdd') OL_SHIPPED_DATE_KEY,
                hour(OLD.OL_SHIPPED_DATE) OL_SHIPPED_TIME_KEY,
                FOL.ORDER_LINE_COUNT,
                FOL.ORDER_LINE_QUANTITY,
                FOL.ORDER_LINE_SDUK,
                FOL.CUSTOMER_ACCOUNT_SDUK CLIENT_SDUK,
                FOL.WAREHOUSE_SDUK,
                FOL.SERVICE_SDUK,
                FOL.ORIGIN_LOCATION_SDUK,
                FOL.DESTINATION_LOCATION_SDUK,
                FOL.ITEM_SDUK,
                FOL.CANCEL_REASON,
                NVL(OLD.OL_CANCELLED_DATE, FOL.OL_CANCELLED_DATE) OL_CANCELLED_DATE,
                NVL(
                  OLD.UTC_OL_CANCELLED_DATE,
                  FOL.UTC_OL_CANCELLED_DATE
                ) UTC_OL_CANCELLED_DATE,
                NVL(
                  OLD.LOFST_OL_CANCELLED_DATE,
                  FOL.LOFST_OL_CANCELLED_DATE
                ) LOFST_OL_CANCELLED_DATE,
                NVL(
                  OLD.TZ_OFFSET_OL_CANCELLED_DATE,
                  FOL.TZ_OFFSET_OL_CANCELLED_DATE
                ) TZ_OFFSET_OL_CANCELLED_DATE,  --c0.1
                date_format(OLD.OL_CANCELLED_DATE, 'yyyyMMdd') OL_CANCELLED_DATE_KEY,
                hour(OLD.OL_CANCELLED_DATE) OL_CANCELLED_TIME_KEY,
                FOL.UPS_ORDER_LINE_REF_VALUE_1,
                FOL.UPS_ORDER_LINE_REF_VALUE_2,
                FOL.UPS_ORDER_LINE_REF_VALUE_3,
                FOL.UPS_ORDER_LINE_REF_VALUE_4,
                FOL.UPS_ORDER_LINE_REF_VALUE_5,
                SQ.SHIPPED_QUANTITY,
                FOL.is_deleted
              FROM
                FOL FOL
                LEFT JOIN ORDER_LINE_DATES OLD ON FOL.SOURCE_SYSTEM_KEY = OLD.SOURCE_SYSTEM_KEY
                AND FOL.ORDER_LINE_SDUK = OLD.ORDER_LINE_SDUK
                LEFT JOIN SHIPPED_QTY SQ ON FOL.SOURCE_SYSTEM_KEY = SQ.SOURCE_SYSTEM_KEY
                AND FOL.ORDER_LINE_SDUK = SQ.ORDER_LINE_SDUK
                WHERE {cond} --PS-0.2
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,cond=cond))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')

    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_order_line'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################


    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_order_line' ####Notebook name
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
        #PS-0.2
        cond = '1=1' if Account_id == '' else '''FOL.CUSTOMER_ACCOUNT_SDUK in (select CUSTOMER_ACCOUNT_SDUK from {dim_customer} ACC where nvl(ACC.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') in {Account_id})'''.format(**source_tables,Account_id = Account_id)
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
        primary_keys = ['SOURCE_SYSTEM_KEY','ORDER_LINE_SDUK']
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



# COMMAND ----------


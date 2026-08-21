# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC vc.0  Venkata Ramayanam -BUG 129733 - To fix the reference value   
# MAGIC c1.0 - Bug fix 140201
# MAGIC UPSIT1.1 Updated optimize function for liquid clustering- Yamini Potturi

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

dbutils.widgets.text("silver_fact_order_reference_override_hwm", "","")
dbutils.widgets.get("silver_fact_order_reference_override_hwm")
override_hwm = getArgument("silver_fact_order_reference_override_hwm").strip()
logger.debug("silver_fact_order_reference_override_hwm: " + override_hwm)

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
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select
                  distinct C.CREATION_MONTH_KEY
                FROM
                  {splus_nj_enterprise_orders} C
                WHERE
                  C.dl_update_timestamp >= '{hwm}'
              union
              select
                  distinct C.CREATION_MONTH_KEY
                FROM
                  {splus_nj_enterprise_reference_field} C
                WHERE
                  C.dl_update_timestamp >= '{hwm}'
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
  WITH union_query as (
  WITH CTE_REFERENCE_FIELD as (
    SELECT
      DISTINCT 1002 SOURCE_SYSTEM_KEY,
      ORDER_ID,
      VALUE,
      sequence_number,
      FIELD_LABEL,
      CREATION_DATE_KEY,
      CREATION_MONTH_KEY
    FROM
      {splus_nj_enterprise_reference_field} RF
    WHERE
      lower(FIELD_LABEL) in ('route code', 'order type')
      AND RF.VALUE_SEQUENCE = 0
      AND RF.VALUE IS NOT NULL
      AND RF.{part_key}
      RF.dl_update_timestamp > '{hwm}'
  ),
  ORDERS as (
    Select
      DISTINCT ORDER_ID,
      CURRENT_SEGMENT,
      CREATION_DATE_KEY,
      CREATION_MONTH_KEY
    FROM
      {splus_nj_enterprise_orders}
      WHERE {part_key} dl_update_timestamp > '{hwm}'
  ),
  order_notes as (
    select
      ORDER_ID,
      NOTE
    from
      {splus_nj_enterprise_order_notes}
    WHERE
      lower(NOTE) LIKE 'order cancelled:%'
  ),
  ROUTE_SEGMENT AS (
    select
      SCHEDULE_ID,
      SEGMENT_ID,
      AUTO_DISPATCH_STATUS
    from
      {splus_nj_enterprise_route_segment} RS
    where
      UPPER(RS.AUTO_DISPATCH_STATUS) = 'AD'
      OR UPPER(RS.AUTO_DISPATCH_STATUS) = 'ADF'
  ),
  max_dtm AS (
    SELECT
      ORDER_ID,
      SEQUENCE_NUMBER,
      MAX(LAST_UPDATED_DTM) MAX_LAST_UPDATED_DTM,
      MIN(CREATION_DATE_KEY) CREATION_DATE_KEY,
      min(CREATION_MONTH_KEY) CREATION_MONTH_KEY
    FROM
      {splus_nj_enterprise_reference_field} ORF
      where {part_key} ORF.dl_update_timestamp > '{hwm}'
    GROUP BY
      ORDER_ID,
      SEQUENCE_NUMBER
  )
  SELECT
    routecd.SOURCE_SYSTEM_KEY,
    routecd.ORDER_ID as UPS_ORDER_NUMBER,
    routecd.ORDER_ID as ORDER_REFERENCE_SDUK,
    'Route Code' as ORDER_REF_1_LABEL,
    null as ORDER_REF_2_LABEL,
    null as ORDER_REF_3_LABEL,
    null as ORDER_REF_4_LABEL,
    null as ORDER_REF_5_LABEL,
    routecd.VALUE as ORDER_REF_1_VALUE,
    null as ORDER_REF_2_VALUE,
    null as ORDER_REF_3_VALUE,
    null as ORDER_REF_4_VALUE,
    null as ORDER_REF_5_VALUE,
    1 as QUERY_SEQUENCE,
    'Q1' QUERY_REF,
    null as ORDER_REF_6_LABEL,
    null as ORDER_REF_7_LABEL,
    null as ORDER_REF_8_LABEL,
    null as ORDER_REF_9_LABEL,
    null as ORDER_REF_10_LABEL,
    null as ORDER_REF_11_LABEL,
    null as ORDER_REF_12_LABEL,
    null as ORDER_REF_13_LABEL,
    null as ORDER_REF_14_LABEL,
    null as ORDER_REF_15_LABEL,
    null as ORDER_REF_6_VALUE,
    null as ORDER_REF_7_VALUE,
    null as ORDER_REF_8_VALUE,
    null as ORDER_REF_9_VALUE,
    null as ORDER_REF_10_VALUE,
    null as ORDER_REF_11_VALUE,
    null as ORDER_REF_12_VALUE,
    null as ORDER_REF_13_VALUE,
    null as ORDER_REF_14_VALUE,
    null as ORDER_REF_15_VALUE,
    routecd.CREATION_DATE_KEY,
    routecd.CREATION_MONTH_KEY
  FROM
    CTE_REFERENCE_FIELD routecd
  WHERE
    lower(FIELD_LABEL) = 'route code'
  UNION ALL
  SELECT
    DISTINCT ordertp.SOURCE_SYSTEM_KEY,
    ordertp.UPS_ORDER_NUMBER,
    ordertp.ORDER_REFERENCE_SDUK,
    ordertp.ORDER_REF_1_LABEL,
    ordertp.ORDER_REF_2_LABEL,
    null as ORDER_REF_3_LABEL,
    null as ORDER_REF_4_LABEL,
    null as ORDER_REF_5_LABEL,
    ordertp.ORDER_REF_1_VALUE,
    ordertp.ORDER_REF_2_VALUE,
    null as ORDER_REF_3_VALUE,
    null as ORDER_REF_4_VALUE,
    null as ORDER_REF_5_VALUE,
    1 as QUERY_SEQUENCE,
    'Q2' QUERY_REF,
    null as ORDER_REF_6_LABEL,
    null as ORDER_REF_7_LABEL,
    null as ORDER_REF_8_LABEL,
    null as ORDER_REF_9_LABEL,
    null as ORDER_REF_10_LABEL,
    null as ORDER_REF_11_LABEL,
    null as ORDER_REF_12_LABEL,
    null as ORDER_REF_13_LABEL,
    null as ORDER_REF_14_LABEL,
    null as ORDER_REF_15_LABEL,
    null as ORDER_REF_6_VALUE,
    null as ORDER_REF_7_VALUE,
    null as ORDER_REF_8_VALUE,
    null as ORDER_REF_9_VALUE,
    null as ORDER_REF_10_VALUE,
    null as ORDER_REF_11_VALUE,
    null as ORDER_REF_12_VALUE,
    null as ORDER_REF_13_VALUE,
    null as ORDER_REF_14_VALUE,
    null as ORDER_REF_15_VALUE,
    ordertp.CREATION_DATE_KEY,
    ordertp.CREATION_MONTH_KEY
  FROM(
      SELECT
        SOURCE_SYSTEM_KEY,
        ORDER_ID as UPS_ORDER_NUMBER,
        ORDER_ID as ORDER_REFERENCE_SDUK,
        null as ORDER_REF_1_LABEL,
        'Client Order Type' as ORDER_REF_2_LABEL,
        null as ORDER_REF_1_VALUE,
        VALUE as ORDER_REF_2_VALUE,
        CREATION_DATE_KEY,
        CREATION_MONTH_KEY,
        ROW_NUMBER() OVER (
          PARTITION BY ORDER_ID
          ORDER BY
            sequence_number DESC
        ) as ROW_NUM
      FROM
        CTE_REFERENCE_FIELD
      WHERE
        lower(FIELD_LABEL) = 'order type'
    ) ordertp
  WHERE
    ROW_NUM = 1
  UNION ALL
  SELECT
    DISTINCT 1002 SOURCE_SYSTEM_KEY,
    ORD.ORDER_ID as UPS_ORDER_NUMBER,
    ORD.ORDER_ID as ORDER_REFERENCE_SDUK,    --c1.0
    null as ORDER_REF_1_LABEL,
    null as ORDER_REF_2_LABEL,
    'Cancelled Reason Code' as ORDER_REF_3_LABEL,
    null as ORDER_REF_4_LABEL,
    null as ORDER_REF_5_LABEL,
    null as ORDER_REF_1_VALUE,
    null as ORDER_REF_2_VALUE,
    REPLACE(ORDN.NOTE, 'Order cancelled:', '') as ORDER_REF_3_VALUE,
    null as ORDER_REF_4_VALUE,
    null as ORDER_REF_5_VALUE,
    --ORD.ORDER_ID as ORDER_REFERENCE_SDUK,   --c1.0
    1 as QUERY_SEQUENCE,
    'Q3' QUERY_REF,
    null as ORDER_REF_6_LABEL,
    null as ORDER_REF_7_LABEL,
    null as ORDER_REF_8_LABEL,
    null as ORDER_REF_9_LABEL,
    null as ORDER_REF_10_LABEL,
    null as ORDER_REF_11_LABEL,
    null as ORDER_REF_12_LABEL,
    null as ORDER_REF_13_LABEL,
    null as ORDER_REF_14_LABEL,
    null as ORDER_REF_15_LABEL,
    null as ORDER_REF_6_VALUE,
    null as ORDER_REF_7_VALUE,
    null as ORDER_REF_8_VALUE,
    null as ORDER_REF_9_VALUE,
    null as ORDER_REF_10_VALUE,
    null as ORDER_REF_11_VALUE,
    null as ORDER_REF_12_VALUE,
    null as ORDER_REF_13_VALUE,
    null as ORDER_REF_14_VALUE,
    null as ORDER_REF_15_VALUE,
    ORD.CREATION_DATE_KEY,
    ORD.CREATION_MONTH_KEY
  FROM
    order_notes ORDN
    INNER JOIN ORDERS ORD ON ORDN.ORDER_ID = ORD.ORDER_ID
  UNION ALL
  SELECT
    DISTINCT 1002 SOURCE_SYSTEM_KEY,
    ORD.ORDER_ID as UPS_ORDER_NUMBER,
    ORD.ORDER_ID as ORDER_REFERENCE_SDUK,   --c1.0
    null as ORDER_REF_1_LABEL,
    null as ORDER_REF_2_LABEL,
    null as ORDER_REF_3_LABEL,
    'LogiNext Order Flag' as ORDER_REF_4_LABEL,
    'LogiNext Order Current Segment' as ORDER_REF_5_LABEL,  --c1.0
    null as ORDER_REF_1_VALUE,
    null as ORDER_REF_2_VALUE,
    null as ORDER_REF_3_VALUE,
    CASE
      WHEN RS.AUTO_DISPATCH_STATUS IS NOT NULL THEN 'Y'
      ELSE 'N'
    END ORDER_REF_4_VALUE,
   -- ORD.ORDER_ID as ORDER_REFERENCE_SDUK,  --c1.0
   -- 'LogiNext Order Current Segment' as ORDER_REF_5_LABEL,  --c1.0
    ORD.CURRENT_SEGMENT as ORDER_REF_5_VALUE,
    1 as QUERY_SEQUENCE,
    'Q5' QUERY_REF,
    null as ORDER_REF_6_LABEL,
    null as ORDER_REF_7_LABEL,
    null as ORDER_REF_8_LABEL,
    null as ORDER_REF_9_LABEL,
    null as ORDER_REF_10_LABEL,
    null as ORDER_REF_11_LABEL,
    null as ORDER_REF_12_LABEL,
    null as ORDER_REF_13_LABEL,
    null as ORDER_REF_14_LABEL,
    null as ORDER_REF_15_LABEL,
    null as ORDER_REF_6_VALUE,
    null as ORDER_REF_7_VALUE,
    null as ORDER_REF_8_VALUE,
    null as ORDER_REF_9_VALUE,
    null as ORDER_REF_10_VALUE,
    null as ORDER_REF_11_VALUE,
    null as ORDER_REF_12_VALUE,
    null as ORDER_REF_13_VALUE,
    null as ORDER_REF_14_VALUE,
    null as ORDER_REF_15_VALUE,
    ORD.CREATION_DATE_KEY,
    ORD.CREATION_MONTH_KEY
  FROM
    ORDERS ORD
    LEFT JOIN {splus_nj_enterprise_schedule} SCH ON ORD.ORDER_ID = SCH.ORDER_ID
    AND SCH.HISTORY_SEQ_ID = 0
    LEFT JOIN ROUTE_SEGMENT RS ON SCH.SCHEDULE_ID = RS.SCHEDULE_ID
    AND ORD.CURRENT_SEGMENT = RS.SEGMENT_ID
  UNION ALL
  SELECT
    1002 SOURCE_SYSTEM_KEY,
    ORF.ORDER_ID UPS_ORDER_NUMBER,
    ORF.ORDER_ID ORDER_REFERENCE_SDUK,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 1 THEN FIELD_LABEL
      END
    ) ORDER_REF_1_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 2 THEN FIELD_LABEL
      END
    ) ORDER_REF_2_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 3 THEN FIELD_LABEL
      END
    ) ORDER_REF_3_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 4 THEN FIELD_LABEL
      END
    ) ORDER_REF_4_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 5 THEN FIELD_LABEL
      END
    ) ORDER_REF_5_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 1 THEN VALUE
      END
    ) ORDER_REF_1_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 2 THEN VALUE
      END
    ) ORDER_REF_2_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 3 THEN VALUE
      END
    ) ORDER_REF_3_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 4 THEN VALUE
      END
    ) ORDER_REF_4_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 5 THEN VALUE
      END
    ) ORDER_REF_5_VALUE,
    2 QUERY_SEQUENCE,
    'Q4' QUERY_REF,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 6 THEN FIELD_LABEL
      END
    ) ORDER_REF_6_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 7 THEN FIELD_LABEL
      END
    ) ORDER_REF_7_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 8 THEN FIELD_LABEL
      END
    ) ORDER_REF_8_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 9 THEN FIELD_LABEL
      END
    ) ORDER_REF_9_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 10 THEN FIELD_LABEL
      END
    ) ORDER_REF_10_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 11 THEN FIELD_LABEL
      END
    ) ORDER_REF_11_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 12 THEN FIELD_LABEL
      END
    ) ORDER_REF_12_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 13 THEN FIELD_LABEL
      END
    ) ORDER_REF_13_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 14 THEN FIELD_LABEL
      END
    ) ORDER_REF_14_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 15 THEN FIELD_LABEL
      END
    ) ORDER_REF_15_LABEL,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 6 THEN VALUE
      END
    ) ORDER_REF_6_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 7 THEN VALUE
      END
    ) ORDER_REF_7_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 8 THEN VALUE
      END
    ) ORDER_REF_8_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 9 THEN VALUE
      END
    ) ORDER_REF_9_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 10 THEN VALUE
      END
    ) ORDER_REF_10_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 11 THEN VALUE
      END
    ) ORDER_REF_11_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 12 THEN VALUE
      END
    ) ORDER_REF_12_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 13 THEN VALUE
      END
    ) ORDER_REF_13_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 14 THEN VALUE
      END
    ) ORDER_REF_14_VALUE,
    MAX(
      CASE
        WHEN ORF.SEQUENCE_NUMBER = 15 THEN VALUE
      END
    ) ORDER_REF_15_VALUE,
    MIN(ORF.CREATION_DATE_KEY) CREATION_DATE_KEY,
    MIN(ORF.CREATION_MONTH_KEY) CREATION_MONTH_KEY
  FROM
    {splus_nj_enterprise_reference_field} ORF
    INNER JOIN max_dtm DTM ON ORF.ORDER_ID = DTM.ORDER_ID
    -- WHERE ORF.{part_key} ORF.dl_update_timestamp > '{hwm}' -- vc.0
  GROUP BY
    ORF.ORDER_ID
    )
SELECT DISTINCT
Q4.SOURCE_SYSTEM_KEY
,Q4.UPS_ORDER_NUMBER
,Q4.ORDER_REFERENCE_SDUK
,COALESCE(Q1.ORDER_REF_1_LABEL, Q4.ORDER_REF_1_LABEL) ORDER_REF_1_LABEL
,COALESCE(Q2.ORDER_REF_2_LABEL , Q4.ORDER_REF_2_LABEL) ORDER_REF_2_LABEL
,COALESCE(Q3.ORDER_REF_3_LABEL , Q4.ORDER_REF_3_LABEL) ORDER_REF_3_LABEL
,COALESCE(Q5.ORDER_REF_4_LABEL , Q4.ORDER_REF_4_LABEL) ORDER_REF_4_LABEL
,COALESCE(Q5.ORDER_REF_5_LABEL , Q4.ORDER_REF_5_LABEL) ORDER_REF_5_LABEL
,COALESCE(Q1.ORDER_REF_1_VALUE, Q4.ORDER_REF_1_VALUE) ORDER_REF_1_VALUE
,COALESCE(Q2.ORDER_REF_2_VALUE, Q4.ORDER_REF_2_VALUE) ORDER_REF_2_VALUE
,COALESCE(Q3.ORDER_REF_3_VALUE, Q4.ORDER_REF_3_VALUE) ORDER_REF_3_VALUE
,COALESCE(Q5.ORDER_REF_4_VALUE, Q4.ORDER_REF_4_VALUE) ORDER_REF_4_VALUE
,COALESCE(Q5.ORDER_REF_5_VALUE, Q4.ORDER_REF_5_VALUE) ORDER_REF_5_VALUE
,Q4.QUERY_SEQUENCE
,Q4.ORDER_REF_6_LABEL
,Q4.ORDER_REF_7_LABEL
,Q4.ORDER_REF_8_LABEL
,Q4.ORDER_REF_9_LABEL
,Q4.ORDER_REF_10_LABEL
,Q4.ORDER_REF_11_LABEL
,Q4.ORDER_REF_12_LABEL
,Q4.ORDER_REF_13_LABEL
,Q4.ORDER_REF_14_LABEL
,Q4.ORDER_REF_15_LABEL
,Q4.ORDER_REF_6_VALUE
,Q4.ORDER_REF_7_VALUE
,Q4.ORDER_REF_8_VALUE
,Q4.ORDER_REF_9_VALUE
,Q4.ORDER_REF_10_VALUE
,Q4.ORDER_REF_11_VALUE
,Q4.ORDER_REF_12_VALUE
,Q4.ORDER_REF_13_VALUE
,Q4.ORDER_REF_14_VALUE
,Q4.ORDER_REF_15_VALUE
,Q4.CREATION_DATE_KEY
,Q4.CREATION_MONTH_KEY
FROM
  UNION_QUERY Q4
  LEFT JOIN UNION_QUERY Q1 ON Q4.ORDER_REFERENCE_SDUK = Q1.ORDER_REFERENCE_SDUK AND Q1.QUERY_REF='Q1' AND Q1.ORDER_REFERENCE_SDUK IS NOT NULL 
  AND Q4.QUERY_SEQUENCE = Q1.QUERY_SEQUENCE    -- c1.0
  LEFT JOIN UNION_QUERY Q2 ON Q4.ORDER_REFERENCE_SDUK = Q2.ORDER_REFERENCE_SDUK AND Q2.QUERY_REF='Q2' AND Q2.ORDER_REFERENCE_SDUK IS NOT NULL
  AND Q4.QUERY_SEQUENCE = Q2.QUERY_SEQUENCE    -- c1.0
  LEFT JOIN UNION_QUERY Q3 ON Q4.ORDER_REFERENCE_SDUK = Q3.ORDER_REFERENCE_SDUK AND Q3.QUERY_REF='Q3' AND Q3.ORDER_REFERENCE_SDUK IS NOT NULL
  AND Q4.QUERY_SEQUENCE = Q3.QUERY_SEQUENCE    -- c1.0
  LEFT JOIN UNION_QUERY Q5 ON Q4.ORDER_REFERENCE_SDUK = Q5.ORDER_REFERENCE_SDUK and Q5.QUERY_REF='Q5' AND Q5.ORDER_REFERENCE_SDUK IS NOT NULL
  AND Q4.QUERY_SEQUENCE = Q5.QUERY_SEQUENCE    -- c1.0
  where Q4.ORDER_REFERENCE_SDUK IS NOT NULL
  AND Q4.QUERY_SEQUENCE = 2  -- c1.0
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_order_reference'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_order_reference'  ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY','ORDER_REFERENCE_SDUK','QUERY_SEQUENCE']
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
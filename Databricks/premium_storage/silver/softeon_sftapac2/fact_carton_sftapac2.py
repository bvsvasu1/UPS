# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Sanjiv Pardeshi

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

# DBTITLE 1,Importing softeon common variables
# MAGIC %run "../../includes/common_variables_softeon"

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

dbutils.widgets.text("silver_fact_carton_override_hwm", "","")
dbutils.widgets.get("silver_fact_carton_override_hwm")
override_hwm = getArgument("silver_fact_carton_override_hwm").strip()
logger.debug("silver_fact_carton_override_hwm: " + override_hwm)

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
              with cte as (
                select 
                      1032 SOURCE_SYSTEM_KEY
                    , cast(cd.PCN_NO as string) PCN_NO
                    , cd.SEQ_NO
                    , cast(cd.ORD_GROUP_NO as string) ORD_GROUP_NO
                    , cd.LINE_NO
                    , cast(cd.ORD_REF_NO as string) ORD_REF_NO 
                    , cd.ORD_REF_LINE_NO
                    , cast(sh.truck_ref_no as string) TRUCK_REF_NO 

                    , cast(cd.PICK_TYPE as string) PICK_TYPE 
                    , cd.PICK_QTY
                    , cd.PICK_CASES
                    , cd.PICK_UNITS
                    , cast(cd.PICKED_BY as string) PICKED_BY

                    , cast(ch.PACKED_BY as string) PACKED_BY 
                    , cast(ch.LOADED_BY as string) LOADED_BY 
                    , cast(ch.STATUS as string) CARTON_HEADER_STATUS 

                    , cast(cd.STATUS as string) CARTON_LINE_STATUS 

                    --, CAST(cd.PICK_TSTAMP AS TIMESTAMP) PICKED_DATE
                    ,cast(substr(cd.PICK_TSTAMP from 1 for 23) as timestamp) as PICKED_DATE

                    --, from_utc_timestamp(cd.PICK_TSTAMP , "+00:00") UTC_PICKED_DATE
                    ,CAST(cd.PICK_TSTAMP AS TIMESTAMP) AS UTC_PICKED_DATE

                    --, CAST(cd.PICK_TSTAMP AS TIMESTAMP) LOFST_PICKED_DATE 
                    ,CAST(cd.PICK_TSTAMP AS TIMESTAMP) AS LOFST_PICKED_DATE


                    --, CAST(ch.PACK_TSTAMP AS TIMESTAMP) PACKED_DATE
                    ,cast(substr(ch.PACK_TSTAMP from 1 for 23) as timestamp) as PACKED_DATE

                    --, from_utc_timestamp(ch.PACK_TSTAMP, "+00:00") UTC_PACKED_DATE 
                    ,CAST(ch.PACK_TSTAMP AS TIMESTAMP) AS UTC_PACKED_DATE

                    --, CAST(ch.PACK_TSTAMP AS TIMESTAMP) LOFST_PACKED_DATE
                    ,CAST(ch.PACK_TSTAMP AS TIMESTAMP) AS LOFST_PACKED_DATE


                    --, CAST(cd.MODIFY_TSTAMP AS TIMESTAMP) MODIFIED_DATE
                    ,cast(substr(cd.MODIFY_TSTAMP from 1 for 23) as timestamp) as MODIFIED_DATE

                    --, from_utc_timestamp(cd.MODIFY_TSTAMP, "+00:00") UTC_MODIFIED_DATE 
                    ,CAST(cd.MODIFY_TSTAMP AS TIMESTAMP) AS UTC_MODIFIED_DATE

                    --, CAST(cd.MODIFY_TSTAMP AS TIMESTAMP) LOFST_MODIFIED_DATE 
                    ,CAST(cd.MODIFY_TSTAMP AS TIMESTAMP) AS LOFST_MODIFIED_DATE


                    --, CAST(cd.CREATE_TSTAMP AS TIMESTAMP) CREATED_DATE
                    ,cast(substr(cd.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATED_DATE

                   -- , from_utc_timestamp(cd.CREATE_TSTAMP, "+00:00") UTC_CREATED_DATE 
                   ,CAST(cd.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATED_DATE

                   -- , CAST(cd.CREATE_TSTAMP AS TIMESTAMP) LOFST_CREATED_DATE 
                   ,CAST(cd.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATED_DATE


                    , cast(cd.ROW_ID as string) ROW_ID 
                    , cast(cd.TIER as string) TIER 
                    , cast(cd.AISLE as string) AISLE 
                    , cast(l.ZONE_ID as string) ZONE_ID 

                    -- SDUK's
                    , cast(concat(cd.WHSE_ID , ' || ' , cd.PCN_NO , ' || ' , cast(cd.SEQ_NO as string)) as string )  CARTON_SDUK 
                    , cast(concat(cd.WHSE_ID , ' || ' , cd.BLDG_ID) as string)  WAREHOUSE_SDUK 
                    , cast(concat(cd.WHSE_ID ,' || ', ogh.CARR_CD , ' || ' , ogh.CARR_DELV_TYPE) as string)  CARRIER_LOS_SDUK 
                    , cast(concat(cd.COMPANY_NO , ' || ' , cd.SKU ) as string) ITEM_SDUK
                    , cast(cd.COMPANY_NO as string) CLIENT_SDUK
                    --, CAST(ch.LOADED_TSTAMP AS TIMESTAMP) LOADED_DATE
                    ,cast(substr(ch.LOADED_TSTAMP from 1 for 23) as timestamp) as LOADED_DATE

                   -- , from_utc_timestamp(ch.LOADED_TSTAMP, "+00:00") UTC_LOADED_DATE 
                   ,CAST(ch.LOADED_TSTAMP AS TIMESTAMP) AS UTC_LOADED_DATE

                    --, CAST(ch.LOADED_TSTAMP AS TIMESTAMP) LOFST_LOADED_DATE
                    ,CAST(ch.LOADED_TSTAMP AS TIMESTAMP) AS LOFST_LOADED_DATE

                    , cast(cd.SPN_NO as string) SPN_NO
                    , CASE WHEN cd.DMLDATE>ch.DMLDATE THEN cd.DMLDATE ELSE ch.DMLDATE END as DMLDATE
                    , nvl(cd.is_deleted,0) as is_deleted
                from {SFTAPAC2_PCN_DTL} cd 
                    INNER JOIN {SFTAPAC2_PCN_HDR} ch 
                        ON ch.WHSE_ID = cd.WHSE_ID
                        AND ch.BLDG_ID = cD.BLDG_ID
                        AND ch.PCN_NO = cd.PCN_NO
                        AND ch.ORD_GROUP_NO = cd.ORD_GROUP_NO
                    LEFT OUTER JOIN {SFTAPAC2_ORDER_GROUP_HDR} ogh 
                        ON ogh.WHSE_ID = ch.WHSE_ID
                            AND ogh.BLDG_ID = ch.BLDG_ID
                            AND ogh.ORD_GROUP_NO = ch.ORD_GROUP_NO
                    LEFT OUTER JOIN {SFTAPAC2_SPN_HDR} sh 
                        ON  sh.whse_id = cd.whse_id
                            AND sh.bldg_id = cd.bldg_id
                            AND sh.company_no = cd.company_no
                            AND sh.spn_no= cd.spn_no
                            AND sh.status > 0
                    LEFT OUTER JOIN {SFTAPAC2_LOCATION_INFO} l 
                        ON l.whse_id = cd.whse_id
                            and l.bldg_id = cd.bldg_id
                            and l.aisle = cd.aisle
                            and l.row_id = cd.row_id
                            and l.tier = cd.tier
                WHERE  cd.dl_update_timestamp  >= '{hwm}'
                        OR ch.dl_update_timestamp  >= '{hwm}'
                )
                SELECT DISTINCT 
                     FC.SOURCE_SYSTEM_KEY
                    ,null as CLIENT_KEY
                    ,null as WAREHOUSE_KEY
                    ,null as ITEM_KEY
                    ,null as CARRIER_LOS_KEY
                    ,FC.PCN_NO
                    ,FC.SEQ_NO
                    ,FC.ORD_GROUP_NO
                    ,FC.LINE_NO
                    ,FC.ORD_REF_NO
                    ,FC.ORD_REF_LINE_NO
                    ,FC.TRUCK_REF_NO
                    ,FC.PICK_TYPE
                    ,FC.PICK_QTY
                    ,FC.PICK_CASES
                    ,FC.PICK_UNITS
                    ,FC.PICKED_BY
                    ,FC.PACKED_BY
                    ,FC.LOADED_BY
                    ,FC.CARTON_HEADER_STATUS
                    ,FC.CARTON_LINE_STATUS
                    ,FC.PICKED_DATE
                    ,FC.UTC_PICKED_DATE
                    ,FC.LOFST_PICKED_DATE
                    ,cast(date_format(FC.PICKED_DATE, "yyyyMMdd") as int) as PICKED_DATE_KEY --CONVERT(INT,CONVERT(VARCHAR, FC.PICKED_DATE, 112))
                    ,FC.PACKED_DATE
                    ,FC.UTC_PACKED_DATE
                    ,FC.LOFST_PACKED_DATE
                    ,cast(date_format(FC.PACKED_DATE, "yyyyMMdd") as int) as PACKED_DATE_KEY --CONVERT(INT,CONVERT(VARCHAR, FC.PACKED_DATE, 112))
                    ,FC.MODIFIED_DATE
                    ,FC.UTC_MODIFIED_DATE
                    ,FC.LOFST_MODIFIED_DATE
                    ,cast(date_format(FC.MODIFIED_DATE, "yyyyMMdd") as int) as MODIFIED_DATE_KEY --CONVERT(INT,CONVERT(VARCHAR, FC.MODIFIED_DATE, 112))
                    ,FC.CREATED_DATE
                    ,FC.UTC_CREATED_DATE
                    ,FC.LOFST_CREATED_DATE
                    ,cast(date_format(FC.CREATED_DATE, "yyyyMMdd") as int) as CREATED_DATE_KEY --CONVERT(INT,CONVERT(VARCHAR, FC.CREATED_DATE, 112))
                    ,FC.ROW_ID
                    ,FC.TIER
                    ,FC.AISLE
                    ,FC.ZONE_ID
                    ,FC.CARTON_SDUK
                    ,FC.WAREHOUSE_SDUK
                    ,FC.ITEM_SDUK
                    ,FC.CLIENT_SDUK
                    ,FC.CARRIER_LOS_SDUK
                    ,FC.LOADED_DATE
                    ,FC.UTC_LOADED_DATE
                    ,FC.LOFST_LOADED_DATE
                    ,cast(date_format(FC.LOADED_DATE, "yyyyMMdd") as int) as LOADED_DATE_KEY --CONVERT(INT,CONVERT(VARCHAR, FC.LOADED_DATE, 112))
                    ,FC.SPN_NO
                    ,FC.DMLDATE as DML_DATE
                    ,cast(date_format(FC.DMLDATE, "yyyyMMdd") as int) as DML_DATE_KEY --CONVERT(INT,CONVERT(VARCHAR, FC.DML_DATE, 112))
                    ,FC.IS_DELETED
                FROM CTE FC
                -- LEFT OUTER JOIN sc360_silver_sftapac2.DIM_WAREHOUSE DW
                -- ON FC.WAREHOUSE_SDUK= dw.WAREHOUSE_SDUK 
                -- 	AND FC.SOURCE_SYSTEM_KEY = dw.SOURCE_SYSTEM_KEY
                -- LEFT OUTER JOIN sc360_silver_sftapac2.DIM_ITEM di
                -- ON FC.ITEM_SDUK= di.ITEM_SDUK
                -- 	AND FC.SOURCE_SYSTEM_KEY = di.SOURCE_SYSTEM_KEY
                -- LEFT OUTER JOIN sc360_silver_sftapac2.DIM_CARRIER_LOS dcl
                -- ON dcl.CARRIER_LOS_SDUK = FC.CARRIER_LOS_SDUK
                -- 	AND dcl.SOURCE_SYSTEM_KEY = FC.SOURCE_SYSTEM_KEY
                -- LEFT OUTER JOIN sc360_silver_sftapac2.DIM_CUSTOMER dc
                -- ON FC.CLIENT_SDUK = dc.CUSTOMER_ACCOUNT_SDUK
                -- 	AND FC.SOURCE_SYSTEM_KEY = dc.SOURCE_SYSTEM_KEY

        """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')

    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_carton'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################


    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_carton' ####Notebook name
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
#         part_df =spark.sql(get_query_part(hwm,days_back))
#         check = part_df.first()
#         if check == None:
#             logger.info(f'Processed Skipped as no data to process.')
#             return
#         unique_partitions = partition_key_string(part_df,'["CREATION_DATE_KEY"]')
#         part_key = unique_partitions.replace('t.','')
#         logger.info(f'part_key: {part_key}')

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
        primary_keys = ['SOURCE_SYSTEM_KEY','CARTON_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))

        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1032 and '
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
#         optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1032')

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

# MAGIC %sql select count(*) from sc360_silver.fact_carton where SOURCE_SYSTEM_KEY=1032
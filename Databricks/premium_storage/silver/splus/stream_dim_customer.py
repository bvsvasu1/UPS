# Databricks notebook source
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

account.createOrReplaceTempView("test_vw")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from test_vw

# COMMAND ----------

dbutils.widgets.text("log_debug_mode", "","")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
  logger = _get_logger(time_zone,logging.DEBUG)
else:
  logger = _get_logger(time_zone,logging.INFO)

# COMMAND ----------

def data_batch_process(batch_df, batchId):
    spark = batch_df.sparkSession

    batch_df.persist()
    batch_df.createOrReplaceGlobalTempView("account_vw")
    source_query = f"""
    WITH CLT_CTE AS (
    SELECT 
        1002 SOURCE_SYSTEM_KEY,
        A.ACCOUNT_ID,
        nvl(
        cast(A.ACCOUNT_ID AS string),
        cast(SP.CONT_CD AS string)
        ) AS INT_CUSTOMER_ACCOUNT_NUMBER,
        nvl(
        cast(SP.CONT_CD AS string),
        A.EXTERNAL_ACCOUNT_NUMBER
        ) AS INT_CUSTOMER_NUMBER,
        cast(NULL as string) DIVISION,
        cast(A.EXTERNAL_ACCOUNT_NUMBER AS string) EXT_CUSTOMER_ACCOUNT_NUMBER,
        cast(
        Coalesce(
            LTRIM(RTRIM(CA.ACCOUNT_NAME_ALIAS)),
            LTRIM(RTRIM(SP.VENDOR_NAME)),
            LTRIM(RTRIM(B.COMPANY))
        ) AS string
        ) CUSTOMER_ACCOUNT_NAME,
        cast(
        nvl(LTRIM(RTRIM(SP.CUSTOMER)), 'Unknown') AS string
        ) CUSTOMER_NAME,
        UPPER(
        SUBSTRING(
            cast(EXTERNAL_VALUE AS string),
            1,
            CHARINDEX(' ', cast(EXTERNAL_VALUE AS string)) - 1
        )
        ) ACCOUNT_TYPE,
        --c0.4 starts--
        cast(nvl(B.ADDRESS1,C.ADDRESS1) AS string) ADDRESS_LINE_1,
        cast(nvl(B.ADDRESS2,C.ADDRESS1) AS string) ADDRESS_LINE_2,
        cast(nvl(B.CITY,C.CITY) AS string) CITY,
        cast(nvl(B.PROVINCE_CD,C.PROVINCE_CD) AS string) PROVINCE,
        cast(nvl(B.POSTAL_CD,C.POSTAL_CD) AS string) POSTAL_CODE,
        cast(nvl(B.COUNTRY_CD,C.COUNTRY_CD) AS string) COUNTRY,
        --c0.4 ends--
        CAS.ACCOUNT_ID as GLD_ACCOUNT_MAPPED_KEY,
        0 ENABLE_CARRIER_UPDATE_FLAG,
        cast(W.WAREHOUSE_CD as string) AS MAPPED_WAREHOUSE_CODE,
        ROW_NUMBER() OVER (
        PARTITION BY nvl(
            cast(A.ACCOUNT_ID AS string),
            cast(SP.CONT_CD AS string)
        )
        ORDER BY
            A.LAST_UPDATED_DTM DESC
        ) dup_chk_acct,
        ROW_NUMBER() OVER (
        PARTITION BY nvl(
            cast(SP.CONT_CD AS string),
            A.EXTERNAL_ACCOUNT_NUMBER
        )
        ORDER BY
            A.LAST_UPDATED_DTM DESC
        ) dup_chk_clt,
        cas.SERVICELINE_KEY DP_SERVICELINE_KEY, --C0.3
        nvl(greatest(a.is_deleted,sp.is_deleted),0) as is_deleted
    FROM
        global_temp.account_vw A
        left join sc360_uat.sc360_metadata.account_system_serviceline cas ---- no join is satisfied and we are not able to get the GLD_ACCOUNT_MAPPED_KEY --C0.3
            on A.EXTERNAL_ACCOUNT_NUMBER = cas.ACCOUNT_NUMBER
                AND cas.SYSTEM_NAME = 'SPLUS' 
        FULL OUTER JOIN sc360_uat.sc360_bronze_ps.splus_spldat_spl_account_map SP 
            ON (A.EXTERNAL_ACCOUNT_NUMBER = SP.CONT_CD)
        LEFT OUTER JOIN sc360_uat.sc360_bronze_ps.splus_nj_enterprise_account_kpi_attributes CA 
            ON(nvl(A.ACCOUNT_ID, - 1) = CA.ACCOUNT_ID) and CA.KPI_ID = 15
        LEFT OUTER JOIN sc360_uat.sc360_metadata_ps.account_contact_map B ON A.CONTACT_ID = B.CONTACT_ID
        LEFT JOIN sc360_uat.sc360_bronze_ps.splus_nj_enterprise_contact C ON A.CONTACT_ID = C.CONTACT_ID  --c0.4
        LEFT OUTER JOIN sc360_uat.sc360_bronze_ps.splus_nj_enterprise_warehouse W ON A.ACCOUNT_ID = W.ACCOUNT_ID
        --LEFT OUTER JOIN sc360_uat.sc360_metadata_ps.map_dp_serviceline_key dp ON cas.ACCOUNT_ID = dp.ACCOUNT_ID --C0.3
    ),
    TEMP_TAB as (
    SELECT
        W.ACCOUNT_ID,
        array_join(sort_array(collect_set(W.WAREHOUSE_CD)), ', ') AS MAPPED_WAREHOUSE_CODE
    FROM
        sc360_uat.sc360_bronze_ps.splus_nj_enterprise_warehouse W
    GROUP BY
        W.ACCOUNT_ID
    ORDER BY
        W.ACCOUNT_ID
    ),
    CTE_MWC AS (
    SELECT
        DISTINCT C.INT_CUSTOMER_ACCOUNT_NUMBER as INT_CUSTOMER_ACCOUNT_NO,
        T.MAPPED_WAREHOUSE_CODE
    FROM
        TEMP_TAB T
        INNER JOIN CLT_CTE C ON T.ACCOUNT_ID = C.INT_CUSTOMER_ACCOUNT_NUMBER
    )
    select
    SOURCE_SYSTEM_KEY,
    INT_CUSTOMER_ACCOUNT_NUMBER,
    INT_CUSTOMER_NUMBER,
    DIVISION,
    EXT_CUSTOMER_ACCOUNT_NUMBER,
    CUSTOMER_ACCOUNT_NAME,
    CUSTOMER_NAME,
    ACCOUNT_TYPE,
    ADDRESS_LINE_1,
    ADDRESS_LINE_2,
    CITY,
    PROVINCE,
    POSTAL_CODE,
    COUNTRY,
    INT_CUSTOMER_ACCOUNT_NUMBER CUSTOMER_ACCOUNT_SDUK,
    GLD_ACCOUNT_MAPPED_KEY,
    ENABLE_CARRIER_UPDATE_FLAG,
    CAST (CTE_MWC.MAPPED_WAREHOUSE_CODE AS string) MAPPED_WAREHOUSE_CODE,
    DP_SERVICELINE_KEY,
    cast(null as string) DP_ORGENTITY_KEY,
    cast(null as string) CARRIER_HUB_FLAG,
    is_deleted
    FROM
    CLT_CTE
    LEFT JOIN CTE_MWC ON CLT_CTE.INT_CUSTOMER_ACCOUNT_NUMBER = CTE_MWC.INT_CUSTOMER_ACCOUNT_NO
    WHERE
    dup_chk_acct = 1 AND 1=1
    UNION ALL
    /* case where external account numbers should be used as ClientAccountNumber */
    select
    SOURCE_SYSTEM_KEY,
    INT_CUSTOMER_NUMBER AS INT_CUSTOMER_ACCOUNT_NUMBER,
    INT_CUSTOMER_NUMBER,
    DIVISION,
    EXT_CUSTOMER_ACCOUNT_NUMBER,
    CUSTOMER_ACCOUNT_NAME,
    CUSTOMER_NAME,
    ACCOUNT_TYPE,
    ADDRESS_LINE_1,
    ADDRESS_LINE_2,
    CITY,
    PROVINCE,
    POSTAL_CODE,
    COUNTRY,
    INT_CUSTOMER_NUMBER CUSTOMER_ACCOUNT_SDUK,
    GLD_ACCOUNT_MAPPED_KEY,
    ENABLE_CARRIER_UPDATE_FLAG,
    CAST (CTE_MWC.MAPPED_WAREHOUSE_CODE AS VARCHAR(4000)) MAPPED_WAREHOUSE_CODE,
    DP_SERVICELINE_KEY,
    cast(null as string) DP_ORGENTITY_KEY,
    cast(null as string) CARRIER_HUB_FLAG,
    is_deleted
    FROM
    CLT_CTE
    LEFT JOIN CTE_MWC ON CLT_CTE.INT_CUSTOMER_ACCOUNT_NUMBER = CTE_MWC.INT_CUSTOMER_ACCOUNT_NO
    WHERE
    INT_CUSTOMER_NUMBER <> INT_CUSTOMER_ACCOUNT_NUMBER
    AND NOT EXISTS (
        SELECT
        1
        FROM
        CLT_CTE CLT_CTE2
        WHERE
        CLT_CTE.INT_CUSTOMER_NUMBER = CLT_CTE2.INT_CUSTOMER_ACCOUNT_NUMBER
    )
    AND dup_chk_clt = 1 AND 1=1
    """
    pid = get_pid(batchId)
    src_df = spark.sql(source_query)
    columns = src_df.schema.fieldNames()
    logger.debug("columns: {columns}".format(columns=columns))
    hash_exclude_col = []
    logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
    hash_col = subtract_list(columns,hash_exclude_col)
    logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

    #src_hash_col_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
    src_hash_col_df = src_df.withColumn("ACCOUNT_ID", lit(None)).withColumn("dl_hash", lit(None))
    primary_keys = ['SOURCE_SYSTEM_KEY','CUSTOMER_ACCOUNT_SDUK']
    logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))

    ## Partition information
    source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1002 and '
    partition_keys_value_string = ''
    partition_keys_value_string = source_system_key_part + partition_keys_value_string
    logger.info(f'partition_key_string: {partition_keys_value_string}')

    #src_audit_df = add_audit_columns(src_hash_col_df, pid,datetime.now(),datetime.now()) #ADBTEAM0.1
    dl_time_stamp = datetime.now().astimezone(localtimezone).strftime("%Y-%m-%d %H:%M:%S")
    src_audit_df = src_hash_col_df.withColumn("dl_insert_pipeline_id", lit(DL_pipeline_id)).withColumn("dl_time_stamp",lit(dl_time_stamp))
    src_audit_df_cast = src_audit_df.withColumn("dl_insert_timestamp",src_audit_df.dl_time_stamp.cast('timestamp')).withColumn("dl_update_timestamp",src_audit_df.dl_time_stamp.cast('timestamp'))



    table_name = 'sc360_uat.sc360_silver_ps.dim_customer_bkp2'
    #mergeToPartitionedDelta(src_audit_df,target_table,primary_keys,partition_keys_value_string)
    target_columns = [field.name for field in spark.table(target_table).schema]
    src_audit_df.select(target_columns).write.mode("append").insertInto(table_name)
    batch_df.unpersist()

# COMMAND ----------

# MAGIC %sql
# MAGIC truncate table sc360_uat.sc360_silver_ps.bvsvasu_account

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table sc360_uat.sc360_silver_ps.bvsvasu_account

# COMMAND ----------

def data_batch_process(batch_df, batchId):
    spark = batch_df.sparkSession

    batch_df.persist()
    batch_df.createOrReplaceGlobalTempView("account_vw")
    df = spark.sql("""
    WITH CLT_CTE AS (
    SELECT 
        1002 SOURCE_SYSTEM_KEY,
        A.ACCOUNT_ID,
        nvl(
        cast(A.ACCOUNT_ID AS string),
        cast(SP.CONT_CD AS string)
        ) AS INT_CUSTOMER_ACCOUNT_NUMBER,
        nvl(
        cast(SP.CONT_CD AS string),
        A.EXTERNAL_ACCOUNT_NUMBER
        ) AS INT_CUSTOMER_NUMBER,
        cast(NULL as string) DIVISION,
        cast(A.EXTERNAL_ACCOUNT_NUMBER AS string) EXT_CUSTOMER_ACCOUNT_NUMBER,
        cast(
        Coalesce(
            LTRIM(RTRIM(CA.ACCOUNT_NAME_ALIAS)),
            LTRIM(RTRIM(SP.VENDOR_NAME)),
            LTRIM(RTRIM(B.COMPANY))
        ) AS string
        ) CUSTOMER_ACCOUNT_NAME,
        cast(
        nvl(LTRIM(RTRIM(SP.CUSTOMER)), 'Unknown') AS string
        ) CUSTOMER_NAME,
        UPPER(
        SUBSTRING(
            cast(EXTERNAL_VALUE AS string),
            1,
            CHARINDEX(' ', cast(EXTERNAL_VALUE AS string)) - 1
        )
        ) ACCOUNT_TYPE,
        --c0.4 starts--
        cast(nvl(B.ADDRESS1,C.ADDRESS1) AS string) ADDRESS_LINE_1,
        cast(nvl(B.ADDRESS2,C.ADDRESS1) AS string) ADDRESS_LINE_2,
        cast(nvl(B.CITY,C.CITY) AS string) CITY,
        cast(nvl(B.PROVINCE_CD,C.PROVINCE_CD) AS string) PROVINCE,
        cast(nvl(B.POSTAL_CD,C.POSTAL_CD) AS string) POSTAL_CODE,
        cast(nvl(B.COUNTRY_CD,C.COUNTRY_CD) AS string) COUNTRY,
        --c0.4 ends--
        CAS.ACCOUNT_ID as GLD_ACCOUNT_MAPPED_KEY,
        0 ENABLE_CARRIER_UPDATE_FLAG,
        cast(W.WAREHOUSE_CD as string) AS MAPPED_WAREHOUSE_CODE,
        ROW_NUMBER() OVER (
        PARTITION BY nvl(
            cast(A.ACCOUNT_ID AS string),
            cast(SP.CONT_CD AS string)
        )
        ORDER BY
            A.LAST_UPDATED_DTM DESC
        ) dup_chk_acct,
        ROW_NUMBER() OVER (
        PARTITION BY nvl(
            cast(SP.CONT_CD AS string),
            A.EXTERNAL_ACCOUNT_NUMBER
        )
        ORDER BY
            A.LAST_UPDATED_DTM DESC
        ) dup_chk_clt,
        cas.SERVICELINE_KEY DP_SERVICELINE_KEY, --C0.3
        nvl(greatest(a.is_deleted,sp.is_deleted),0) as is_deleted
    FROM
        global_temp.account_vw A
        left join sc360_uat.sc360_metadata.account_system_serviceline cas ---- no join is satisfied and we are not able to get the GLD_ACCOUNT_MAPPED_KEY --C0.3
            on A.EXTERNAL_ACCOUNT_NUMBER = cas.ACCOUNT_NUMBER
                AND cas.SYSTEM_NAME = 'SPLUS' 
        FULL OUTER JOIN sc360_uat.sc360_bronze_ps.splus_spldat_spl_account_map SP 
            ON (A.EXTERNAL_ACCOUNT_NUMBER = SP.CONT_CD)
        LEFT OUTER JOIN sc360_uat.sc360_bronze_ps.splus_nj_enterprise_account_kpi_attributes CA 
            ON(nvl(A.ACCOUNT_ID, - 1) = CA.ACCOUNT_ID) and CA.KPI_ID = 15
        LEFT OUTER JOIN sc360_uat.sc360_metadata_ps.account_contact_map B ON A.CONTACT_ID = B.CONTACT_ID
        LEFT JOIN sc360_uat.sc360_bronze_ps.splus_nj_enterprise_contact C ON A.CONTACT_ID = C.CONTACT_ID  --c0.4
        LEFT OUTER JOIN sc360_uat.sc360_bronze_ps.splus_nj_enterprise_warehouse W ON A.ACCOUNT_ID = W.ACCOUNT_ID
        --LEFT OUTER JOIN sc360_uat.sc360_metadata_ps.map_dp_serviceline_key dp ON cas.ACCOUNT_ID = dp.ACCOUNT_ID --C0.3
    ),
    TEMP_TAB as (
    SELECT
        W.ACCOUNT_ID,
        array_join(sort_array(collect_set(W.WAREHOUSE_CD)), ', ') AS MAPPED_WAREHOUSE_CODE
    FROM
        sc360_uat.sc360_bronze_ps.splus_nj_enterprise_warehouse W
    GROUP BY
        W.ACCOUNT_ID
    ORDER BY
        W.ACCOUNT_ID
    ),
    CTE_MWC AS (
    SELECT
        DISTINCT C.INT_CUSTOMER_ACCOUNT_NUMBER as INT_CUSTOMER_ACCOUNT_NO,
        T.MAPPED_WAREHOUSE_CODE
    FROM
        TEMP_TAB T
        INNER JOIN CLT_CTE C ON T.ACCOUNT_ID = C.INT_CUSTOMER_ACCOUNT_NUMBER
    )
    select
    SOURCE_SYSTEM_KEY,
    INT_CUSTOMER_ACCOUNT_NUMBER,
    INT_CUSTOMER_NUMBER,
    DIVISION,
    EXT_CUSTOMER_ACCOUNT_NUMBER,
    CUSTOMER_ACCOUNT_NAME,
    CUSTOMER_NAME,
    ACCOUNT_TYPE,
    ADDRESS_LINE_1,
    ADDRESS_LINE_2,
    CITY,
    PROVINCE,
    POSTAL_CODE,
    COUNTRY,
    INT_CUSTOMER_ACCOUNT_NUMBER CUSTOMER_ACCOUNT_SDUK,
    GLD_ACCOUNT_MAPPED_KEY,
    ENABLE_CARRIER_UPDATE_FLAG,
    CAST (CTE_MWC.MAPPED_WAREHOUSE_CODE AS string) MAPPED_WAREHOUSE_CODE,
    DP_SERVICELINE_KEY,
    cast(null as string) DP_ORGENTITY_KEY,
    cast(null as string) CARRIER_HUB_FLAG,
    is_deleted
    FROM
    CLT_CTE
    LEFT JOIN CTE_MWC ON CLT_CTE.INT_CUSTOMER_ACCOUNT_NUMBER = CTE_MWC.INT_CUSTOMER_ACCOUNT_NO
    WHERE
    dup_chk_acct = 1 AND 1=1
    UNION ALL
    /* case where external account numbers should be used as ClientAccountNumber */
    select
    SOURCE_SYSTEM_KEY,
    INT_CUSTOMER_NUMBER AS INT_CUSTOMER_ACCOUNT_NUMBER,
    INT_CUSTOMER_NUMBER,
    DIVISION,
    EXT_CUSTOMER_ACCOUNT_NUMBER,
    CUSTOMER_ACCOUNT_NAME,
    CUSTOMER_NAME,
    ACCOUNT_TYPE,
    ADDRESS_LINE_1,
    ADDRESS_LINE_2,
    CITY,
    PROVINCE,
    POSTAL_CODE,
    COUNTRY,
    INT_CUSTOMER_NUMBER CUSTOMER_ACCOUNT_SDUK,
    GLD_ACCOUNT_MAPPED_KEY,
    ENABLE_CARRIER_UPDATE_FLAG,
    CAST (CTE_MWC.MAPPED_WAREHOUSE_CODE AS VARCHAR(4000)) MAPPED_WAREHOUSE_CODE,
    DP_SERVICELINE_KEY,
    cast(null as string) DP_ORGENTITY_KEY,
    cast(null as string) CARRIER_HUB_FLAG,
    is_deleted
    FROM
    CLT_CTE
    LEFT JOIN CTE_MWC ON CLT_CTE.INT_CUSTOMER_ACCOUNT_NUMBER = CTE_MWC.INT_CUSTOMER_ACCOUNT_NO
    WHERE
    INT_CUSTOMER_NUMBER <> INT_CUSTOMER_ACCOUNT_NUMBER
    AND NOT EXISTS (
        SELECT
        1
        FROM
        CLT_CTE CLT_CTE2
        WHERE
        CLT_CTE.INT_CUSTOMER_NUMBER = CLT_CTE2.INT_CUSTOMER_ACCOUNT_NUMBER
    )
    AND dup_chk_clt = 1 AND 1=1
    """)
    #pid = get_pid(batchId)
    df.write.mode("overwrite").saveAsTable("sc360_uat.sc360_silver_ps.bvsvasu_account")
    batch_df.unpersist()

# COMMAND ----------


# run_detail = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson())
# try:
#     runId = str(run_detail['attributes']['multitaskParentRunId'])
# except KeyError:
#     try:
#       runId = str(run_detail['attributes']['runId'])
#     except KeyError:
#       runId = "-1"

# try:
#   jobId = str(run_detail['attributes']['jobId'])
# except KeyError:
#   jobId = "-1"
# logger.debug("jobId: " + jobId)

# logger.debug("batch_id: " + str(batch_id))
# if batch_id ==None:
# pid = jobId + "|" + runId 
# else:
# pid = jobId + "|" + runId + "|" + str(batch_id)
# pid_nvl =  datetime.now(tz=timezone(time_zone)).strftime("%Y%m%d%H%M%S") if pid == '-1|-1' else pid


# COMMAND ----------

account = (spark.readStream.format("delta").table("sc360_uat.sc360_bronze_ps.splus_nj_enterprise_account"))

# COMMAND ----------

wStream = (
    account.writeStream.foreachBatch(data_batch_process)
    .format("delta")
    .outputMode("append")
    .trigger(availableNow=True)
    .start()
)

# COMMAND ----------

wStream = (
    account.writeStream.foreachBatch(data_batch_process)
    .format("delta")
    .option("checkpointLocation", "/dbfs/FileStore/test/dim_customer")
    .outputMode("append")
    .trigger(availableNow=True)
    .start()
)
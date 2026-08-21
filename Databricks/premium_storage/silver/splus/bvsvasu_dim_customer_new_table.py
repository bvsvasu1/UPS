# Databricks notebook source
spark.conf.set("spark.sql.shuffle.partitions", 300)

# COMMAND ----------

# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Prashant Gupta gd000012780
# MAGIC <br>PS-0.2 Nikhil Dhand  cw000001745
# MAGIC <br>C0.3 Bharathi Marisetty  cw000004231@ups.com Added account_system_serviceline instead of account_system
# MAGIC </br>c0.4 Nihanth cw000003111@ups.com Updating the mapping with nvl condition to populate Address,city,country fields
# MAGIC </br>ADBTEAM0.1 Srinivasu cw000010903@ups.com Update SELECt stateent changes
# MAGIC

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

dbutils.widgets.text("silver_dim_customer_override_hwm", "","")
dbutils.widgets.get("silver_dim_customer_override_hwm")
override_hwm = getArgument("silver_dim_customer_override_hwm").strip()
logger.debug("silver_dim_customer_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

#PS-0.2
dbutils.widgets.text("Account_id", "","")
dbutils.widgets.get("Account_id")
Account_id = getArgument("Account_id").strip()
Account_id = "','".join(Account_id.split(','))
Account_id = Account_id if Account_id == "" else f"('{Account_id}')"
logger.debug("Account_id: " + Account_id)

# COMMAND ----------

# DBTITLE 1,Source query
# def get_query(hwm,days_back,part_key,cond):
#     logger.debug("hwm: " + str(hwm))
#     query =("""
#     WITH CLT_CTE AS (
#   SELECT /*+ BROADCAST(A), BROADCAST(cas), BROADCAST(B), BROADCAST(W) */ --ADBTEAM0.1
#     1002 SOURCE_SYSTEM_KEY,
#     A.ACCOUNT_ID,
#     nvl(
#       cast(A.ACCOUNT_ID AS string),
#       cast(SP.CONT_CD AS string)
#     ) AS INT_CUSTOMER_ACCOUNT_NUMBER,
#     nvl(
#       cast(SP.CONT_CD AS string),
#       A.EXTERNAL_ACCOUNT_NUMBER
#     ) AS INT_CUSTOMER_NUMBER,
#     cast(NULL as string) DIVISION,
#     cast(A.EXTERNAL_ACCOUNT_NUMBER AS string) EXT_CUSTOMER_ACCOUNT_NUMBER,
#     cast(
#       Coalesce(
#         LTRIM(RTRIM(CA.ACCOUNT_NAME_ALIAS)),
#         LTRIM(RTRIM(SP.VENDOR_NAME)),
#         LTRIM(RTRIM(B.COMPANY))
#       ) AS string
#     ) CUSTOMER_ACCOUNT_NAME,
#     cast(
#       nvl(LTRIM(RTRIM(SP.CUSTOMER)), 'Unknown') AS string
#     ) CUSTOMER_NAME,
#     UPPER(
#       SUBSTRING(
#         cast(EXTERNAL_VALUE AS string),
#         1,
#         CHARINDEX(' ', cast(EXTERNAL_VALUE AS string)) - 1
#       )
#     ) ACCOUNT_TYPE,
#     --c0.4 starts--
#     cast(nvl(B.ADDRESS1,C.ADDRESS1) AS string) ADDRESS_LINE_1,
#     cast(nvl(B.ADDRESS2,C.ADDRESS1) AS string) ADDRESS_LINE_2,
#     cast(nvl(B.CITY,C.CITY) AS string) CITY,
#     cast(nvl(B.PROVINCE_CD,C.PROVINCE_CD) AS string) PROVINCE,
#     cast(nvl(B.POSTAL_CD,C.POSTAL_CD) AS string) POSTAL_CODE,
#     cast(nvl(B.COUNTRY_CD,C.COUNTRY_CD) AS string) COUNTRY,
#     --c0.4 ends--
#     CAS.ACCOUNT_ID as GLD_ACCOUNT_MAPPED_KEY,
#     0 ENABLE_CARRIER_UPDATE_FLAG,
#     cast(W.WAREHOUSE_CD as string) AS MAPPED_WAREHOUSE_CODE,
#     ROW_NUMBER() OVER (
#       PARTITION BY nvl(
#         cast(A.ACCOUNT_ID AS string),
#         cast(SP.CONT_CD AS string)
#       )
#       ORDER BY
#         A.LAST_UPDATED_DTM DESC
#     ) dup_chk_acct,
#     ROW_NUMBER() OVER (
#       PARTITION BY nvl(
#         cast(SP.CONT_CD AS string),
#         A.EXTERNAL_ACCOUNT_NUMBER
#       )
#       ORDER BY
#         A.LAST_UPDATED_DTM DESC
#     ) dup_chk_clt,
#     cas.SERVICELINE_KEY DP_SERVICELINE_KEY, --C0.3
#     nvl(greatest(a.is_deleted,sp.is_deleted),0) as is_deleted
#   FROM
#     {splus_nj_enterprise_account} A
#     left join {account_system_sl} cas ---- no join is satisfied and we are not able to get the GLD_ACCOUNT_MAPPED_KEY --C0.3
# 		on A.EXTERNAL_ACCOUNT_NUMBER = cas.ACCOUNT_NUMBER
# 			AND cas.SYSTEM_NAME = 'SPLUS' 
#     FULL OUTER JOIN {splus_spldat_spl_account_map} SP 
# 		ON (A.EXTERNAL_ACCOUNT_NUMBER = SP.CONT_CD)
#     LEFT OUTER JOIN {splus_nj_enterprise_account_kpi_attributes} CA 
# 		ON(nvl(A.ACCOUNT_ID, - 1) = CA.ACCOUNT_ID) and CA.KPI_ID = 15
#     LEFT OUTER JOIN {account_contact_map} B ON A.CONTACT_ID = B.CONTACT_ID
#     LEFT JOIN {splus_nj_enterprise_contact} C ON A.CONTACT_ID = C.CONTACT_ID  --c0.4
#     LEFT OUTER JOIN {splus_nj_enterprise_warehouse} W ON A.ACCOUNT_ID = W.ACCOUNT_ID
#     --LEFT OUTER JOIN {map_dp_serviceline_key} dp ON cas.ACCOUNT_ID = dp.ACCOUNT_ID --C0.3
# ),
# TEMP_TAB as (
#   SELECT
#     W.ACCOUNT_ID,
#     array_join(sort_array(collect_set(W.WAREHOUSE_CD)), ', ') AS MAPPED_WAREHOUSE_CODE
#   FROM
#     {splus_nj_enterprise_warehouse} W
#   GROUP BY
#     W.ACCOUNT_ID
#   ORDER BY
#     W.ACCOUNT_ID
# ),
# CTE_MWC AS (
#   SELECT
#     DISTINCT C.INT_CUSTOMER_ACCOUNT_NUMBER as INT_CUSTOMER_ACCOUNT_NO,
#     T.MAPPED_WAREHOUSE_CODE
#   FROM
#     TEMP_TAB T
#     INNER JOIN CLT_CTE C ON T.ACCOUNT_ID = C.INT_CUSTOMER_ACCOUNT_NUMBER
# )
# select
#   SOURCE_SYSTEM_KEY,
#   INT_CUSTOMER_ACCOUNT_NUMBER,
#   INT_CUSTOMER_NUMBER,
#   DIVISION,
#   EXT_CUSTOMER_ACCOUNT_NUMBER,
#   CUSTOMER_ACCOUNT_NAME,
#   CUSTOMER_NAME,
#   ACCOUNT_TYPE,
#   ADDRESS_LINE_1,
#   ADDRESS_LINE_2,
#   CITY,
#   PROVINCE,
#   POSTAL_CODE,
#   COUNTRY,
#   INT_CUSTOMER_ACCOUNT_NUMBER CUSTOMER_ACCOUNT_SDUK,
#   GLD_ACCOUNT_MAPPED_KEY,
#   ENABLE_CARRIER_UPDATE_FLAG,
#   CAST (CTE_MWC.MAPPED_WAREHOUSE_CODE AS string) MAPPED_WAREHOUSE_CODE,
#   DP_SERVICELINE_KEY,
#   cast(null as string) DP_ORGENTITY_KEY,
#   cast(null as string) CARRIER_HUB_FLAG,
#   is_deleted
# FROM
#   CLT_CTE
#   LEFT JOIN CTE_MWC ON CLT_CTE.INT_CUSTOMER_ACCOUNT_NUMBER = CTE_MWC.INT_CUSTOMER_ACCOUNT_NO
# WHERE
#   dup_chk_acct = 1 AND {cond}
# UNION ALL
#   /* case where external account numbers should be used as ClientAccountNumber */
# select
#   SOURCE_SYSTEM_KEY,
#   INT_CUSTOMER_NUMBER AS INT_CUSTOMER_ACCOUNT_NUMBER,
#   INT_CUSTOMER_NUMBER,
#   DIVISION,
#   EXT_CUSTOMER_ACCOUNT_NUMBER,
#   CUSTOMER_ACCOUNT_NAME,
#   CUSTOMER_NAME,
#   ACCOUNT_TYPE,
#   ADDRESS_LINE_1,
#   ADDRESS_LINE_2,
#   CITY,
#   PROVINCE,
#   POSTAL_CODE,
#   COUNTRY,
#   INT_CUSTOMER_NUMBER CUSTOMER_ACCOUNT_SDUK,
#   GLD_ACCOUNT_MAPPED_KEY,
#   ENABLE_CARRIER_UPDATE_FLAG,
#   CAST (CTE_MWC.MAPPED_WAREHOUSE_CODE AS VARCHAR(4000)) MAPPED_WAREHOUSE_CODE,
#   DP_SERVICELINE_KEY,
#   cast(null as string) DP_ORGENTITY_KEY,
#   cast(null as string) CARRIER_HUB_FLAG,
#   is_deleted
# FROM
#   CLT_CTE
#   LEFT JOIN CTE_MWC ON CLT_CTE.INT_CUSTOMER_ACCOUNT_NUMBER = CTE_MWC.INT_CUSTOMER_ACCOUNT_NO
# WHERE
#   INT_CUSTOMER_NUMBER <> INT_CUSTOMER_ACCOUNT_NUMBER
#   AND NOT EXISTS (
#     SELECT
#       1
#     FROM
#       CLT_CTE CLT_CTE2
#     WHERE
#       CLT_CTE.INT_CUSTOMER_NUMBER = CLT_CTE2.INT_CUSTOMER_ACCOUNT_NUMBER
#   )
#   AND dup_chk_clt = 1 AND {cond}  --PS-0.2
#         """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,cond=cond))
#     logger.info("query : " + query)
#     return(query)

# COMMAND ----------

# DBTITLE 1,Main function
from pyspark.sql import Window
from pyspark.sql.functions import *
from pyspark.sql.types import *

def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'dim_customer_bkp2'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    #spark.sql(f"DELETE FROM {target_table} where SOURCE_SYSTEM_KEY = 1002") #ADBTEAM0.1
    logger.info(f'Deleted data from {target_table} where SOURCE_SYSTEM_KEY = 1002') #ADBTEAM0.1
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'dim_customer' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        ############################ GET HWM #########################################################
        # logger.info('getting hwm')
        # if override_hwm == '' and overall_override_hwm == '':
        #     logger.info('getting hwm from sql server')
        #     hwm = get_hwm(source,table_name)
        # else:
        #     logger.info('getting override hwm')
        #     if override_hwm == '':
        #         hwm = overall_override_hwm
        #     else:
        #         hwm = override_hwm
        # logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################
        
        
        
        ############################ GET source partitions ###############################################
        part_key = ''
        ##################################################################################################
        

        logger.info('Getting source query')
        # cond = '1=1' if Account_id == '' else 'CLT_CTE.GLD_ACCOUNT_MAPPED_KEY in {Account_id}'.format(Account_id = Account_id) #PS-0.2
        #source_query = get_query(hwm,days_back,part_key,cond)

        logger.info('Reading source data...')
        account = spark.table("sc360_uat.sc360_bronze_ps.splus_nj_enterprise_account").alias("A")
        serviceline = spark.table("sc360_uat.sc360_metadata.account_system_serviceline").alias("cas")
        spl_map = spark.table("sc360_uat.sc360_bronze_ps.splus_spldat_spl_account_map").alias("SP")
        kpi_attr = spark.table("sc360_uat.sc360_bronze_ps.splus_nj_enterprise_account_kpi_attributes").alias("CA")
        contact_map = spark.table("sc360_uat.sc360_metadata_ps.account_contact_map").alias("B")
        contact = spark.table("sc360_uat.sc360_bronze_ps.splus_nj_enterprise_contact").alias("C")
        warehouse = spark.table("sc360_uat.sc360_bronze_ps.splus_nj_enterprise_warehouse").alias("W")
        warehouse.cache()

        int_cust_acct_num = coalesce(col("A.ACCOUNT_ID").cast("string"), col("SP.CONT_CD").cast("string"))
        int_cust_num = coalesce(col("SP.CONT_CD").cast("string"), col("A.EXTERNAL_ACCOUNT_NUMBER"))
        cust_name = coalesce(ltrim(rtrim(col("SP.CUSTOMER"))), lit("Unknown")).cast("string")
        acct_type = upper(substring(
                col("EXTERNAL_VALUE").cast("string"),1,
                instr(col("EXTERNAL_VALUE").cast("string"), ' ') - 1
            ))
        acct_name = coalesce(
            ltrim(rtrim(col("CA.ACCOUNT_NAME_ALIAS"))),
            ltrim(rtrim(col("SP.VENDOR_NAME"))),
            ltrim(rtrim(col("B.COMPANY")))
        ).cast("string")

        window_acct = Window.partitionBy(int_cust_acct_num).orderBy(col("A.LAST_UPDATED_DTM").desc())
        window_clt = Window.partitionBy(int_cust_num).orderBy(col("A.LAST_UPDATED_DTM").desc())

        clt_cte = account \
            .join(broadcast(serviceline), (col("A.EXTERNAL_ACCOUNT_NUMBER") == col("cas.ACCOUNT_NUMBER")) & (col("cas.SYSTEM_NAME") == "SPLUS"), "left") \
            .join(spl_map, col("A.EXTERNAL_ACCOUNT_NUMBER") == col("SP.CONT_CD"), "full") \
            .join(kpi_attr, (coalesce(col("A.ACCOUNT_ID"), lit(-1)) == col("CA.ACCOUNT_ID")) & (col("CA.KPI_ID") == 15), "left") \
            .join(broadcast(contact_map), col("A.CONTACT_ID") == col("B.CONTACT_ID"), "left") \
            .join(contact, col("A.CONTACT_ID") == col("C.CONTACT_ID"), "left") \
            .join(warehouse, col("A.ACCOUNT_ID") == col("W.ACCOUNT_ID"), "left") \
            .select(
                lit(1002).alias("SOURCE_SYSTEM_KEY"),
                col("A.ACCOUNT_ID"),
                int_cust_acct_num.alias("INT_CUSTOMER_ACCOUNT_NUMBER"),
                int_cust_num.alias("INT_CUSTOMER_NUMBER"),
                lit(None).cast("string").alias("DIVISION"),
                col("A.EXTERNAL_ACCOUNT_NUMBER").alias("EXT_CUSTOMER_ACCOUNT_NUMBER"),
                acct_name.alias("CUSTOMER_ACCOUNT_NAME"),
                cust_name.alias("CUSTOMER_NAME"),
                acct_type.alias("ACCOUNT_TYPE"),
                coalesce(col("B.ADDRESS1"), col("C.ADDRESS1")).alias("ADDRESS_LINE_1"),
                coalesce(col("B.ADDRESS2"), col("C.ADDRESS1")).alias("ADDRESS_LINE_2"),
                coalesce(col("B.CITY"), col("C.CITY")).alias("CITY"),
                coalesce(col("B.PROVINCE_CD"), col("C.PROVINCE_CD")).alias("PROVINCE"),
                coalesce(col("B.POSTAL_CD"), col("C.POSTAL_CD")).alias("POSTAL_CODE"),
                coalesce(col("B.COUNTRY_CD"), col("C.COUNTRY_CD")).alias("COUNTRY"),
                col("cas.ACCOUNT_ID").alias("GLD_ACCOUNT_MAPPED_KEY"),
                lit(0).alias("ENABLE_CARRIER_UPDATE_FLAG"),
                col("W.WAREHOUSE_CD").alias("MAPPED_WAREHOUSE_CODE"),
                row_number().over(window_acct).alias("dup_chk_acct"),
                row_number().over(window_clt).alias("dup_chk_clt"),
                col("cas.SERVICELINE_KEY").alias("DP_SERVICELINE_KEY"),
                coalesce(greatest(col("a.is_deleted"), col("sp.is_deleted")), lit(0)).alias("is_deleted")
            )
        clt_cte.createOrReplaceTempView("CLT_CTE")

        temp_tab = warehouse.groupBy("ACCOUNT_ID").agg(
            array_join(sort_array(collect_set("WAREHOUSE_CD")), ", ").alias("MAPPED_WAREHOUSE_CODE")
        )

        temp_tab.createOrReplaceTempView("TEMP_TAB")

        cte_mwc = temp_tab.join(clt_cte, clt_cte["INT_CUSTOMER_ACCOUNT_NUMBER"] == temp_tab["ACCOUNT_ID"], "inner") \
            .select(
            clt_cte["INT_CUSTOMER_ACCOUNT_NUMBER"].alias("INT_CUSTOMER_ACCOUNT_NO"),
            temp_tab["MAPPED_WAREHOUSE_CODE"]
        ).distinct()
        
        cte_mwc.cache()
        cte_mwc.createOrReplaceTempView("CTE_MWC")

        final_1 = spark.sql("""
        SELECT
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
        CTE_MWC.MAPPED_WAREHOUSE_CODE as MAPPED_WAREHOUSE_CODE,
        DP_SERVICELINE_KEY,
        CAST(null AS string) DP_ORGENTITY_KEY,
        CAST(null AS string) CARRIER_HUB_FLAG,
        is_deleted
        FROM CLT_CTE
        LEFT JOIN CTE_MWC ON CLT_CTE.INT_CUSTOMER_ACCOUNT_NUMBER = CTE_MWC.INT_CUSTOMER_ACCOUNT_NO
    WHERE (dup_chk_acct = 1 OR (dup_chk_clt = 1 AND INT_CUSTOMER_NUMBER <> INT_CUSTOMER_ACCOUNT_NUMBER
           AND INT_CUSTOMER_NUMBER NOT IN (SELECT INT_CUSTOMER_ACCOUNT_NUMBER FROM CLT_CTE)))
        """)
        final_1.write.mode("overwrite").format("delta").saveAsTable(f"{schema}.dim_customer_stg2")

        # final_2 = spark.sql("""
        # SELECT
        # SOURCE_SYSTEM_KEY,
        # INT_CUSTOMER_NUMBER AS INT_CUSTOMER_ACCOUNT_NUMBER,
        # INT_CUSTOMER_NUMBER,
        # DIVISION,
        # EXT_CUSTOMER_ACCOUNT_NUMBER,
        # CUSTOMER_ACCOUNT_NAME,
        # CUSTOMER_NAME,
        # ACCOUNT_TYPE,
        # ADDRESS_LINE_1,
        # ADDRESS_LINE_2,
        # CITY,
        # PROVINCE,
        # POSTAL_CODE,
        # COUNTRY,
        # INT_CUSTOMER_NUMBER CUSTOMER_ACCOUNT_SDUK,
        # GLD_ACCOUNT_MAPPED_KEY,
        # ENABLE_CARRIER_UPDATE_FLAG,
        # CTE_MWC.MAPPED_WAREHOUSE_CODE as MAPPED_WAREHOUSE_CODE,
        # DP_SERVICELINE_KEY,
        # CAST(null AS string) DP_ORGENTITY_KEY,
        # CAST(null AS string) CARRIER_HUB_FLAG,
        # is_deleted
        # FROM CLT_CTE
        # LEFT JOIN CTE_MWC ON CLT_CTE.INT_CUSTOMER_ACCOUNT_NUMBER = CTE_MWC.INT_CUSTOMER_ACCOUNT_NO
        # WHERE INT_CUSTOMER_NUMBER <> INT_CUSTOMER_ACCOUNT_NUMBER
        # AND NOT EXISTS (
        #     SELECT 1 FROM CLT_CTE CLT_CTE2
        #     WHERE CLT_CTE.INT_CUSTOMER_NUMBER = CLT_CTE2.INT_CUSTOMER_ACCOUNT_NUMBER
        # )
        # AND dup_chk_clt = 1
        # """)

        #src_df = final_1.union(final_2)
        src_df = spark.table(f"{schema}.dim_customer_stg2")


        #src_df = spark.sql(source_query)
        
        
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
        # src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col)) #ADBTEAM0.1
        src_hash_col_df = src_df.withColumn("ACCOUNT_ID", lit(None)).withColumn("dl_hash", lit(None)) #ADBTEAM0.1
        #src_hash_col_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        
        ## SCD1 primary keys
        primary_keys = ['SOURCE_SYSTEM_KEY','CUSTOMER_ACCOUNT_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1002 and '
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        # src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now()) #ADBTEAM0.1
        src_audit_df = add_audit_columns(src_hash_col_df, pid,datetime.now(),datetime.now()) #ADBTEAM0.1
        # src_audit_df.cache()
        warehouse.unpersist()        
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        # ADBTEAM0.1 - START
        mergeToPartitionedDelta(src_audit_df,target_table,primary_keys,partition_keys_value_string)
        #target_columns = [field.name for field in spark.table(target_table).schema]
        #src_audit_df.select(target_columns).write.mode("append").insertInto(target_table)
        # ADBTEAM0.1 - END
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        ## Setting HWM
        #logger.info('setting hwm')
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
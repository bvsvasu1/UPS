# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c0.1 Created notebook to automate the account onboard, offboard and correction updates to fact_order Nihanth(cw000003111@ups.com) 

# COMMAND ----------

# MAGIC %run "/Workspace/svs-main/ups-scs-sail/Databricks/sc360_uc/includes/common_variables"

# COMMAND ----------

# MAGIC %run "/Workspace/svs-main/ups-scs-sail/Databricks/sc360_uc/includes/common_udfs"

# COMMAND ----------

import logging
from pytz import timezone
import pytz
from datetime import datetime,timedelta
time_zone = 'UTC'
from pyspark.sql.functions import *
import pandas
 
def _get_logger(Timezone,level=logging.INFO):
    logging.Formatter.converter = lambda *args: datetime.now(tz=timezone(Timezone)).timetuple()
    logging.basicConfig(format='%(asctime)s -%(funcName)s() - %(levelname)s:  %(message)s', level=level)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger('azure.core.pipeline.policies.http_logging_policy').setLevel(logging.WARNING)
    return logging

# COMMAND ----------

dbutils.widgets.text("log_debug_mode", "","")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
  logger = _get_logger(time_zone,logging.DEBUG)
else:
  logger = _get_logger(time_zone,logging.INFO)

# COMMAND ----------

"""
Global Parameters
"""
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

dbutils.widgets.text("metadata_schema", "","")
dbutils.widgets.get("metadata_schema")
metadata_schema = getArgument("metadata_schema").strip()
logger.debug("metadata_schema: " + metadata_schema)

dbutils.widgets.text("silver_schema", "","")
dbutils.widgets.get("silver_schema")
silver_schema = getArgument("silver_schema").strip()
logger.debug("silver_schema: " + silver_schema)

dbutils.widgets.text("base_path", "","")
dbutils.widgets.get("base_path")
base_path = getArgument("base_path").strip()
logger.debug("base_path: " + base_path)

dbutils.widgets.text("offboarded_file_name", "","")
dbutils.widgets.get("offboarded_file_name")
offboarded_file_name = getArgument("offboarded_file_name").strip()
logger.debug("offboarded_file_name: " + offboarded_file_name)

dbutils.widgets.text("correction_file_name", "","")
dbutils.widgets.get("correction_file_name")
correction_file_name = getArgument("correction_file_name").strip()
logger.debug("correction_file_name: " + correction_file_name)

# COMMAND ----------

def get_part_query(silver_schema,source_system_key):
    query='''
        select
          distinct o.creation_month_key
        from
          {silver_schema}.fact_order o
          inner join Cust_onboarding co on o.SOURCE_SYSTEM_KEY = co.SOURCE_SYSTEM_KEY
          and o.CLIENT_SDUK = co.CLIENT_SDUK
          and o.order_sduk = co.order_sduk
          where o.source_system_key in {source_system_key}
        union
        select
          distinct o.creation_month_key
        from
          {silver_schema}.fact_order o
          inner join Cust_offboarding co on o.SOURCE_SYSTEM_KEY = co.SOURCE_SYSTEM_KEY
          and o.CLIENT_SDUK = co.CLIENT_SDUK
          and o.order_sduk = co.order_sduk
          where o.source_system_key in {source_system_key}
        union
        select
          distinct o.creation_month_key
        from
          {silver_schema}.fact_order o
          inner join Cust_correction co on o.SOURCE_SYSTEM_KEY = co.SOURCE_SYSTEM_KEY
          and o.CLIENT_SDUK = co.CLIENT_SDUK
          and o.order_sduk = co.order_sduk
          where o.source_system_key in {source_system_key}
    '''.format(
        silver_schema=silver_schema,
        source_system_key=source_system_key)
    return query

# COMMAND ----------

def get_account_onboarding_query(metadata_schema, silver_schema, source_system_key):
    query = """
        with onboarding_cte as (
        select
            distinct customer_account_sduk,
            c.source_system_key,
            GLD_ACCOUNT_MAPPED_KEY,
            DP_SERVICELINE_KEY
        from
        {silver_schema}.dim_customer c
        INNER JOIN {metadata_schema}.dim_source_system SS on C.SOURCE_SYSTEM_KEY = SS.SOURCE_SYSTEM_KEY
        INNER JOIN {metadata_schema}.account_system_serviceline a on UPPER(SS.SOURCE_SYSTEM_NAME) = UPPER(a.SYSTEM_NAME)
        AND a.ACCOUNT_NUMBER = C.customer_account_sduk
        and a.IS_ACTIVE is true
        where
        (
        (
        (c.GLD_ACCOUNT_MAPPED_KEY is not null and c.DP_SERVICELINE_KEY is not null)
        or (c.GLD_ACCOUNT_MAPPED_KEY <> '' and c.DP_SERVICELINE_KEY <> '')
        )
        and (a.account_id is not null and a.SERVICELINE_KEY is not null)
        )
        and c.source_system_key in {source_system_key}
        ),
        final_cte as (
        select
            distinct o.SOURCE_SYSTEM_KEY,
            o.CLIENT_SDUK,
            o.cust_GLD_ACCOUNT_MAPPED_KEY as order_account_id,
            c.GLD_ACCOUNT_MAPPED_KEY as customer_account_id,
            o.cust_DP_SERVICELINE_KEY as order_serviceline_key,
            c.DP_SERVICELINE_KEY as customer_serviceline_key,
            o.ORDER_SDUK
        from
        {silver_schema}.fact_order o
        inner join onboarding_cte c on o.CLIENT_SDUK = c.customer_account_sduk
        and o.SOURCE_SYSTEM_KEY = c.source_system_key
        where
        (
        (o.cust_GLD_ACCOUNT_MAPPED_KEY is null or o.cust_DP_SERVICELINE_KEY is null)  ---need to check
        or (o.cust_GLD_ACCOUNT_MAPPED_KEY = 'Not Available' or o.cust_DP_SERVICELINE_KEY = 'Not Available')
        or (o.cust_GLD_ACCOUNT_MAPPED_KEY = '' or o.cust_DP_SERVICELINE_KEY = '') and o.onboarded_customer_flag=0
        )
        and o.source_system_key in {source_system_key}
        )
        select
            SOURCE_SYSTEM_KEY,
            CLIENT_SDUK,
            order_account_id,
            customer_account_id,
            order_serviceline_key,
            customer_serviceline_key,
            order_sduk
        from
        final_cte
        """.format(
        metadata_schema=metadata_schema,
        silver_schema=silver_schema,
        source_system_key=source_system_key
    )
    return query

# COMMAND ----------

def get_account_offboarding_query(metadata_schema, silver_schema, source_system_key):
    query = """
    with offboarding_cte as (
    select
        distinct customer_account_sduk,
        c.source_system_key,
        GLD_ACCOUNT_MAPPED_KEY,
        DP_SERVICELINE_KEY
    from
    {silver_schema}.dim_customer c
    INNER JOIN {metadata_schema}.dim_source_system SS on C.SOURCE_SYSTEM_KEY = SS.SOURCE_SYSTEM_KEY
    INNER JOIN {metadata_schema}.account_system_serviceline a on UPPER(SS.SOURCE_SYSTEM_NAME) = UPPER(a.SYSTEM_NAME)
    AND a.ACCOUNT_NUMBER = C.customer_account_sduk
    and a.IS_ACTIVE is false
    where
    (
    (
    (GLD_ACCOUNT_MAPPED_KEY is null and DP_SERVICELINE_KEY is null)
    or (GLD_ACCOUNT_MAPPED_KEY = '' and DP_SERVICELINE_KEY = '')
    )
    and (a.account_id is null and a.SERVICELINE_KEY is null)
    )
    and c.source_system_key in {source_system_key}
    ),
    final_cte as (
    select
        distinct o.SOURCE_SYSTEM_KEY,
        o.CLIENT_SDUK,
        o.cust_GLD_ACCOUNT_MAPPED_KEY as order_account_id,
        c.GLD_ACCOUNT_MAPPED_KEY as customer_account_id,
        o.cust_DP_SERVICELINE_KEY as order_serviceline_key,
        c.DP_SERVICELINE_KEY as customer_serviceline_key,
        o.ORDER_SDUK
    from
    {silver_schema}.fact_order o
    inner join offboarding_cte c on o.CLIENT_SDUK = c.customer_account_sduk
    and o.SOURCE_SYSTEM_KEY = c.source_system_key
    where
    (o.cust_GLD_ACCOUNT_MAPPED_KEY is not null
    or o.cust_DP_SERVICELINE_KEY is not null)
    or (o.cust_GLD_ACCOUNT_MAPPED_KEY <> 'Not Available'
    or o.cust_DP_SERVICELINE_KEY <> 'Not Available')
    or (o.cust_GLD_ACCOUNT_MAPPED_KEY <> ''
    or o.cust_DP_SERVICELINE_KEY <> '') and o.onboarded_customer_flag=1
    and o.source_system_key in {source_system_key}
    )
    select
      SOURCE_SYSTEM_KEY,
      CLIENT_SDUK,
      order_account_id,
      customer_account_id,
      order_serviceline_key,
      customer_serviceline_key,
      order_sduk
    from
    final_cte""".format(
        metadata_schema=metadata_schema,
        silver_schema=silver_schema,
        source_system_key=source_system_key
    )
    return query

# COMMAND ----------

def get_account_correction_query(metadata_schema, silver_schema, source_system_key):
    query = """
    with correction_cte as (
    select
      distinct customer_account_sduk,
      c.source_system_key,
      GLD_ACCOUNT_MAPPED_KEY,
      DP_SERVICELINE_KEY
    from
    {silver_schema}.dim_customer c
    INNER JOIN {metadata_schema}.dim_source_system SS on C.SOURCE_SYSTEM_KEY = SS.SOURCE_SYSTEM_KEY
    INNER JOIN {metadata_schema}.account_system_serviceline a on UPPER(SS.SOURCE_SYSTEM_NAME) = UPPER(a.SYSTEM_NAME)
    AND a.ACCOUNT_NUMBER = C.customer_account_sduk
    and a.IS_ACTIVE is true
    where
    (
    (
    (c.GLD_ACCOUNT_MAPPED_KEY is not null and c.DP_SERVICELINE_KEY is not null)
    and (a.account_id is not null and a.SERVICELINE_KEY is not null)
    )
    or (c.GLD_ACCOUNT_MAPPED_KEY <> '' and c.DP_SERVICELINE_KEY <> '')
    )
    and c.source_system_key in {source_system_key}
    ),
    final_cte as (
    select
      distinct o.SOURCE_SYSTEM_KEY,
      o.CLIENT_SDUK,
      o.cust_GLD_ACCOUNT_MAPPED_KEY as order_account_id,
      c.GLD_ACCOUNT_MAPPED_KEY as customer_account_id,
      o.cust_DP_SERVICELINE_KEY as order_serviceline_key,
      c.DP_SERVICELINE_KEY as customer_serviceline_key,
      o.ORDER_SDUK
    from
    {silver_schema}.fact_order o
    inner join correction_cte c on o.CLIENT_SDUK = c.customer_account_sduk
    and o.SOURCE_SYSTEM_KEY = c.source_system_key
    and (o.cust_GLD_ACCOUNT_MAPPED_KEY <> c.GLD_ACCOUNT_MAPPED_KEY
    or o.cust_DP_SERVICELINE_KEY <> c.DP_SERVICELINE_KEY)
    where
    (o.cust_GLD_ACCOUNT_MAPPED_KEY is not null and o.cust_DP_SERVICELINE_KEY is not null) 
    and o.onboarded_customer_flag=1
    and o.source_system_key in {source_system_key}
    )
    select
      SOURCE_SYSTEM_KEY,
      CLIENT_SDUK,
      order_account_id,
      customer_account_id,
      order_serviceline_key,
      customer_serviceline_key,
      order_sduk
    from
    final_cte""".format(
        metadata_schema=metadata_schema,
        silver_schema=silver_schema,
        source_system_key=source_system_key
    )
    return query

# COMMAND ----------

def get_source_query(metadata_schema, silver_schema,source_system_key):
    query = """
      select
      distinct o.SOURCE_SYSTEM_KEY,
      o.CLIENT_SDUK,
      o.order_sduk,
      C.GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY,
      C.DP_SERVICELINE_KEY as cust_DP_SERVICELINE_KEY,case
        when ATD.ACCOUNT_ID is not null then 1
        else 0
      end as onboarded_customer_flag
    from
      {silver_schema}.fact_order o
      inner join Cust_onboarding co on o.SOURCE_SYSTEM_KEY = co.SOURCE_SYSTEM_KEY
      and o.CLIENT_SDUK = co.CLIENT_SDUK
      and o.order_sduk = co.order_sduk
      LEFT JOIN {silver_schema}.dim_customer C ON o.CLIENT_SDUK = C.CUSTOMER_ACCOUNT_SDUK
      AND o.SOURCE_SYSTEM_KEY = C.SOURCE_SYSTEM_KEY
      LEFT JOIN {metadata_schema}.account_type_digital ATD ON C.GLD_ACCOUNT_MAPPED_KEY = ATD.ACCOUNT_ID
      where o.source_system_key in {source_system_key}

    union

    select
      distinct o.SOURCE_SYSTEM_KEY,
      o.CLIENT_SDUK,
      o.order_sduk,
      C.GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY,
      C.DP_SERVICELINE_KEY as cust_DP_SERVICELINE_KEY,case
        when ATD.ACCOUNT_ID is not null then 1
        else 0
      end as onboarded_customer_flag
    from
      {silver_schema}.fact_order o
      inner join Cust_offboarding co on o.SOURCE_SYSTEM_KEY = co.SOURCE_SYSTEM_KEY
      and o.CLIENT_SDUK = co.CLIENT_SDUK
      and o.order_sduk = co.order_sduk
      LEFT JOIN {silver_schema}.dim_customer C ON o.CLIENT_SDUK = C.CUSTOMER_ACCOUNT_SDUK
      AND o.SOURCE_SYSTEM_KEY = C.SOURCE_SYSTEM_KEY
      LEFT JOIN {metadata_schema}.account_type_digital ATD ON C.GLD_ACCOUNT_MAPPED_KEY = ATD.ACCOUNT_ID
      where o.source_system_key in {source_system_key}

    union

    select
      distinct o.SOURCE_SYSTEM_KEY,
      o.CLIENT_SDUK,
      o.order_sduk,
      C.GLD_ACCOUNT_MAPPED_KEY as cust_GLD_ACCOUNT_MAPPED_KEY,
      C.DP_SERVICELINE_KEY as cust_DP_SERVICELINE_KEY,case
        when ATD.ACCOUNT_ID is not null then 1
        else 0
      end as onboarded_customer_flag
    from
      {silver_schema}.fact_order o
      inner join Cust_correction co on o.SOURCE_SYSTEM_KEY = co.SOURCE_SYSTEM_KEY
      and o.CLIENT_SDUK = co.CLIENT_SDUK
      and o.order_sduk = co.order_sduk
      LEFT JOIN {silver_schema}.dim_customer C ON o.CLIENT_SDUK = C.CUSTOMER_ACCOUNT_SDUK
      AND o.SOURCE_SYSTEM_KEY = C.SOURCE_SYSTEM_KEY
      LEFT JOIN {metadata_schema}.account_type_digital ATD ON C.GLD_ACCOUNT_MAPPED_KEY = ATD.ACCOUNT_ID
      where o.source_system_key in {source_system_key}
  """.format(
        metadata_schema=metadata_schema, 
        silver_schema=silver_schema,
        source_system_key=source_system_key
    )
    return query

# COMMAND ----------

def main():
    logger.info('Main function is running')

    ############################ notebook Variable #################################################
    table_name='fact_order'
    target_table = f'{silver_schema}.{table_name}'

    pid = get_pid()
    logger.info(f"pid: {pid}")

    ############################ Onboarding query #################################################

    onboarding_query = get_account_onboarding_query(metadata_schema, silver_schema, source_system_key)
    logger.info('Onboarding query is' + onboarding_query)

    ############################ Offboarding query #################################################

    offboarding_query = get_account_offboarding_query(metadata_schema, silver_schema, source_system_key)
    logger.info('Offboarding query is' + offboarding_query)

    ############################ Correction query #################################################

    correction_query = get_account_correction_query(metadata_schema, silver_schema, source_system_key)
    logger.info('Correction query is' + correction_query)

    Cust_onboarding_df =spark.sql(onboarding_query)
    Cust_onboarding_df.createOrReplaceTempView("Cust_onboarding")
    
    Cust_offboarding_df =spark.sql(offboarding_query)
    Cust_offboarding_df.createOrReplaceTempView("Cust_offboarding")

    Cust_correction_df =spark.sql(correction_query)
    Cust_correction_df.createOrReplaceTempView("Cust_correction")

    logger.info('Counting onboarding records... ')
    onboard_cnt=Cust_onboarding_df.count()
    logger.info('Count is {onboard_cnt}'.format(onboard_cnt=onboard_cnt))

    logger.info('Counting offboarding records... ')
    offboard_cnt=Cust_offboarding_df.count()
    logger.info('Count is {offboard_cnt}'.format(offboard_cnt=offboard_cnt))

    logger.info('Counting correcting records... ')
    corrected_cnt=Cust_correction_df.count()
    logger.info('Count is {corrected_cnt}'.format(corrected_cnt=corrected_cnt))

    logger.info('Final Count of Records... ')
    final_cnt=onboard_cnt+offboard_cnt+corrected_cnt
    logger.info('Final Count is {final_cnt}'.format(final_cnt=final_cnt))

    logger.info('Onboarded Accounts info')
    display(Cust_onboarding_df.groupBy("SOURCE_SYSTEM_KEY", "CLIENT_SDUK", "order_account_id", "customer_account_id", "order_serviceline_key", "customer_serviceline_key") \
             .agg(count("order_sduk").alias("onboarded_count")))

    logger.info('Offboarded Accounts info')
    display(Cust_offboarding_df.groupBy("SOURCE_SYSTEM_KEY", "CLIENT_SDUK", "order_account_id", "customer_account_id", "order_serviceline_key", "customer_serviceline_key") \
             .agg(count("order_sduk").alias("offboarded_count")))
    
    Cust_offboarding_pd_df=Cust_offboarding_df.groupBy("SOURCE_SYSTEM_KEY", "CLIENT_SDUK", "order_account_id", "customer_account_id", "order_serviceline_key", "customer_serviceline_key") \
             .agg(count("order_sduk").alias("offboarded_count")).toPandas()
    Cust_offboarding_pd_df.to_csv(base_path+offboarded_file_name,sep=',',header=True,index=False)

    logger.info('Corrected Accounts info')
    display(Cust_correction_df.groupBy("SOURCE_SYSTEM_KEY", "CLIENT_SDUK", "order_account_id", "customer_account_id", "order_serviceline_key", "customer_serviceline_key") \
             .agg(count("order_sduk").alias("corrected_count")))
    
    Cust_correction_pd_df=Cust_correction_df.groupBy("SOURCE_SYSTEM_KEY", "CLIENT_SDUK", "order_account_id", "customer_account_id", "order_serviceline_key", "customer_serviceline_key") \
             .agg(count("order_sduk").alias("corrected_count")).toPandas()
    Cust_correction_pd_df.to_csv(base_path+correction_file_name,sep=',',header=True,index=False)
    
    if final_cnt == 0:
        logger.info("No records to process..")
        return
    else:

        ##################### Getting Source Partitions #####################################

        part_df=spark.sql(get_part_query(silver_schema,source_system_key))
        check = part_df.first()
        if check == None:
           logger.info(f'Processed Skipped as no data to process.')
           return
        unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        part_key = unique_partitions.replace('t.','') 
        logger.info(f'part_key: {part_key}')

        ##################### Getting Source Query ###########################################

        logger.info('Getting source query...')
        source_query = get_source_query(metadata_schema, silver_schema, source_system_key)
        logger.info('Source query is' + source_query)

        logger.info('Reading source data...')
        src_df=spark.sql(source_query)

        record_cnt=src_df.count()
        if record_cnt == 0:
            logger.info("No records to process..")
            return
        else:
            
            ##################### Generating dl_hash #######################################
            logger.debug("Generating hash")
            columns = src_df.schema.fieldNames()
            logger.debug("columns: {columns}".format(columns=columns))
            hash_exclude_col = []
            logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
            hash_col = subtract_list(columns, hash_exclude_col)
            logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

            logger.debug("Adding hash")
            src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))

            ##################### Primary Keys ##############################################

            primary_keys = ["SOURCE_SYSTEM_KEY", "ORDER_SDUK"]
            logger.debug("primary_keys: {primary_keys}".format(primary_keys=primary_keys))

            ##################### Partition information #####################################
            source_system_key_part = 't.SOURCE_SYSTEM_KEY in {source_system_key} and '.format(source_system_key=source_system_key)
            partition_keys_value_string = unique_partitions 
            partition_keys_value_string = source_system_key_part + partition_keys_value_string
            logger.info(f'partition_key_string: {partition_keys_value_string}')

            ##################### Adding Audit Columns #############################################
            logger.debug('Adding audit columns')
            src_df = add_audit_columns(src_df, pid, datetime.now(), datetime.now())            
        
            ####### Perform Merge for records to re-process to update Account Info ##########

            logger.info(f'Merging to delta table for re-processing: {target_table}')
            mergeToPartitionedDelta(src_df, target_table, primary_keys,partition_keys_value_string)
            logger.info(f'Merging to delta table finished for re-processing: {target_table}')    

# COMMAND ----------

main()
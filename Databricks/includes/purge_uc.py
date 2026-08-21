# Databricks notebook source
# DBTITLE 1,Common Variables
# MAGIC %run "../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Common Udfs
# MAGIC  %run "../includes/common_udfs"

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
dbutils.widgets.text("condition_json", "", "")
dbutils.widgets.get("condition_json")
condition_json = getArgument("condition_json").strip()

dbutils.widgets.text("target_table", "", "")
dbutils.widgets.get("target_table")
target_table = getArgument("target_table").strip()

dbutils.widgets.text("primary_keys", "", "")
dbutils.widgets.get("primary_keys")
primary_keys = getArgument("primary_keys").strip().split(",")

# COMMAND ----------

# DBTITLE 1,Custom Merge
def mergeToDelta_purge(source_df,target_table,primary_keys):
    try:

        logger.debug("tgt_table: " + target_table)
        logger.info("tgt_table: " + target_table)
        #deltaDf = DeltaTable.forName(spark, target_table)
        
        logger.debug("Creating join statement")
        join_condition =[]
        join_keys = primary_keys
        logger.debug("Primary keys: {join_keys}".format(join_keys=join_keys))
        
        join_condition = ["s.{key} = t.{key}".format(key=x) for x in join_keys]
        logger.debug("Join condition:  {join_condition}".format(join_condition= " and ".join(join_condition)))
        logger.info("Join condition:  {join_condition}".format(join_condition= " and ".join(join_condition)))
        columns = source_df.schema.fieldNames()
        logger.debug("Columns : {columns}".format(columns=columns))

        join_condition_stmt = " and ".join(join_condition)
        
        update_columns = {"t.{col}".format(col=x) : "s.{col}".format(col=x) for x in columns if x.lower() not in set(['dl_insert_pipeline_id','dl_insert_timestamp'])}
        logger.debug("Update columns:  {update_columns}".format(update_columns=update_columns))
        logger.info("Update columns:  {update_columns}".format(update_columns=update_columns))

        update_condition = ["t.{col} = s.{col}".format(col=x) for x in columns if x.lower() not in set(['dl_insert_pipeline_id','dl_insert_timestamp'])]
        logger.info("Update condition raw: :  {update_condition}")
        logger.info("Update condition :  {update_condition}".format(update_condition= " and ".join(update_condition)))

        update_condition_stmt = " , ".join(update_condition)

        insert_columns = {"t.{col}".format(col=x) : "s.{col}".format(col=x) for x in columns}
        logger.debug("Insert columns:  {insert_columns}".format(insert_columns=insert_columns))
        logger.info("Insert columns:  {insert_columns}".format(insert_columns=insert_columns))
        logger.debug("Running upsert")

        source_df.createOrReplaceTempView("sourceDF")

        merge_stmt = """
       MERGE INTO {target_table} AS t
       USING sourceDF AS s
       ON {join_condition_stmt}
       WHEN MATCHED AND t.is_deleted=1 THEN
       UPDATE SET t.is_deleted = s.is_deleted , t.dl_update_timestamp = s.dl_update_timestamp
""".format(target_table=target_table, join_condition_stmt=join_condition_stmt, update_condition_stmt=update_condition_stmt)
        
        logger.info(f"merge_stmt  : {merge_stmt}")
        spark.sql(merge_stmt)
        # (deltaDf.alias("t")
        # .merge(
        # source_df.alias("s"),
        # " and ".join(join_condition))
        # .whenMatchedUpdate(
        #     condition= 't.is_deleted=1',
        #     set = update_columns )
        # .execute()
        # )
        # history_df = deltaDf.history(10).filter(col("operation") == "MERGE").sort(col("timestamp").desc())
        # merge_stat_parser(history_df)
        logger.info(f"Merge for {target_table} is complete")
    except Exception as e:
        logger.info(f"Merge for {target_table} has failed")
        raise

# COMMAND ----------

# DBTITLE 1,Main
def main():
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'purge'  ####Notebook name
    audit_result['process_type'] = bronze_db
    audit_result['layer'] = 'bronze'
    audit_result['table_name'] = target_table
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################

    conditions = condition_json.split('|~|')
    for cond in conditions:

        try:
            query = f""" select {','.join(primary_keys)},0 as is_deleted,'{start_time}' as dl_update_timestamp from {target_table} where {cond} and is_deleted = 1"""
            logger.info(f"Query generated:-> {query}")
            logger.info("Reading Source Data")
            source_df = spark.sql(query)

            logger.info("Merge start")
            mergeToDelta_purge(source_df = source_df,target_table= target_table,primary_keys=primary_keys)
            logger.info("Merge Completed")

            ## Audit success
            audit_result['status'] = 'success'
        
        except Exception as e:
            ## Audit failure
            audit_result['status'] = 'failed'
            audit_result['ERROR_MESSAGE'] = str(e)
            raise

        finally:
            audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
            logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
            audit(audit_result)
    return audit_result

# COMMAND ----------

result = main()

# COMMAND ----------

dbutils.notebook.exit(json.dumps(result))
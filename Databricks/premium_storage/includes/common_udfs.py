# Databricks notebook source
# MAGIC %md
# MAGIC | Version | Date | UPS Id | Employee Name | Description |
# MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
# MAGIC | PS-0.1 | 2023-oct-17 | cw000001745 | Nikhil Dhand | Initial version for premium storage |
# MAGIC  PS-0.2 | 2023-Dec-11 | CW000001745 | Nikhil Dhand | Created retry_decorator for sql server failure |
# MAGIC   PS-0.3 | 2023-Dec-11 | CW000001745 | Nikhil Dhand | Modified getlogger function |

# COMMAND ----------

# MAGIC %md
# MAGIC v0.2  CW000001750@ups.com - Ankan Mukherjee - Added functions *update_cosmos_ru*,  *edit_schedule*
# MAGIC
# MAGIC v0.3  CW000001750@ups.com - Ankan Mukherjee - edited optimize
# MAGIC V0.4 CW000003698@ups.com - Ruby Agarwal --Added optimize1 function
# MAGIC V0.5 Added common UDF for highwatermark 
# MAGIC UPSIT1.0  Added optimize function for liquid clustering -Yamini 

# COMMAND ----------

#PS-0.3
def _get_logger(Timezone,level=logging.INFO):
    logging.Formatter.converter = lambda *args: datetime.now(tz=timezone(Timezone)).timetuple()
    logging.basicConfig(format='%(asctime)s -%(funcName)s() - %(levelname)s:  %(message)s', level=level)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger('azure.core.pipeline.policies.http_logging_policy').setLevel(logging.WARNING)
    return logging

# COMMAND ----------

#PS-0.2
def retry_decorator(num_retries: int, delay: int):
    """
    Retry Decorator
    Retries the wrapped function/method `times` times if the exceptions listed
    in ``exceptions`` are thrown
    :param times: The number of times to repeat the wrapped function/method
    :type times: Int
    :param Exceptions: Lists of exceptions that trigger a retry attempt
    :type Exceptions: Tuple of Exceptions
    """
    def decorator(func):
        def retry_func(*args, **kwargs):
            attempt = 0
            while attempt < num_retries:
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    attempt += 1
                    logger.warning(
                        f'Exception thrown when attempting to run {func.__name__}, attempt {attempt} of {num_retries}'
                    )           
                    if attempt >= num_retries:
                        logger.error(f"Failed after {attempt} attempts.")
                        raise
                    else:
                        logger.debug(f'Waiting for {delay} seconds')
                        time.sleep(delay)
            return func(*args, **kwargs)
        return retry_func
    return decorator

# COMMAND ----------

def add_audit_columns(source_data_frame, DL_pipeline_id,DL_insert_timestamp=None,DL_update_timestamp=None):
    logger.debug("..........executing add_audit_column function..............")
    localtimezone = pytz.timezone(time_zone)
    logger.debug("DL_insert_pipeline_id: " + str(DL_pipeline_id))
    dl_time_stamp = DL_insert_timestamp.astimezone(localtimezone).strftime("%Y-%m-%d %H:%M:%S")
    logger.debug("dl_time_stamp: " + str(dl_time_stamp))
    source_data_frame = source_data_frame.withColumn("dl_insert_pipeline_id", lit(DL_pipeline_id))
    
    logger.debug("DL_insert_timestamp: {DL_insert_timestamp}".format(DL_insert_timestamp=dl_time_stamp))
    if DL_insert_timestamp != None:
        source_data_frame = source_data_frame.withColumn("dl_insert_timestamp",lit(dl_time_stamp))
        source_data_frame = source_data_frame.withColumn("dl_insert_timestamp",source_data_frame.dl_insert_timestamp.cast('timestamp'))
        
    logger.debug("DL_update_pipeline_id: " + str(DL_pipeline_id))
    source_data_frame = source_data_frame.withColumn("dl_update_pipeline_id", lit(DL_pipeline_id))
    
    logger.debug("DL_update_timestamp: {DL_update_timestamp}".format(DL_update_timestamp=dl_time_stamp))
    if DL_update_timestamp !=None:
        source_data_frame = source_data_frame.withColumn("dl_update_timestamp", lit(dl_time_stamp))
        source_data_frame = source_data_frame.withColumn("dl_update_timestamp",source_data_frame.dl_update_timestamp.cast('timestamp'))
  
    return source_data_frame

# COMMAND ----------

def subtract_list(list_a: list , list_b: list):
    """
    Private Function - removes elements from a list via subtaction
 
    Parameters:
    list_a (list): The original list
    list_b (list): A list of values to remove from list_a
 
    Returns:
    list: returns a substracted list of elements
    
    """
    return [x for x in list_a if x not in set(list_b)]

# COMMAND ----------

def md5_concat(hash_columns):
    safe_cols = [coalesce(col(c).cast("string"), lit("NULL")) for c in hash_columns]
    return md5(concat_ws(":", *safe_cols))

# COMMAND ----------

def sha1_concat(hash_columns):
  """
  Private Function - concatenates columns provided using : delimiter
 
  Parameters:
  hash_columns (list): A string list containing the list of columns to hash
 
  Returns:
  str: returns Hash sha1{'column1:column2:'}
  """
  column_ref_list = [when(col(hash_col_name).isNull(),lit(":")).otherwise(concat(col(hash_col_name).cast("string"),lit(":"))) 
                     for hash_col_name in hash_columns]
  concat_string = sha1(concat(*column_ref_list))
  return concat_string

# COMMAND ----------

def add_additional_columns(df,columns):
    additional_custom_column_list =[] if len(columns)==0 or columns.upper() == 'N' or columns == None else json.loads(columns)
    for column in additional_custom_column_list:
        logger.debug('Adding column: ' + column['name'] + ' -----> ' + column['value'])
        df  = df.withColumn(column['name'], expr(column['value']))
    return df

# COMMAND ----------

def partition_key_string(df,partition_keys):
    partition_keys_list =[] if len(partition_keys)==0 or partition_keys.upper() == 'N' or partition_keys == None else json.loads(partition_keys)
    partition_keys_value_string = ''
    for pk in partition_keys_list:
        val=df.select(collect_set(col(pk).cast('string')).alias(pk)).first()[pk]
        if 'MONTH_PART_KEY' in pk.upper() :
            val.append('190001')
        partition_keys_value_string += "t." + pk + " in ('" + "','".join(val) + "') and " 
    return partition_keys_value_string

# COMMAND ----------

def mergeToPartitionedDelta(source_df,target_table,primary_keys,partition_keys_value_string):
    logger.debug("tgt_table: " + target_table)
    deltaDf = DeltaTable.forName(spark, target_table)
      
    logger.debug("Creating join statement")
    join_condition =[]
    join_keys = primary_keys
    logger.debug("Primary keys: {join_keys}".format(join_keys=join_keys))
    
    join_condition = ["s.{key} = t.{key}".format(key=x) for x in join_keys]
    
    logger.info("Join condition:  {join_condition}".format(join_condition= " and ".join(join_condition)))
    #source_df = source_df.cache()
    columns = source_df.schema.fieldNames()
    
    logger.debug("Columns : {columns}".format(columns=columns))
    if target_table == 'sc360_silver.fact_order_reference':
        update_columns = {"t.{col}".format(col=x) : coalesce("s.{col}".format(col=x),"t.{col}".format(col=x)) for x in columns if x.lower() not in set(['dl_insert_pipeline_id','dl_insert_timestamp'])}
    else:
        update_columns = {"t.{col}".format(col=x) : "s.{col}".format(col=x) for x in columns if x.lower() not in set(['dl_insert_pipeline_id','dl_insert_timestamp'])}
    logger.debug("Update columns:  {update_columns}".format(update_columns=update_columns))
    
    insert_columns = {"t.{col}".format(col=x) : "s.{col}".format(col=x) for x in columns}
    logger.debug("Insert columns:  {insert_columns}".format(insert_columns=insert_columns))
    
    logger.info("Running upsert")
    
    (deltaDf.alias("t")
     .merge(
       source_df.alias("s"),
           partition_keys_value_string + " and ".join(join_condition))
     .whenMatchedUpdate(condition= 's.dl_hash <> t.dl_hash', set = update_columns )
     .whenNotMatchedInsert(values = insert_columns)
     .execute()
    )
    history_df = deltaDf.history(10).filter(col("operation") == "MERGE").sort(col("timestamp").desc())
    merge_stat_parser(history_df)
    

# COMMAND ----------

def mergeToDelta(source_df,target_table,primary_keys):
    logger.debug("tgt_table: " + target_table)
    deltaDf = DeltaTable.forName(spark, target_table)
      
    logger.debug("Creating join statement")
    join_condition =[]
    join_keys = primary_keys
    logger.debug("Primary keys: {join_keys}".format(join_keys=join_keys))
    
    join_condition = ["s.{key} = t.{key}".format(key=x) for x in join_keys]
    
    logger.info("Join condition:  {join_condition}".format(join_condition= " and ".join(join_condition)))
    
    columns = source_df.schema.fieldNames()
    
    logger.debug("Columns : {columns}".format(columns=columns))
    
    update_columns = {"t.{col}".format(col=x) : "s.{col}".format(col=x) for x in columns if x.lower() not in set(['dl_insert_pipeline_id','dl_insert_timestamp'])}
    logger.debug("Update columns:  {update_columns}".format(update_columns=update_columns))
    
    insert_columns = {"t.{col}".format(col=x) : "s.{col}".format(col=x) for x in columns}
    logger.debug("Insert columns:  {insert_columns}".format(insert_columns=insert_columns))
    
    logger.info("Running upsert")
    
    (deltaDf.alias("t")
     .merge(
       source_df.alias("s"),
       " and ".join(join_condition))
     .whenMatchedUpdate(condition= 's.dl_hash <> t.dl_hash', set = update_columns )
     .whenNotMatchedInsert(values = insert_columns)
     .execute()
    )
    history_df = deltaDf.history(10).filter(col("operation") == "MERGE").sort(col("timestamp").desc())
    merge_stat_parser(history_df)

# COMMAND ----------

def insertOnlyMergeToDelta(source_df,target_table,primary_keys):
    logger.debug("tgt_table: " + target_table)
    deltaDf = DeltaTable.forName(spark, target_table)
      
    logger.debug("Creating join statement")
    join_condition =[]
    join_keys = primary_keys
    logger.debug("Primary keys: {join_keys}".format(join_keys=join_keys))
    
    join_condition = ["s.{key} = t.{key}".format(key=x) for x in join_keys]
    
    logger.info("Join condition:  {join_condition}".format(join_condition= " and ".join(join_condition)))
    
    columns = source_df.schema.fieldNames()
    
    logger.debug("Columns : {columns}".format(columns=columns))
    
    insert_columns = {"t.{col}".format(col=x) : "s.{col}".format(col=x) for x in columns}
    logger.debug("Insert columns:  {insert_columns}".format(insert_columns=insert_columns))
    
    logger.info("Running upsert")
    (deltaDf.alias("t")
     .merge(
       source_df.alias("s"),
       " and ".join(join_condition)+' and t.is_deleted=0'
           )
     .whenNotMatchedInsert(values =insert_columns)
     .execute()
    )
    history_df = deltaDf.history(10).filter(col("operation") == "MERGE").sort(col("timestamp").desc())
    merge_stat_parser(history_df)

# COMMAND ----------

# @retry_decorator(num_retries = num_retries, delay = delay) #PS-0.2
# def get_hwm(schema,table_name):
#     logger.debug("table_name : {schema}.{table_name}".format(schema=schema,table_name=table_name))
#     pushdown_query = "(select max(DATEADD(SECOND,-1*adjustment_seconds,hwm))  as hwm from [controller].[delta_control] where delta_schema = lower('{schema}') and table_name = lower('{table_name}')) a ".format(schema=schema,table_name=table_name)
#     logger.debug("pushdown_query : {pushdown_query}".format(pushdown_query=pushdown_query))
#     df = spark.read.jdbc(url=jdbcUrl, table=pushdown_query, properties=connectionProperties)
#     hwm_val = df.first()[0]
#     logger.debug("Hwm table returned : {hwm_val}".format(hwm_val=hwm_val))
#     hwm = '1900-01-01 00:00:00' if hwm_val == None else hwm_val
#     logger.debug("Hwm returned : {hwm}".format(hwm=hwm))
#     return(hwm)

# COMMAND ----------

@retry_decorator(num_retries = num_retries, delay = delay) #PS-0.2
def get_hwm(schema,table_name):
    logger.debug("table_name : {schema}.{table_name}".format(schema=schema,table_name=table_name))
    
    # pushdown_query = "(select date_format(max(hwm),'yyyy-MM-dd HH:mm:ss')  as hwm from sc360_uat.controller.delta_control where delta_schema = lower('{schema}') and table_name = lower('{table_name}')) ".format(schema=schema,table_name=table_name)

    pushdown_query = "(select max(hwm)  as hwm from sc360_uat.controller.delta_control where delta_schema = lower('{schema}') and table_name = lower('{table_name}')) ".format(schema=schema,table_name=table_name)   


    df = spark.sql(pushdown_query)


    hwm_val = df.first()[0]
    logger.debug("Hwm table returned : {hwm_val}".format(hwm_val=hwm_val))
    hwm = '1900-01-01 00:00:00' if hwm_val == None else hwm_val
    logger.debug("Hwm returned : {hwm}".format(hwm=hwm))
    return(hwm)

# COMMAND ----------

# @retry_decorator(num_retries = num_retries, delay = delay) #PS-0.2
# def set_hwm(schema,table_name,hwm,pid,adjustment=1800):

#     logger.debug("table_name : {schema}.{table_name}".format(schema=schema,table_name=table_name))
#     logger.debug("hwm : {hwm}".format(hwm=hwm))
#     logger.debug("pid : {pid}".format(pid=pid))
    
#     statement = """insert into [controller].[delta_control] (pipeline_id , table_name , hwm , insert_ts , insert_date ,delta_schema,adjustment_seconds) VALUES ('{pid}', lower('{table_name}'), '{hwm}', '{current_time}', '{current_date}',lower('{schema}'),{adjustment})""".format(schema=schema,table_name=table_name,hwm=hwm,pid=pid, current_time=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S") ,current_date=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d"),adjustment=adjustment)
#     logger.debug("query : {query}".format(query=statement))
#     driver_manager = spark._sc._gateway.jvm.java.sql.DriverManager
#     con = driver_manager.getConnection(jdbcUrl, username, password)
#     try:
#         # Create callable statement and execute it
#         exec_statement = con.prepareCall(statement)
#         exec_statement.execute()
#         return("hwm Inserted : 1")
#     except:
#         raise
#     finally:
#         # Close connections
#         exec_statement.close()
#         con.close()

# COMMAND ----------

def set_hwm(schema,table_name,hwm,pid,adjustment=1800):

    logger.debug("table_name : {schema}.{table_name}".format(schema=schema,table_name=table_name))
    logger.debug("hwm : {hwm}".format(hwm=hwm))
    logger.debug("pid : {pid}".format(pid=pid))
    
    statement = """insert into sc360_uat.controller.delta_control (pipeline_id , table_name , hwm , insert_ts , insert_date ,delta_schema,adjustment_seconds) VALUES ('{pid}', lower('{table_name}'), '{hwm}', '{current_time}', '{current_date}',lower('{schema}'),{adjustment})""".format(schema=schema,table_name=table_name,hwm=hwm,pid=pid, current_time=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S") ,current_date=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d"),adjustment=adjustment)
    logger.debug("query : {query}".format(query=statement))

    try:
        spark.sql(statement)
        return("hwm Inserted : 1")
    except:
        raise

# COMMAND ----------

#V0.5
def get_silver_highwatermark(v_job_name,v_task_name,v_source_system_key):
    get_query = f"""SELECT DISTINCT CONCAT('{v_job_name}',' | ','{v_task_name}') as JOB_TASK_NAME,DS.SOURCE_SYSTEM_KEY,DS.SOURCE_SYSTEM_NAME,
    EA.PROCESS_TYPE,EA.PROCESS_ID,EA.START_TIME,EA.END_TIME,DATEDIFF(SECOND,EA.START_TIME,EA.END_TIME) as RUN_DURATION,'N' AS IS_PROCESSED_FLAG
    FROM sc360_uat.controller.etl_audit EA
    INNER JOIN sc360_uat.controller.tbl_audit_source_system_map DS ON DS.PROCESS_TYPE=EA.PROCESS_TYPE and DS.IS_ACTIVE=1
    WHERE lower(LAYER) LIKE '%silver%' AND lower(STATUS) ='success' 
    AND DS.SOURCE_SYSTEM_KEY in {v_source_system_key}
    AND CAST(EA.START_TIME as DATE)>=CAST(CURRENT_TIMESTAMP()-INTERVAL 24 HOURS as DATE)
    """
    
    df = spark.sql(get_query)
    df.createOrReplaceTempView("tmp_vw_hwm")

    merge_df =f""" MERGE INTO sc360_uat.controller.tbl_highwatermark_control AS tgt 
    USING tmp_vw_hwm AS src
       ON tgt.PROCESS_TYPE = src.PROCESS_TYPE and tgt.PROCESS_ID = src.PROCESS_ID
       AND tgt.START_TIME = src.START_TIME and tgt.END_TIME = src.END_TIME
       AND tgt.JOB_TASK_NAME = src.JOB_TASK_NAME 
       AND tgt.SOURCE_SYSTEM_KEY =src.SOURCE_SYSTEM_KEY
       AND tgt.JOB_TASK_NAME in (concat('{v_job_name}', ' | ' , '{v_task_name}'))
    WHEN NOT MATCHED THEN
       INSERT (JOB_TASK_NAME,SOURCE_SYSTEM_KEY,SOURCE_SYSTEM_NAME,PROCESS_TYPE,PROCESS_ID,START_TIME,END_TIME,RUN_DURATION,IS_PROCESSED_FLAG)
       VALUES (src.JOB_TASK_NAME,src.SOURCE_SYSTEM_KEY,src.SOURCE_SYSTEM_NAME,src.PROCESS_TYPE,src.PROCESS_ID,src.START_TIME,src.END_TIME,src.RUN_DURATION,'N');"""
    
    df_exists = spark.sql(merge_df)

    if(df_exists is not None):
        hwm=spark.sql(f"""select  min(START_TIME) as hwm_new from sc360_uat.controller.tbl_highwatermark_control where 
        JOB_TASK_NAME in (concat('{v_job_name}', ' | ' , '{v_task_name}')) and SOURCE_SYSTEM_KEY in {v_source_system_key} and IS_PROCESSED_FLAG='N';""")
        hwm_val = hwm.first()[0]
    return hwm_val  

# COMMAND ----------

#v0.5
def update_highwatermark_flag(v_job_name,v_task_name,v_source_system_key):   
    update_processed_flag=spark.sql(f"""update sc360_uat.controller.tbl_highwatermark_control set IS_PROCESSED_FLAG='Y' where JOB_TASK_NAME in (concat('{v_job_name}', ' | ' , '{v_task_name}')) and SOURCE_SYSTEM_KEY in {v_source_system_key} and  IS_PROCESSED_FLAG='N';""")
    return 

# COMMAND ----------

# def get_pid(batch_id=None):
#   logger.debug("Auditing job run")
#   # run_detail = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson())
#   run_detail = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson())

#   logger.info(run_detail)


#   # dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson()
#   # dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson()
#   try:
#     runId = str(run_detail['tags']['multitaskParentRunId'])
#   except KeyError:
#     try:
#       runId = str(run_detail['tags']['runId'])
#     except KeyError:
#       runId = "-1"
#   logger.debug("runId: " + runId)
  
#   try:
#     jobId = str(run_detail['tags']['jobId'])
#   except KeyError:
#     jobId = "-1"
#   logger.debug("jobId: " + jobId)
  
#   logger.debug("batch_id: " + str(batch_id))
#   if batch_id ==None:
#     pid = jobId + "|" + runId 
#   else:
#     pid = jobId + "|" + runId + "|" + str(batch_id)
#   pid_nvl =  datetime.now(tz=timezone(time_zone)).strftime("%Y%m%d%H%M%S") if pid == '-1|-1' else pid
#   logger.debug("pid: " + pid_nvl)
#   return pid_nvl

# COMMAND ----------

def get_pid(batch_id=None):
  logger.debug("Auditing job run")
  # run_detail = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson())
  run_detail = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson())

  logger.info(run_detail)


  # dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson()
  # dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson()
  try:
    runId = str(run_detail['attributes']['multitaskParentRunId'])
  except KeyError:
    try:
      runId = str(run_detail['attributes']['runId'])
    except KeyError:
      runId = "-1"
  logger.debug("runId: " + runId)
  
  try:
    jobId = str(run_detail['attributes']['jobId'])
  except KeyError:
    jobId = "-1"
  logger.debug("jobId: " + jobId)
  
  logger.debug("batch_id: " + str(batch_id))
  if batch_id ==None:
    pid = jobId + "|" + runId 
  else:
    pid = jobId + "|" + runId + "|" + str(batch_id)
  pid_nvl =  datetime.now(tz=timezone(time_zone)).strftime("%Y%m%d%H%M%S") if pid == '-1|-1' else pid
  logger.debug("pid: " + pid_nvl)
  return pid_nvl

# COMMAND ----------

# @retry_decorator(num_retries = num_retries, delay = delay) #PS-0.2
# def audit(audit_result):
#     """
    
#     """
    
#     logger.debug("audit_result : {audit_result}".format(audit_result=audit_result))    
#     col_list=[]
#     val_list=[]
#     for key,val in audit_result.items():
#         if val !=None:
#             col_list.append(key)
#             if isinstance(val,str):
#                 val=val.replace("'","''")
#                 val_list.append(f"'{val}'")
#             else:
#                 val_list.append(str(val))
                
#     logger.debug("col_list : {col_list}".format(col_list=col_list)) 
#     logger.debug("val_list : {val_list}".format(val_list=val_list)) 
    
#     statement= f"""insert into controller.etl_audit 
#     (
#      {",".join(col_list)}
#      ,insert_timestamp
#      ,update_timestamp
#     )
#     VALUES
#     (
#     {",".join(val_list)}
#     ,CURRENT_TIMESTAMP
#     ,CURRENT_TIMESTAMP
#     )
#     """
    
#     logger.info("query : {query}".format(query=statement))
#     driver_manager = spark._sc._gateway.jvm.java.sql.DriverManager
#     con = driver_manager.getConnection(jdbcUrl, username, password)
#     try:
#         # Create callable statement and execute it
#         exec_statement = con.prepareCall(statement)
#         exec_statement.execute()
#         logger.info("audit record inserted : 1")
#     except:
#         raise
#     finally:
#         # Close connections
#         exec_statement.close()
#         con.close()
        

# COMMAND ----------

# @retry_decorator(num_retries = num_retries, delay = delay) #PS-0.2
def audit(audit_result):
    """
    
    """
    
    logger.debug("audit_result : {audit_result}".format(audit_result=audit_result))    
    col_list=[]
    val_list=[]
    for key,val in audit_result.items():
        if val !=None:
            col_list.append(key)
            if isinstance(val,str):
                val=val.replace("'","''")
                val_list.append(f"'{val}'")
            else:
                val_list.append(str(val))
                
    logger.debug("col_list : {col_list}".format(col_list=col_list)) 
    logger.debug("val_list : {val_list}".format(val_list=val_list)) 
    
    statement= f"""insert into sc360_uat.controller.etl_audit 
    (
     {",".join(col_list)}
     ,insert_timestamp
     ,update_timestamp
    )
    VALUES
    (
    {",".join(val_list)}
    ,CURRENT_TIMESTAMP
    ,CURRENT_TIMESTAMP
    )
    """
    
    logger.info("query : {query}".format(query=statement))
    try:
        spark.sql(statement)
        logger.info("audit record inserted : 1")
    except:
        raise

        

# COMMAND ----------

def merge_stat_parser(df):
    row = df.first()
    audit_result['numSourceRows'] = row['operationMetrics']['numSourceRows']
    audit_result['numTargetRowsInserted'] = row['operationMetrics']['numTargetRowsInserted']
    audit_result['numTargetRowsUpdated'] = row['operationMetrics']['numTargetRowsUpdated']
    audit_result['numTargetRowsDeleted'] = row['operationMetrics']['numTargetRowsDeleted']
    audit_result['numTargetRowsCopied'] = row['operationMetrics']['numTargetRowsCopied']
    audit_result['numTargetFilesRemoved'] = row['operationMetrics']['numTargetFilesRemoved']
    audit_result['numTargetFilesAdded'] = row['operationMetrics']['numTargetFilesAdded']
    audit_result['executionTimeMs'] = row['operationMetrics']['executionTimeMs']
    audit_result['scanTimeMs'] = row['operationMetrics']['scanTimeMs']
    audit_result['rewriteTimeMs'] = row['operationMetrics']['rewriteTimeMs']
    audit_result['userName'] = row['userName']
   # audit_result['operationParameters'] = row['operationParameters']
    audit_result['operation'] = row['operation']

# COMMAND ----------

def purge_soft_deletes(target_schema,tbl_name):
    """
    <doc string >:
         this function is to purge soft deleted records older than 7 days
         input parameter --> 
                             target_schema: schema of target table for e.g. 'gold', 'silver'
                             tbl_name     : name of delta table for e.g. digital_summary_milestone_Activity
         
         returns --> number of records purged from target table
    """
    target_table_name=target_schema+'.'+tbl_name
    num_rows_purged=-1
    
    timestamp=datetime.now(tz=timezone('US/Eastern'))
    if (timestamp.hour==2 and timestamp.minute>=0 and timestamp.minute<=30):
        spark.sql(f"delete from {target_table_name} where is_deleted=1 and dl_update_timestamp<CURRENT_TIMESTAMP - interval '7      days' ")
        result =  delta.tables.DeltaTable.forName(spark,target_table_name)\
                                       .history(10) \
                                       .filter(col('operation')=='DELETE')\
                                       .orderBy(col('version').desc()) \
                                       .first()
        
        if result!=None:
              num_rows_purged = result["operationMetrics"] ["numDeletedRows"]
    return num_rows_purged

# COMMAND ----------

def cache_temp_table(tablename):
    spark.sql(f"cache table {tablename}")
    count = spark.sql(f"select count(*) as cnt from {tablename}").first()["cnt"]
    logger.info(f"{tablename} count : {count}")
    
    

# COMMAND ----------

@retry_decorator(num_retries = num_retries, delay = delay) #PS-0.2
def del_hwm(schema,table_name):
    logger.debug("table_name : {schema}.{table_name}".format(schema=schema,table_name=table_name))
    statement = """delete from [controller].[delta_control] where delta_schema = '{schema}' and table_name = '{table_name}'""".format(schema=schema,table_name=table_name)
    logger.debug("query : {query}".format(query=statement))
    driver_manager = spark._sc._gateway.jvm.java.sql.DriverManager
    con = driver_manager.getConnection(jdbcUrl, username, password)
    try:
        # Create callable statement and execute it
        exec_statement = con.prepareCall(statement)
        exec_statement.execute()
        return("hwm deleted for SCHEMA: {schema}, TABLE: {table_name}".format(schema=schema,table_name=table_name))
    except:
        raise
    finally:
        # Close connections
        exec_statement.close()
        con.close()
    

# COMMAND ----------

def optimize(
    schema, table_name, start_time, pid, override="N", interval=4, sourcesystemkey=None):
    """
    schema : The schema to store optimize hwm. This should be different than the usual schema as it will be different than the usual hwm.
                      Example: In the main job is schema is silver, you can think of putting optimize_silver as optimize_schema
                      
    table_name : Table name for which optimize needs to run.
    
    interval : Interval at which optimize would trigger. Default is 4 hours.
    
    override: overrides the interval and runs optimize in the current job run.
    
    """
    optimize_hwm_schema = f"optimize_{schema}" if sourcesystemkey is None else f"optimize_{schema}_{sourcesystemkey}" #v0.3
    last_run_ts = get_hwm(optimize_hwm_schema, table_name)  #v0.3
    cond = (
        (override == "Y")
        or (last_run_ts == "1900-01-01 00:00:00")
        or ((datetime.now() - last_run_ts).seconds // 3600 >= interval)
    )
    if cond:
        try:
            logger.info("Optimize process started for " + table_name)
            zorder_column = source_optimize.get(table_name)["optimize_columns"]

            sql_statement_default = (
                "optimize {schema}.{table_name} zorder by ({zorder_column})".format(
                    schema=schema, table_name=table_name, zorder_column=zorder_column
                )
            )
            sql_statement_partition = "optimize {schema}.{table_name} WHERE source_system_key = {sourcesystemkey} zorder by ({zorder_column})".format(
                schema=schema,
                table_name=table_name,
                sourcesystemkey=sourcesystemkey,
                zorder_column=zorder_column,
            )
            sql_statement = (
                sql_statement_default
                if sourcesystemkey is None
                else sql_statement_partition
            )

            logger.debug("optimize " + sql_statement)
            spark.sql(sql_statement)
            set_hwm(
                schema=optimize_hwm_schema,  #v0.3
                table_name=table_name,
                hwm=start_time,
                pid=pid,
                adjustment=0,
            )
            logger.info("Optimize process completed for " + table_name)
        except Exception as e:
            raise
    else:
        logger.info(
            f"Optimize last ran at {last_run_ts}. Please wait until {interval} hours have passed since the last run timestamp"
        )

# COMMAND ----------

##UPSIT1.0
def optimize_clustered_table(
    schema, table_name, start_time, pid, override="N", interval=2, sourcesystemkey=None):
    """
    schema : The schema to store optimize hwm. This should be different than the usual schema as it will be different than the usual hwm.
                      Example: In the main job is schema is silver, you can think of putting optimize_silver as optimize_schema
                      
    table_name : Table name for which optimize needs to run.
    
    interval : Interval at which optimize would trigger. Default is 4 hours.
    
    override: overrides the interval and runs optimize in the current job run.
    
    """
    optimize_hwm_schema = f"optimize_{schema}" if sourcesystemkey is None else f"optimize_{schema}_{sourcesystemkey}" #v0.3
    last_run_ts = get_hwm(optimize_hwm_schema, table_name)  #v0.3
    cond = (
        (override == "Y")
        or (last_run_ts == "1900-01-01 00:00:00")
        or ((datetime.now() - last_run_ts).seconds // 3600 >= interval)
    )
    if cond:
        try:
            logger.info("Optimize process started for " + table_name)
            zorder_column = source_optimize.get(table_name)["optimize_columns"]

            sql_statement_default = (
                "optimize {schema}.{table_name})".format(
                    schema=schema, table_name=table_name, zorder_column=zorder_column
                )
            )
            sql_statement_partition = "optimize {schema}.{table_name}".format(
                schema=schema,
                table_name=table_name,
                sourcesystemkey=sourcesystemkey,
                zorder_column=zorder_column,
            )
            sql_statement = (
                sql_statement_default
                if sourcesystemkey is None
                else sql_statement_partition
            )

            logger.debug("optimize " + sql_statement)
            spark.sql(sql_statement)
            set_hwm(
                schema=optimize_hwm_schema,  #v0.3
                table_name=table_name,
                hwm=start_time,
                pid=pid,
                adjustment=0,
            )
            logger.info("Optimize process completed for " + table_name)
        except Exception as e:
            raise
    else:
        logger.info(
            f"Optimize last ran at {last_run_ts}. Please wait until {interval} hours have passed since the last run timestamp"
        )

# COMMAND ----------

def purge_rolling_window(target_schema,tbl_name,purge_clause):
    """
    <doc-string : this function is to purge data from target table based on where condiditon passed in parameters>
    
    unit test : purge_rolling_window ("silver","arp_test","order_placed_date > current_date-5")
    """
    target_table_name=target_schema+'.'+tbl_name
    num_rows_purged=-1
    
    timestamp=datetime.now(tz=timezone('US/Eastern'))
    if (timestamp.hour==2 and timestamp.minute>=0 and timestamp.minute<=15):
        
        logger.debug(f"delete from {target_table_name} where {purge_clause}")
        
        spark.sql(f"delete from {target_table_name} where {purge_clause}")
        result =  delta.tables.DeltaTable.forName(spark,target_table_name)\
                                       .history(10) \
                                       .filter(col('operation')=='DELETE')\
                                       .orderBy(col('version').desc()) \
                                       .first()
        
        if result!=None:
            num_rows_purged = result["operationMetrics"] ["numDeletedRows"]
            logger.info(f"{num_rows_purged} records purged from {target_table_name}")   
        else :
            logger.info(f" zero records purged from {target_table_name}")
    return num_rows_purged

# COMMAND ----------

# DBTITLE 1,Update cosmos db RU's
def update_cosmos_ru(cosmos_db_ru):
    """
    cosmos_db_ru: Pass RU's that need to be configured
    """
    
    
    client = cosmos_client.CosmosClient(cosmosEndpoint, {"masterKey": cosmosMasterKey})
    database = client.get_database_client(cosmosDatabaseName)
    offer = database.replace_throughput(throughput=cosmos_db_ru)
    return offer

# COMMAND ----------

# DBTITLE 1,Change databricks job schedule
def edit_schedule(job_id, schedule, timezone_id="Asia/Kolkata", pause_status="UNPAUSED"):
    """
    job_id : job id to be updated
    schedule : quartz cron expression of the required schedule
    timezone_id : desired timezone of the job. accepted values can be referenced from here :-> https://docs.oracle.com/javase/7/docs/api/java/util/TimeZone.html
    pause_status : to be paused when update happens . Required values are "PAUSED" and "UNPAUSED"
    """
    
    
    headers = {"Authorization": token}
    endpoint = base_url + "api/2.1/jobs/update"

    data = rf"""
    {{
    "job_id" : {job_id},
    "new_settings" : {{ "schedule": {{
                "quartz_cron_expression" : "{schedule}",
                "timezone_id": "{timezone_id}",
                "pause_status": "{pause_status}"
            }}
    }}
    }}
    """
    logger.debug("data: " + data)
    
    response = requests.post(url=endpoint, data=data, headers=headers)
    
    return response
   

# COMMAND ----------

# def optimize1(
#     schema, table_name, start_time, pid, override="N", interval=4, sourcesystemkey=None):
#     """
#     schema : The schema to store optimize hwm. This should be different than the usual schema as it will be different than the usual hwm.
#                       Example: In the main job is schema is silver, you can think of putting optimize_silver as optimize_schema
                      
#     table_name : Table name for which optimize needs to run.
    
#     interval : Interval at which optimize would trigger. Default is 4 hours.
    
#     override: overrides the interval and runs optimize in the current job run.
    
#     """
#     last_run_ts = get_hwm(f"optimize_{schema}", table_name)
#     cond = (
#         (override == "Y")
#         or (last_run_ts == "1900-01-01 00:00:00")
#         or ((datetime.now() - last_run_ts).seconds // 3600 >= interval)
#     )
#     if cond:
#         try:
#             logger.info("Optimize process started for " + table_name)
#             zorder_column = source_optimize.get(table_name)["optimize_columns"]

#             sql_statement_default = (
#                 "optimize {schema}.{table_name} WHERE sourcesystemkey != '1002' zorder by ({zorder_column})".format(
#                     schema=schema, table_name=table_name, zorder_column=zorder_column
#                 )
#             )
#             sql_statement_partition = "optimize {schema}.{table_name} WHERE sourcesystemkey = {sourcesystemkey} zorder by ({zorder_column})".format(
#                 schema=schema,
#                 table_name=table_name,
#                 sourcesystemkey=sourcesystemkey,
#                 zorder_column=zorder_column,
#             )
#             sql_statement = (
#                 sql_statement_default
#                 if sourcesystemkey is None
#                 else sql_statement_partition
#             )

#             logger.debug("optimize " + sql_statement)
#             spark.sql(sql_statement)
#             set_hwm(
#                 schema=f"optimize_{schema}",
#                 table_name=table_name,
#                 hwm=start_time,
#                 pid=pid,
#                 adjustment=0,
#             )
#             logger.info("Optimize process completed for " + table_name)
#         except Exception as e:
#             raise
#     else:
#         logger.info(
#             f"Optimize last ran at {last_run_ts}. Please wait until {interval} hours have passed since the last run timestamp"
#         )

# COMMAND ----------

def optimize_gold(schema,table_name,start_time,pid,override="N", interval=4,source=None,sourcesystemkey=None):
    """
    schema : The schema to store optimize hwm. This should be different than the usual schema as it will be different than the usual hwm.
                      Example: In the main job is schema is silver, you can think of putting optimize_silver as optimize_schema
                      
    table_name : Table name for which optimize needs to run.
    
    interval : Interval at which optimize would trigger. Default is 4 hours.
    
    override: overrides the interval and runs optimize in the current job run.
    
    """
    optimize_hwm_schema = f"optimize_{schema}" if sourcesystemkey is None else f"optimize_{schema}" #v0.3
    last_run_ts = get_hwm(optimize_hwm_schema, table_name)  #v0.3

    cond = (
        (override == "Y")
        or (last_run_ts == "1900-01-01 00:00:00")
        or ((datetime.now() - last_run_ts).seconds // 3600 >= interval)
    )
    if cond:
        try:
            logger.info("Optimize process started for " + table_name)
            zorder_column = source_optimize.get(table_name)["optimize_columns"]

            sql_statement_default = (
                "optimize {schema}.{table_name} zorder by ({zorder_column})".format(
                    schema=schema, table_name=table_name, zorder_column=zorder_column
                )
            )
            sql_statement_partition = "optimize {schema}.{table_name} WHERE sourcesystemkey in {sourcesystemkey} zorder by ({zorder_column})".format(
                schema=schema,
                table_name=table_name,
                sourcesystemkey=sourcesystemkey,
                zorder_column=zorder_column
            )
            sql_statement = (
                sql_statement_default
                if sourcesystemkey is None
                else sql_statement_partition
            )

            logger.debug("optimize " + sql_statement)
            spark.sql(sql_statement)
            set_hwm(
                schema=optimize_hwm_schema,  #v0.3
                table_name=table_name,
                hwm=start_time,
                pid=pid,
                adjustment=0,
            )
            logger.info("Optimize process completed for " + table_name)
        except Exception as e:
            raise
    else:
        logger.info(
            f"Optimize last ran at {last_run_ts}. Please wait until {interval} hours have passed since the last run timestamp"
        )

# COMMAND ----------

def run_with_retry(notebook_path,parameters,timeout, max_retries = 0):
  num_retries = 0
  while True:
    try:
      return dbutils.notebook.run(notebook_path,arguments=parameters,timeout_seconds=timeout)
    except Exception as e:
      if num_retries >= max_retries:
        raise e
      else:
        logger.info("Retrying error", e)
        logger.info("Waiting for 60 sec")
        time.sleep(60)
        logger.info("Waiting is over")
        num_retries += 1

# COMMAND ----------

def get_url(process_id,org_id):
    ids = process_id.split('|')
    job_id = ids[0]
    run_id = 1
    base_url= dbutils.secrets.get(scope,"AzureDatabricksUrl")
    url = ''
    for i,s in enumerate(base_url):
        url = url + s
    return f"{url.replace('https://','')}?o={org_id}#job/{job_id}/run/{run_id}"

# COMMAND ----------

def optimize_clustered_table(
    schema, table_name, start_time, pid, override="N", interval=2, sourcesystemkey=None):
    """
    schema : The schema to store optimize hwm. This should be different than the usual schema as it will be different than the usual hwm.
                      Example: In the main job is schema is silver, you can think of putting optimize_silver as optimize_schema
                      
    table_name : Table name for which optimize needs to run.
    
    interval : Interval at which optimize would trigger. Default is 4 hours.
    
    override: overrides the interval and runs optimize in the current job run.
    
    """
    optimize_hwm_schema = f"optimize_{schema}" if sourcesystemkey is None else f"optimize_{schema}_{sourcesystemkey}" #v0.3
    last_run_ts = get_hwm(optimize_hwm_schema, table_name)  #v0.3
    cond = (
        (override == "Y")
        or (last_run_ts == "1900-01-01 00:00:00")
        or ((datetime.now() - last_run_ts).seconds // 3600 >= interval)
    )
    if cond:
        try:
            logger.info("Optimize process started for " + table_name)
            zorder_column = source_optimize.get(table_name)

            sql_statement_default = (
                "optimize {schema}.{table_name})".format(
                    schema=schema, table_name=table_name, zorder_column=zorder_column
                )
            )
            sql_statement_partition = "optimize {schema}.{table_name}".format(
                schema=schema,
                table_name=table_name,
                sourcesystemkey=sourcesystemkey,
                zorder_column=zorder_column,
            )
            sql_statement = (
                sql_statement_default
                if sourcesystemkey is None
                else sql_statement_partition
            )

            logger.debug("optimize " + sql_statement)
            spark.sql(sql_statement)
            set_hwm(
                schema=optimize_hwm_schema,  #v0.3
                table_name=table_name,
                hwm=start_time,
                pid=pid,
                adjustment=0,
            )
            logger.info("Optimize process completed for " + table_name)
        except Exception as e:
            raise
    else:
        logger.info(
            f"Optimize last ran at {last_run_ts}. Please wait until {interval} hours have passed since the last run timestamp"
        )

# COMMAND ----------

# def extract_postal_code (
#      input_df
#     ,source_system_name
#     ,source_system_key
# ) :
#     no_of_rows_per_partition=500
    
#     input_df.createOrReplaceTempView('source_view')         
#     finalData_df=spark.sql('select distinct Timestamp,Street_Address,City,Postal_Code,State,Country,Latitude,Longitude from source_view f where not exists (select 1 from sc360_uat.sc360_metadata.postalcode_api_interface ao where upper(nvl(ao.postal_code,"")) = upper(nvl(f.Postal_Code,"")) and upper(nvl(ao.Country,""))=upper(nvl(f.Country,"")))')

#     srccount = finalData_df.count()    

#     #calculate partitions
#     if srccount == 0:
#         logger.info('No new records present')
#     else:
#         no_rows=int(no_of_rows_per_partition)
#         temp_file_path=f'mnt/sail/timezone/temp/{source_system_name}/new'
#         final_file_path = 'mnt/sail/timezone/Input'
#         finalData_df.repartition(1).write.option("maxRecordsPerFile", no_rows).mode("overwrite").option("header","true").csv(f'/mnt/sail/timezone/temp/{source_system_name}/new')
#         filenames=dbutils.fs.ls(f'/mnt/sail/timezone/temp/{source_system_name}/new/')
#         for filename in filenames:
#             if filename.name.endswith('.csv'):
#                 name=filename.name
#                 timestamp=datetime.now().strftime("%Y.%m.%d.%H.%M.%S.%f")
#                 output_file=f'{source_system_key}_NewPostalCode_{timestamp}.csv'
#                 dbutils.fs.mv(f'/mnt/sail/timezone/temp/{source_system_name}/new/' + name, f'/mnt/sail/timezone/Input/' + output_file)

# COMMAND ----------

def extract_postal_code (   #T1.0
     input_df
    ,source_system_name
    ,source_system_key
) :
    no_of_rows_per_partition=500
    
    input_df.createOrReplaceTempView('source_view')         
    finalData_df=spark.sql('select distinct Timestamp,Street_Address,City,Postal_Code,State,Country,Latitude,Longitude from source_view f where not exists (select 1 from sc360_uat.sc360_metadata.postalcode_api_interface ao where upper(nvl(ao.postal_code,"")) = upper(nvl(f.Postal_Code,"")) and upper(nvl(ao.Country,""))=upper(nvl(f.Country,"")))')

    srccount = finalData_df.count()    

    #calculate partitions
    if srccount == 0:
        logger.info('No new records present')
    else:
        no_rows=int(no_of_rows_per_partition)
        temp_file_path=f'abfss://timezone@sasailuateastus2.dfs.core.windows.net/temp/{source_system_name}/new'
        final_file_path = 'abfss://timezone@sasailuateastus2.dfs.core.windows.net/Input'
        finalData_df.repartition(1).write.option("maxRecordsPerFile", no_rows).mode("overwrite").option("header","true").csv(f'abfss://timezone@sasailuateastus2.dfs.core.windows.net/temp/{source_system_name}/new')
        filenames=dbutils.fs.ls(f'abfss://timezone@sasailuateastus2.dfs.core.windows.net/temp/{source_system_name}/new/')
        for filename in filenames:
            if filename.name.endswith('.csv'):
                name=filename.name
                timestamp=datetime.now().strftime("%Y.%m.%d.%H.%M.%S.%f")
                output_file=f'{source_system_key}_NewPostalCode_{timestamp}.csv'
                dbutils.fs.mv(f'abfss://timezone@sasailuateastus2.dfs.core.windows.net/temp/{source_system_name}/new/' + name, f'abfss://timezone@sasailuateastus2.dfs.core.windows.net/Input/' + output_file)
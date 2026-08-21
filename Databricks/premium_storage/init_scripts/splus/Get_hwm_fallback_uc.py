# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>         :</br>
# MAGIC <b>Author </b>          :CW000001750@ups.com - Ankan Mukherjee</br>
# MAGIC <b> version 1.0   </b>  :This notebook is to bulk insert hwm for strimm fall back mecahnism table.</br>

# COMMAND ----------

# MAGIC %md ###START

# COMMAND ----------

# DBTITLE 1,Importing common Variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common UDFs
# MAGIC  %run "../../includes/common_udfs"

# COMMAND ----------

dbutils.widgets.text("log_debug_mode", "","")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
  logger = _get_logger(time_zone,logging.DEBUG)
else:
  logger = _get_logger(time_zone,logging.INFO)

# COMMAND ----------

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

# COMMAND ----------

pid = get_pid()
logger.info("pid: {pid}".format(pid=pid))

# COMMAND ----------

logger.info('Getting the hwms for each bronze table')
hwm_dict= {}
schema='splus_fall'
for key,val in splus_tables.items():
    table_name = key.replace('splus_','')
    ############################ GET HWM #########################################################
    logger.info('getting hwm')
    if overall_override_hwm == '':
        logger.info('getting hwm from sql server')
        Prev_date = get_hwm(schema,table_name)
    else:
        logger.info('getting override hwm')
        Prev_date = overall_override_hwm
    logger.info('Prev_date: {Prev_date}'.format(Prev_date=Prev_date))
    ##################################################################################################

    logger.debug("hwm: " + str(Prev_date))
    query = "select cast(max(DMLDATE) as date) as hwm from {table} where DMLDATE >= '{Prev_date}'".format(table=val,Prev_date=Prev_date)
    logger.info("query : " + query)
    df = spark.sql(query)
    hwm=df.first()["hwm"]
    hwm_dict[table_name] = hwm
    logger.info(f"{table_name} hwm is {hwm}")
    

# COMMAND ----------

logger.info('Inserting records in delta control table')

statement = """insert into sc360_uat.controller.delta_control (pipeline_id , delta_schema,table_name , hwm ,adjustment_seconds, insert_ts , insert_date )  """
union_query_list = []
i = len(hwm_dict)
for table,hwm in hwm_dict.items():
    if hwm is not None:
        logger.debug("Running insert for ProcessID = {pid} , Current Time = {current_time} and Current Date = {current_date}".format(pid = pid, current_time=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S") ,current_date=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")))
        qry= "select '{pid}','splus_fall',lower('{table}'),'{hwm}',86400,'{current_time}', '{current_date}'  from sc360_uat.controller.delta_control  ".format(pid = pid ,table=table,hwm=hwm, current_time=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S") ,current_date=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d"))
        logger.info('qry: ' + qry)
        union_query_list.append(qry)
           
union_query = " union ".join(union_query_list)
logger.info('union_query: ' + union_query)

# COMMAND ----------

def set_hwm_bulk():
    logger.info('Running bulk hwm inserts')
    # driver_manager = spark._sc._gateway.jvm.java.sql.DriverManager
    # con = driver_manager.getConnection(jdbcUrl, username, password)
    if union_query.strip()=='':
        logger.info('process skipped as no hwm is updated since last run. Please verify')
        return
    try:
        # Create callable statement and execute it
        final_statement=statement + union_query
        logger.info("Final Query : " + final_statement)
        spark.sql(final_statement)
        return("hwm Inserted : 1")
    except:
        raise
        

# COMMAND ----------

# def set_hwm_bulk():
#     logger.info('Running bulk hwm inserts')
#     driver_manager = spark._sc._gateway.jvm.java.sql.DriverManager
#     con = driver_manager.getConnection(jdbcUrl, username, password)
#     if union_query.strip()=='':
#         logger.info('process skipped as no hwm is updated since last run. Please verify')
#         return
#     try:
#         # Create callable statement and execute it
#         exec_statement = con.prepareCall(statement + union_query)
#         exec_statement.execute()
#         return("hwm Inserted : 1")
#     except:
#         raise
#     finally:
#         # Close connections
#         exec_statement.close()
#         con.close()
        

# COMMAND ----------

set_hwm_bulk()

# COMMAND ----------

# MAGIC %md ###END
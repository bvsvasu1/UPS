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

dbutils.widgets.text("source_system", "","")
dbutils.widgets.get("source_system")
source_system = getArgument("source_system").strip()
logger.debug("source_system: " + source_system)

# COMMAND ----------

pid = get_pid()
logger.info("pid: {pid}".format(pid=pid))

# COMMAND ----------

if source_system == "splus":
    tbl_dict = splus_tables
elif source_system == "splus_ec":
    tbl_dict = splus_ec_tables
else:
    raise Exception("Provide a source_system name as input")

# COMMAND ----------

logger.info('Getting the hwms for each bronze table')
hwm_dict= {}
schema=f'{source_system}_fall'

for key,val in tbl_dict.items():
    table_name = key.replace(f'{source_system}_','')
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

statement = """insert into [controller].[delta_control] """
union_query = " "
i = len(hwm_dict)
for table,hwm in hwm_dict.items():
    print(table)
    if hwm is not None:
        logger.debug("Running insert for ProcessID = {pid} , Current Time = {current_time} and Current Date = {current_date}".format(pid = pid, current_time=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S") ,current_date=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")))
        qry= "select '{pid}','{schema}',lower('{table}'),'{hwm}',86400,'{current_time}', '{current_date}'  from [controller].[delta_control]  ".format(schema = schema, pid = pid ,table=table,hwm=hwm, current_time=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S") ,current_date=datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d"))
        logger.info('qry: ' + qry)
        
        if i < len(hwm_dict):
            union_query = union_query + "union"
            
        union_query = union_query + "  " + qry + " "
    i = i - 1
    print(i)
#     if i != 0 and hwm is not None:
#         union_query = union_query + "union"


# COMMAND ----------

def set_hwm_bulk():
    logger.info('Running bulk hwm inserts')
    driver_manager = spark._sc._gateway.jvm.java.sql.DriverManager
    con = driver_manager.getConnection(jdbcUrl, username, password)
    if union_query.strip()=='':
        logger.info('process skipped as no hwm is updated since last run. Please verify')
        return
    try:
        # Create callable statement and execute it
        exec_statement = con.prepareCall(statement + union_query)
        exec_statement.execute()
        return("hwm Inserted : 1")
    except:
        raise
    finally:
        # Close connections
        exec_statement.close()
        con.close()
        

# COMMAND ----------

set_hwm_bulk()

# COMMAND ----------

# MAGIC %md ###END
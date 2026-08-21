# Databricks notebook source
# MAGIC %run "../includes/common_variables"

# COMMAND ----------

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
dbutils.widgets.text("recon_config", "","")
dbutils.widgets.get("recon_config")
recon_config = getArgument("recon_config").strip()

dbutils.widgets.text("recon_hwm", "","")
dbutils.widgets.get("recon_hwm")
recon_hwm = getArgument("recon_hwm").strip()

# COMMAND ----------

# DBTITLE 1,Parameter List
import json

parameters_list = []

#reading config
with open(recon_config, 'r') as f:
  config_details = json.load(f)

pushdown_query = f"({config_details['watermark_colum']} ) a "
df = spark.read.jdbc(url=jdbcUrl, table=pushdown_query, properties=connectionProperties)

watermark_colum_rows = df.collect()
watermark_colum = {}
for watermark_colum_row in watermark_colum_rows:
    watermark_colum[watermark_colum_row['table_name']] = watermark_colum_row['watermark_colum']

table_list = config_details['list_of_tables_to_reconcile']

logger.info(f"Tables to reconsile \n {table_list}")

config_dict ={}
for obj in table_list:
    table_name = list(obj.keys())[0]
    for key,val in config_details.items():
        if key != 'list_of_tables_to_reconcile':
            config_dict[key] = val
            config_dict['watermark_colum'] = watermark_colum[table_name]
        else:
            config_dict['tab_name'] = table_name
            config_dict['incrementalFlag'] = obj[table_name]['incrementalFlag']
    config_str = json.dumps(config_dict)
    parameters_list.append({'recon_hwm':f'{recon_hwm}','table':f'{table_name}','config_str':f'{config_str}'})

# COMMAND ----------

# DBTITLE 1,Parallel Execute
#Fetching notebook Path
recon_notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
recon_notebook_path = recon_notebook_path.replace('reconOrchestratorHLD','recon_sync_HLD')

def run_notebook(parameters):
    return run_with_retry(recon_notebook_path,parameters,config_details['recon_timeout'],config_details['max_retries'])

# Use ThreadPoolExecutor to run the notebooks in parallel and collect return values
results = {}
with ThreadPoolExecutor() as executor:
    future_to_params = {executor.submit(run_notebook, params): params for params in parameters_list}
    for future in as_completed(future_to_params):
        params = future_to_params[future]
        try:
            results[params['table']] = json.loads(future.result())
        except Exception as exc:
            logger.info('%r generated an exception: %s' % (params, exc))
            results[params['table']] = None

# logging and error handling the results
result_flag = 0
error_tables_list = []
run_detail = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson())
org_id = run_detail['tags']['orgId']
for table_name, result in results.items():
    url = get_url(result['process_id'],org_id)
    logger.info(f"""Table_name: {table_name}""")
    logger.info(f"""Result: {result['status']}""")
    logger.info(f"""run_url: {url} """)
    if result['status'] != 'success':
        result_flag = 1
        error_tables_list.append(table_name)

try:
    assert result_flag == 0
except AssertionError as e:
    raise  Exception(f""" Recon process failed for {",".join(error_tables_list)} """) from e

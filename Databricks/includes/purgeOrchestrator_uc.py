# Databricks notebook source
# MAGIC %run "../includes/common_variables"

# COMMAND ----------

# MAGIC  %run "../includes/common_udfs"

# COMMAND ----------

# DBTITLE 1,Logger
dbutils.widgets.text("log_debug_mode", "", "")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
    logger = _get_logger(time_zone, logging.DEBUG)
else:
    logger = _get_logger(time_zone, logging.INFO)

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("bronze_db", "", "")
dbutils.widgets.get("bronze_db")
bronze_db = getArgument("bronze_db").strip()

dbutils.widgets.text("source_dlt", "", "")
dbutils.widgets.get("source_dlt")
source_dlt = getArgument("source_dlt").strip()

dbutils.widgets.text("purge_config", "", "")
dbutils.widgets.get("purge_config")
purge_config = getArgument("purge_config").strip()

dbutils.widgets.text("dlt_config", "", "")
dbutils.widgets.get("dlt_config")
dlt_config = getArgument("dlt_config").strip()

dbutils.widgets.text("dlt_pipeline_ids", "", "")
dbutils.widgets.get("dlt_pipeline_ids")
dlt_pipeline_ids = getArgument("dlt_pipeline_ids").strip()

# COMMAND ----------

# DBTITLE 1,Start/Stop DLT
def edit_dlt(pipeline_id, action = 'STOP'):
    """
    start : https://docs.databricks.com/api/azure/workspace/pipelines/stop
    stop : https://docs.databricks.com/api/azure/workspace/pipelines/startupdate
    """
    
    action_api_mapper = {"stop": f"api/2.0/pipelines/{pipeline_id}/stop", "start" : f"api/2.0/pipelines/{pipeline_id}/updates"}
    headers = {"Authorization": token}
    endpoint = base_url + action_api_mapper.get(action.lower())

    response = requests.post(url=endpoint, headers=headers)
    
    return response

# COMMAND ----------

# DBTITLE 1,Initialize
with open(purge_config, 'r') as f:
    purge_details = json.load(f)

with open(dlt_config,'r') as d:
    table_details = json.load(d)


list_of_tables = spark.sql(f"select table_name from sc360_uat.information_schema.tables where table_schema = substring('{bronze_db}',11) and table_type = 'STREAMING_TABLE' order by table_name").collect()
list_of_tables = [row.table_name for row in list_of_tables]
list_of_tables = [tables.replace(f'{source_dlt}_','').upper() for tables in list_of_tables]
print(list_of_tables)

# list_of_tables = (
#         spark.sql(f"SHOW TABLES FROM {bronze_db}")
#         .where(f"tableName like '{source_dlt}_%'")
#         .select("tableName")
#         .rdd.flatMap(lambda x: x)
#         .collect()
#     )

# list_of_tables = [tables.replace(f'__apply_changes_storage_{source_dlt}_','').upper() for tables in list_of_tables]

# COMMAND ----------

# DBTITLE 0,Parameter List
parameters_list = []

for table in list_of_tables:

    details = table_details[f'{table}']

    if table in list(purge_details.keys()):

        condition = [ condition.replace('sourceSystem_',f'{bronze_db}.{source_dlt}_') for condition in purge_details[f'{table}'] ]
        condition_json = '|~|'.join(condition)

        primary_keys = details['primary_key']
        logger.debug(f"primary_keys: {primary_keys}")
        
        target_table = f'{bronze_db}.{source_dlt}_{table}'
        logger.debug(f"target_table: {target_table}")

        # query = f""" select {primary_keys},0 as is_deleted,'{start_time}' as dl_update_timestamp from {target_table} where {condition} and is_deleted = 1"""
        # logger.debug(f"query: {query}")

        # source_df = spark.sql(query)

        parameters_list.append({'condition_json':condition_json,'target_table':f'{bronze_db}.{source_dlt}_{table}','primary_keys':primary_keys})

logger.debug(f"parameters_list: {parameters_list}")


# COMMAND ----------

# DBTITLE 1,Parallel Execute
def main():
    
    #stop DLT
    dlt_pipeline_id_list = dlt_pipeline_ids.split(',')
    logger.info(f"Stopping DLT pipelines")
    for pipeline in dlt_pipeline_id_list:
        edit_dlt(pipeline,action='STOP')

    #Fetching notebook Path
    purge_notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    purge_notebook_path = purge_notebook_path.replace('purgeOrchestrator_uc','purge_uc')

    logger.info(f"Defining run merge for parallel execution.")
    def run_notebook(parameters):
        return run_with_retry(purge_notebook_path,parameters,purge_details['purge_timeout'],purge_details['max_retries'])

    # Use ThreadPoolExecutor to run the merge in parallel and collect return values
    results = {}

    logger.info(f"Parallel execution start.")


    with ThreadPoolExecutor() as executor:
        future_to_params = {executor.submit(run_notebook, params): params for params in parameters_list}
        for future in as_completed(future_to_params):
            params = future_to_params[future]
            try:
                results[params['target_table']] = json.loads(future.result())
            except Exception as exc:
                logger.info('%r generated an exception: %s' % (params, exc))
                results[params['target_table']] = None
    
    # logging and error handling the results
    result_flag = 0
    error_tables_list = []
    #run_detail = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson())
    run_detail = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson())
    #org_id = run_detail['tags']['orgId']
    org_id= str(run_detail['attributes']['orgId'])
    for table_name, result in results.items():
        logger.info(f"getting results for table:-> {table_name}")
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
        raise  Exception(f""" Purge process failed for {",".join(error_tables_list)} """) from e
    
    logger.info(f"Parallel execution complete")
    
    #start DLT
    logger.info(f"Start DLT pipelines")
    for pipeline in dlt_pipeline_id_list:
        edit_dlt(pipeline,action='START')

# COMMAND ----------

main()
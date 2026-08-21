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
dbutils.widgets.text("table", "","")
dbutils.widgets.get("table")
table = getArgument("table").strip()
logger.debug("table: " + table)

dbutils.widgets.text("config_str", "","")
dbutils.widgets.get("config_str")
config_str = getArgument("config_str").strip()
logger.debug("config_str: " + config_str)

dbutils.widgets.text("recon_hwm", "","")
dbutils.widgets.get("recon_hwm")
recon_hwm = getArgument("recon_hwm").strip()
logger.debug("recon_hwm: " + recon_hwm)

# COMMAND ----------

# DBTITLE 1,Incremental Column
def get_incremental_column(tableName, adf_fallback_path):
    logger.info(f"Getting incremental column for : {tableName}")
    for i in dbutils.fs.ls(adf_fallback_path):
        if i.name.replace("pl-ingestion-", "").lower() == f"{tableName.lower()}/":
            json_path = dbutils.fs.ls(adf_fallback_path + f"/{i.name}")[0].path
            dict_table = json.loads(open(json_path.replace("dbfs:", "/")).read())
            logger.info(
                f"""Incremental column for {tableName} is {dict_table["source"]['partColumns']}"""
            )
            return dict_table["source"]["partColumns"]

# COMMAND ----------

# DBTITLE 1,Source Target Sync
def sync_source_target(
    src_df, tgt_df, columns, primary_key, increment_col=None
):
    """
    Docstring
    table: Name of the table passed from dlt metadata. This is equivalent to folder name written from striim to ADLS.
    primary_key : primary key passed from dlt metadata

    """

    src_df.createOrReplaceTempView("source")
    tgt_df.createOrReplaceTempView("target")

    target_columns = f"tgt.{',tgt.'.join(columns)}"
    source_columns = f"src.{',src.'.join(columns)}"

    and_clause_incremental = f"AND src.{increment_col} > tgt.{increment_col}" if increment_col != None else ''
    and_clause = "" if increment_col is None or len(increment_col) == 0 else and_clause_incremental

    logger.info("apply changes")
    recon_sql_query = f"""select * from (SELECT {target_columns},'DELETE' as OPNAME FROM target tgt
                        LEFT ANTI JOIN source src
                        ON {' AND '.join([f"tgt.{key} = src.{key}" for key in primary_key])}
                        

                        union

                        SELECT {source_columns},CASE WHEN src.dl_hash <> tgt.dl_hash {and_clause} THEN 'UPDATE' 
                                         WHEN {' AND '.join(f"tgt.{key} IS NULL" for key in primary_key)} THEN 'INSERT'
                                                END as OPNAME FROM source src
                        LEFT JOIN target tgt
                        ON {' AND '.join([f"src.{key} = tgt.{key}" for key in primary_key])}

                        
                        )
                        where OPNAME is not null
                        """
    logger.info(f"Query generated is \n {recon_sql_query}")
    recon_df = spark.sql(recon_sql_query)
    return recon_df

# COMMAND ----------

# DBTITLE 1,Main
def main():

    #reading config_details for each table
    config_details = json.loads(config_str)

    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'recon sync'  ####Notebook name
    audit_result['process_type'] = config_details['bronze_folder_name']
    audit_result['layer'] = 'interface'
    audit_result['table_name'] = table
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################

    #getting table details for source system
    logger.info(f"Reading table details from metadata")
    table_details = json.loads(open(config_details['dlt_metadata_base_path'] + config_details['dlt_metadata_json_path']).read())
    details = table_details[f'{table}']

    except_columns = ['DMLDATE','VERSION'] #it should be coming from dlt_metadata

    source_path = f"{config_details['sync_interface_base_path']}{details['striim_folder_name']}"
    logger.info(f"source_path: {source_path}")

    landing_path = f"{source_path}/landing"
    logger.info(f"landing_path: {landing_path}")
    
    loaded_path = f"{source_path}/loaded"
    logger.info(f"loaded_path: {loaded_path}")

    recon_output_path = f"{source_path}/recon_output"
    logger.info(f"recon_output_path: {recon_output_path}")

    rejected_path = f"{source_path}/rejected"
    logger.info(f"rejected_path: {rejected_path}")

    interface_path = f"{config_details['interface_base_path']}{config_details['interface_folder_name'].lower()}/{details['striim_folder_name']}"
    logger.info(f"interface_path: {interface_path}")

    incremental_col = get_incremental_column(table,config_details['adf_fallback_base_path'] ) if config_details['incrementalFlag'] == 'Y' else None

    # incremental_col = get_incremental_column(table,config_details['adf_fallback_base_path'] + config_details['adf_fallback_folder_name']) if config_details['incrementalFlag'] == 'Y' else None
    logger.info(f"incremental_col: {incremental_col}")

    target_path = f"{config_details['target_base_path']}{config_details['bronze_folder_name'].lower()}/{config_details['source_as_per_dlt']}_{table}"
    logger.debug(f"target_path: {target_path}")

    logger.info(f"Running reconcile for {table}")
    primary_key = details["primary_key"].split(",")
    logger.debug(f"primary_key: {primary_key}")

    no_space_start_time = str(datetime.now())[0:-3].replace(' ','_').replace(':','_')
    file_name = f"""{config_details['filename_prefix'].upper()}_{table}{no_space_start_time}.parquet"""

    if config_details['source_as_per_dlt'].upper() == 'SPLUS_EC':
        file_name = file_name.replace('SPLUS_EC_MASTER50_ENT_','SPLUS_EC_').replace('SPLUS_EC_MASTER50_','SPLUS_EC_')
    elif config_details['source_as_per_dlt'].upper() == 'SPLUS':
        file_name = file_name.replace('SPLUS_NJ_ENTERPRISE_','SPLUS_').replace('SPLUS_APPS_','SPLUS_').replace('SPLUS_HR_','SPLUS_').replace('SPLUS_INV_','SPLUS_').replace('SPLUS_NJ_ROUTE_','SPLUS_').replace('SPLUS_PO_','SPLUS_').replace('SPLUS_SPLDAT_','SPLUS_').replace('SPLUS_SPLREP_','SPLUS_').replace('SPLUS_SPLWMS_','SPLUS_') #c1.0

    try:
        if len(primary_key) == 0 or primary_key[0]=='':
            #list of parquet files
            logger.info(f"No Primary Keys. Hence moving files from landing to interface folder.")
            files = dbutils.fs.ls(landing_path)
            parquet_file = [x.path for x in files][0]

            #move to interface directly
            audit_result['operation'] = "Recon File Creation"
            audit_result['operationParameters'] = interface_path.rstrip('/') + f"/{file_name}"
            dbutils.fs.mv(parquet_file, interface_path.rstrip('/') + f"/{file_name}")
        
        else:

            #source DF
            logger.info(f"Reading source data")
            df_source = spark.read.schema(details['striim_schema']).parquet(landing_path)
            
            if df_source.isEmpty():
                logger.info(f"Source DF is empty.")
                audit_result['numTargetRowsInserted'] = 0
                audit_result['numTargetRowsUpdated'] = 0
                audit_result['numTargetRowsDeleted'] = 0
                pass
            else:
                
                columns = [ col for col in df_source.columns if col.upper() != 'OPNAME' ]
                logger.debug("columns: {columns}".format(columns=columns))

                hash_exclude_col = except_columns if len(except_columns) >0 else []
                logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))

                hash_col = subtract_list(columns,hash_exclude_col)
                logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

                logger.info(f"Add dl_hash to source")
                df_source = df_source.withColumn('dl_hash',sha1_concat(hash_col))
                df_source.createOrReplaceTempView('source')

                if incremental_col is None:
                    df_source = spark.sql(f""" select * from source """)
                                        
                else:
                    df_source = spark.sql(f""" select * from source """)
            
                #target DF
                logger.info(f"Reading target data")
                print(config_details['database_name'])
                print(config_details['source_as_per_dlt'])
                print(table)
                #target_table_name='sc360_uat.sc360_bronze_ps.splus_nj_enterprise_orders' 
                target_table_name=f"{config_details['database_name']}.{config_details['source_as_per_dlt']}_{table}"
                #target_table_name=concat({config_details['database_name']},'.',{config_details['source_as_per_dlt']},'_',{table})
                print(target_table_name)
                df_target=spark.sql(f""" select * from {target_table_name} a where is_deleted=0
                                        and exists
                                        (select 'x' from sc360_uat.sc360_bronze_ps.splus_inv_mtl_system_items_b b
                                        where a.inventory_item_id = b.inventory_item_id
                                        and a.organization_id = b.organization_id
                                        and b.segment2 = '40040' and b.organization_id = '543') """)
                #df_target = spark.read.format("delta").load(target_path).where("is_deleted = 0")
                logger.info(f"Add dl_hash to target")
                df_target = df_target.withColumn('dl_hash',sha1_concat(hash_col))
                df_target.createOrReplaceTempView('target')

                if incremental_col is None:
                    df_target = spark.sql(f""" select * from target """)
                                        
                else:
                    df_target = spark.sql(f""" select * from target """)
                    
                #sync process
                logger.info(f"Sync source and target data")
                df = sync_source_target(src_df = df_source ,tgt_df = df_target ,  primary_key=primary_key,columns=columns,increment_col=incremental_col)

                #updating DMLDATE
                df = df.withColumn("DMLDATE", expr(f"cast(to_unix_timestamp(from_utc_timestamp('{start_time}','America/New_York'))*1000 as string)"))
                
                #write to interface
                logger.info(f'writing  to: {recon_output_path}')
                df.coalesce(1).write.format("parquet").mode("overwrite").save(recon_output_path)
                logger.info(f'writing  complete!')

                #auditing
                labels = ['INSERT','UPDATE','DELETE']
                df1 = df.filter("OPNAME IN ('INSERT','UPDATE','DELETE')")
                df1.cache()
                audit_info = {}
                for i in labels:
                    audit_info[i]=df1.where(f"OPNAME = '{i}'").count()

                audit_result['numTargetRowsInserted'] = audit_info['INSERT']
                audit_result['numTargetRowsUpdated'] = audit_info['UPDATE']
                audit_result['numTargetRowsDeleted'] = audit_info['DELETE']

                #list of parquet files
                files = dbutils.fs.ls(recon_output_path)
                parquet_file = [x.path for x in files if x.path.endswith(".parquet")][0]

                #removing parquet file from folder and removing the folder
                audit_result['operation'] = "Recon File Creation"
                audit_result['operationParameters'] = interface_path.rstrip('/') + f"/{file_name}"
                ##logger.info(f'1. move command: {file_name}')
                ##dbutils.fs.mv(parquet_file, interface_path.rstrip('/') + f"/{file_name}") # staging path
                ##logger.info(f'2. remove command')
                ##dbutils.fs.rm(recon_output_path, recurse = True)

        ##logger.info(f'4. move command')
        ##dbutils.fs.mv(landing_path,loaded_path,True)
        ##logger.info(f'5. remove command')
        ##dbutils.fs.rm(landing_path,True)

        ## Audit success
        audit_result['status'] = 'success'
        logger.info('Process finished successfully.')
        result = "completed"

    except Exception as e:
        ## Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        ##dbutils.fs.mv(landing_path,rejected_path,True)
        ##dbutils.fs.rm(landing_path,True)
        
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)
        return audit_result

# COMMAND ----------

result = main()

# COMMAND ----------

dbutils.notebook.exit(json.dumps(result))

# COMMAND ----------


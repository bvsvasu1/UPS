# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Aakanksha

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

# DBTITLE 1,Importing softeon common variables
# MAGIC %run "../../includes/common_variables_softeon"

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

dbutils.widgets.text("silver_fact_return_override_hwm", "","")
dbutils.widgets.get("silver_fact_return_override_hwm")
override_hwm = getArgument("silver_fact_return_override_hwm").strip()
logger.debug("silver_fact_return_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)


# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
               WITH CTE1
AS
(
SELECT 
	 1032 SOURCE_SYSTEM_KEY
	,CAST(RH.RECEIPT_NO AS STRING) UPS_ORDER_NUMBER
	,CAST(RH.RMA_NO AS STRING) RETURN_NUMBER
	,CAST(RH.SHIPMENT_REF_NO AS STRING) CUSTOMER_REFERENCE_NUMBER
	,RH.RECEIPT_NO AS RECEIPT_NUMBER
	,SUM(RD.RECEIPT_QTY) AS RECEIVED_QUANTITY
	--,cast(RH.CREATE_TSTAMP as timestamp ) CREATION_DATE
    ,cast(substr(RH.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATION_DATE

	--,from_utc_timestamp(RH.CREATE_TSTAMP, "+00:00") UTC_CREATION_DATE
    ,CAST(RH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATION_DATE

    --,CAST(RH.CREATE_TSTAMP AS timestamp) LOFST_CREATION_DATE
    ,CAST(RH.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATION_DATE

	--,CAST(MAX(RD.RCVD_TSTAMP) AS timestamp) RECEIVED_DATE
     --,cast(substr(RECEIVED_DATE from 1 for 23) as timestamp) as RECEIVED_DATE
     ,CAST (MAX(cast(substr(RD.RCVD_TSTAMP from 1 for 23) as timestamp))as Timestamp) RECEIVED_DATE
	--,from_utc_timestamp(MAX(RD.RCVD_TSTAMP), "+00:00") UTC_RECEIVED_DATE
    --,CAST(RD.RCVD_TSTAMP AS TIMESTAMP) AS UTC_RECEIVED_DATE
    ,CAST (MAX(cast(substr(RD.RCVD_TSTAMP from 1 for 23) as timestamp))as Timestamp) UTC_RECEIVED_DATE
    --,CAST(MAX(RD.RCVD_TSTAMP) AS timestamp) LOFST_RECEIVED_DATE
    ,CAST (MAX(cast(substr(RD.RCVD_TSTAMP from 1 for 23) as timestamp))as Timestamp) AS LOFST_RECEIVED_DATE
      ,CAST (MAX(cast(substr(RD.RCVD_TSTAMP from 1 for 23) as timestamp))as Timestamp) LOFST_CREATE_DATE
      
    ,CAST(concat(RH.RECEIPT_NO , ' || ' , RH.RMA_NO , ' || ' , RD.SKU) AS STRING) RETURN_SDUK
	,CAST(RH.COMPANY_NO AS STRING) CLIENT_SDUK
	,CAST(concat(RH.WHSE_ID , ' || ' , RH.BLDG_ID) AS STRING) WAREHOUSE_SDUK
	,CAST(concat(RH.COMPANY_NO , ' || ' , RD.SKU) AS STRING) ITEM_SDUK
	
	,NULL AS LOCATION_SDUK 
	,MIN(RH.DMLDATE) AS DMLDATE
	FROM {SFTAPAC2_RCV_HDR} RH
	INNER JOIN {SFTAPAC2_RCV_DTL} RD ON RH.RECEIPT_NO = RD.RECEIPT_NO   
		
		AND RH.RECPT_TYPE = 'R'  

	 GROUP BY 
	 cast(RH.RECEIPT_NO AS STRING) 
	,CAST(RH.RMA_NO as string) 
	,Cast(RH.SHIPMENT_REF_NO as string) 
	,RH.RECEIPT_NO 
	
	--,CAST(RH.CREATE_TSTAMP AS timestamp) 
    ,CAST(substr(RH.CREATE_TSTAMP from 1 for 23) as timestamp)
    --,from_utc_timestamp(RH.CREATE_TSTAMP , "+00:00") 
	,CAST(RH.CREATE_TSTAMP AS timestamp) 
	
	,CAST(concat(RH.RECEIPT_NO , ' || ' , RH.RMA_NO , ' || ' , RD.SKU) as string) 
	,cast(RH.COMPANY_NO as string) 
	,cast(concat(RH.WHSE_ID , ' || ' , RH.BLDG_ID) as string) 
	,cast(concat(RH.COMPANY_NO , ' || ' , RD.SKU) as string) 
)

,CTE2
AS
(
SELECT 
RECEIPT_NO 
--,MAX(CAST(PUTAWAY_TSTAMP AS timestamp)) PUTAWAY_DATE
--cast(substr(PUTAWAY_DATE from 1 for 23) as timestamp) as PUTAWAY_DATE
 ,CAST (MAX(cast(substr(PUTAWAY_TSTAMP from 1 for 23) as timestamp))as Timestamp) PUTAWAY_DATE
 
--,from_utc_timestamp(MAX(CAST(PUTAWAY_TSTAMP AS timestamp)) , "+00:00") UTC_PUTAWAY_DATE
--,CAST(UTC_PUTAWAY_DATE AS TIMESTAMP) AS UTC_PUTAWAY_DATE
,CAST (MAX(cast(substr(PUTAWAY_TSTAMP from 1 for 23) as timestamp))as Timestamp) UTC_PUTAWAY_DATE


,CAST(MAX(PUTAWAY_TSTAMP) AS timestamp) tur
FROM {SFTAPAC2_RCV_DTL} 
WHERE dl_update_timestamp >= '{hwm}'--BETWEEN @LastStartDate AND GETUTCDATE()
GROUP BY RECEIPT_NO
)
, FACT_RETURN_STG as (
SELECT * FROM CTE1
LEFT JOIN CTE2 ON CTE1.RECEIPT_NUMBER = CTE2.RECEIPT_NO
)

SELECT 
 FT.SOURCE_SYSTEM_KEY	
,UPS_ORDER_NUMBER	
,RETURN_NUMBER	
,CUSTOMER_REFERENCE_NUMBER	
,RECEIPT_NUMBER	
,RECEIVED_QUANTITY	
,CREATION_DATE	
,UTC_CREATION_DATE	
,LOFST_CREATION_DATE	
,null as CREATION_DATE_KEY	
,null as CREATION_TIME_KEY	
,RECEIVED_DATE	
,UTC_RECEIVED_DATE	
,LOFST_RECEIVED_DATE	
,PUTAWAY_DATE	
,UTC_PUTAWAY_DATE	
,null as LOFST_PUTAWAY_DATE	
,RETURN_SDUK	
,FT.CLIENT_SDUK	
,FT.WAREHOUSE_SDUK	
,FT.ITEM_SDUK	
,LOCATION_SDUK
,NULL CLIENT_KEY
,NULL WAREHOUSE_KEY
,NULL ITEM_KEY
,FT.DMLDATE as DML_DATE
,cast(date_format(cast(FT.DMLDATE  as timestamp),'yyyyMMdd') as int) as DML_DATE_KEY
 FROM FACT_RETURN_STG FT
--  LEFT JOIN [dbo].[DIM_CUSTOMER] C ON FT.[CLIENT_SDUK]=C.CUSTOMER_ACCOUNT_SDUK AND FT.SOURCE_SYSTEM_KEY=C.SOURCE_SYSTEM_KEY AND C.SOURCE_SYSTEM_KEY = @SourceId
--  LEFT JOIN [dbo].[DIM_WAREHOUSE] WSE ON FT.WAREHOUSE_SDUK=WSE.WAREHOUSE_SDUK AND FT.SOURCE_SYSTEM_KEY=WSE.SOURCE_SYSTEM_KEY AND WSE.SOURCE_SYSTEM_KEY = @SourceId
--  LEFT JOIN [dbo].[DIM_ITEM] IT ON FT.ITEM_SDUK=IT.ITEM_SDUK AND FT.SOURCE_SYSTEM_KEY=IT.SOURCE_SYSTEM_KEY AND WSE.SOURCE_SYSTEM_KEY = @SourceId

        """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')

    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_return'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################


    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_return' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################

    try:

        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        if override_hwm == '' and overall_override_hwm == '':
            logger.info('getting hwm from sql server')
            hwm = get_hwm(source,table_name)
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################



        ############################ GET source partitions ###############################################
#         part_df =spark.sql(get_query_part(hwm,days_back))
#         check = part_df.first()
#         if check == None:
#             logger.info(f'Processed Skipped as no data to process.')
#             return
#         unique_partitions = partition_key_string(part_df,'["CREATION_DATE_KEY"]')
#         part_key = unique_partitions.replace('t.','')
#         logger.info(f'part_key: {part_key}')

        part_key = ''
        ##################################################################################################


        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)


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
        src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))

        ## SCD1 primary keys
        primary_keys = ['SOURCE_SYSTEM_KEY','RETURN_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))

        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1032 and '
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################


        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())


        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################


        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        
        #optimize
        #optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1032')
        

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

# COMMAND ----------

# MAGIC %sql select count(*) from sc360_silver.fact_return where SOURCE_SYSTEM_KEY=1032
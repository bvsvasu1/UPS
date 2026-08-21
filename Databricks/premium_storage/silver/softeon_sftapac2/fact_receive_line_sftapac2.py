# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>         :</br>
# MAGIC <b>Author </b>          :Aswajith</br>
# MAGIC <b> version 1.0   </b>  :Pyspark notebook to merge dimensional data for Items.</br>

# COMMAND ----------

# MAGIC %md ###START

# COMMAND ----------

# DBTITLE 1,Importing common Variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common UDFs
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

dbutils.widgets.text("silver_fact_receive_line_override_hwm", "","")
dbutils.widgets.get("silver_fact_receive_line_override_hwm")
override_hwm = getArgument("silver_fact_receive_line_override_hwm").strip()
logger.debug("silver_fact_receive_line_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

# DBTITLE 1,Source Query
def get_query(hwm,days_back,part_key):
    logger.debug("higher water mark value: " + str(hwm))
    query =("""
    
select 1032 SOURCE_SYSTEM_KEY
,  CAST(RD.WHSE_ID AS string) WHSE_ID
,  CAST(RD.RECEIPT_NO AS string) RECEIPT_NO
,  CAST(RD.PALLET_ID AS string) PALLET_ID
,  CAST(RD.SKU AS string) SKU
,  CAST(RH.SHIPMENT_REF_NO AS string) SHIPMENT_REF_NO
,  CAST(RH.RECPT_TYPE AS string) RECEIPT_TYPE
,  CAST(RH.EDI_FLAG AS string) EDI_FLAG
,  CAST(RH.STATUS_CD AS string) HEADER_STATUS_CD
--, RH.RECEIPT_CLOSE_DATE
,cast(substr(RH.RECEIPT_CLOSE_DATE from 1 for 23) as timestamp) as RECEIPT_CLOSE_DATE


   --    ,  case 
   --              when rh.truck_arrival_tstamp is not null 
   --             then rh.truck_arrival_tstamp
   --  				 else MIN(rd.rcvd_tstamp) over(partition by rh.whse_id, rh.bldg_id, rh.company_no, rh.receipt_no)
   --	end arrival_date
        ,  case 
                 when rh.truck_arrival_tstamp is not null 
                 then cast(substr(rh.truck_arrival_tstamp from 1 for 23) as timestamp) 
				 else min(cast(substr(rd.rcvd_tstamp from 1 for 23) as timestamp)) over(partition by rh.whse_id, rh.bldg_id, rh.company_no, rh.receipt_no)
		end arrival_date
                        
 ,  CAST(rh.bol_no AS string) bol_no
 ,  CAST(rh.rma_no AS string) rma_no

	,  CAST(RD.SUPPLIER_ID AS string) SUPPLIER_ID
	,  CAST(RD.PO_NO AS string) PO_NO
	, RD.EXPIRY_DATE
   

	, RD.NO_CASES
	, RD.UNITS_PER_CASE
	, RD.UNITS_PER_PACK
	, RD.RECEIPT_QTY
  
	, CAST(RD.CUST_COMPANY_NO AS string) CUST_COMPANY_NO
	,  CAST(RD.CUST_ID AS string) CUST_ID
	, CAST(RD.PACKAGE_TYPE AS string) PACKAGE_TYPE
	,  CAST(RD.RCVD_BY AS string) RECEIVED_BY
    
     ,  CAST(RD.PUTAWAY_BY AS string) PUTAWAY_BY
    , cast(RD.COMPANY_NO as string) CLIENT_SDUK

    ,concat(cast(RD.WHSE_ID as string) , ' || ' , cast(RD.BLDG_ID as string)) WAREHOUSE_SDUK
    
    ,concat(cast(RD.COMPANY_NO as string) , ' || ' , cast(RD.SKU as string)) ITEM_SDUK
    
    ,concat(CAST(RD.WHSE_ID AS string) , CAST(RD.RECEIPT_NO AS string) , CAST(RD.PALLET_ID AS string) , CAST(RD.SKU AS string)) RECEIVE_LINE_SDUK

    ,  CAST(RD.STATUS_CD AS string) STATUS_CD
    ,  CAST(RD.STAGED_BY AS string) STAGED_BY
    
    ,  CASE 
			WHEN RH.DMLDATE > RD.DMLDATE 
            THEN RD.DMLDATE
		    ELSE RH.DMLDATE
		END DMLDATE
        
        --, CAST(RD.RCVD_TSTAMP AS TIMESTAMP) RECEIVED_DATE
        ,cast(substr(RD.RCVD_TSTAMP from 1 for 23) as timestamp) as RECEIVED_DATE

        --, CAST(RD.STAGED_TSTAMP AS TIMESTAMP) STAGED_DATE
        ,cast(substr(RD.STAGED_TSTAMP from 1 for 23) as timestamp) as STAGED_DATE

        --,from_utc_timestamp(RD.RCVD_TSTAMP , "+00:00") UTC_RECEIVED_DATE
        ,CAST(RD.RCVD_TSTAMP AS TIMESTAMP) AS UTC_RECEIVED_DATE

    --,  CAST(RD.RCVD_TSTAMP AS TIMESTAMP) LOFST_RECEIVED_DATE
    ,CAST(RD.RCVD_TSTAMP AS TIMESTAMP) AS LOFST_RECEIVED_DATE

       --,from_utc_timestamp(RD.STAGED_TSTAMP , "+00:00") UTC_STAGED_DATE
       ,CAST(RD.STAGED_TSTAMP AS TIMESTAMP) AS UTC_STAGED_DATE

   -- ,  CAST(RD.STAGED_TSTAMP AS TIMESTAMP) LOFST_STAGED_DATE
   ,CAST(RD.STAGED_TSTAMP AS TIMESTAMP) AS LOFST_STAGED_DATE

    --,CAST(RD.PUTAWAY_TSTAMP AS TIMESTAMP) PUTAWAY_DATE 
    ,cast(substr(RD.PUTAWAY_TSTAMP from 1 for 23) as timestamp) as PUTAWAY_DATE

    --,from_utc_timestamp(RD.PUTAWAY_TSTAMP , "+00:00") UTC_PUTAWAY_DATE
    ,CAST(RD.PUTAWAY_TSTAMP AS TIMESTAMP) AS UTC_PUTAWAY_DATE

   -- ,  CAST(RD.PUTAWAY_TSTAMP AS TIMESTAMP) LOFST_PUTAWAY_DATE
   ,CAST(RD.PUTAWAY_TSTAMP AS TIMESTAMP) AS LOFST_PUTAWAY_DATE

    --,   CAST(RD.MODIFY_TSTAMP AS TIMESTAMP) MODIFIED_DATE
    ,cast(substr(RD.MODIFY_TSTAMP from 1 for 23) as timestamp) as MODIFIED_DATE

    --,from_utc_timestamp(RD.MODIFY_TSTAMP , "+00:00") UTC_MODIFIED_DATE
    ,CAST(RD.MODIFY_TSTAMP AS TIMESTAMP) AS UTC_MODIFIED_DATE

    --,  CAST(RD.MODIFY_TSTAMP AS TIMESTAMP) LOFST_MODIFIED_DATE
    ,CAST(RD.MODIFY_TSTAMP AS TIMESTAMP) AS LOFST_MODIFIED_DATE

    --,   CAST(RD.CREATE_TSTAMP AS TIMESTAMP) CREATED_DATE
    ,cast(substr(RD.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATED_DATE

    --,from_utc_timestamp(RD.CREATE_TSTAMP , "+00:00") UTC_CREATED_DATE
    ,CAST(RD.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATED_DATE

    --,  CAST(RD.CREATE_TSTAMP AS TIMESTAMP) LOFST_CREATED_DATE
    ,CAST(RD.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATED_DATE
  ,nvl(greatest(RD.is_deleted,RH.is_deleted),0) as is_deleted
    
FROM {SFTAPAC2_RCV_DTL} RD

inner join  {SFTAPAC2_RCV_HDR} RH

ON RH.WHSE_ID = RD.WHSE_ID  AND RH.RECEIPT_NO = RD.RECEIPT_NO

 where RD.dl_update_timestamp  >= '{hwm}' OR RH.dl_update_timestamp  >= '{hwm}'
 
    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.debug("query : " + query)
    return query

#WHERE RD.DMLDATE BETWEEN @LastStartDate AND GETUTCDATE() OR RH.DMLDATE BETWEEN @LastStartDate AND GETUTCDATE()

# COMMAND ----------

#silver_db


# COMMAND ----------

# DBTITLE 1,Main Function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_receive_line'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_receive_line' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY', 'RECEIVE_LINE_SDUK']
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

# DBTITLE 1,Calling Main Function
main()

# COMMAND ----------

# MAGIC %md ###END
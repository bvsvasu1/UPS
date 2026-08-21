# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>         :</br>
# MAGIC <b>Author </b>          :Aswajith</br>
# MAGIC <b> version 1.0   </b>  :Pyspark notebook to merge dimensional data for Items.</br>
# MAGIC <br>T2.0 TCS :Changes for the datetime localization
# MAGIC <br> T2.1  Sanjay Singh : SSIS package 
# MAGIC <br> T2.2  Sanjay Singh : SSIS package updates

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

dbutils.widgets.text("silver_fact_order_line_override_hwm", "","")
dbutils.widgets.get("silver_fact_order_line_override_hwm")
override_hwm = getArgument("silver_fact_order_line_override_hwm").strip()
logger.debug("silver_fact_order_line_override_hwm: " + override_hwm)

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
     #cast(OH.COMPANY_NO as string ) CUSTOMER_ACCOUNT_SDUK 
    #,OL.DMLDATE AS DML_DATE

def get_query(hwm,days_back,part_key):
    logger.debug("higher water mark value: " + str(hwm))
    query =("""
    
  WITH ORDER_LINE_DATES AS (
                SELECT
                  SOURCE_SYSTEM_KEY,
                  ORDER_LINE_SDUK,
                  --OL_PICK_RELEASED_DATE,
                  --UTC_OL_PICK_RELEASED_DATE,
                  --LOFST_OL_PICK_RELEASED_DATE,
                  --OL_PICKED_DATE,
                  --UTC_OL_PICKED_DATE,
                  --LOFST_OL_PICKED_DATE,
                  --OL_SHIPPED_DATE,
                  --UTC_OL_SHIPPED_DATE,
                  --LOFST_OL_SHIPPED_DATE,

                  cast(substr(OL_PICK_RELEASED_DATE from 1 for 23) as timestamp) as OL_PICK_RELEASED_DATE,
                  CAST(OL_PICK_RELEASED_DATE  AS TIMESTAMP) UTC_OL_PICK_RELEASED_DATE,
                  CAST(OL_PICK_RELEASED_DATE  AS TIMESTAMP) LOFST_OL_PICK_RELEASED_DATE	,

                  cast(substr(OL_PICKED_DATE from 1 for 23) as timestamp) as OL_PICKED_DATE,
                  CAST(OL_PICKED_DATE  AS TIMESTAMP) UTC_OL_PICKED_DATE,
                  CAST(OL_PICKED_DATE  AS TIMESTAMP) LOFST_OL_PICKED_DATE, 

                  cast(substr(OL_SHIPPED_DATE from 1 for 23) as timestamp) as OL_SHIPPED_DATE,
                  CAST(OL_SHIPPED_DATE  AS TIMESTAMP) UTC_OL_SHIPPED_DATE,
                  CAST(OL_SHIPPED_DATE  AS TIMESTAMP) LOFST_OL_SHIPPED_DATE	,

                  cast(DATE_FORMAT(cast(substr(OL_PICK_RELEASED_DATE from 1 for 23) as timestamp),'yyyyMMdd') as int) as OL_PICK_RELEASED_DATE_KEY,
                  cast(DATE_FORMAT(cast(substr(OL_PICK_RELEASED_DATE from 1 for 23) as timestamp),'HH') as int) as OL_PICK_RELEASED_TIME_KEY,
                  
                  cast(DATE_FORMAT(cast(substr(OL_PICKED_DATE from 1 for 23) as timestamp),'yyyyMMdd') as int) as OL_PICKED_DATE_KEY,
                  cast(DATE_FORMAT(cast(substr(OL_PICKED_DATE from 1 for 23) as timestamp),'HH') as int) as OL_PICKED_TIME_KEY,
                  
                  cast(DATE_FORMAT(cast(substr(OL_SHIPPED_DATE from 1 for 23) as timestamp),'yyyyMMdd') as int) as OL_SHIPPED_DATE_KEY,
                  cast(DATE_FORMAT(cast(substr(OL_SHIPPED_DATE from 1 for 23) as timestamp),'HH') as int) as OL_SHIPPED_TIME_KEY,

                  nvl(try_cast(substr(right(OL_PICK_RELEASED_DATE,6),0,3) as int) + try_cast(substr(right(OL_PICK_RELEASED_DATE,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_OL_PICK_RELEASED_DATE, ---T0.3

                  nvl(try_cast(substr(right(OL_PICKED_DATE,6),0,3) as int) + try_cast(substr(right(OL_PICKED_DATE,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_OL_PICKED_DATE, ---T0.3

                  nvl(try_cast(substr(right(OL_SHIPPED_DATE,6),0,3) as int) + try_cast(substr(right(OL_SHIPPED_DATE,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_OL_SHIPPED_DATE ---T0.3

                FROM
                  (

                      SELECT 
                         1032 SOURCE_SYSTEM_KEY
                           ,concat(CAST(PM.ORD_NO as string) , ' || ' , CAST(PM.ORD_LINE_NO as string) , ' || ' , CAST(PM.COMPANY_NO as string)) as ORDER_LINE_SDUK

                          ,MAX(PH.CREATE_TSTAMP) as OL_PICK_RELEASED_DATE
                          ,MAX(PD.MODIFY_TSTAMP) as OL_PICKED_DATE
                          ,MAX(PH.ACTUAL_SHIP_DATE) as OL_SHIPPED_DATE

                          --,MAX(cast(substr(PH.CREATE_TSTAMP from 1 for 23) as timestamp)) as OL_PICK_RELEASED_DATE
                          --,MAX(CAST(PH.CREATE_TSTAMP  AS TIMESTAMP)) UTC_OL_PICK_RELEASED_DATE
                          --,MAX(CAST(PH.CREATE_TSTAMP  AS TIMESTAMP)) LOFST_OL_PICK_RELEASED_DATE	

                          --,MAX(cast(substr(PD.MODIFY_TSTAMP from 1 for 23) as timestamp)) as OL_PICKED_DATE
                          --,MAX(CAST(PD.MODIFY_TSTAMP  AS TIMESTAMP)) UTC_OL_PICKED_DATE
                          --,MAX(CAST(PD.MODIFY_TSTAMP  AS TIMESTAMP)) LOFST_OL_PICKED_DATE	    

                          --,MAX(cast(substr(PH.ACTUAL_SHIP_DATE from 1 for 23) as timestamp)) as OL_SHIPPED_DATE
                          --,MAX(CAST(PH.ACTUAL_SHIP_DATE  AS TIMESTAMP)) UTC_OL_SHIPPED_DATE
                          --,MAX(CAST(PH.ACTUAL_SHIP_DATE  AS TIMESTAMP)) LOFST_OL_SHIPPED_DATE	        

                          ,CASE WHEN MIN(cast(PH.DMLDate as timestamp)) > MIN(cast(PD.DMLDate as timestamp)) THEN MIN(cast(PD.DMLDate as timestamp) ) ELSE MIN(cast(PH.DMLDate as timestamp) ) END AS DML_DATE
                      ,ROW_NUMBER() OVER (
                        PARTITION BY 
                                  PM.ORD_NO,
                                  PM.ORD_LINE_NO,
                                  PM.COMPANY_NO                        
                        ORDER BY
                          MAX(CAST(PM.CREATE_TSTAMP  AS TIMESTAMP)) DESC
                      ) RNK                          
                      FROM BRONZE_SFTAPAC2.SFTAPAC2_PCN_ORDER_MAP PM 		
                      LEFT JOIN BRONZE_SFTAPAC2.SFTAPAC2_PCN_HDR PH ON (PM.WHSE_ID = PH.WHSE_ID AND PM.PCN_NO = PH.PCN_NO)
                      LEFT JOIN BRONZE_SFTAPAC2.SFTAPAC2_PCN_DTL PD ON (PM.WHSE_ID = PD.WHSE_ID AND PM.PCN_NO = PD.PCN_NO AND PM.SEQ_NO = PD.SEQ_NO)
                      WHERE 
                      PH.dl_update_timestamp >= '{hwm}' 
                      OR PM.dl_update_timestamp  >= '{hwm}' 
                      OR PD.dl_update_timestamp >= '{hwm}' 
                      GROUP BY
                      PM.ORD_NO,
                      PM.ORD_LINE_NO,
                      PM.COMPANY_NO
                  )
                WHERE
                  RNK = 1
              ),
            FOL AS (


              select  1032 SOURCE_SYSTEM_KEY
              ,CAST(OH.ORD_NO AS string) UPS_ORDER_NUMBER
              ,OL.ORD_LINE_NO UPS_ORDER_LINE_NUMBER
              ,'DC' DC_FSL_FLAG
              ,OL.STATUS_CD SOURCE_ORDER_LINE_STATUS
              ,NULL SOURCE_ORDER_LINE_SUB_STATUS
              ,CASE WHEN OH.ORD_SUB_STATUS = '0' THEN 'Y' ELSE 'N' END ORDER_CANCELLED_FLAG
              ,CASE WHEN OL.STATUS_CD = '0' THEN 'Y' ELSE 'N' END ORDER_LINE_CANCELLED_FLAG
              --,CAST(OH.CREATE_TSTAMP AS TIMESTAMP) ORDER_PLACED_DATE 
              ,cast(substr(OH.CREATE_TSTAMP from 1 for 23) as timestamp) as ORDER_PLACED_DATE
              --,from_utc_timestamp(OH.CREATE_TSTAMP , "+00:00") UTC_ORDER_PLACED_DATE
              ,CAST(OH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_ORDER_PLACED_DATE
              --,CAST(OH.CREATE_TSTAMP AS TIMESTAMP) LOFST_ORDER_PLACED_DATE
              ,CAST(OH.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_ORDER_PLACED_DATE

              --,CAST(OL.CREATE_TSTAMP AS TIMESTAMP) ORDER_LINE_CREATED_DATE 
              ,cast(substr(OL.CREATE_TSTAMP from 1 for 23) as timestamp) as ORDER_LINE_CREATED_DATE
              --,from_utc_timestamp(OL.CREATE_TSTAMP , "+00:00") UTC_ORDER_LINE_CREATED_DATE
              ,CAST(OL.CREATE_TSTAMP AS TIMESTAMP) AS UTC_ORDER_LINE_CREATED_DATE

              ,date_format(OL.CREATE_TSTAMP,'yyyMMdd') ORDER_PLACED_DATE_KEY

              ,date_format(cast(substr(OH.CREATE_TSTAMP from 1 for 23) as timestamp),'HH') ORDER_PLACED_TIME_KEY

              --,CAST(OL.CREATE_TSTAMP AS TIMESTAMP) LOFST_ORDER_LINE_CREATED_DATE
              ,CAST(OL.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_ORDER_LINE_CREATED_DATE

               ,    --CASE
                    --     WHEN OL.STATUS_CD = 0
                    --     THEN CAST(OH.MODIFY_TSTAMP AS TIMESTAMP)
                    --     ELSE NULL
                    -- END OL_CANCELLED_DATE,
                     CASE
                         WHEN OL.STATUS_CD = 0
                         THEN cast(substr(OH.MODIFY_TSTAMP from 1 for 23) as timestamp)
                         ELSE NULL
                     END OL_CANCELLED_DATE,
                     --CASE
                        -- WHEN OL.STATUS_CD = 0
                        -- THEN from_utc_timestamp(OH.MODIFY_TSTAMP , "+00:00")

                        -- ELSE NULL
                     --END UTC_OL_CANCELLED_DATE,
                     CASE
                         WHEN OL.STATUS_CD = 0
                         THEN CAST(OH.MODIFY_TSTAMP AS TIMESTAMP) 

                         ELSE NULL
                     END UTC_OL_CANCELLED_DATE,
                     --CASE
                       --  WHEN OL.STATUS_CD = 0
                       -- THEN  CAST(OH.MODIFY_TSTAMP AS TIMESTAMP)

                       --  ELSE NULL
                     --END LOFST_OL_CANCELLED_DATE
                     CASE
                         WHEN OL.STATUS_CD = 0
                         THEN  CAST(OH.MODIFY_TSTAMP AS TIMESTAMP) 

                         ELSE NULL
                     END LOFST_OL_CANCELLED_DATE

              ,1 ORDER_LINE_COUNT,
               nvl(OL.is_deleted,0) as is_deleted
              ,OL.ORD_QTY ORDER_LINE_QUANTITY
              ,OL.SHIPPED_QTY SHIPPED_QUANTITY

              , CONCAT(cast(OL.ORD_NO as string) , ' || ' , cast(OL.ORD_LINE_NO as string) , ' || ' , cast(OL.COMPANY_NO as string))  ORDER_LINE_SDUK

              ,concat(cast(OH.WHSE_ID as string) , ' || ' , cast(OH.BLDG_ID as string)) WAREHOUSE_SDUK

              ,concat(cast(OH.WHSE_ID as string) , ' || ' , cast(OH.CARR_CD as string), ' || ' , cast(OH.CARR_DELV_TYPE as string)) CARRIER_LOS_SDUK       

              ,concat(cast(OH.WHSE_ID as string) , ' || ' , cast(OH.BLDG_ID as string)) ORIGIN_LOCATION_SDUK

              ,concat(cast(OL.COMPANY_NO as string) , ' || ' , cast(OL.SKU as string)) ITEM_SDUK

              ,cast(OH.SHIP_TO_ADDR_ID as string) DESTINATION_LOCATION_SDUK 

              ,cast(STD_SKU_FLAG as string) STD_SKU_FLAG
              
              ,cast(OH.COMPANY_NO as string) CLIENT_SDUK 

              ,nvl(try_cast(substr(right(OH.CREATE_TSTAMP,6),0,3) as int) + try_cast(substr(right(OH.CREATE_TSTAMP,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_ORDER_PLACED_DATE ---T0.3

              ,nvl(try_cast(substr(right(OL.CREATE_TSTAMP,6),0,3) as int) + try_cast(substr(right(OL.CREATE_TSTAMP,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_ORDER_LINE_CREATED_DATE ---T0.3

              ,nvl(try_cast(substr(right(OH.MODIFY_TSTAMP,6),0,3) as int) + try_cast(substr(right(OH.MODIFY_TSTAMP,6),5,2)/60 as decimal(4,2)),0) AS TZ_OFFSET_OL_CANCELLED_DATE ---T0.3
              ---,cast(OH.ORD_WT as decimal(22,4)) as OrderWeight -- T2.1
              ---,cast(OH.ORD_WT as decimal(22,4)) as TotalWeight -- T2.1
              --,(SELECT COUNT(DISTINCT PCN_NO) FROM BRONZE_USPZN.USPZN_PCN_ORDER_MAP PCC WHERE  OH.ORD_NO = --PCC.ORD_NO and OH.COMPANY_NO = PCC.COMPANY_NO AND OL.ORD_LINE_NO = PCC.ORD_LINE_NO) as --BoxHUCount -- T2.1
              ---,cast(OL.ORD_QTY as decimal(22,5)) as UnitsRequested -- T2.1
              ---,cast(substr(OH.DONOT_SHIP_BEFORE_DATE from 1 for 23) as timestamp) AS OrderStartDate --T2.1
              ---,cast(substr(OH.ORD_RCVD_DATE from 1 for 23) as timestamp) AS OrderReceivedDate --T2.1
              ---,concat(cast(OH.PO_NO as string)) as PONumber --T2.1
              ,OL.DISPOSITION_CD As DISPOSITION_CODE  --T2.2

              FROM BRONZE_SFTAPAC2.SFTAPAC2_ORDER_HEADER OH

              INNER JOIN BRONZE_SFTAPAC2.SFTAPAC2_ORDER_DETAIL OL ON (OH.ORD_NO = OL.ORD_NO AND OH.COMPANY_NO = OL.COMPANY_NO)
               where (OL.dl_update_timestamp > '{hwm}' OR OH.dl_update_timestamp > '{hwm}')           
            
            )
            select 
              F.*,
              D.OL_PICK_RELEASED_DATE,
              D.UTC_OL_PICK_RELEASED_DATE,
              D.LOFST_OL_PICK_RELEASED_DATE,
              D.OL_PICKED_DATE,
              D.UTC_OL_PICKED_DATE,
              D.LOFST_OL_PICKED_DATE,
              D.OL_SHIPPED_DATE,
              D.UTC_OL_SHIPPED_DATE,
              D.LOFST_OL_SHIPPED_DATE,
              D.OL_PICK_RELEASED_DATE_KEY,
              D.OL_PICK_RELEASED_TIME_KEY,
              D.OL_PICKED_DATE_KEY,
              D.OL_PICKED_TIME_KEY,
              D.OL_SHIPPED_DATE_KEY,
              D.OL_SHIPPED_TIME_KEY,
              cast(DATE_FORMAT(ORDER_LINE_CREATED_DATE,'yyyyMMdd') as int) as OL_CREATED_DATE_KEY,
              cast(DATE_FORMAT(ORDER_LINE_CREATED_DATE,'HH') as int) as OL_CREATED_TIME_KEY,
              cast(DATE_FORMAT(OL_CANCELLED_DATE,'yyyyMMdd') as int) as OL_CANCELLED_DATE_KEY,
              cast(DATE_FORMAT(OL_CANCELLED_DATE,'HH') as int) as OL_CANCELLED_TIME_KEY,
              D.TZ_OFFSET_OL_PICK_RELEASED_DATE, --T2.0
              D.TZ_OFFSET_OL_PICKED_DATE, --T2.0
              D.TZ_OFFSET_OL_SHIPPED_DATE --T2.0
              
            from FOL f
            LEFT JOIN ORDER_LINE_DATES D on F.ORDER_LINE_SDUK = D.ORDER_LINE_SDUK and F.SOURCE_SYSTEM_KEY = D.SOURCE_SYSTEM_KEY
 
    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.debug("query : " + query)
    return query


# COMMAND ----------

# DBTITLE 1,Main Function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_order_line'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_order_line' ####Notebook name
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
        primary_keys = ['SOURCE_SYSTEM_KEY', 'ORDER_LINE_SDUK']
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
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1032')
        #optimize_silver(source_system_key='1032',schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize)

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
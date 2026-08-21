# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC <b>Author--GD000012733@ups.com-Vishal</b></br>
# MAGIC Version 1.1 -change log|| addition of new columns (INTRANSIT_QUANTITY,CATEGORY, CLIENT_SDUK) by pacteraedge (Mahipal Kommera)
# MAGIC <b>Version c1.0 Venkata Ramayanam </b>: BUG 30413 -Changed the temp tables to CTE and calling the Optimzie funtion in main method </br>
# MAGIC <b>Version c1.1 Kunal Bhattacharyya</b>: BUg 30413 - Add logic to derive for Available Quantity & Non Available Quantity</br>.
# MAGIC <b>Version c1.2 Kandregula Sagar</b>: CL 38306 - Added new column QC_HOLD_QTY </br>.
# MAGIC <b>Version c1.3 Healthecare Migration Team </b>: Parameterized the query using sourece system key </br>.
# MAGIC <b>Version T1.0 PartnerAPI </b>: correcting account number </br>
# MAGIC <b>Version T2.0 TCS </b>: Timezone Localization </br>
# MAGIC <b>Version T2.1 TCS </b> : Added Disposition Code and Pallet_id </br>
# MAGIC <b>Version U1.0 UPS </b> : Added Quantities to DISPOSITION_CODE_LIST and Changed INTRANSIT_QUANTITY and QC_HOLD_QTY to sums</br>
# MAGIC <b>Version T2.2 TECHM </b> : Added Location and Receipt-Close_Date </br>
# MAGIC <b>Version T2.3 TECHM </b> : Added Vendor_Lot_Number2 </br>

# COMMAND ----------

# DBTITLE 1,Importing python libraries
import datetime,time,json
from pytz import timezone
from  pyspark.sql.functions import input_file_name ,split ,size, from_utc_timestamp, lit  ,concat, when, col, sha1, row_number
from delta import DeltaTable

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common udfs
# MAGIC %run "../includes/common_udfs"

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

# DBTITLE 1,HWM
"""
Global Parameters
"""

dbutils.widgets.text("summary_inventory_override_hwm", "","")
dbutils.widgets.get("summary_inventory_override_hwm")
override_hwm = getArgument("summary_inventory_override_hwm").strip()
logger.debug("summary_inventory_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

#c1.3
dbutils.widgets.text("source_system_key", "","")
dbutils.widgets.get("source_system_key")
source_system_key = getArgument("source_system_key").strip()
logger.debug("source_system_key: " + source_system_key)

# COMMAND ----------


start_time = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")

# COMMAND ----------

# DBTITLE 1,Declaring Temporary tables
# var_tmp_dim_customer_tv='TMP_DIM_CUSTOMER_tv'
# var_tmp_item_tv='TMP_ITEM_tv'

# COMMAND ----------

# DBTITLE 1,Query q1 function
# def run_q1():
#     logger.debug("Running query q1 function and creating Temp table {var_tmp_dim_customer_tv}".format(var_tmp_dim_customer_tv=var_tmp_dim_customer_tv))
#     q1=("""CREATE OR REPLACE TEMP VIEW {var_tmp_dim_customer_tv}
# as SELECT 
#       CL.GLD_ACCOUNT_MAPPED_KEY,  
# 	  CL.DP_SERVICELINE_KEY,  
# 	  CL.DP_ORGENTITY_KEY,
# 	  CL.EXT_CUSTOMER_ACCOUNT_NUMBER,
# 	  CL.SOURCE_SYSTEM_KEY
# 	  ,CL.CUSTOMER_ACCOUNT_SDUK
# 	  FROM {dim_customer} CL 
#       INNER JOIN {account_type_digital} GLAT ON CL.GLD_ACCOUNT_MAPPED_KEY = GLAT.Account_ID""".format(var_tmp_dim_customer_tv=var_tmp_dim_customer_tv,**source_tables))
#     logger.debug("query : " + q1)
#     return(q1)

# COMMAND ----------

# DBTITLE 1,Query q2 function
# def run_q2():
#     logger.debug("Running query q2 function and creating Temp table {var_tmp_item_tv}".format(var_tmp_item_tv=var_tmp_item_tv))
#     q2=("""CREATE OR REPLACE TEMP VIEW {var_tmp_item_tv}
#     as SELECT DISTINCT    
#       ITEM.PART_NUMBER,  
#       ITEM.PART_DESCRIPTION,  
#       ITEM.HAZMAT_CODE,  
#       ITEM.ITEM_LENGTH,  
#       ITEM.ITEM_WIDTH,  
#       ITEM.ITEM_HEIGHT,  
#       ITEM.ITEM_DIMENSIONS_UOM,  
#       ITEM.ITEM_WEIGHT,  
#       ITEM.ITEM_WEIGHT_UOM,  
#       ITEM.ITEM_KEY,
#       ITEM.CUSTOMER_ACCOUNT_NUMBER,
#       ITEM.SOURCE_SYSTEM_KEY,
#       SS.SOURCE_SYSTEM_NAME,
#       ITEM.HAZMAT_CLASS,
#       ITEM.STRATEGICGOODS_FLAG,
#       ITEM.UN_NUMBER,
#       CL.GLD_ACCOUNT_MAPPED_KEY,  
#       CL.DP_SERVICELINE_KEY,  
#       CL.DP_ORGENTITY_KEY	
#       from {dim_item} ITEM  
#         INNER JOIN {dim_source_system}  SS ON ITEM.SOURCE_SYSTEM_KEY = SS.SOURCE_SYSTEM_KEY
#         INNER JOIN {var_tmp_dim_customer_tv} CL ON (ITEM.CUSTOMER_ACCOUNT_NUMBER = CL.EXT_CUSTOMER_ACCOUNT_NUMBER AND ITEM.SOURCE_SYSTEM_KEY = CL.SOURCE_SYSTEM_KEY)  
# """.format(var_tmp_item_tv=var_tmp_item_tv,var_tmp_dim_customer_tv=var_tmp_dim_customer_tv,**source_tables))
#     logger.debug("query : " + q2)
#     return(q2)

# COMMAND ----------

# DBTITLE 1,get_query()
def get_query(source_system_key):
    query=(""" 
--c1.0--
WITH var_tmp_dim_customer_tv
as 
(SELECT 
      CL.GLD_ACCOUNT_MAPPED_KEY,  
	  CL.DP_SERVICELINE_KEY,  
	  CL.DP_ORGENTITY_KEY,
	  CL.EXT_CUSTOMER_ACCOUNT_NUMBER,
	  CL.SOURCE_SYSTEM_KEY
	  ,CL.CUSTOMER_ACCOUNT_SDUK
	  FROM {dim_customer} CL 
      INNER JOIN {account_type_digital} GLAT ON CL.GLD_ACCOUNT_MAPPED_KEY = GLAT.Account_ID
      where CL.SOURCE_SYSTEM_KEY in {source_system_key} -- c1.3
  )
  ,var_tmp_item_tv
    as 
    (SELECT DISTINCT    
      ITEM.PART_NUMBER,  
      ITEM.PART_DESCRIPTION,  
      ITEM.HAZMAT_CODE,  
      ITEM.ITEM_LENGTH,  
      ITEM.ITEM_WIDTH,  
      ITEM.ITEM_HEIGHT,  
      ITEM.ITEM_DIMENSIONS_UOM,  
      ITEM.ITEM_WEIGHT,  
      ITEM.ITEM_WEIGHT_UOM,  
      ITEM.ITEM_KEY,
      ITEM.CUSTOMER_ACCOUNT_NUMBER,
      ITEM.SOURCE_SYSTEM_KEY,
      SS.SOURCE_SYSTEM_NAME,
      ITEM.HAZMAT_CLASS,
      ITEM.STRATEGICGOODS_FLAG,
      ITEM.UN_NUMBER,
      CL.GLD_ACCOUNT_MAPPED_KEY,  
      CL.DP_SERVICELINE_KEY,  
      CL.DP_ORGENTITY_KEY	
      from {dim_item} ITEM  
        INNER JOIN {dim_source_system}  SS ON ITEM.SOURCE_SYSTEM_KEY = SS.SOURCE_SYSTEM_KEY
        INNER JOIN var_tmp_dim_customer_tv CL ON (ITEM.CUSTOMER_ACCOUNT_NUMBER = CL.EXT_CUSTOMER_ACCOUNT_NUMBER AND ITEM.SOURCE_SYSTEM_KEY = CL.SOURCE_SYSTEM_KEY)
    )
    -- c1.0 --
    
    SELECT ITEM.SOURCE_SYSTEM_KEY SourceSystemKey,   
       ITEM.SOURCE_SYSTEM_NAME SourceSystemName,  
       ITEM.GLD_ACCOUNT_MAPPED_KEY AccountId,  
       WSE.GLD_WAREHOUSE_MAPPED_KEY FacilityId, 
       ITEM.PART_NUMBER itemNumber,  
       ITEM.PART_DESCRIPTION itemDescription,
       ITEM.HAZMAT_CODE hazardClass,  
       ITEM.ITEM_LENGTH itemDimensions_length,  
       ITEM.ITEM_WIDTH itemDimensions_width,  
       ITEM.ITEM_HEIGHT itemDimensions_height,  
       ITEM.ITEM_DIMENSIONS_UOM itemDimensions_unitOfMeasurement_code,  
       ITEM.ITEM_WEIGHT itemWeight_weight,  
       ITEM.ITEM_WEIGHT_UOM itemWeight_unitOfMeasurement_Code,
        CASE  
          WHEN ITEM.SOURCE_SYSTEM_NAME LIKE '%SOFTEON%' THEN WSE.BUILDING_CODE  
          ELSE WSE.WAREHOUSE_CODE  
        END warehouseCode,  
       --CASE WHEN FTOL.AVAILABLE_FLAG = 'Y' THEN SUM(ON_HAND_QUANTITY) ELSE 0 END  availableQuantity,  
       --CASE WHEN FTOL.AVAILABLE_FLAG = 'N' THEN SUM(ON_HAND_QUANTITY) ELSE 0 END  nonAvailableQuantity,
        --Code added c1.1--       
       CASE
        WHEN FTOL.source_system_key = 1002 then CASE
          WHEN sum(FTOL.on_hand_quantity) >= sum(FTOL.allocated_quantity) THEN (sum(FTOL.on_hand_quantity) - sum(FTOL.allocated_quantity))
          ELSE 0
        END
        ELSE CASE
          WHEN AVAILABLE_FLAG = 'Y' THEN SUM(FTOL.on_hand_quantity)
          ELSE 0
        END
      END AS availableQuantity
      ,CASE
        WHEN FTOL.source_system_key = 1002 THEN sum(FTOL.allocated_quantity)
        ELSE CASE
          WHEN AVAILABLE_FLAG = 'N' THEN SUM(FTOL.on_hand_quantity)
          ELSE 0
        END
       END AS nonAvailableQuantity,
       --Code Ended c1.1--
       ITEM.DP_SERVICELINE_KEY,  
       ITEM.DP_ORGENTITY_KEY,
       FTOL.INV_REF_1 InvRef1,
       FTOL.INV_REF_2 InvRef2,
       FTOL.INV_REF_3 InvRef3,
       FTOL.INV_REF_4 InvRef4,
       FTOL.INV_REF_5 InvRef5,
       FTOL.LPN_NUMBER LPNNumber,
       ITEM.HAZMAT_CLASS HazmatClass,
       ITEM.STRATEGICGOODS_FLAG StrategicGoodsFlag,
       ITEM.UN_NUMBER UNNumber,
       FTOL.DESIGNATOR Designator,
       FTOL.VENDOR_SERIAL_NUMBER VendorSerialNumber,
       FTOL.VENDOR_LOT_NUMBER VendorLotNumber,
       FTOL.VENDOR_LOT_NUMBER2 VendorLotNumber2, --T2.3
       FTOL.BATCH_STATUS BatchStatus,
       FTOL.EXPIRATION_DATE ExpirationDate,
       ITEM.CUSTOMER_ACCOUNT_NUMBER Account_number,         --T1.0
       --CL.EXT_CUSTOMER_ACCOUNT_NUMBER Account_number,     --T1.0
       FTOL.BATCH_HOLD_REASON BatchHoldReason,
       FTOL.HOLD_DESCRIPTION HoldDescription,
       0 as is_deleted,
       sum(FTOL.INTRANSIT_QUANTITY) as INTRANSIT_QUANTITY, --> sprint 57 : Version 1.1, U1.0 
       FTOL.CATEGORY,  --> sprint 57 : Version 1.1 
       FTOL.CLIENT_SDUK,   ----> sprint 58 : Version 1.1  
       sum(FTOL.QC_HOLD_QTY) as QC_HOLD_QTY, --C1.2, U1.0             
       FTOL.UTC_EXPIRATION_DATE UTC_ExpirationDate,                --T2.0
       FTOL.TZ_OFFSET_EXPIRATION_DATE TZ_OFFSET_ExpirationDate,          --T2.0
                         
       array_sort(collect_set(named_struct('availableQuantity',CASE
        WHEN FTOL.source_system_key = 1002 then CASE
          WHEN FTOL.on_hand_quantity >= FTOL.allocated_quantity THEN (FTOL.on_hand_quantity - FTOL.allocated_quantity)
          ELSE 0
        END
        ELSE CASE
          WHEN AVAILABLE_FLAG = 'Y' THEN FTOL.on_hand_quantity
          ELSE 0
        END
      END, 'DispositionCode',FTOL.DISPOSITION_CODE,'Intransit_Quantity',FTOL.INTRANSIT_QUANTITY,'nonAvailableQuantity',CASE
        WHEN FTOL.source_system_key = 1002 THEN FTOL.allocated_quantity
        ELSE CASE
          WHEN AVAILABLE_FLAG = 'N' THEN FTOL.on_hand_quantity
          ELSE 0
        END
       END,'PalletID',FTOL.PALLET_ID,'QC_HOLD_QTY', FTOL.QC_HOLD_QTY))) AS DISPOSITION_CODE_LIST, --T2.1 U1.0   
       FTOL.LOCATION, --T2.2
       FTOL.RECEIPT_CLOSE_DATE  --T2.2                                 
       FROM var_tmp_item_tv ITEM  
       LEFT JOIN {fact_inventory_snapshot} FTOL ON FTOL.ITEM_KEY=ITEM.ITEM_KEY AND FTOL.SOURCE_SYSTEM_KEY=ITEM.SOURCE_SYSTEM_KEY  
       --LEFT JOIN var_tmp_dim_customer_tv CL ON (FTOL.CLIENT_KEY = CL.CUSTOMER_ACCOUNT_SDUK AND FTOL.SOURCE_SYSTEM_KEY = CL.SOURCE_SYSTEM_KEY)  --T1.0
       LEFT JOIN {dim_warehouse} WSE ON (FTOL.WAREHOUSE_SDUK = WSE.WAREHOUSE_SDUK AND FTOL.SOURCE_SYSTEM_KEY = WSE.SOURCE_SYSTEM_KEY)
       GROUP BY   
       ITEM.GLD_ACCOUNT_MAPPED_KEY,  
       ITEM.DP_SERVICELINE_KEY,  
       ITEM.DP_ORGENTITY_KEY,  
       WSE.GLD_WAREHOUSE_MAPPED_KEY,   
       ITEM.SOURCE_SYSTEM_KEY,
       FTOL.SOURCE_SYSTEM_KEY,  --c1.1   
       FTOL.ITEM_KEY,  
       ITEM.SOURCE_SYSTEM_NAME,  
       WSE.BUILDING_CODE,  
       WSE.WAREHOUSE_CODE,  
       FTOL.CLIENT_KEY,  
       WSE.WAREHOUSE_SDUK,  
       ITEM.PART_NUMBER,  
       ITEM.PART_DESCRIPTION,  
       ITEM.HAZMAT_CODE,  
       ITEM.ITEM_LENGTH,  
       ITEM.ITEM_WIDTH,  
       ITEM.ITEM_HEIGHT,  
       ITEM.ITEM_DIMENSIONS_UOM,  
       ITEM.ITEM_WEIGHT,  
       ITEM.ITEM_WEIGHT_UOM,  
       FTOL.AVAILABLE_FLAG,
       FTOL.INV_REF_1,
       FTOL.INV_REF_2,
       FTOL.INV_REF_3,
       FTOL.INV_REF_4,
       FTOL.INV_REF_5,
       FTOL.LPN_NUMBER,
       ITEM.HAZMAT_CLASS,
       ITEM.STRATEGICGOODS_FLAG,
       ITEM.UN_NUMBER,
       FTOL.DESIGNATOR,
       FTOL.VENDOR_SERIAL_NUMBER,
       FTOL.VENDOR_LOT_NUMBER,
       FTOL.VENDOR_LOT_NUMBER2, --T2.3
       FTOL.BATCH_STATUS,
       FTOL.EXPIRATION_DATE,
       ITEM.CUSTOMER_ACCOUNT_NUMBER,         --T1.0
       --CL.EXT_CUSTOMER_ACCOUNT_NUMBER,     --T1.0
       FTOL.BATCH_HOLD_REASON,
       FTOL.HOLD_DESCRIPTION,
       FTOL.CATEGORY, --> sprint 57 : Version 1.1
       FTOL.CLIENT_SDUK, --- Version 1.1
       FTOL.UTC_EXPIRATION_DATE,            --T2.0                                             
       FTOL.TZ_OFFSET_EXPIRATION_DATE,      --T2.0
       FTOL.LOCATION,  --T2.2
       FTOL.RECEIPT_CLOSE_DATE --T2.2
       """.format(**source_tables, source_system_key=source_system_key)) #c1.0 #c1.3
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

def get_final_query(source_system_key):
    query=(""" 
    SELECT
        SourceSystemKey
       ,SourceSystemName
       ,AccountId
       ,FacilityId
       ,itemNumber
       ,itemDescription
       ,hazardClass
       ,itemDimensions_length
       ,itemDimensions_width
       ,itemDimensions_height
       ,itemDimensions_unitOfMeasurement_code
       ,itemWeight_weight
       ,itemWeight_unitOfMeasurement_Code
       ,warehouseCode
       ,availableQuantity
       ,nonAvailableQuantity
       ,DP_SERVICELINE_KEY
       ,DP_ORGENTITY_KEY
       ,InvRef1
       ,InvRef2
       ,InvRef3
       ,InvRef4
       ,InvRef5
       ,LPNNumber
       ,HazmatClass
       ,StrategicGoodsFlag
       ,UNNumber
       ,Designator
       ,VendorSerialNumber
       ,VendorLotNumber
       ,VendorLotNumber2 --T2.3
       ,BatchStatus
       ,ExpirationDate
       ,Account_number
       ,BatchHoldReason
       ,HoldDescription
       ,is_deleted
       ,hash_key 
       ,INTRANSIT_QUANTITY  --> sprint 57
       ,CATEGORY      --> sprint 57
       ,CLIENT_SDUK --> Version 1.1  
       ,QC_HOLD_QTY --C1.2       
       ,UTC_ExpirationDate  --T2.0 
       ,TZ_OFFSET_ExpirationDate  --T2.0                  
       ,DISPOSITION_CODE_LIST  --T2.1 
       ,LOCATION --T2.2
       ,RECEIPT_CLOSE_DATE --T2.2.         
        from src_data
       union  
       select 
        tgt.SourceSystemKey
       ,tgt.SourceSystemName
       ,tgt.AccountId
       ,tgt.FacilityId
       ,tgt.itemNumber
       ,tgt.itemDescription
       ,tgt.hazardClass
       ,tgt.itemDimensions_length
       ,tgt.itemDimensions_width
       ,tgt.itemDimensions_height
       ,tgt.itemDimensions_unitOfMeasurement_code
       ,tgt.itemWeight_weight
       ,tgt.itemWeight_unitOfMeasurement_Code
       ,tgt.warehouseCode
       ,tgt.availableQuantity
       ,tgt.nonAvailableQuantity
       ,tgt.DP_SERVICELINE_KEY
       ,tgt.DP_ORGENTITY_KEY
       ,tgt.InvRef1
       ,tgt.InvRef2
       ,tgt.InvRef3
       ,tgt.InvRef4
       ,tgt.InvRef5
       ,tgt.LPNNumber
       ,tgt.HazmatClass
       ,tgt.StrategicGoodsFlag
       ,tgt.UNNumber
       ,tgt.Designator
       ,tgt.VendorSerialNumber
       ,tgt.VendorLotNumber
       ,tgt.VendorLotNumber2 --T2.3
       ,tgt.BatchStatus
       ,tgt.ExpirationDate
       ,tgt.Account_number
       ,tgt.BatchHoldReason
       ,tgt.HoldDescription
       ,1 as is_deleted
       ,tgt.hash_key 
       ,tgt.INTRANSIT_QUANTITY  --> sprint 57 --change log version1.1
       ,tgt.CATEGORY --> sprint 57 -- changelog version1.1
       ,tgt.CLIENT_SDUK  --> Version 1.1  
       ,tgt.QC_HOLD_QTY --C1.2        
       ,tgt.UTC_ExpirationDate  --T2.0 
       ,tgt.TZ_OFFSET_ExpirationDate  --T2.0                              
       ,tgt.DISPOSITION_CODE_LIST  --T2.1  
       ,tgt.LOCATION --T2.2
       ,tgt.RECEIPT_CLOSE_DATE --T2.2.                               
       from {digital_summary_inventory} tgt 
       left join src_data src
       on ( tgt.hash_key =src.hash_key)
       where tgt.SourceSystemKey in {source_system_key} and src.hash_key is null  --c1.3
       
       """.format(**source_tables, source_system_key=source_system_key)) #c1.0 #c1.3
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,main
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=gold_db
    table_name = 'digital_summary_inventory'
    target_table = f'{schema}.{table_name}'
    source=schema
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'pr_load_summary_inventory' ####Notebook name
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
        
        
        
        
        ##################################################################################################
        
        
        ############################ GET source partitions ###############################################
        part_key = ''
        ##################################################################################################
        

        #logger.info('Reading q1 query...')
        #spark.sql(run_q1())
        #logger.info('Reading q2 query...')
        #spark.sql(run_q2())
        
        source_query = get_query(source_system_key)
        logger.info('Getting source query')
        stg_df = spark.sql(source_query)
        ###################### generating hash key  #############################
        columns = stg_df.schema.fieldNames()
        logger.debug("columns: {columns}".format(columns=columns))
        hash_exclude_col = ["is_deleted"]
        logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        hash_key_columns = subtract_list(columns,hash_exclude_col)
        logger.debug(f"hash_key_columns: {hash_key_columns}")
        stg_df = stg_df.withColumn("hash_key", sha1_concat(hash_key_columns))
        
        stg_df.createOrReplaceTempView("src_data")
        
        final_query = get_final_query(source_system_key)
        logger.info('Getting final_query ')
        src_df = spark.sql(final_query) 
        
        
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
        primary_keys = ['hash_key']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        partition_keys_value_string = ''
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                

        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')
        mergeToDelta(src_df,target_table,primary_keys)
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
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize) #c1.0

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
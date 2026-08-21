# Databricks notebook source

fact_order = 'sc360_uat.sc360_silver.fact_order'
fact_transportation = 'sc360_uat.sc360_silver.fact_transportation'
fact_transportation_references = 'sc360_uat.sc360_silver.fact_transportation_references'
hwm = "1900-01-01 00:00:00"
days_back = 10
part_key = 1024
source_system_key = 1024

# COMMAND ----------


def get_query(fact_order, fact_transportation, fact_transportation_references,hwm,days_back,part_key,source_system_key):

  fact_order = 'sc360_uat.sc360_silver.fact_order'
  fact_transportation = 'sc360_uat.sc360_silver.fact_transportation'
  fact_transportation_references = 'sc360_uat.sc360_silver.fact_transportation_references'
  hwm = "1900-01-01 00:00:00"
  days_back = 10
  part_key = "1024"
  source_system_key = "1024"

  query = ("""
with delta_fetch_tv as (
         select ups_order_number from {fact_order} 
         where dl_update_timestamp>='{hwm}' 
		 AND onboarded_customer_flag = 1  
        union 
            select case when NVL(FTTR.TRANS_ONLY_FLAG,'NULL') = 'NON_TRANS' and UPS_WMS_ORDER_NUMBER is not null 
                         then  UPS_WMS_ORDER_NUMBER
                         else UPS_ORDER_NUMBER 
                 end as ups_order_number 
          from {fact_transportation} FTTR
          where  dl_update_timestamp>='{hwm}'
        union
         select UPS_ORDER_NUMBER from {fact_transportation_references} TREF  
         where dl_update_timestamp>='{hwm}'
            ),

final as (SELECT distinct
  md5(concat_ws(',',TREF.UPS_ORDER_NUMBER,TREF.SOURCE_SYSTEM_KEY,concat(FO.source_system_key,'||',FO.order_sduk),concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK),concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK))) AS id,
  TREF.UPS_ORDER_NUMBER As UPSOrderNumber,
  TREF.SOURCE_SYSTEM_KEY As SourceSystemKey,
  TREF.SHIPUNIT_ID As LOAD_ID,
  TREF.LOAD_ID As ShipUnitId,
  TREF.REFERENCE_TYPE As ReferenceType,
  TREF.REFERENCE_VALUE As ReferenceValue,
  TREF.REFERENCE_LEVEL As ReferenceLevel,
  concat(FO.source_system_key,'||',FO.order_sduk) as ORDER_SDUK,
  concat(TREF.source_system_key,'||',TREF.REFERENCE_SDUK) as REFERENCE_SDUK, 
  concat(FTTR.SOURCE_SYSTEM_KEY,'||',FTTR.TRANSPORTATION_SDUK) as TRANSPORTATION_SDUK,
  0 is_deleted
 FROM {fact_order}  FO  
INNER JOIN delta_fetch_tv FTV on (FO.UPS_ORDER_NUMBER = FTV.UPS_ORDER_NUMBER)
  JOIN {fact_transportation} FTTR  ON       
         (CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN   NVL(FTTR.UPS_WMS_SOURCE_SYSTEM_KEY,FO.SOURCE_SYSTEM_KEY)  ELSE FTTR.SOURCE_SYSTEM_KEY END = FO.SOURCE_SYSTEM_KEY  --10/25/2021     
      AND CASE WHEN FTTR.TRANS_ONLY_FLAG <> 'TRANS_ONLY'  THEN FTTR.UPS_WMS_ORDER_NUMBER ELSE FTTR.UPS_ORDER_NUMBER END = FO.UPS_ORDER_NUMBER)   --10/25/2021
  JOIN {fact_transportation_references} TREF ON FTTR.UPS_ORDER_NUMBER = TREF.UPS_ORDER_NUMBER AND FTTR.SOURCE_SYSTEM_KEY = TREF.SOURCE_SYSTEM_KEY --10/25/2021 
WHERE FTTR.SOURCE_SYSTEM_KEY <> 1011   ---CR_1026 Dechra Changes
and FO.onboarded_customer_flag=1  --Added as part of C0.3
     
            )
Select * from final where SourceSystemKey in ({source_system_key}) --T0.2

 """.format(
            fact_order=fact_order, fact_transportation=fact_transportation, fact_transportation_references=fact_transportation_references,
            hwm=hwm,days_back=days_back,part_key=part_key,source_system_key = source_system_key
            
            ))
  print(query)
  
  return(query)
     

# COMMAND ----------


source_query =  get_query(fact_order, fact_transportation, fact_transportation_references,hwm,days_back,part_key,source_system_key)
print(source_query)

# COMMAND ----------

 src_df = spark.sql(source_query)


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

from pyspark.sql.functions import when, col, lit, concat, sha1

# COMMAND ----------

def sha1_concat(hash_columns):

  from pyspark.sql.functions import when, col, lit, concat, sha1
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


columns = src_df.schema.fieldNames()
hash_exclude_col = []
hash_col = subtract_list(columns,hash_exclude_col)

src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))


# COMMAND ----------

def add_audit_columns(source_data_frame, DL_pipeline_id,DL_insert_timestamp=None,DL_update_timestamp=None):

    import pytz
    from datetime import datetime
    from pyspark.sql.functions import lit
    import logging

    time_zone = 'US/Eastern'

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

from datetime import datetime
import pytz


# COMMAND ----------

import logging

# Set up the logger
logging.basicConfig(
    level=logging.DEBUG,  # Set the log level (e.g., DEBUG, INFO)
    format='%(asctime)s - %(levelname)s - %(message)s'  # Set the log message format
)

# Get the logger instance
logger = logging.getLogger(__name__)

# Now you can use logger.debug(), logger.info(), etc.
logger.debug("This is a debug message")
logger.info("This is an info message")
logger.warning("This is a warning message")
logger.error("This is an error message")
logger.critical("This is a critical message")


# COMMAND ----------

pip install pytz

# COMMAND ----------

import pytz
from datetime import datetime

# COMMAND ----------

src_df = add_audit_columns(src_df, '00',datetime.now(),datetime.now())


# COMMAND ----------

# DBTITLE 1,FINAL
display(src_df)

# COMMAND ----------


columns_with_types = src_df.dtypes

# Create a new DataFrame with the column names and data types
schema_df = spark.createDataFrame(columns_with_types, ["column_name", "data_type"])

display(schema_df)


# COMMAND ----------

# MAGIC %sql
# MAGIC  SHOW create table  sc360_uat.sc360_silver.fact_transportation_references 

# COMMAND ----------

#     CREATION_DATE_KEY DATE,
#     CREATION_MONTH_KEY STRING,
#     ATTRIBUTE4 STRING,
#     REFERENCE_CODE STRING,
#     LEG STRING
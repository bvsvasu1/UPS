# Databricks notebook source
# DBTITLE 1,Importing Required Modules
import logging
from datetime import datetime
from pyspark.sql.functions import *
import time

time_zone = 'UTC'
current_time= datetime.now().strftime('%Y-%m-%d %H:%M:%S')
print(current_time)
 
def _get_logger(Timezone,level=logging.INFO):
    logging.Formatter.converter = lambda *args: datetime.now(tz=timezone(Timezone)).timetuple()
    logging.basicConfig(format='%(asctime)s -%(funcName)s() - %(levelname)s:  %(message)s', level=level)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger('azure.core.pipeline.policies.http_logging_policy').setLevel(logging.WARNING)
    return logging

# COMMAND ----------

dbutils.widgets.text("log_debug_mode", "","")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
  logger = _get_logger(time_zone,logging.DEBUG)
else:
  logger = _get_logger(time_zone,logging.INFO)

# COMMAND ----------

"""
Creating the widgets
"""
dbutils.widgets.text("off_boarded_csv_path", "","")
dbutils.widgets.get("off_boarded_csv_path")
off_boarded_csv_path = getArgument("off_boarded_csv_path").strip()
logger.debug("source_system_key: " + off_boarded_csv_path)

dbutils.widgets.text("customer_correction_csv_path", "","")
dbutils.widgets.get("customer_correction_csv_path")
customer_correction_csv_path = getArgument("customer_correction_csv_path").strip()
logger.debug("metadata_schema: " + customer_correction_csv_path)

dbutils.widgets.text("trigger_file_path", "","")
dbutils.widgets.get("trigger_file_path")
trigger_file_path = getArgument("trigger_file_path").strip()
logger.debug("trigger_file_path: " + trigger_file_path)

# COMMAND ----------

# DBTITLE 1,Updating the Trigger File with current timestamp
##################### Reading Offboarded Account Info from csv file  #######################################

off_boarded_df = spark.read.csv(off_boarded_csv_path,header=True)
display(off_boarded_df)

##################### Reading Corrected Account Info from csv file  #######################################
 
customer_correction_df = spark.read.csv(customer_correction_csv_path,header=True)
display(customer_correction_df)

##################### Updating the Trigger File with current timestamp  #######################################
 
if not(off_boarded_df.isEmpty()) or not(customer_correction_df.isEmpty()):
    with open(trigger_file_path,"w") as f:
        pass
time.sleep(5)
dbutils.fs.rm(trigger_file_path)
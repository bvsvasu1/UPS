# Databricks notebook source
# MAGIC %md
# MAGIC description: this notebook is to reduce RUs

# COMMAND ----------

from datetime import datetime,timedelta
from pyspark.sql.functions import col
from pytz import timezone
import azure.cosmos.cosmos_client as cosmos_client
from azure.cosmos import PartitionKey
from azure.cosmos import ThroughputProperties
import json

# COMMAND ----------

# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

logger = _get_logger('US/Eastern',logging.INFO)

# COMMAND ----------

client = cosmos_client.CosmosClient(cosmosEndpoint, {'masterKey': cosmosMasterKey})
database = client.get_database_client(cosmosDatabaseName)

# COMMAND ----------

database

# COMMAND ----------

container_list1 = [                  
                  ['testDemo1',2000,'Auto'],
                  ['throughput_control_container',2000,'Auto']
                  ]
container_list2 = [                  
                  ['testDemo1',3000,'Auto'],
                  ['throughput_control_container',3000,'Auto']
                  ]


# COMMAND ----------

import pytz
from datetime import datetime
est = pytz.timezone('US/Eastern')
scheduled_time = datetime.utcnow().astimezone(est).hour

if scheduled_time >= 6 and scheduled_time < 7 :
  for con in container_list1:
    if con[2] == 'Auto':
      container=database.get_container_client(con[0])
      throughput_properties = ThroughputProperties(auto_scale_max_throughput=con[1])
      container.replace_throughput(throughput_properties)
    else:
      container=database.get_container_client(con[0])
      throughput = container.read_offer().offer_throughput
      offer = container.replace_throughput(con[1])
else:
  for con in container_list2:
    if con[2] == 'Auto':
      container=database.get_container_client(con[0])
      throughput_properties = ThroughputProperties(auto_scale_max_throughput=con[1])
      container.replace_throughput(throughput_properties)
  else:
      container=database.get_container_client(con[0])
      throughput = container.read_offer().offer_throughput
      offer = container.replace_throughput(con[1])
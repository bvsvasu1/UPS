-- Databricks notebook source
-- MAGIC %md
-- MAGIC | Version | Date | UPS Id | Employee Name | Description |
-- MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
-- MAGIC | PS-0.1 | 2023-oct-17 | cw000001745 | Nikhil Dhand | Initial version for premium storage |

-- COMMAND ----------

-- c1.0  Cognizant - Adding mercurygate bronze tables processed using autoloader for performing vacuum operation and not considering from common_variables as it has the tables processed using DLT as well

-- COMMAND ----------

-- MAGIC %run "../includes/common_variables"

-- COMMAND ----------

-- MAGIC %run "../includes/common_udfs"

-- COMMAND ----------

-- MAGIC %python
-- MAGIC spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled","true")
-- MAGIC
-- MAGIC spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.enabled","true")
-- MAGIC spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled","false")

-- COMMAND ----------

-- MAGIC %python
-- MAGIC dbutils.widgets.text("log_debug_mode", "","")
-- MAGIC dbutils.widgets.get("log_debug_mode")
-- MAGIC log_debug_mode = getArgument("log_debug_mode").strip()
-- MAGIC
-- MAGIC if log_debug_mode == "Y":
-- MAGIC   logger = _get_logger(time_zone,logging.DEBUG)
-- MAGIC else:
-- MAGIC   logger = _get_logger(time_zone,logging.INFO)

-- COMMAND ----------

-- MAGIC %python #c1.0
-- MAGIC # bronze_mercurygate_autoloader_tables = {
-- MAGIC #   'mg_tms_load_carrier_rates_charges':f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_carrier_rates_charges",
-- MAGIC #   'mg_tms_load_customer_rates_charges':f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_customer_rates_charges",
-- MAGIC #   'mg_tms_load_ship_unit_details':f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_ship_unit_details",
-- MAGIC #   'mg_tms_load_transport_references':f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_references",
-- MAGIC #   'mg_tms_load_transport_shipunit_refs':f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_shipunit_refs",
-- MAGIC #   'mg_tms_shipment_item_details':f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_item_details",
-- MAGIC #   'mg_tms_shipment_refs':f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_refs",
-- MAGIC #   'mg_tms_shipment_item_refs':f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_item_refs"
-- MAGIC # } #c1.0

-- COMMAND ----------



-- COMMAND ----------

-- MAGIC %python
-- MAGIC vacuum_tables={}
-- MAGIC vacuum_tables.update(silver_tables)
-- MAGIC vacuum_tables.update(gold_table)
-- MAGIC # vacuum_tables.update(bronze_smallpack_tables)
-- MAGIC # vacuum_tables.update(bronze_mercurygate_autoloader_tables) #c1.0
-- MAGIC def run_vacuum():
-- MAGIC     for key,val in vacuum_tables.items():
-- MAGIC         
-- MAGIC         
-- MAGIC         if not val.split(".")[0] in ['silver']:
-- MAGIC             logger.info(f'Vacuum started on {val}')
-- MAGIC             query="""Vacuum {table} retain {days_back_hours} HOURS""".format(days_back_hours=days_back_Vacuum*24
-- MAGIC                                                                                  ,table=val)
-- MAGIC             logger.info(f'query : {query}')
-- MAGIC             spark.sql(query)
-- MAGIC             logger.info(f'Vacuum done on {val}')

-- COMMAND ----------

-- MAGIC %python
-- MAGIC run_vacuum()
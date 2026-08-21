-- Databricks notebook source
-- c1.0  Cognizant - Adding mercurygate bronze tables processed using autoloader for performing vacuum operation and not considering from common_variables as it has the tables processed using DLT as well
-- c2.0  commenting smallpack tables for vacuum operation as smallpack tables moved to DLT

-- COMMAND ----------

-- MAGIC %run "../includes/common_variables"

-- COMMAND ----------

-- MAGIC %run "../includes/common_udfs"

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
-- MAGIC bronze_mercurygate_autoloader_tables = {
-- MAGIC   'mg_tms_load_carrier_rates_charges':f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_carrier_rates_charges",
-- MAGIC   'mg_tms_load_customer_rates_charges':f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_customer_rates_charges",
-- MAGIC   'mg_tms_load_ship_unit_details':f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_ship_unit_details",
-- MAGIC   'mg_tms_load_transport_references':f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_references",
-- MAGIC   'mg_tms_load_transport_shipunit_refs':f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_shipunit_refs",
-- MAGIC   'mg_tms_shipment_item_details':f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_item_details",
-- MAGIC   'mg_tms_shipment_refs':f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_refs",
-- MAGIC   'mg_tms_shipment_item_refs':f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_item_refs"
-- MAGIC } #c1.0

-- COMMAND ----------

-- MAGIC %python
-- MAGIC optimize_tables={}
-- MAGIC optimize_tables.update(silver_tables)
-- MAGIC optimize_tables.update(gold_table)
-- MAGIC # optimize_tables.update(bronze_mercurygate_autoloader_tables) 
-- MAGIC
-- MAGIC def run_optimize():
-- MAGIC     for key,val in optimize_tables.items():
-- MAGIC         if not val.split(".")[0] in ['silver']:
-- MAGIC             logger.info(f'Optimize started on {val}')
-- MAGIC             query="""optimize {table} """.format(table=val)
-- MAGIC             logger.info(f'query : {query}')
-- MAGIC             spark.sql(query)
-- MAGIC             logger.info(f'Optimize done on {val}')
-- MAGIC

-- COMMAND ----------

-- MAGIC %python
-- MAGIC run_optimize()
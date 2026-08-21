-- Databricks notebook source
-- MAGIC %md
-- MAGIC | Version | Date | UPS Id | Employee Name | Description |
-- MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
-- MAGIC | PS-0.1 | 2023-Sept-14 | GD000012780 | Nikhil Dhand | Premium storage database|

-- COMMAND ----------

-- DBTITLE 1,Bronze
CREATE database sc360_bronze_ps;

-- COMMAND ----------

-- DBTITLE 1,Silver
CREATE database sc360_silver_ps;

-- COMMAND ----------

-- DBTITLE 1,Gold
CREATE database sc360_gold_ps;

-- COMMAND ----------

-- DBTITLE 1,Metadata container
CREATE database sc360_metadata_ps;
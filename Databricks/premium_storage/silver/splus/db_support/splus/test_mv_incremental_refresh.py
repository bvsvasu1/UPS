# Databricks notebook source
from common import create_materialized_view

# COMMAND ----------

create_materialized_view('dim_carrier_los')

# COMMAND ----------

create_materialized_view('dim_customer')
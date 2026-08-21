# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Aakanksha

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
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

dbutils.widgets.text("silver_fact_return_override_hwm", "","")
dbutils.widgets.get("silver_fact_return_override_hwm")
override_hwm = getArgument("silver_fact_return_override_hwm").strip()
logger.debug("silver_fact_return_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)


# COMMAND ----------

# Creating Temp tables which will be used in main join

spark.sql(""" CREATE OR REPLACE TEMP VIEW vw_ccnt  AS select 
	  max(CREATE_TSTAMP)
from {SFTAPAC2_CCNT_VERIFY}  c 
--where to_date(c.create_tstamp) >= date_sub(to_date(current_timestamp()), 7)

	
 """.format(**source_tables_sftapac2)).persist()
	

# COMMAND ----------

# MAGIC %sql select * from vw_ccnt

# COMMAND ----------

# DBTITLE 1,Source query
# Creating Temp tables which will be used in main join

spark.sql(""" CREATE OR REPLACE TEMP VIEW vw_ccnt  AS SELECT 
	 1032 SOURCE_SYSTEM_KEY
	,CAST(RH.RECEIPT_NO AS STRING) UPS_ORDER_NUMBER
	,CAST(RH.RMA_NO AS STRING) RETURN_NUMBER
	,CAST(RH.SHIPMENT_REF_NO AS STRING) CUSTOMER_REFERENCE_NUMBER
	,RH.RECEIPT_NO AS RECEIPT_NUMBER,RH.RECPT_TYPE AS RECPT_TYPE,
	,SUM(RD.RECEIPT_QTY) AS RECEIVED_QUANTITY
	--,cast(RH.CREATE_TSTAMP as timestamp ) CREATION_DATE
    ,cast(substr(RH.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATION_DATE

	--,from_utc_timestamp(RH.CREATE_TSTAMP, "+00:00") UTC_CREATION_DATE
    ,CAST(RH.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATION_DATE

    --,CAST(RH.CREATE_TSTAMP AS timestamp) LOFST_CREATION_DATE
    ,CAST(RH.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATION_DATE

	--,CAST(MAX(RD.RCVD_TSTAMP) AS timestamp) RECEIVED_DATE
     --,cast(substr(RECEIVED_DATE from 1 for 23) as timestamp) as RECEIVED_DATE
     ,CAST (MAX(cast(substr(RD.RCVD_TSTAMP from 1 for 23) as timestamp))as Timestamp) RECEIVED_DATE
	--,from_utc_timestamp(MAX(RD.RCVD_TSTAMP), "+00:00") UTC_RECEIVED_DATE
    --,CAST(RD.RCVD_TSTAMP AS TIMESTAMP) AS UTC_RECEIVED_DATE
    ,CAST (MAX(cast(substr(RD.RCVD_TSTAMP from 1 for 23) as timestamp))as Timestamp) UTC_RECEIVED_DATE
    --,CAST(MAX(RD.RCVD_TSTAMP) AS timestamp) LOFST_RECEIVED_DATE
    ,CAST (MAX(cast(substr(RD.RCVD_TSTAMP from 1 for 23) as timestamp))as Timestamp) AS LOFST_RECEIVED_DATE
      ,CAST (MAX(cast(substr(RD.RCVD_TSTAMP from 1 for 23) as timestamp))as Timestamp) LOFST_CREATE_DATE
      
    ,CAST(concat(RH.RECEIPT_NO , ' || ' , RH.RMA_NO , ' || ' , RD.SKU) AS STRING) RETURN_SDUK
	,CAST(RH.COMPANY_NO AS STRING) CLIENT_SDUK
	,CAST(concat(RH.WHSE_ID , ' || ' , RH.BLDG_ID) AS STRING) WAREHOUSE_SDUK
	,CAST(concat(RH.COMPANY_NO , ' || ' , RD.SKU) AS STRING) ITEM_SDUK
	
	,NULL AS LOCATION_SDUK 
	,MIN(RH.DMLDATE) AS DMLDATE
	FROM {SFTAPAC2_RCV_HDR} RH
	INNER JOIN {SFTAPAC2_RCV_DTL} RD ON RH.RECEIPT_NO = RD.RECEIPT_NO   
		
		--AND RH.RECPT_TYPE = 'R'  

	 GROUP BY 
	 cast(RH.RECEIPT_NO AS STRING) 
	,CAST(RH.RMA_NO as string) 
	,Cast(RH.SHIPMENT_REF_NO as string) 
	,RH.RECEIPT_NO 
	
	--,CAST(RH.CREATE_TSTAMP AS timestamp) 
    ,CAST(substr(RH.CREATE_TSTAMP from 1 for 23) as timestamp)
    --,from_utc_timestamp(RH.CREATE_TSTAMP , "+00:00") 
	,CAST(RH.CREATE_TSTAMP AS timestamp) 
	
	,CAST(concat(RH.RECEIPT_NO , ' || ' , RH.RMA_NO , ' || ' , RD.SKU) as string) 
	,cast(RH.COMPANY_NO as string) 
	,cast(concat(RH.WHSE_ID , ' || ' , RH.BLDG_ID) as string) 
	,cast(concat(RH.COMPANY_NO , ' || ' , RD.SKU) as string) 
    
 """.format(**source_tables_sftapac2)).persist()
	

# COMMAND ----------

# MAGIC %sql select * from vw_ccnt

# COMMAND ----------

# MAGIC %sql select count(*) from sc360_silver.fact_return where SOURCE_SYSTEM_KEY=1032
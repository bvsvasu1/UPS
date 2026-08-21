# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b> </br>
# MAGIC v0.1 Ankan and Prashant Gupta

# COMMAND ----------

import azure.cosmos.cosmos_client as cosmos_client

# COMMAND ----------

# DBTITLE 1,Import Common Variables
# MAGIC %run /Repos/svs-main/ups-scs-sail/Databricks/sc360/includes/common_variables

# COMMAND ----------

# DBTITLE 1,Import Common UDFS
# MAGIC %run /Repos/svs-main/ups-scs-sail/Databricks/sc360/includes/common_udfs

# COMMAND ----------

# DBTITLE 1,Setting debug mode
dbutils.widgets.text("log_debug_mode", "", "")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
    logger = _get_logger(time_zone, logging.DEBUG)
else:
    logger = _get_logger(time_zone, logging.INFO)

# COMMAND ----------

# DBTITLE 1,Parameters
"""
Global Parameters
"""

dbutils.widgets.text("cosmos_db_ru", "","")
dbutils.widgets.text("cosmos_db_ru", "","")
dbutils.widgets.get("cosmos_db_ru")
cosmos_db_ru = int(getArgument("cosmos_db_ru").strip())
logger.debug("cosmos_db_ru: " + str(cosmos_db_ru))

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info("Main function is running")

    ############################ notebook Variable #################################################
    schema = 'operational'
    table_name = 'change_cosmos_ru'
    target_table = f"{schema}.{table_name}"
    source = schema
    ################################################################################################

    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result["process_id"] = pid
    audit_result["process_name"] = "update_cosmos_ru"  
    audit_result["process_type"] = source
    audit_result["layer"] = schema
    audit_result["table_name"] = table_name
    audit_result["process_date"] = datetime.now(tz=timezone(time_zone)).strftime(
        "%Y-%m-%d"
    )
    audit_result["start_time"] = start_time
    ##################################################################################################

    try:
        ############################ Change cosmos RU's #################################################
        logger.info(f"Changing cosmos RU's for database {cosmosDatabaseName} to {cosmos_db_ru}")
        offer = update_cosmos_ru(cosmos_db_ru)
        if offer.offer_throughput==cosmos_db_ru:
            logger.info(f"Changed Cosmos RU's for database {cosmosDatabaseName} to {offer.offer_throughput}")
        else:
            logger.info(f"Error is changing cosmos {cosmosDatabaseName} database RU's")
            raise
        #################################################################################################
     

    except Exception as e:
        ## Audit failure
        audit_result["status"] = "failed"
        audit_result["ERROR_MESSAGE"] = str(e)
        raise
    finally:
        audit_result["end_time"] = datetime.now(tz=timezone(time_zone)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)

# COMMAND ----------

main()
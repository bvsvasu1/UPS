# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b> </br>
# MAGIC v0.1 Ankan and Prashant Gupta

# COMMAND ----------

from cron_descriptor import get_description, ExpressionDescriptor #v0.3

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

dbutils.widgets.text("job_schedule_json", "","")
dbutils.widgets.text("job_schedule_json", "","")
dbutils.widgets.get("job_schedule_json")
job_schedule_json = getArgument("job_schedule_json").strip()
logger.debug("job_schedule_json: " + job_schedule_json)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info("Main function is running")

    ############################ notebook Variable #################################################
    schema = 'operational'
    table_name = 'change_schedule'
    target_table = f"{schema}.{table_name}"
    source = schema
    job_schedule = json.loads(job_schedule_json)
    ################################################################################################

    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result["process_id"] = pid
    audit_result["process_name"] = "update_job_schedule"  
    audit_result["process_type"] = source
    audit_result["layer"] = schema
    audit_result["table_name"] = table_name
    audit_result["process_date"] = datetime.now(tz=timezone(time_zone)).strftime(
        "%Y-%m-%d"
    )
    audit_result["start_time"] = start_time
    ##################################################################################################

    try:
        
        ############################ Change databricks job schedule #####################################
        for job_id, schedule in job_schedule.items():
            logger.info(f"changing schedule for job id: {job_id} to {schedule} --> {get_description(schedule)}")
            response = edit_schedule(job_id, schedule,time_zone)
            if response.status_code ==200:
                logger.info(f"changed schedule for job id : {job_id}")
            else:
                logger.info(f"Error changing schedule for job id : {job_id} due to {response.text}")
                response.raise_for_status()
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
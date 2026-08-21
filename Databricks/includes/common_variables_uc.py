# Databricks notebook source
"""
Author           : Kiran Diggavi
Description      : Pyspark notebook to create common variables for SPLUS
Venkata C1.0 : Added Zsource columns for Fact_invenotry_snapshot & Digital_summary_inventory tables
"""
""" v0.1 : updated partition key for digital_summary_orders"""

# COMMAND ----------

# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  GD000012732@ups.com - Kiran Diggavi </br>
# MAGIC v0.2  CW000003112@ups.com - Jaffer Sadhique - Added the table and source optimize details for Emerson Load </br>
# MAGIC c0.3  CW000004231@ups.com - Bharathi Marisetty - Added the bronze, silver tables and source optimize details for  Smallpack Load
# MAGIC v0.3  CW000001750@ups.com - Ankan Mukherjee - Added to existing imports
# MAGIC c1.0  Cognizant - added composite index for Summary Container | Varibale name - index_dict 
# MAGIC c2.0 : updated partition key for digital_summary_orders
# MAGIC c3.0 : updated indexes on digital_summary_orders
# MAGIC c4.0 : CW000004231@ups.com - added coyote bronze tables
# MAGIC c5.0 : Cognizant Healthcare Migration team- added GWS_HC and HELIX bronze tables 
# MAGIC c6.0 : Adding metadata table and stg table to bronze dict for vacuum operation
# MAGIC c8.0 : Srijina - updated indexes on digital_summary_orders and digital_summary_order_lines 
# MAGIC c9.0 : GD000012355@ups.com - added composite on order_lines_delete and order_ delete indexes 
# MAGIC c10.0 : CW000005747 - Shweta Suman - Added ttl flag in cosmos container list </br>
# MAGIC c11.0 : Mani - added new container digital_summary_shipment_master </br>
# MAGIC c12.0 : Healthcare Migration Team - Updated the Z-order column for digital_summay_inventory due to partitioning</br>
# MAGIC T13.0 : added new Time zone tables for master tables </br>
# MAGIC c14.0 : added new metadata table account_system_sl </br>
# MAGIC T14.0 : added single_country_city_timezone in master table </br>
# MAGIC c15.0: Added GWS-NHC bronze tables </br>
# MAGIC ch1.0: Added FMS bronze tables </br>
# MAGIC c16.0 : updated the metadata table name to account_system_serviceline </br>
# MAGIC c17.0: updated the Index dict for Summary Order Lines for "IS_INBOUND" column. Modified uppercase to lowercase </br>

# COMMAND ----------

# MAGIC %md ###START

# COMMAND ----------

from pytz import timezone
import pytz
from datetime import datetime,timedelta
import uuid
from pyspark.sql.functions import date_format, current_timestamp, from_utc_timestamp, lit ,col ,expr ,input_file_name,split ,size,concat,when,sha1,row_number,collect_set, coalesce #v0.3
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import DateType
from delta.tables import *
import logging
import json
import requests #v0.3
from concurrent.futures import ThreadPoolExecutor , as_completed
import time

# COMMAND ----------

time_zone = 'UTC'
days_back = 90
days_back_Vacuum = 2
start_time = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")

# COMMAND ----------

# DBTITLE 1,Secret scope name
scope = 'key-vault-secrets'

# COMMAND ----------

# DBTITLE 1,Cosmos Secrets
cosmosEndpoint_name = 'cosmosEndpoint'
cosmosMasterKey_name = 'cosmosMasterKey'

cosmosEndpoint = dbutils.secrets.get(scope,cosmosEndpoint_name)
cosmosMasterKey = dbutils.secrets.get(scope,cosmosMasterKey_name)
cosmosDatabaseName = "SAIL"

# COMMAND ----------

# DBTITLE 1,Sql Server connection details
jdbcHostname =  dbutils.secrets.get(scope,"SqlServerDomainName")
jdbcDatabase = dbutils.secrets.get(scope,"SqlDatabaseName")
jdbcPort = 1433
username = dbutils.secrets.get(scope,"SqlUserName")
password = dbutils.secrets.get(scope,"SqlAdminPassword")
jdbcUrl = "jdbc:sqlserver://{0}:{1};database={2}".format(jdbcHostname, jdbcPort, jdbcDatabase)
connectionProperties = {
  "user" : username,
  "password" : password,
  "driver" : "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}

# COMMAND ----------

# DBTITLE 1,Retry decorartor
#PS-0.2
num_retries = 3
delay = 30

# COMMAND ----------

# DBTITLE 1,Databricks api connection details
token =  dbutils.secrets.get(scope,"AzureDatabricksBearerToken")
base_url= dbutils.secrets.get(scope,"AzureDatabricksUrl")

# COMMAND ----------

# DBTITLE 1,DataBases
bronze_db='sc360_bronze'
silver_db=' sc360_uat.sc360_silver'
uspzn_bronze_db = 'bronze_uspzn'
uspzn2_bronze_db = 'bronze_uspzn2'
uspzn3_bronze_db = 'bronze_uspzn3'
gold_db='sc360_uat.sc360_gold'
metadata_db='sc360_metadata'
metadata_db_en='sc360_metadata'
bronze_ec_db = 'sc360_bronze'
bronze_smallpack_db='bronze_smallpack'
bronze_mercurygate_db='bronze_mercurygate'  # Added for Mercurygate
bronze_helix_db='bronze_softeon_helix' #c5.0
bronze_gwshc_db = 'bronze_gwshc' #c5.0
bronze_coyote_db='bronze_coyote' # c4.0
bronze_mailinnovations_db='bronze_mailinnovations' #UPSIT_MIv1.0
sc360_logistics_transportation_db = 'sc360_logistics_transportation'    # Added for sc360 access and governance
sc360_warehouse_operation_data_db = 'sc360_warehouse_operation_data'    # Added for sc360 access and governance
sc360_warehouse_inventory_data_db = 'sc360_warehouse_inventory_data'    # Added for sc360 access and governance
bronze_fms_db = 'bronze_fms' #ch1.0
bronze_gwsnhc_db = 'bronze_gwsnhc' #c15.0

# COMMAND ----------

# DBTITLE 1,master tables
master_tables ={
         'account_contact_map' : f'{metadata_db}.account_contact_map'
        ,'account_system' : f'{metadata_db}.account_system'
        ,'account_system_sl' : 'sc360_metadata.account_system_serviceline' #c13.0
        ,'account_type_digital' : 'sc360_metadata.account_type_digital'    #c14.0
        ,'dim_source_system' : f'{metadata_db}.dim_source_system'
        ,'facility_system' : f'{metadata_db}.facility_system'
        ,'local_courier_service' : f'{metadata_db}.local_courier_service'
        ,'map_carrierlevelofservice' : f'{metadata_db}.map_carrierlevelofservice'
        ,'map_dp_serviceline_key' : f'{metadata_db}.map_dp_serviceline_key'
        ,'map_milestone_activity' : f'{metadata_db}.map_milestone_activity'
        ,'map_ordersearchstatus' : f'{metadata_db}.map_ordersearchstatus'
        ,'map_temperature_range_details' : f'{metadata_db}.map_temperature_range_details'
        ,'map_time_zone' : f'{metadata_db}.map_time_zone'
        ,'map_transactiontype_milestone' : f'{metadata_db}.map_transactiontype_milestone'
        ,'master_carrierlevelofservice' : f'{metadata_db}.master_carrierlevelofservice'
        ,'wh_wip_mapping_activity' : f'{metadata_db}.wh_wip_mapping_activity'
        ,'reason_master' : f'{metadata_db}.reason_master' # Added for Mercurygate
        ,'status_master' : f'{metadata_db}.status_master' # Added for Mercurygate
        ,'ftz_account_mapping' : f'{metadata_db}.ftz_account_mapping' # Added for Mercurygate
        ,'mailinnovations_event_codes' : f'{metadata_db}.mailinnovations_event_codes' # UPSIT_MIv1.0
        ,'mailinnovations_customer_info' : f'{metadata_db}.mailinnovations_customer_info' # UPSIT_MIv1.0
        ,'map_carrier_srvclevel_ccg' : f'{metadata_db}.map_carrier_srvclevel_ccg'
        ,'service_type' : f'{metadata_db}.service_type'
        ,'map_multileg_customer' : f'{metadata_db}.map_multileg_customer'
        ,'state_timezone' : f'{metadata_db_en}.state_timezone'
        ,'zip_timezone' : f'{metadata_db_en}.zip_timezone'
        ,'day_light_saving_dates' : f'{metadata_db_en}.day_light_saving_dates'
        ,'country_timezone' : f'{metadata_db_en}.country_timezone' #T13.0
        ,'city_timezone' : f'{metadata_db_en}.city_timezone' #T13.0
        ,'postal_code_timezone' : f'{metadata_db_en}.postal_code_timezone' #T13.0
        ,'tz_reference' : f'{metadata_db_en}.tz_reference' #T13.0
        ,'single_country_city_timezone' : f'{metadata_db_en}.single_country_city_timezone' #T14.0
}

# COMMAND ----------

# DBTITLE 1,bronze tables
splus_tables ={
        'splus_apps_hr_locations' : f'{bronze_db}.splus_apps_hr_locations'
       ,'splus_hr_hr_locations_all' : f'{bronze_db}.splus_hr_hr_locations_all'
       ,'splus_hr_hr_locations_all_tl' : f'{bronze_db}.splus_hr_hr_locations_all_tl'
       ,'splus_inv_mtl_item_locations' : f'{bronze_db}.splus_inv_mtl_item_locations'
       ,'splus_inv_mtl_lot_numbers' : f'{bronze_db}.splus_inv_mtl_lot_numbers'
       ,'splus_inv_mtl_material_transactions' : f'{bronze_db}.splus_inv_mtl_material_transactions'
       ,'splus_inv_mtl_material_transactions_temp' : f'{bronze_db}.splus_inv_mtl_material_transactions_temp'
       ,'splus_inv_mtl_onhand_quantities_detail' : f'{bronze_db}.splus_inv_mtl_onhand_quantities_detail'
       ,'splus_inv_mtl_serial_numbers' : f'{bronze_db}.splus_inv_mtl_serial_numbers'
       ,'splus_inv_mtl_serial_numbers_temp' : f'{bronze_db}.splus_inv_mtl_serial_numbers_temp'
       ,'splus_inv_mtl_system_items_b' : f'{bronze_db}.splus_inv_mtl_system_items_b'
       ,'splus_inv_mtl_transaction_lot_numbers' : f'{bronze_db}.splus_inv_mtl_transaction_lot_numbers'
       ,'splus_inv_mtl_transaction_lots_temp' : f'{bronze_db}.splus_inv_mtl_transaction_lots_temp'
       ,'splus_inv_mtl_unit_transactions' : f'{bronze_db}.splus_inv_mtl_unit_transactions'
       ,'splus_nj_enterprise_account' : f'{bronze_db}.splus_nj_enterprise_account'
       ,'splus_nj_enterprise_account_authorizer' : f'{bronze_db}.splus_nj_enterprise_account_authorizer'
       ,'splus_nj_enterprise_account_kpi_attributes' : f'{bronze_db}.splus_nj_enterprise_account_kpi_attributes'
       ,'splus_nj_enterprise_contact' : f'{bronze_db}.splus_nj_enterprise_contact'
       ,'splus_nj_enterprise_inventory_line' : f'{bronze_db}.splus_nj_enterprise_inventory_line'
       ,'splus_nj_enterprise_inventory_line_detail' : f'{bronze_db}.splus_nj_enterprise_inventory_line_detail'
       ,'splus_nj_enterprise_inventory_line_disposition' : f'{bronze_db}.splus_nj_enterprise_inventory_line_disposition'
       ,'splus_nj_enterprise_inventory_line_reference_field' : f'{bronze_db}.splus_nj_enterprise_inventory_line_reference_field'
       ,'splus_nj_enterprise_inventory_order' : f'{bronze_db}.splus_nj_enterprise_inventory_order'
       ,'splus_nj_enterprise_inventory_order_status_history' : f'{bronze_db}.splus_nj_enterprise_inventory_order_status_history'
       ,'splus_nj_enterprise_location_code_type' : f'{bronze_db}.splus_nj_enterprise_location_code_type'
       ,'splus_nj_enterprise_order_notes' : f'{bronze_db}.splus_nj_enterprise_order_notes'
       ,'splus_nj_enterprise_order_state' : f'{bronze_db}.splus_nj_enterprise_order_state'
       ,'splus_nj_enterprise_order_type' : f'{bronze_db}.splus_nj_enterprise_order_type'
       ,'splus_nj_enterprise_orders' : f'{bronze_db}.splus_nj_enterprise_orders'
       ,'splus_nj_enterprise_package' : f'{bronze_db}.splus_nj_enterprise_package'
       ,'splus_nj_enterprise_package_shipping_bill' : f'{bronze_db}.splus_nj_enterprise_package_shipping_bill'
       ,'splus_nj_enterprise_qc_event_type' : f'{bronze_db}.splus_nj_enterprise_qc_event_type'
       ,'splus_nj_enterprise_qc_note' : f'{bronze_db}.splus_nj_enterprise_qc_note'
       ,'splus_nj_enterprise_qc_reason' : f'{bronze_db}.splus_nj_enterprise_qc_reason'
       ,'splus_nj_enterprise_qc_reason_type' : f'{bronze_db}.splus_nj_enterprise_qc_reason_type'
       ,'splus_nj_enterprise_reference_field' : f'{bronze_db}.splus_nj_enterprise_reference_field'
       ,'splus_nj_enterprise_route_segment' : f'{bronze_db}.splus_nj_enterprise_route_segment'
       ,'splus_nj_enterprise_route_segment_location' : f'{bronze_db}.splus_nj_enterprise_route_segment_location'
       ,'splus_nj_enterprise_schedule' : f'{bronze_db}.splus_nj_enterprise_schedule'
       ,'splus_nj_enterprise_service' : f'{bronze_db}.splus_nj_enterprise_service'
       ,'splus_nj_enterprise_vendor' : f'{bronze_db}.splus_nj_enterprise_vendor'
       ,'splus_nj_enterprise_vendor_service' : f'{bronze_db}.splus_nj_enterprise_vendor_service'
       ,'splus_nj_enterprise_vendor_type' : f'{bronze_db}.splus_nj_enterprise_vendor_type'
       ,'splus_nj_enterprise_warehouse' : f'{bronze_db}.splus_nj_enterprise_warehouse'
       ,'splus_nj_route_service_provider_service' : f'{bronze_db}.splus_nj_route_service_provider_service'
       ,'splus_po_po_hazard_classes_tl' : f'{bronze_db}.splus_po_po_hazard_classes_tl'
       ,'splus_po_po_un_numbers_tl' : f'{bronze_db}.splus_po_po_un_numbers_tl'
       ,'splus_po_rcv_shipment_headers' : f'{bronze_db}.splus_po_rcv_shipment_headers'
       ,'splus_po_rcv_shipment_lines' : f'{bronze_db}.splus_po_rcv_shipment_lines'
       ,'splus_po_rcv_transactions' : f'{bronze_db}.splus_po_rcv_transactions'
       ,'splus_spldat_spl_account_map' : f'{bronze_db}.splus_spldat_spl_account_map'
       ,'splus_spldat_spl_internal_asn_intrans' : f'{bronze_db}.splus_spldat_spl_internal_asn_intrans'
       ,'splus_spldat_spl_item_templates' : f'{bronze_db}.splus_spldat_spl_item_templates'
       ,'splus_spldat_spl_request_lines_ext' : f'{bronze_db}.splus_spldat_spl_request_lines_ext'
       ,'splus_splrep_po_headers_all' : f'{bronze_db}.splus_splrep_po_headers_all'
       ,'splus_nj_enterprise_inventory_order_status_history' : f'{bronze_db}.splus_nj_enterprise_inventory_order_status_history'
       ,'splus_nj_enterprise_inventory_line_disposition' : f'{bronze_db}.splus_nj_enterprise_inventory_line_disposition'
}

# COMMAND ----------

# DBTITLE 1,Bronze_Smallpack_Tables 
bronze_smallpack_tables ={
    'account_subscription' : f'{bronze_smallpack_db}.account_subscription',
    'shipment_activities' : f'{bronze_smallpack_db}.smallpack_shipment_activities',
    'shipment_details' : f'{bronze_smallpack_db}.smallpack_shipment_details',
    'order_details' : f'{bronze_smallpack_db}.smallpack_order_details',
    'shipment_references' : f'{bronze_smallpack_db}.smallpack_shipment_references',
    'shipment_contacts' : f'{bronze_smallpack_db}.smallpack_shipment_contacts',
    'shipment_sensor_details': f'{bronze_smallpack_db}.shipment_sensor_details',
    'smallpack_metadata_table':f'{bronze_smallpack_db}.smallpack_metadata_table', #c6.0
    'smallpack_data_stg_table':f'{bronze_smallpack_db}.smallpack_data_stg' #c6.0
}

# COMMAND ----------

# DBTITLE 1,Bronze_Coyote_Tables
#c4.0
bronze_coyote_tables ={
    'coyote_order_details' : f'{bronze_coyote_db}.coyote_order_details',
    'coyote_shipment_details' : f'{bronze_coyote_db}.coyote_shipment_details',
    'coyote_shipment_activities' : f'{bronze_coyote_db}.coyote_shipment_activities',
    'coyote_shipment_contacts' : f'{bronze_coyote_db}.coyote_shipment_contacts',
    'coyote_shipment_references' : f'{bronze_coyote_db}.coyote_shipment_references',
    'coyote_metadata_table' : f'{bronze_coyote_db}.coyote_metadata_table'
   }

# COMMAND ----------

# DBTITLE 1,Bronze_EC_Tables
splus_ec_tables={
     'master50_ent_orders'                             : f"{bronze_ec_db}.splus_ec_master50_ent_orders"
    ,'master50_ent_contact'                            : f"{bronze_ec_db}.splus_ec_master50_ent_contact"
    ,'master50_ent_location_code_type'                 : f"{bronze_ec_db}.splus_ec_master50_ENT_LOCATION_CODE_TYPE"
    ,'master50_ent_order_notes'                        : f"{bronze_ec_db}.splus_ec_master50_ENT_ORDER_NOTES"
    ,'master50_ent_route_segment'                      : f"{bronze_ec_db}.splus_ec_master50_ent_route_segment"
    ,'master50_ent_route_segment_location'             : f"{bronze_ec_db}.splus_ec_master50_ent_route_segment_location"
    ,'master50_ent_schedule'                           : f"{bronze_ec_db}.splus_ec_master50_ent_schedule"
    ,'master50_ent_reference_field'                    : f"{bronze_ec_db}.splus_ec_master50_ent_reference_field"
    ,'master50_ent_qc_note'                            : f"{bronze_ec_db}.splus_ec_master50_ent_qc_note"
    ,'master50_ent_qc_reason'                          : f"{bronze_ec_db}.splus_ec_master50_ent_qc_reason"
    ,'master50_ent_qc_reason_type'                     : f"{bronze_ec_db}.splus_ec_master50_ent_qc_reason_type"
    ,'master50_ent_qc_event_type'                      : f"{bronze_ec_db}.splus_ec_master50_ent_qc_event_type"
    ,'master50_ent_package'                            : f'{bronze_ec_db}.splus_ec_master50_ENT_PACKAGE'
    ,'master50_ent_package_shipping_bill'              : f"{bronze_ec_db}.splus_ec_master50_ent_package_shipping_bill"
    ,'master50_ent_vendor'                             : f"{bronze_ec_db}.splus_ec_master50_ent_vendor"
    ,'master50_ent_vendor_type'                        : f"{bronze_ec_db}.splus_ec_master50_ent_vendor_type"
    ,'master50_route_service_provider_service'         : f"{bronze_ec_db}.splus_ec_master50_route_service_provider_service"
    ,'master50_ent_vendor_service'                     : f"{bronze_ec_db}.splus_ec_master50_ent_vendor_service"
    ,'master50_ent_service'                            : f"{bronze_ec_db}.splus_ec_master50_ent_service"
    ,'master50_ent_account'                            : f"{bronze_ec_db}.splus_ec_master50_ent_account"
    ,'master50_ent_order_type'                         : f"{bronze_ec_db}.splus_ec_master50_ent_order_type"
    ,'master50_ent_order_state'                        : f"{bronze_ec_db}.splus_ec_master50_ent_order_state"
    ,'master50_ent_account_authorizer'                 : f"{bronze_ec_db}.splus_ec_master50_ent_account_authorizer"
    ,'master50_ent_flag_for_review_notes'              : f"{bronze_ec_db}.splus_ec_master50_ent_flag_for_review_notes"
     } 

# COMMAND ----------

# DBTITLE 1,Mercurygate-bronze tables
bronze_mercurygate_tables ={
'mercurygate_account_master'   :f"{bronze_mercurygate_db}.mercurygate_account_master"
,'mercurygate_carrier_master'   :f"{bronze_mercurygate_db}.mercurygate_carrier_master"
,'mercurygate_ftz_activity'     :f"{bronze_mercurygate_db}.mercurygate_ftz_activity"
,'mercurygate_location_master'  :f"{bronze_mercurygate_db}.mercurygate_location_master"
,'mercurygate_mg_tms_load_carrier_inv_activities'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_carrier_inv_activities"
,'mercurygate_mg_tms_load_carrier_inv_charges'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_carrier_inv_charges"
,'mercurygate_mg_tms_load_carrier_inv_details'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_carrier_inv_details"
,'mercurygate_mg_tms_load_carrier_rates'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_carrier_rates"
,'mercurygate_mg_tms_load_carrier_rates_charges'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_carrier_rates_charges"
,'mercurygate_mg_tms_load_customer_rates'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_customer_rates"
,'mercurygate_mg_tms_load_customer_rates_charges'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_customer_rates_charges"
,'mercurygate_mg_tms_load_documents'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_documents"
,'mercurygate_mg_tms_load_ship_unit_details'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_ship_unit_details"
,'mercurygate_mg_tms_load_transport_activities'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_activities"
,'mercurygate_mg_tms_load_transport_callcheck_details'  :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_callcheck_details"
,'mercurygate_mg_tms_load_transport_carriers'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_carriers"
,'mercurygate_mg_tms_load_transport_details'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_details"
,'mercurygate_mg_tms_load_transport_plan'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_plan"
,'mercurygate_mg_tms_load_transport_references'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_references"
,'mercurygate_mg_tms_load_transport_shipunit_refs'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_shipunit_refs"
,'mercurygate_mg_tms_load_transport_track_details'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_load_transport_track_details"
,'mercurygate_mg_tms_shipment_activities'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_activities"
,'mercurygate_mg_tms_shipment_cust_inv_activities'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_cust_inv_activities"
,'mercurygate_mg_tms_shipment_cust_inv_charges'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_cust_inv_charges"
,'mercurygate_mg_tms_shipment_cust_inv_details'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_cust_inv_details"
,'mercurygate_mg_tms_shipment_details'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_details"
,'mercurygate_mg_tms_shipment_item_details'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_item_details"
,'mercurygate_mg_tms_shipment_item_refs'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_item_refs"
,'mercurygate_mg_tms_shipment_onasset'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_onasset"
,'mercurygate_mg_tms_shipment_refs'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_shipment_refs"
,'mercurygate_mg_tms_so_load_customer_rates'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_so_load_customer_rates"
,'mercurygate_mg_tms_so_load_customer_rates_charges'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_so_load_customer_rates_charges"
,'mercurygate_mg_tms_so_shipment_details'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_so_shipment_details"
,'mercurygate_mg_tms_so_shipment_refs'   :f"{bronze_mercurygate_db}.mercurygate_mg_tms_so_shipment_refs"
,'mercurygate_shipment_device_details'   :f"{bronze_mercurygate_db}.mercurygate_shipment_device_details"
,'mercurygate_stg_mg_tms_load_carrier_rates_charges'   :f"{bronze_mercurygate_db}.mercurygate_stg_mg_tms_load_carrier_rates_charges" # DLT CHNAGE MG
,'mercurygate_stg_mg_tms_load_customer_rates_charges'   :f"{bronze_mercurygate_db}.mercurygate_stg_mg_tms_load_customer_rates_charges" # DLT CHNAGE MG
,'mercurygate_stg_mg_tms_load_transport_references'   :f"{bronze_mercurygate_db}.mercurygate_stg_mg_tms_load_transport_references" # DLT CHNAGE MG
,'mercurygate_stg_mg_tms_load_transport_shipunit_refs'   :f"{bronze_mercurygate_db}.mercurygate_stg_mg_tms_load_transport_shipunit_refs" # DLT CHNAGE MG
,'mercurygate_stg_mg_tms_shipment_item_details'   :f"{bronze_mercurygate_db}.mercurygate_stg_mg_tms_shipment_item_details" # DLT CHNAGE MG
,'mercurygate_stg_mg_tms_shipment_item_refs'   :f"{bronze_mercurygate_db}.mercurygate_stg_mg_tms_shipment_item_refs" # DLT CHNAGE MG
,'mercurygate_stg_mg_tms_shipment_refs'   :f"{bronze_mercurygate_db}.mercurygate_stg_mg_tms_shipment_refs" # DLT CHNAGE MG
,'mercurygate_stg_mg_tms_load_ship_unit_details'   :f"{bronze_mercurygate_db}.mercurygate_stg_mg_tms_load_ship_unit_details" # DLT CHNAGE MG
}

# COMMAND ----------

# DBTITLE 1,Bronze_MailInnovations_Tables
bronze_mailinnovations_tables ={
    'mailinnovations_order_details' : f'{bronze_mailinnovations_db}.mailinnovations_order_details',
    'mailinnovations_shipment_details' : f'{bronze_mailinnovations_db}.mailinnovations_shipment_details',
    'mailinnovations_shipment_activities' : f'{bronze_mailinnovations_db}.mailinnovations_shipment_activities',
    'mailinnovations_shipment_contacts' : f'{bronze_mailinnovations_db}.mailinnovations_shipment_contacts',
    'mailinnovations_shipment_references' : f'{bronze_mailinnovations_db}.mailinnovations_shipment_references',
    'mailinnovations_pic_trk_v3' : f'{bronze_mailinnovations_db}.mailinnovations_pic_trk_v3',
    'mailinnovations_metadata_table' : f'{bronze_mailinnovations_db}.mailinnovations_metadata_table'
   }

# COMMAND ----------

# DBTITLE 1,GWS_HC-bronze tables
gwshc_tables = {
    'GWSHC_CARR_HDR' : f'{bronze_gwshc_db}.GWSHC_CARR_HDR',
    'GWSHC_SHIP_VIA' : f'{bronze_gwshc_db}.GWSHC_SHIP_VIA',
    'GWSHC_CD_MASTER' : f'{bronze_gwshc_db}.GWSHC_CD_MASTER',
    'GWSHC_WCD_MASTER' : f'{bronze_gwshc_db}.GWSHC_WCD_MASTER',
    'GWSHC_ADDRESS' : f'{bronze_gwshc_db}.GWSHC_ADDRESS',
    'GWSHC_WHSE_MASTER' : f'{bronze_gwshc_db}.GWSHC_WHSE_MASTER',
    'GWSHC_PKT_HDR' : f'{bronze_gwshc_db}.GWSHC_PKT_HDR',
    'GWSHC_ITEM_MASTER' : f'{bronze_gwshc_db}.GWSHC_ITEM_MASTER',
    'GWSHC_ASN_HDR' : f'{bronze_gwshc_db}.GWSHC_ASN_HDR',
    'GWSHC_ASN_DTL': f'{bronze_gwshc_db}.GWSHC_ASN_DTL',
    'GWSHC_CARTON_HDR': f'{bronze_gwshc_db}.GWSHC_CARTON_HDR',
    'GWSHC_PIX_TRAN':f'{bronze_gwshc_db}.GWSHC_PIX_TRAN',
    'GWSHC_PKT_INSTR': f'{bronze_gwshc_db}.GWSHC_PKT_INSTR',
    'GWSHC_PKT_DTL': f'{bronze_gwshc_db}.GWSHC_PKT_DTL',
    'GWSHC_PKT_HDR_INTRNL': f'{bronze_gwshc_db}.GWSHC_PKT_HDR_INTRNL',
    'GWSHC_ITEM_WHSE_MASTER': f'{bronze_gwshc_db}.GWSHC_ITEM_WHSE_MASTER',
    'GWSHC_SYS_CODE': f'{bronze_gwshc_db}.GWSHC_SYS_CODE',
    'GWSHC_BATCH_MASTER': f'{bronze_gwshc_db}.GWSHC_BATCH_MASTER',
    'GWSHC_SRL_NBR_TRACK': f'{bronze_gwshc_db}.GWSHC_SRL_NBR_TRACK',
    'GWSHC_USER_PROFILE': f'{bronze_gwshc_db}.GWSHC_USER_PROFILE',
    'GWSHC_CD_SYS_CODE' : f'{bronze_gwshc_db}.GWSHC_CD_SYS_CODE',
    'GWSHC_CASE_HDR': f'{bronze_gwshc_db}.GWSHC_CASE_HDR',
    'GWSHC_CARTON_DTL': f'{bronze_gwshc_db}.GWSHC_CARTON_DTL',
    'GWSHC_OUTPT_PKT_HDR':f'{bronze_gwshc_db}.GWSHC_OUTPT_PKT_HDR',
    'GWSHC_CASE_DTL': f'{bronze_gwshc_db}.GWSHC_CASE_DTL',
    'GWSHC_INVN_NEED_TYPE': f'{bronze_gwshc_db}.GWSHC_INVN_NEED_TYPE',
    'GWSHC_TRANS_INVN': f'{bronze_gwshc_db}.GWSHC_TRANS_INVN',
    'GWSHC_PICK_LOCN_DTL': f'{bronze_gwshc_db}.GWSHC_PICK_LOCN_DTL',
    'GWSHC_LOCN_HDR': f'{bronze_gwshc_db}.GWSHC_LOCN_HDR',
    'GWSHC_TASK_DTL': f'{bronze_gwshc_db}.GWSHC_TASK_DTL',
    'GWSHC_CASE_LOCK': f'{bronze_gwshc_db}.GWSHC_CASE_LOCK',
    'GWSHC_ALLOC_INVN_DTL': f'{bronze_gwshc_db}.GWSHC_ALLOC_INVN_DTL',
    'GWSHC_TASK_HDR': f'{bronze_gwshc_db}.GWSHC_TASK_HDR'
    }

# COMMAND ----------

# DBTITLE 1,Helix-bronze tables
helix_tables ={
         'helix_CARRIER' : f'{bronze_helix_db}.helix_CARRIER'
        ,'helix_CARR_DELIVERY' : f'{bronze_helix_db}.helix_CARR_DELIVERY'
        ,'helix_COMPANY' : f'{bronze_helix_db}.helix_COMPANY'
        ,'helix_ADDRESS' : f'{bronze_helix_db}.helix_ADDRESS'
        ,'helix_SKU_PROFILE' : f'{bronze_helix_db}.helix_SKU_PROFILE'
        ,'helix_WHSE_BLDG' : f'{bronze_helix_db}.helix_WHSE_BLDG'
        ,'helix_RCV_PO_ASN_DTL' : f'{bronze_helix_db}.helix_RCV_PO_ASN_DTL'
        ,'helix_PCN_DTL' : f'{bronze_helix_db}.helix_PCN_DTL'
        ,'helix_PCN_HDR' : f'{bronze_helix_db}.helix_PCN_HDR'
        ,'helix_ORDER_GROUP_HDR' : f'{bronze_helix_db}.helix_ORDER_GROUP_HDR'
        ,'helix_SPN_HDR' : f'{bronze_helix_db}.helix_SPN_HDR'
        ,'helix_LOCATION_INFO' : f'{bronze_helix_db}.helix_LOCATION_INFO'
        ,'helix_CCNT_GEN' : f'{bronze_helix_db}.helix_CCNT_GEN'
        ,'helix_CCNT_SCHEDULE' : f'{bronze_helix_db}.helix_CCNT_SCHEDULE'
        ,'helix_CCNT_VERIFY' : f'{bronze_helix_db}.helix_CCNT_VERIFY'
        ,'helix_RCV_HDR' : f'{bronze_helix_db}.helix_RCV_HDR'
        ,'helix_RCV_DTL' : f'{bronze_helix_db}.helix_RCV_DTL'
        ,'helix_PALLET_DTL' : f'{bronze_helix_db}.helix_PALLET_DTL'
        ,'helix_PALLET_HDR' : f'{bronze_helix_db}.helix_PALLET_HDR'
        ,'helix_LOC_PAL' : f'{bronze_helix_db}.helix_LOC_PAL'
        ,'helix_INV_TRANSACTION' : f'{bronze_helix_db}.helix_INV_TRANSACTION'
        ,'helix_TRANS_CD_GL' : f'{bronze_helix_db}.helix_TRANS_CD_GL'
        ,'helix_REPLENISHMENT_REQUEST' : f'{bronze_helix_db}.helix_REPLENISHMENT_REQUEST'
        ,'helix_REPLENISHMENT_REQUEST_DTL' : f'{bronze_helix_db}.helix_REPLENISHMENT_REQUEST_DTL'
        ,'helix_ORDER_SUB_TYPE_INFO' : f'{bronze_helix_db}.helix_ORDER_SUB_TYPE_INFO'
        ,'helix_COMPANY_BLDG_MAP' : f'{bronze_helix_db}.helix_COMPANY_BLDG_MAP'
        ,'helix_ORDER_DETAIL' : f'{bronze_helix_db}.helix_ORDER_DETAIL'
        ,'helix_ORDER_HEADER' : f'{bronze_helix_db}.helix_ORDER_HEADER'
        ,'helix_PCN_ORDER_MAP' : f'{bronze_helix_db}.helix_PCN_ORDER_MAP'
        ,'helix_PCN_SRLNO_DTL' : f'{bronze_helix_db}.helix_PCN_SRLNO_DTL'
        ,'helix_SKU_GROUPS' : f'{bronze_helix_db}.helix_SKU_GROUPS'
        ,'helix_PALLET_XFER_LOG' : f'{bronze_helix_db}.helix_PALLET_XFER_LOG'
        ,'helix_REPLENISHMENT_PARAM' : f'{bronze_helix_db}.helix_REPLENISHMENT_PARAM'
        ,'helix_TRUCK_ORDER_GROUP_MAP' : f'{bronze_helix_db}.helix_TRUCK_ORDER_GROUP_MAP'
        ,'helix_TASK_MGR_HDR' : f'{bronze_helix_db}.helix_TASK_MGR_HDR'
        ,'helix_TASK_MGR_DTL' : f'{bronze_helix_db}.helix_TASK_MGR_DTL'
        ,'helix_WORK_GROUP' : f'{bronze_helix_db}.helix_WORK_GROUP'
        ,'helix_WAVE_LAUNCH_INSTANCE' : f'{bronze_helix_db}.helix_WAVE_LAUNCH_INSTANCE'
        ,'helix_WORK_GROUP2_HDR' : f'{bronze_helix_db}.helix_WORK_GROUP2_HDR'
        ,'helix_WORK_GROUP2_DTL' : f'{bronze_helix_db}.helix_WORK_GROUP2_DTL'
        ,'helix_SHIPPER_HEADER' : f'{bronze_helix_db}.helix_SHIPPER_HEADER'
        ,'helix_ORDER_STATUS_HISTORY' : f'{bronze_helix_db}.helix_ORDER_STATUS_HISTORY'
        ,'helix_PALLET_HOLD_DTL' : f'{bronze_helix_db}.helix_PALLET_HOLD_DTL'
        ,'helix_SKU_GROUP_INV' : f'{bronze_helix_db}.helix_SKU_GROUP_INV'
        ,'helix_BOL_DTL' : f'{bronze_helix_db}.helix_BOL_DTL'
        ,'helix_BOL_HDR' : f'{bronze_helix_db}.helix_BOL_HDR'
        ,'helix_BOL_ORDER' : f'{bronze_helix_db}.helix_BOL_ORDER'
        ,'helix_CARTON_SRLNO' : f'{bronze_helix_db}.helix_CARTON_SRLNO'
        ,'helix_CODES_DTL' : f'{bronze_helix_db}.helix_CODES_DTL'
        ,'helix_CODES_DTL_MASTER' : f'{bronze_helix_db}.helix_CODES_DTL_MASTER'
        ,'helix_COMMENTS' : f'{bronze_helix_db}.helix_COMMENTS'
        ,'helix_CUSTOM_CODES_DTL_MASTER' : f'{bronze_helix_db}.helix_CUSTOM_CODES_DTL_MASTER'
        ,'helix_CUSTOMER' : f'{bronze_helix_db}.helix_CUSTOMER'
        ,'helix_DISPOSITION_SETUP' : f'{bronze_helix_db}.helix_DISPOSITION_SETUP'
        ,'helix_HOLD_RELEASE_CODES' : f'{bronze_helix_db}.helix_HOLD_RELEASE_CODES'
        ,'helix_HOLD_RELEASE_USER_GRP_MAP' : f'{bronze_helix_db}.helix_HOLD_RELEASE_USER_GRP_MAP'
        ,'helix_ORDER_GROUP_DTL' : f'{bronze_helix_db}.helix_ORDER_GROUP_DTL'
        ,'helix_ORDER_HEADER_ADDITIONAL' : f'{bronze_helix_db}.helix_ORDER_HEADER_ADDITIONAL'
        ,'helix_PALLET_HOLD_RELEASE_LOG' : f'{bronze_helix_db}.helix_PALLET_HOLD_RELEASE_LOG'
        ,'helix_PALLET_SRL_NO_DTL' : f'{bronze_helix_db}.helix_PALLET_SRL_NO_DTL'
        ,'helix_RCV_PO_DTL' : f'{bronze_helix_db}.helix_RCV_PO_DTL'
        ,'helix_RCV_RMA_DTL' : f'{bronze_helix_db}.helix_RCV_RMA_DTL'
        ,'helix_RMA_REQUEST_DTL' : f'{bronze_helix_db}.helix_RMA_REQUEST_DTL'
        ,'helix_RMA_REQUEST_HDR' : f'{bronze_helix_db}.helix_RMA_REQUEST_HDR'
        ,'helix_SHIPPER_DETAIL' : f'{bronze_helix_db}.helix_SHIPPER_DETAIL'
        ,'helix_SKU_LOT_INFO' : f'{bronze_helix_db}.helix_SKU_LOT_INFO'
        ,'helix_SKU_PROFILE_ADDITIONAL' : f'{bronze_helix_db}.helix_SKU_PROFILE_ADDITIONAL'
        ,'helix_SKU_UPC_MAP' : f'{bronze_helix_db}.helix_SKU_UPC_MAP'
        ,'helix_SRLNO_MASTER' : f'{bronze_helix_db}.helix_SRLNO_MASTER'
        ,'helix_STAGE_LANE' : f'{bronze_helix_db}.helix_STAGE_LANE'
        ,'helix_STATE_CODES' : f'{bronze_helix_db}.helix_STATE_CODES'
        ,'helix_SUPPLIER' : f'{bronze_helix_db}.helix_SUPPLIER'
        ,'helix_TASK_MGR_HDR' : f'{bronze_helix_db}.helix_TASK_MGR_HDR'
        ,'helix_TASK_TYPE' : f'{bronze_helix_db}.helix_TASK_TYPE'
        ,'helix_TRANS_CODES' : f'{bronze_helix_db}.helix_TRANS_CODES'
        ,'helix_TRANSPORTER_INFO' : f'{bronze_helix_db}.helix_TRANSPORTER_INFO'
        ,'helix_TRUCK_HDR' : f'{bronze_helix_db}.helix_TRUCK_HDR'
        ,'helix_UNIT_SRLNO' : f'{bronze_helix_db}.helix_UNIT_SRLNO'
        ,'helix_UOM_PROFILE' : f'{bronze_helix_db}.helix_UOM_PROFILE'
        ,'helix_USER_GROUP' : f'{bronze_helix_db}.helix_USER_GROUP'
        ,'helix_USER_GROUP_ACCESS' : f'{bronze_helix_db}.helix_USER_GROUP_ACCESS'
        ,'helix_USER_PROFILE' : f'{bronze_helix_db}.helix_USER_PROFILE'
        ,'helix_USER_USER_GROUP_MAP' : f'{bronze_helix_db}.helix_USER_USER_GROUP_MAP'
        ,'helix_USERGROUP_TRANS' : f'{bronze_helix_db}.helix_USERGROUP_TRANS'
        ,'helix_VENDOR_ASN_DTL' : f'{bronze_helix_db}.helix_VENDOR_ASN_DTL'
        ,'helix_VENDOR_ASN_HDR' : f'{bronze_helix_db}.helix_VENDOR_ASN_HDR'
        ,'helix_WAREHOUSE' : f'{bronze_helix_db}.helix_WAREHOUSE'
        ,'helix_WHSE_ZONE' : f'{bronze_helix_db}.helix_WHSE_ZONE'
        ,'helix_WHSE_ZONE_GROUP' : f'{bronze_helix_db}.helix_WHSE_ZONE_GROUP'
        ,'helix_WHSE_ZONE_TYPE' : f'{bronze_helix_db}.helix_WHSE_ZONE_TYPE'
        ,'helix_WHSE_ZONE_TYPE_MAP' : f'{bronze_helix_db}.helix_WHSE_ZONE_TYPE_MAP'
        ,'helix_ZONE_LOC_MAP' : f'{bronze_helix_db}.ZONE_LOC_MAP'
}

# COMMAND ----------

# DBTITLE 1,fms - bronze tables #ch1.0
bronze_fms_tables ={
         'fms_shipment_details' : f'{bronze_fms_db}.fms_shipment_details'
        ,'fms_milestone_details' : f'{bronze_fms_db}.fms_milestone_details'
        ,'fms_exception_details' : f'{bronze_fms_db}.fms_exception_details'
        ,'fms_temperature_details' : f'{bronze_fms_db}.fms_temperature_details'
}

# COMMAND ----------

# DBTITLE 1,GWS-NHC bronze tables
#c15.0
gwsnhc_tables = {
    'GWSNHC_ADDRESS' : f'{bronze_gwsnhc_db}.GWSNHC_ADDRESS',
    'GWSNHC_ALLOC_INVN_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_ALLOC_INVN_DTL',
    'GWSNHC_ASN_CMNT' : f'{bronze_gwsnhc_db}.GWSNHC_ASN_CMNT',
    'GWSNHC_ASN_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_ASN_DTL',
    'GWSNHC_ASN_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_ASN_HDR',
    'GWSNHC_BATCH_MASTER' : f'{bronze_gwsnhc_db}.GWSNHC_BATCH_MASTER',
    'GWSNHC_BOM_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_BOM_DTL',
    'GWSNHC_BOM_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_BOM_HDR',
    'GWSNHC_CARR_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_CARR_HDR',
    'GWSNHC_CARTON_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_CARTON_DTL',
    'GWSNHC_CARTON_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_CARTON_HDR',
    'GWSNHC_CASE_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_CASE_DTL',
    'GWSNHC_CASE_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_CASE_HDR',
    'GWSNHC_CASE_LOCK' : f'{bronze_gwsnhc_db}.GWSNHC_CASE_LOCK',
    'GWSNHC_CD_MASTER' : f'{bronze_gwsnhc_db}.GWSNHC_CD_MASTER',
    'GWSNHC_CD_SYS_CODE' : f'{bronze_gwsnhc_db}.GWSNHC_CD_SYS_CODE',
    'GWSNHC_CLS_TIMEZONE' : f'{bronze_gwsnhc_db}.GWSNHC_CLS_TIMEZONE',
    'GWSNHC_CNT_INVN_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_CNT_INVN_DTL',
    'GWSNHC_CNT_INVN_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_CNT_INVN_HDR',
    'GWSNHC_CNT_INVN_SRL_NBR' : f'{bronze_gwsnhc_db}.GWSNHC_CNT_INVN_SRL_NBR',
    'GWSNHC_CNTR_TYPE' : f'{bronze_gwsnhc_db}.GWSNHC_CNTR_TYPE',
    'GWSNHC_CYCLE_COUNT_HIST' : f'{bronze_gwsnhc_db}.GWSNHC_CYCLE_COUNT_HIST',
    'GWSNHC_FROZN_INVN_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_FROZN_INVN_DTL',
    'GWSNHC_FROZN_INVN_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_FROZN_INVN_HDR',
    'GWSNHC_FROZN_INVN_SRL_NBR' : f'{bronze_gwsnhc_db}.GWSNHC_FROZN_INVN_SRL_NBR',
    'GWSNHC_INVN_NEED_TYPE' : f'{bronze_gwsnhc_db}.GWSNHC_INVN_NEED_TYPE',
    'GWSNHC_ITEM_CNTRY_CMMDTY_CODE' : f'{bronze_gwsnhc_db}.GWSNHC_ITEM_CNTRY_CMMDTY_CODE',
    'GWSNHC_ITEM_MASTER' : f'{bronze_gwsnhc_db}.GWSNHC_ITEM_MASTER',
    'GWSNHC_ITEM_WHSE_MASTER' : f'{bronze_gwsnhc_db}.GWSNHC_ITEM_WHSE_MASTER',
    'GWSNHC_LOCN_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_LOCN_HDR',
    'GWSNHC_OUTPT_CARTON_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_OUTPT_CARTON_DTL',
    'GWSNHC_OUTPT_CARTON_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_OUTPT_CARTON_HDR',
    'GWSNHC_OUTPT_CARTON_SRL_NBR' : f'{bronze_gwsnhc_db}.GWSNHC_OUTPT_CARTON_SRL_NBR',
    'GWSNHC_OUTPT_OUTBD_LOAD' : f'{bronze_gwsnhc_db}.GWSNHC_OUTPT_OUTBD_LOAD',
    'GWSNHC_OUTPT_OUTBD_STOP' : f'{bronze_gwsnhc_db}.GWSNHC_OUTPT_OUTBD_STOP',
    'GWSNHC_OUTPT_PKT_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_OUTPT_PKT_DTL',
    'GWSNHC_OUTPT_PKT_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_OUTPT_PKT_HDR',
    'GWSNHC_PHYS_INVN_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_PHYS_INVN_HDR',
    'GWSNHC_PICK_LOCN_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_PICK_LOCN_DTL',
    'GWSNHC_PIX_TRAN' : f'{bronze_gwsnhc_db}.GWSNHC_PIX_TRAN',
    'GWSNHC_PIX_TRAN_CODE' : f'{bronze_gwsnhc_db}.GWSNHC_PIX_TRAN_CODE',
    'GWSNHC_PKT_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_PKT_DTL',
    'GWSNHC_PKT_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_PKT_HDR',
    'GWSNHC_PKT_HDR_INTRNL' : f'{bronze_gwsnhc_db}.GWSNHC_PKT_HDR_INTRNL',
    'GWSNHC_PKT_INSTR' : f'{bronze_gwsnhc_db}.GWSNHC_PKT_INSTR',
    'GWSNHC_PLT_MASTER' : f'{bronze_gwsnhc_db}.GWSNHC_PLT_MASTER',
    'GWSNHC_PO_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_PO_DTL',
    'GWSNHC_PO_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_PO_HDR',
    'GWSNHC_PROD_TRKG_TRAN' : f'{bronze_gwsnhc_db}.GWSNHC_PROD_TRKG_TRAN',
    'GWSNHC_RPT_REQST_Q' : f'{bronze_gwsnhc_db}.GWSNHC_RPT_REQST_Q',
    'GWSNHC_RPT_REQST_Q_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_RPT_REQST_Q_DTL',
    'GWSNHC_SHIP_VIA' : f'{bronze_gwsnhc_db}.GWSNHC_SHIP_VIA',
    'GWSNHC_SRL_NBR_TRACK' : f'{bronze_gwsnhc_db}.GWSNHC_SRL_NBR_TRACK',
    'GWSNHC_SYS_CODE' : f'{bronze_gwsnhc_db}.GWSNHC_SYS_CODE',
    'GWSNHC_SYS_CODE_PARM' : f'{bronze_gwsnhc_db}.GWSNHC_SYS_CODE_PARM',
    'GWSNHC_SYS_CODE_TYPE' : f'{bronze_gwsnhc_db}.GWSNHC_SYS_CODE_TYPE',
    'GWSNHC_TASK_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_TASK_DTL',
    'GWSNHC_TASK_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_TASK_HDR',
    'GWSNHC_TASK_PARM' : f'{bronze_gwsnhc_db}.GWSNHC_TASK_PARM',
    'GWSNHC_TASK_RULE_PARM' : f'{bronze_gwsnhc_db}.GWSNHC_TASK_RULE_PARM',
    'GWSNHC_TRANS_INVN' : f'{bronze_gwsnhc_db}.GWSNHC_TRANS_INVN',
    'GWSNHC_USER_INT_MASTER' : f'{bronze_gwsnhc_db}.GWSNHC_USER_INT_MASTER',
    'GWSNHC_USER_PROFILE' : f'{bronze_gwsnhc_db}.GWSNHC_USER_PROFILE',
    'GWSNHC_VENDOR_MASTER' : f'{bronze_gwsnhc_db}.GWSNHC_VENDOR_MASTER',
    'GWSNHC_WAVE_PARM' : f'{bronze_gwsnhc_db}.GWSNHC_WAVE_PARM',
    'GWSNHC_WAVE_PROC_TYPE' : f'{bronze_gwsnhc_db}.GWSNHC_WAVE_PROC_TYPE',
    'GWSNHC_WAVE_RULE_PARM' : f'{bronze_gwsnhc_db}.GWSNHC_WAVE_RULE_PARM',
    'GWSNHC_WCD_MASTER' : f'{bronze_gwsnhc_db}.GWSNHC_WCD_MASTER',
    'GWSNHC_WHSE_MASTER' : f'{bronze_gwsnhc_db}.GWSNHC_WHSE_MASTER',
    'GWSNHC_WHSE_MASTER_DTL' : f'{bronze_gwsnhc_db}.GWSNHC_WHSE_MASTER_DTL',
    'GWSNHC_WHSE_SYS_CODE' : f'{bronze_gwsnhc_db}.GWSNHC_WHSE_SYS_CODE',
    'GWSNHC_RESV_LOCN_HDR' : f'{bronze_gwsnhc_db}.GWSNHC_RESV_LOCN_HDR',
    'GWSNHC_SEC_USER' : f'{bronze_gwsnhc_db}.GWSNHC_SEC_USER',
    'GWSNHC_UPS_SKU_INVN' : f'{bronze_gwsnhc_db}.GWSNHC_UPS_SKU_INVN',
    'GWSNHC_USER_WCD_ELGBLTY' : f'{bronze_gwsnhc_db}.GWSNHC_USER_WCD_ELGBLTY'
}

# COMMAND ----------

# DBTITLE 1,silver tables
silver_tables ={
       'dim_customer' : f'{silver_db}.dim_customer'
      ,'dim_warehouse': f'{silver_db}.dim_warehouse'
      ,'dim_item'     : f'{silver_db}.dim_item'
      ,'fact_order_reference'     : f'{silver_db}.fact_order_reference'
      ,'fact_inbound_line'        : f'{silver_db}.fact_inbound_line'
      ,'dim_carrier_los'        : f'{silver_db}.dim_carrier_los'
    ,'dim_geo_location'        : f'{silver_db}.dim_geo_location'
    ,'dim_service'        : f'{silver_db}.dim_service'
    ,'fact_order'        : f'{silver_db}.fact_order'
    ,'fact_order_line'        : f'{silver_db}.fact_order_line'
    ,'fact_order_line_details'        : f'{silver_db}.fact_order_line_details'
    ,'fact_shipment'        : f'{silver_db}.fact_shipment'
    ,'fact_transportation_exception'        : f'{silver_db}.fact_transportation_exception'
    ,'fact_transportation'        : f'{silver_db}.fact_transportation'
    ,'fact_milestone_activity'        : f'{silver_db}.fact_milestone_activity',
    'fact_inventory_snapshot'        : f'{silver_db}.fact_inventory_snapshot',
    'fact_transportation_references' : f'{silver_db}.fact_transportation_references',
    'fact_transportation_callcheck' : f'{silver_db}.fact_transportation_callcheck'
    ,'fact_shipment_document_details' : f'{silver_db}.fact_shipment_document_details' # Added for Mercurygate
    ,'fact_transport_details' : f'{silver_db}.fact_transport_details' # Added for Mercurygate
    ,'fact_transportation_rates_charges' : f'{silver_db}.fact_transportation_rates_charges' # Added for Mercurygate 
    ,'fact_carton' : f'{silver_db}.fact_carton'  #Added for sc360 access and governance
    ,'fact_asn' : f'{silver_db}.fact_asn'  #Added for sc360 access and governance
    ,'fact_inventory_replenishment' : f'{silver_db}.fact_inventory_replenishment'  #Added for sc360 access and governance
    ,'fact_order_type' : f'{silver_db}.fact_order_type'  #Added for sc360 access and governance
    ,'fact_receive_line' : f'{silver_db}.fact_receive_line'  #Added for sc360 access and governance
    ,'fact_return' : f'{silver_db}.fact_return'  #Added for sc360 access and governance
    ,'fact_cycle_count_scheduled' : f'{silver_db}.fact_cycle_count_scheduled'  #Added for sc360 access and governance
    ,'fact_cycle_count_verified' : f'{silver_db}.fact_cycle_count_verified'  #Added for sc360 access and governance
    ,'fact_replenishment' : f'{silver_db}.fact_replenishment'  #Added for sc360 access and governance
    ,'fact_task_mgr' : f'{silver_db}.fact_task_mgr'  #Added for sc360 access and governance
    ,'fact_wave' : f'{silver_db}.fact_wave'  #Added for sc360 access and governance
    ,'fact_inventory' : f'{silver_db}.fact_inventory'  #Added for sc360 access and governance
    ,'fact_cycle_count' : f'{silver_db}.fact_cycle_count'  #Added for sc360 access and governance
    ,'fact_inventory_adjustment' : f'{silver_db}.fact_inventory_adjustment'  #Added for sc360 access and governance
    ,'fact_putaway' : f'{silver_db}.fact_putaway'  #Added for sc360 access and governance
   }

# COMMAND ----------

# DBTITLE 1,gold tables
gold_table={
  'digital_summary_milestone_activity' : f'{gold_db}.digital_summary_milestone_activity'
 ,'digital_summary_orders' : f'{gold_db}.digital_summary_orders'
 ,'digital_summary_inventory' : f'{gold_db}.digital_summary_inventory'
 ,'wip_activity_agg' : f'{gold_db}.wip_activity_agg'
 ,'wip_activity_agg_in' : f'{gold_db}.wip_activity_agg_in' #Added for Softeon
 ,'digital_summary_order_lines' : f'{gold_db}.digital_summary_order_lines'
 ,'digital_summary_transportation_references' : f'{gold_db}.digital_summary_transportation_references' #Added for Mercurygate
 ,'digital_summary_transportation_rates_charges' : f'{gold_db}.digital_summary_transportation_rates_charges' #Added for Mercurygate
 ,'digital_summary_transportation_callcheck' : f'{gold_db}.digital_summary_transportation_callcheck' #Added for Mercurygate
 ,'digital_summary_transport_details' : f'{gold_db}.digital_summary_transport_details' #Added for Mercurygate
 ,'digital_shipment_document_details' : f'{gold_db}.digital_shipment_document_details' #Added for Mercurygate
 ,'digital_summary_agg' : f'{gold_db}.digital_summary_agg'
}

# COMMAND ----------

# DBTITLE 1,Emerson Bronze Tables
emerson_tables ={
                   'emerson_shipment_device_details': f'{bronze_db}.__apply_changes_storage_emerson_shipment_device_details'
                }

# COMMAND ----------

# DBTITLE 1,All source tables
source_tables={}
source_tables.update(master_tables)
source_tables.update(splus_tables)
source_tables.update(silver_tables)
source_tables.update(gold_table)
source_tables.update(splus_ec_tables)
source_tables.update(emerson_tables)
source_tables.update(bronze_smallpack_tables)
source_tables.update(bronze_mercurygate_tables) # Added for Mercurygate
source_tables.update(gwshc_tables)
source_tables.update(helix_tables)
source_tables.update(bronze_coyote_tables) #c4.0
source_tables.update(bronze_mailinnovations_tables) #UPSIT_MIv1.0
source_tables.update(bronze_fms_tables) #ch1.0
source_tables.update(gwsnhc_tables) #c15.0

# COMMAND ----------

# DBTITLE 1,Optimizetables for bronze layer
optimize_bronze = {
    "uspzn_address": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_address",
        "optimize": True,
        "optimize_columns": "ADDR_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,ADDR_ID"
    },
"uspzn_picking_log": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_batch_picking_log",
        "optimize": True,
        "optimize_columns": "PICK_LOG_SEQ_NO,WHSE_ID,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,PICK_LOG_SEQ_NO,WHSE_ID,BLDG_ID"
    },
"uspzn_carr_delivery": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_carr_delivery",
        "optimize": True,
        "optimize_columns": "WHSE_ID,CARR_CD,CARR_DELV_TYPE",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD,CARR_DELV_TYPE"
    },
"uspzn_storage_uspzn_ccnt_verify": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_ccnt_verify",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO,VERIFY_SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO,VERIFY_SEQ_NO"
    },
"uspzn_company": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_company",
        "optimize": True,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO"
    },
"uspzn_carrier": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_carrier",
        "optimize": True,
        "optimize_columns": "WHSE_ID,CARR_CD",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD"
    },	
"uspzn_order_detail": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_detail",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,ORD_NO,ORD_LINE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_LINE_NO,SKU"
    },
"uspzn_location_info": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_location_info",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,AISLE,ROW_ID,TIER",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,AISLE,ROW_ID,TIER"
    },
	"uspzn_loc_type_info": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_loc_type_info",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,LOC_GROUP,LOC_TYPE",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,LOC_GROUP,LOC_TYPE"
    },
	"uspzn_loc_pal": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_loc_pal",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,PALLET_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
	"uspzn_inv_transaction": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_inv_transaction",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,TRANS_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,TRANS_NO"
    },
	"uspzn_edi_receipt_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_edi_receipt_dtl",
        "optimize": True,
        "optimize_columns": "RECPT_BATCH_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RECPT_BATCH_NO,SEQ_NO"
    },
	"uspzn_company_bldg_map": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_company_bldg_map",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,BLDG_ID"
    },
	"uspzn_ccnt_gen": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_ccnt_gen",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO"
    },
	"uspzn_ccnt_schedule": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_ccnt_schedule",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,SCHEDULE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO"
    },
	"uspzn_order_status_history": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_status_history",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,ORD_NO,ORD_STATUS,ORD_SUB_STATUS,PROCESS_TSTAMP,CREATE_TSTAMP",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_STATUS,ORD_SUB_STATUS,PROCESS_TSTAMP,CREATE_TSTAMP"
    },
	"uspzn_order_release_instance": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_release_instance",
        "optimize": True,
        "optimize_columns": "INSTANCE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
	"uspzn_order_header": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_header",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,ORD_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_SUBTYPE,ORD_GROUP_NO,WHSE_ID,BLDG_ID"
    },
	"uspzn_order_group_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_group_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,ORD_GROUP_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ORD_GROUP_NO,COMPANY_NO,BLDG_ID,CLOSE_TSTAMP"
    },
"uspzn_uspzn_pallet_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pallet_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PALLET_ID,SKU,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PALLET_ID,SKU,BLDG_ID"
    },


"uspzn_order_sub_type_info": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_sub_type_info",
        "optimize": True,
        "optimize_columns": "REF_KEY1,REF_KEY2,REF_KEY3,ORD_SUB_TYPE",
        "optimize_file_size": 134217728,
        "analyze": True, 
        "analyze_column": "dl_update_timestamp,REF_KEY1,REF_KEY2,REF_KEY3,ORD_SUB_TYPE,COMPANY_NO,ORD_SUB_TYPE_DESC"
    },
"uspzn_pallet_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pallet_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,PALLET_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
"uspzn_pallet_hold_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pallet_hold_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,PALLET_ID,SKU,HOLD_REASON_CD",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID,SKU,HOLD_REASON_CD"
    },
"uspzn_pcn_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pcn_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO"
    },
"uspzn_pcn_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pcn_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO"
    },
"uspzn_pcn_order_map": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pcn_order_map",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO,SEQ_NO,COMPANY_NO,ORD_NO,ORD_LINE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO,COMPANY_NO,ORD_NO,ORD_LINE_NO"
    },
"uspzn_pcn_srlno_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pcn_srlno_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO,PCN_SEQ_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,PCN_SEQ_NO,SEQ_NO"
    }	,
"uspzn_rcv_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_rcv_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,RECEIPT_NO,PALLET_ID,SKU",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PALLET_ID,SKU"
    }	,
"uspzn_po_header": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_po_header",
        "optimize": True,
        "optimize_columns": "WHSE_ID,SUPPLIER_ID,PO_NO,ISSUE_NO,BLDG_ID,COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SUPPLIER_ID,PO_NO,ISSUE_NO,BLDG_ID,COMPANY_NO"
    }	,
"uspzn_zone_grp_map": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pick_route_zone_grp_map",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP2_TYPE,PICK_TYPE,ZONE_TYPE,SEQ_NO,COMPANY_NO,SKU,SKU_GRP,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2_TYPE,PICK_TYPE,ZONE_TYPE,SEQ_NO,COMPANY_NO,SKU,SKU_GRP,BLDG_ID"
    }	,
"uspzn_rcv_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_rcv_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,RECEIPT_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO"
    },
"uspzn_po_asn_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_rcv_po_asn_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,RECEIPT_NO,PO_NO,SUPPLIER_ID,ISSUE_NO,PO_LINE_NO,PALLET_ID,BLDG_ID,SHIPMENT_REF_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PO_NO,SUPPLIER_ID,ISSUE_NO,PO_LINE_NO,PALLET_ID,BLDG_ID,SHIPMENT_REF_NO,SEQ_NO"
    },
"uspzn_uspzn_replenishment_param": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_replenishment_param",
        "optimize": True,
        "optimize_columns": "RPL_REF_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REF_ID"
    },
"uspzn_replenishment_request": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_replenishment_request",
        "optimize": True,
        "optimize_columns": "RPL_REQ_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID"
    },
"uspzn_replenishment_request_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_replenishment_request_dtl",
        "optimize": True,
        "optimize_columns": "RPL_REQ_ID,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID,SEQ_NO"
    },
"uspzn_shipper_header": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_shipper_header",
        "optimize": True,
        "optimize_columns": "WHSE_ID,SHIPPER_TYPE,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SHIPPER_TYPE,BLDG_ID"
    },
"uspzn_sku_group_inv": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_sku_group_inv",
        "optimize": True,
        "optimize_columns": "WHSE_ID,ACCT_COMPANY_NO,LOC_INV_GRP2,SKU,REF_VALUE1,REF_VALUE2,REF_VALUE3",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ACCT_COMPANY_NO,LOC_INV_GRP2,SKU,REF_VALUE1,REF_VALUE2,REF_VALUE3"
    },
"uspzn_sku_groups": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_sku_groups",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,SKU_GRP_TYPE,SKU_GRP_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,SKU_GRP_TYPE,SKU_GRP_ID"
    },
"uspzn_sku_profile": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_sku_profile",
        "optimize": True,
        "optimize_columns": "SKU,COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SKU,COMPANY_NO"
    },
"uspzn_work_group2_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_work_group2_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP2",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2"
    },
"uspzn_group2_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_work_group2_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP2,WORK_LINE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2,WORK_LINE_NO"
    },
"uspzn_work_group": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_work_group",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP"
    },
"uspzn_spn_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_spn_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,SPN_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SPN_NO"
    },
"uspzn_task_mgr_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_task_mgr_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TASK_ID,TASK_DTL_SEQ",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID,TASK_DTL_SEQ"
    },
"uspzn_task_mgr_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_task_mgr_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TASK_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID"
    },
"uspzn_trans_cd_gl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_trans_cd_gl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TRANS_CD,COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRANS_CD,COMPANY_NO"
    },
"uspzn_order_group_map": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_truck_order_group_map",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TRUCK_REF_NO,ORD_GROUP_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRUCK_REF_NO,ORD_GROUP_NO"
    },
"uspzn_launch_instance": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_wave_launch_instance",
        "optimize": True,
        "optimize_columns": "INSTANCE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
"uspzn_whse_bldg": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_whse_bldg",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID"
    },
"uspzn2_address": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_address",
        "optimize": True,
        "optimize_columns": "ADDR_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,ADDR_ID"
    },
"uspzn2_batch_picking_log": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_batch_picking_log",
        "optimize": True,
        "optimize_columns": "PICK_LOG_SEQ_NO,WHSE_ID,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,PICK_LOG_SEQ_NO,WHSE_ID,BLDG_ID"
    },
"uspzn2_carr_delivery": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_carr_delivery",
        "optimize": True,
        "optimize_columns": "WHSE_ID,CARR_CD,CARR_DELV_TYPE",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD,CARR_DELV_TYPE"
    },
"uspzn2_carrier": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_carrier",
        "optimize": True,
        "optimize_columns": "WHSE_ID,CARR_CD",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD"
    },
"uspzn2_ccnt_gen": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_ccnt_gen",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO"
    },
"uspzn2_ccnt_schedule": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_ccnt_schedule",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,SCHEDULE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO"
    },
"uspzn2_ccnt_verify": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_ccnt_verify",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO,VERIFY_SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO,VERIFY_SEQ_NO"
    },
"uspzn2_company": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_company",
        "optimize": True,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO"
    },
"uspzn2_company_bldg_map": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_company_bldg_map",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,BLDG_ID"
    },
"uspzn2_edi_receipt_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_edi_receipt_dtl",
        "optimize": True,
        "optimize_columns": "RECPT_BATCH_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RECPT_BATCH_NO,SEQ_NO"
    },
"uspzn2_inv_transaction": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_inv_transaction",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,TRANS_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,TRANS_NO"
    },
"uspzn2_loc_pal": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_loc_pal",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,PALLET_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
"uspzn2_loc_type_info": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_loc_type_info",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,LOC_GROUP,LOC_TYPE",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,LOC_GROUP,LOC_TYPE"
    },
"uspzn2_location_info": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_location_info",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,AISLE,ROW_ID,TIER",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,AISLE,ROW_ID,TIER"
    },
"uspzn2_order_detail": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_detail",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,ORD_NO,ORD_LINE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_LINE_NO"
    },
"uspzn2_order_group_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_group_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,ORD_GROUP_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ORD_GROUP_NO"
    },
"uspzn2_order_header": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_header",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,ORD_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO"
    },
"uspzn2_order_release_instance": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_release_instance",
        "optimize": True,
        "optimize_columns": "INSTANCE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
"uspzn2_order_status_history": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_status_history",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,ORD_NO,ORD_STATUS,ORD_SUB_STATUS,PROCESS_TSTAMP,CREATE_TSTAMP",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_STATUS,ORD_SUB_STATUS,PROCESS_TSTAMP,CREATE_TSTAMP"
    },
"uspzn2_order_sub_type_info": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_sub_type_info",
        "optimize": True,
        "optimize_columns": "REF_KEY1,REF_KEY2,REF_KEY3,ORD_SUB_TYPE",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,REF_KEY1,REF_KEY2,REF_KEY3,ORD_SUB_TYPE"
    },
"uspzn2_pallet_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pallet_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PALLET_ID,SKU,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PALLET_ID,SKU,BLDG_ID"
    },
"uspzn2_pallet_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pallet_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,PALLET_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
"uspzn2_pallet_hold_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pallet_hold_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,PALLET_ID,SKU,HOLD_REASON_CD",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID,SKU,HOLD_REASON_CD"
    },
"uspzn2_pcn_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pcn_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO"
    },
"uspzn2_pcn_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pcn_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO"
    },
"uspzn2_pcn_order_map": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pcn_order_map",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO,SEQ_NO,COMPANY_NO,ORD_NO,ORD_LINE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO,COMPANY_NO,ORD_NO,ORD_LINE_NO"
    },
"uspzn2_pcn_srlno_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pcn_srlno_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO,PCN_SEQ_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,PCN_SEQ_NO,SEQ_NO"
    },
"uspzn2_pick_route_zone_grp_map": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pick_route_zone_grp_map",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP2_TYPE,PICK_TYPE,ZONE_TYPE,SEQ_NO,COMPANY_NO,SKU,SKU_GRP,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2_TYPE,PICK_TYPE,ZONE_TYPE,SEQ_NO,COMPANY_NO,SKU,SKU_GRP,BLDG_ID"
    },
"uspzn2_po_header": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_po_header",
        "optimize": True,
        "optimize_columns": "WHSE_ID,SUPPLIER_ID,PO_NO,ISSUE_NO,BLDG_ID,COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SUPPLIER_ID,PO_NO,ISSUE_NO,BLDG_ID,COMPANY_NO"
    },
"uspzn2_rcv_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_rcv_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,RECEIPT_NO,PALLET_ID,SKU",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PALLET_ID,SKU"
    },
"uspzn2_rcv_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_rcv_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,RECEIPT_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO"
    },
"uspzn2_rcv_po_asn_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_rcv_po_asn_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,RECEIPT_NO,PO_NO,SUPPLIER_ID,ISSUE_NO,PO_LINE_NO,PALLET_ID,BLDG_ID,SHIPMENT_REF_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PO_NO,SUPPLIER_ID,ISSUE_NO,PO_LINE_NO,PALLET_ID,BLDG_ID,SHIPMENT_REF_NO,SEQ_NO"
    },
"uspzn2_replenishment_param": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_replenishment_param",
        "optimize": True,
        "optimize_columns": "RPL_REF_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REF_ID"
    },
"uspzn2_replenishment_request": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_replenishment_request",
        "optimize": True,
        "optimize_columns": "RPL_REQ_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID"
    },
"uspzn2_replenishment_request_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_replenishment_request_dtl",
        "optimize": True,
        "optimize_columns": "RPL_REQ_ID,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID,SEQ_NO"
    },
"uspzn2_shipper_header": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_shipper_header",
        "optimize": True,
        "optimize_columns": "WHSE_ID,SHIPPER_TYPE,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SHIPPER_TYPE,BLDG_ID"
    },
"uspzn2_sku_group_inv": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_sku_group_inv",
        "optimize": True,
        "optimize_columns": "WHSE_ID,ACCT_COMPANY_NO,LOC_INV_GRP2,SKU,REF_VALUE1,REF_VALUE2,REF_VALUE3",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ACCT_COMPANY_NO,LOC_INV_GRP2,SKU,REF_VALUE1,REF_VALUE2,REF_VALUE3"
    },
"uspzn2_sku_groups": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_sku_groups",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,SKU_GRP_TYPE,SKU_GRP_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,SKU_GRP_TYPE,SKU_GRP_ID"
    },
"uspzn2_sku_profile": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_sku_profile",
        "optimize": True,
        "optimize_columns": "SKU,COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SKU,COMPANY_NO"
    },
"uspzn2_spn_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_spn_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,SPN_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SPN_NO"
    },
"uspzn2_task_mgr_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_task_mgr_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TASK_ID,TASK_DTL_SEQ",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID,TASK_DTL_SEQ"
    },
"uspzn2_task_mgr_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_task_mgr_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TASK_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID"
    },
"uspzn2_trans_cd_gl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_trans_cd_gl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TRANS_CD,COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRANS_CD,COMPANY_NO"
    },
"uspzn2_truck_order_group_map": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_truck_order_group_map",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TRUCK_REF_NO,ORD_GROUP_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRUCK_REF_NO,ORD_GROUP_NO"
    },
"uspzn2_wave_launch_instance": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_wave_launch_instance",
        "optimize": True,
        "optimize_columns": "INSTANCE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
"uspzn2_whse_bldg": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_whse_bldg",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID"
    },
"uspzn2_work_group": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_work_group",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP"
    },
"uspzn2_work_group2_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_work_group2_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP2,WORK_LINE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2,WORK_LINE_NO"
    },
"uspzn2_work_group2_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_work_group2_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP2",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2"
    },
    "uspzn3_address": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_address",
        "optimize": True,
        "optimize_columns": "ADDR_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,ADDR_ID"
    },
"uspzn3_batch_picking_log": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_batch_picking_log",
        "optimize": True,
        "optimize_columns": "PICK_LOG_SEQ_NO,WHSE_ID,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,PICK_LOG_SEQ_NO,WHSE_ID,BLDG_ID"
    },
"uspzn3_carr_delivery": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_carr_delivery",
        "optimize": True,
        "optimize_columns": "WHSE_ID,CARR_CD,CARR_DELV_TYPE",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD,CARR_DELV_TYPE"
    },
"uspzn3_carrier": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_carrier",
        "optimize": True,
        "optimize_columns": "WHSE_ID,CARR_CD",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD"
    },
"uspzn3_ccnt_gen": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_ccnt_gen",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO"
    },
"uspzn3_ccnt_schedule": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_ccnt_schedule",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,SCHEDULE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO"
    },
"uspzn3_ccnt_verify": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_ccnt_verify",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO,VERIFY_SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO,VERIFY_SEQ_NO"
    },
"uspzn3_company": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_company",
        "optimize": True,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO"
    },
"uspzn3_company_bldg_map": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_company_bldg_map",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,BLDG_ID"
    },
"uspzn3_edi_receipt_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_edi_receipt_dtl",
        "optimize": True,
        "optimize_columns": "RECPT_BATCH_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RECPT_BATCH_NO,SEQ_NO"
    },
"uspzn3_inv_transaction": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_inv_transaction",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,TRANS_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,TRANS_NO"
    },
"uspzn3_loc_pal": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_loc_pal",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,PALLET_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
"uspzn3_loc_type_info": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_loc_type_info",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,LOC_GROUP,LOC_TYPE",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,LOC_GROUP,LOC_TYPE"
    },
"uspzn3_location_info": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_location_info",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,AISLE,ROW_ID,TIER",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,AISLE,ROW_ID,TIER"
    },
"uspzn3_order_detail": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_detail",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,ORD_NO,ORD_LINE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_LINE_NO"
    },
"uspzn3_order_group_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_group_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,ORD_GROUP_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ORD_GROUP_NO"
    },
"uspzn3_order_header": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_header",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,ORD_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO"
    },
"uspzn3_order_release_instance": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_release_instance",
        "optimize": True,
        "optimize_columns": "INSTANCE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
"uspzn3_order_status_history": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_status_history",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,ORD_NO,ORD_STATUS,ORD_SUB_STATUS,PROCESS_TSTAMP,CREATE_TSTAMP",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_STATUS,ORD_SUB_STATUS,PROCESS_TSTAMP,CREATE_TSTAMP"
    },
"uspzn3_order_sub_type_info": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_sub_type_info",
        "optimize": True,
        "optimize_columns": "REF_KEY1,REF_KEY2,REF_KEY3,ORD_SUB_TYPE",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,REF_KEY1,REF_KEY2,REF_KEY3,ORD_SUB_TYPE"
    },
"uspzn3_pallet_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pallet_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PALLET_ID,SKU,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PALLET_ID,SKU,BLDG_ID"
    },
"uspzn3_pallet_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pallet_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,PALLET_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
"uspzn3_pallet_hold_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pallet_hold_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID,PALLET_ID,SKU,HOLD_REASON_CD",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID,SKU,HOLD_REASON_CD"
    },
"uspzn3_pcn_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pcn_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO"
    },
"uspzn3_pcn_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pcn_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO"
    },
"uspzn3_pcn_order_map": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pcn_order_map",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO,SEQ_NO,COMPANY_NO,ORD_NO,ORD_LINE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO,COMPANY_NO,ORD_NO,ORD_LINE_NO"
    },
"uspzn3_pcn_srlno_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pcn_srlno_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,PCN_NO,PCN_SEQ_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,PCN_SEQ_NO,SEQ_NO"
    },
"uspzn3_pick_route_zone_grp_map": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pick_route_zone_grp_map",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP2_TYPE,PICK_TYPE,ZONE_TYPE,SEQ_NO,COMPANY_NO,SKU,SKU_GRP,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2_TYPE,PICK_TYPE,ZONE_TYPE,SEQ_NO,COMPANY_NO,SKU,SKU_GRP,BLDG_ID"
    },
"uspzn3_po_header": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_po_header",
        "optimize": True,
        "optimize_columns": "WHSE_ID,SUPPLIER_ID,PO_NO,ISSUE_NO,BLDG_ID,COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SUPPLIER_ID,PO_NO,ISSUE_NO,BLDG_ID,COMPANY_NO"
    },
"uspzn3_rcv_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_rcv_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,RECEIPT_NO,PALLET_ID,SKU",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PALLET_ID,SKU"
    },
"uspzn3_rcv_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_rcv_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,RECEIPT_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO"
    },
"uspzn3_rcv_po_asn_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_rcv_po_asn_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,RECEIPT_NO,PO_NO,SUPPLIER_ID,ISSUE_NO,PO_LINE_NO,PALLET_ID,BLDG_ID,SHIPMENT_REF_NO,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PO_NO,SUPPLIER_ID,ISSUE_NO,PO_LINE_NO,PALLET_ID,BLDG_ID,SHIPMENT_REF_NO,SEQ_NO"
    },
"uspzn3_replenishment_param": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_replenishment_param",
        "optimize": True,
        "optimize_columns": "RPL_REF_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REF_ID"
    },
"uspzn3_replenishment_request": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_replenishment_request",
        "optimize": True,
        "optimize_columns": "RPL_REQ_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID"
    },
"uspzn3_replenishment_request_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_replenishment_request_dtl",
        "optimize": True,
        "optimize_columns": "RPL_REQ_ID,SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID,SEQ_NO"
    },
"uspzn3_shipper_header": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_shipper_header",
        "optimize": True,
        "optimize_columns": "WHSE_ID,SHIPPER_TYPE,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SHIPPER_TYPE,BLDG_ID"
    },
"uspzn3_sku_group_inv": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_sku_group_inv",
        "optimize": True,
        "optimize_columns": "WHSE_ID,ACCT_COMPANY_NO,LOC_INV_GRP2,SKU,REF_VALUE1,REF_VALUE2,REF_VALUE3",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ACCT_COMPANY_NO,LOC_INV_GRP2,SKU,REF_VALUE1,REF_VALUE2,REF_VALUE3"
    },
"uspzn3_sku_groups": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_sku_groups",
        "optimize": True,
        "optimize_columns": "COMPANY_NO,SKU_GRP_TYPE,SKU_GRP_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,SKU_GRP_TYPE,SKU_GRP_ID"
    },
"uspzn3_sku_profile": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_sku_profile",
        "optimize": True,
        "optimize_columns": "SKU,COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SKU,COMPANY_NO"
    },
"uspzn3_spn_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_spn_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,SPN_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SPN_NO"
    },
"uspzn3_task_mgr_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_task_mgr_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TASK_ID,TASK_DTL_SEQ",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID,TASK_DTL_SEQ"
    },
"uspzn3_task_mgr_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_task_mgr_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TASK_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID"
    },
"uspzn3_trans_cd_gl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_trans_cd_gl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TRANS_CD,COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRANS_CD,COMPANY_NO"
    },
"uspzn3_truck_order_group_map": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_truck_order_group_map",
        "optimize": True,
        "optimize_columns": "WHSE_ID,TRUCK_REF_NO,ORD_GROUP_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRUCK_REF_NO,ORD_GROUP_NO"
    },
"uspzn3_wave_launch_instance": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_wave_launch_instance",
        "optimize": True,
        "optimize_columns": "INSTANCE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
"uspzn3_whse_bldg": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_whse_bldg",
        "optimize": True,
        "optimize_columns": "WHSE_ID,BLDG_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID"
    },
"uspzn3_work_group": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_work_group",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP"
    },
"uspzn3_work_group2_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_work_group2_dtl",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP2,WORK_LINE_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2,WORK_LINE_NO"
    },
"uspzn3_work_group2_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_work_group2_hdr",
        "optimize": True,
        "optimize_columns": "WHSE_ID,WORK_GRP2",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2"
    }

}

# COMMAND ----------

source_optimize = {
    # "splus_apps_hr_locations": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_apps_hr_locations",
    #     "optimize": False,
    #     "optimize_columns": "LOCATION_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_hr_hr_locations_all": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_hr_hr_locations_all",
    #     "optimize": False,
    #     "optimize_columns": "LOCATION_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_hr_hr_locations_all_tl": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_hr_hr_locations_all_tl",
    #     "optimize": False,
    #     "optimize_columns": "LANGUAGE,LOCATION_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_item_locations": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_item_locations",
    #     "optimize": False,
    #     "optimize_columns": "INVENTORY_LOCATION_ID,ORGANIZATION_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_lot_numbers": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_lot_numbers",
    #     "optimize": False,
    #     "optimize_columns": "GEN_OBJECT_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_material_transactions": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_material_transactions",
    #     "optimize": False,
    #     "optimize_columns": "TRANSACTION_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_material_transactions_temp": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_material_transactions_temp",
    #     "optimize": False,
    #     "optimize_columns": "TRANSACTION_TEMP_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_onhand_quantities_detail": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_onhand_quantities_detail",
    #     "optimize": False,
    #     "optimize_columns": "ONHAND_QUANTITIES_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_serial_numbers": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_serial_numbers",
    #     "optimize": False,
    #     "optimize_columns": "INVENTORY_ITEM_ID,SERIAL_NUMBER",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_serial_numbers_temp": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_serial_numbers_temp",
    #     "optimize": False,
    #     "optimize_columns": "TRANSACTION_TEMP_ID,FM_SERIAL_NUMBER",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_system_items_b": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_system_items_b",
    #     "optimize": False,
    #     "optimize_columns": "INVENTORY_ITEM_ID,ORGANIZATION_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_transaction_lot_numbers": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_transaction_lot_numbers",
    #     "optimize": False,
    #     "optimize_columns": "TRANSACTION_ID,LOT_NUMBER",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_transaction_lots_temp": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_transaction_lots_temp",
    #     "optimize": False,
    #     "optimize_columns": "TRANSACTION_TEMP_ID,LOT_NUMBER",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_inv_mtl_unit_transactions": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_inv_mtl_unit_transactions",
    #     "optimize": False,
    #     "optimize_columns": "INVENTORY_ITEM_ID,LOCATOR_ID,ORGANIZATION_ID,SERIAL_NUMBER,SUBINVENTORY_CODE,TRANSACTION_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_account": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_account",
    #     "optimize": False,
    #     "optimize_columns": "ACCOUNT_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_account_authorizer": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_account_authorizer",
    #     "optimize": False,
    #     "optimize_columns": "ACCOUNT_AUTHORIZER_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_account_kpi_attributes": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_account_kpi_attributes",
    #     "optimize": False,
    #     "optimize_columns": "ACCOUNT_ID,KPI_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_contact": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_contact",
    #     "optimize": False,
    #     "optimize_columns": "CONTACT_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_inventory_line": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_inventory_line",
    #     "optimize": False,
    #     "optimize_columns": "INVENTORY_LINE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_inventory_line_detail": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_inventory_line_detail",
    #     "optimize": False,
    #     "optimize_columns": "INVENTORY_LINE_DETAIL_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_inventory_line_disposition": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_inventory_line_disposition",
    #     "optimize": False,
    #     "optimize_columns": "DISPOSITION_ID,INVENTORY_LINE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_inventory_line_reference_field": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_inventory_line_reference_field",
    #     "optimize": False,
    #     "optimize_columns": "INVENTORY_LINE_ID,REFERENCE_FIELD_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_inventory_order": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_inventory_order",
    #     "optimize": False,
    #     "optimize_columns": "ORDER_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_inventory_order_status_history": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_inventory_order_status_history",
    #     "optimize": False,
    #     "optimize_columns": "ORDER_ID,STATUS_CD,STATUS_CHANGE_DTM",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_location_code_type": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_location_code_type",
    #     "optimize": False,
    #     "optimize_columns": "LOCATION_CODE_TYPE_CD",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_order_notes": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_order_notes",
    #     "optimize": False,
    #     "optimize_columns": "ORDER_NOTE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_order_state": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_order_state",
    #     "optimize": False,
    #     "optimize_columns": "ORDER_STATE_CD",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_order_type": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_order_type",
    #     "optimize": False,
    #     "optimize_columns": "ORDER_TYPE_CD",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_orders": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_orders",
    #     "optimize": False,
    #     "optimize_columns": "ORDER_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_package": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_package",
    #     "optimize": False,
    #     "optimize_columns": "ORDER_ID,PACKAGE_SEQ_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_package_shipping_bill": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_package_shipping_bill",
    #     "optimize": False,
    #     "optimize_columns": "CARRIER_CD,FILTERED_SEGMENT_ID,ORDER_ID,PACKAGE_SEQUENCE_ID,SHIPPING_BILL_NUMBER,SHIPPING_BILL_OCCURRENCE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_qc_event_type": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_qc_event_type",
    #     "optimize": False,
    #     "optimize_columns": "QC_EVENT_CD",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_qc_note": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_qc_note",
    #     "optimize": False,
    #     "optimize_columns": "QC_NOTE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_qc_reason": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_qc_reason",
    #     "optimize": False,
    #     "optimize_columns": "QC_REASON_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_qc_reason_type": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_qc_reason_type",
    #     "optimize": False,
    #     "optimize_columns": "QC_REASON_TYPE_CD",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_reference_field": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_reference_field",
    #     "optimize": False,
    #     "optimize_columns": "ORDER_ID,SEQUENCE_NUMBER,VALUE_SEQUENCE",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_route_segment": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_route_segment",
    #     "optimize": False,
    #     "optimize_columns": "SCHEDULE_ID,SEGMENT_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_route_segment_location": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_route_segment_location",
    #     "optimize": False,
    #     "optimize_columns": "ROUTE_SEGMENT_LOCATION_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_schedule": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_schedule",
    #     "optimize": False,
    #     "optimize_columns": "SCHEDULE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_service": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_service",
    #     "optimize": False,
    #     "optimize_columns": "SERVICE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_vendor": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_vendor",
    #     "optimize": False,
    #     "optimize_columns": "VENDOR_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_vendor_service": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_vendor_service",
    #     "optimize": False,
    #     "optimize_columns": "SERVICE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_vendor_type": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_vendor_type",
    #     "optimize": False,
    #     "optimize_columns": "VENDOR_TYPE_CD",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_enterprise_warehouse": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_enterprise_warehouse",
    #     "optimize": False,
    #     "optimize_columns": "WAREHOUSE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_nj_route_service_provider_service": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_nj_route_service_provider_service",
    #     "optimize": False,
    #     "optimize_columns": "SERVICE_NM,SERVICE_PROVIDER_CD",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_po_po_hazard_classes_tl": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_po_po_hazard_classes_tl",
    #     "optimize": False,
    #     "optimize_columns": "HAZARD_CLASS_ID,LANGUAGE",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_po_po_un_numbers_tl": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_po_po_un_numbers_tl",
    #     "optimize": False,
    #     "optimize_columns": "LANGUAGE,UN_NUMBER_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_po_rcv_shipment_headers": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_po_rcv_shipment_headers",
    #     "optimize": False,
    #     "optimize_columns": "SHIPMENT_HEADER_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_po_rcv_shipment_lines": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_po_rcv_shipment_lines",
    #     "optimize": False,
    #     "optimize_columns": "SHIPMENT_LINE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_po_rcv_transactions": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_po_rcv_transactions",
    #     "optimize": False,
    #     "optimize_columns": "TRANSACTION_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_spldat_spl_account_map": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_spldat_spl_account_map",
    #     "optimize": False,
    #     "optimize_columns": "CONT_CD,CUSTOMER",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_spldat_spl_internal_asn_intrans": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_spldat_spl_internal_asn_intrans",
    #     "optimize": False,
    #     "optimize_columns": "INT_ASN_NBR,ASN_LINE_ID,LPN_NBR",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_spldat_spl_item_templates": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_spldat_spl_item_templates",
    #     "optimize": False,
    #     "optimize_columns": "ACCT_NBR,BIN_BULK,PRIMARY_ACCT,CREATION_DATE",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_spldat_spl_request_lines_ext": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_spldat_spl_request_lines_ext",
    #     "optimize": False,
    #     "optimize_columns": "LINE_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    # "splus_splrep_po_headers_all": {
    #     "table_name": f"{bronze_db}.__apply_changes_storage_splus_splrep_po_headers_all",
    #     "optimize": False,
    #     "optimize_columns": "PO_HEADER_ID",
    #     "optimize_file_size": 134217728,
    #     "analyze": True,
    #     "analyze_column": "dl_update_timestamp"
    # },
    "dim_customer": {
        "table_name": f"{silver_db}.dim_customer",
        "optimize": True,
        "optimize_columns": "CUSTOMER_ACCOUNT_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,CUSTOMER_ACCOUNT_SDUK"
    },
    "dim_warehouse": {
        "table_name": f"{silver_db}.dim_warehouse",
        "optimize": True,
        "optimize_columns": "WAREHOUSE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WAREHOUSE_SDUK"
    },
    "dim_item": {
        "table_name": f"{silver_db}.dim_item",
        "optimize": True,
        "optimize_columns": "ITEM_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,ITEM_SDUK"
    },
    "fact_order_reference": {
        "table_name": f"{silver_db}.fact_order_reference",
        "optimize": True,
        "optimize_columns": "ORDER_REFERENCE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER"
    },
    "fact_inbound_line": {
        "table_name": f"{silver_db}.fact_inbound_line",
        "optimize": True,
        "optimize_columns": "INBOUND_LINE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "dim_carrier_los": {
        "table_name": f"{silver_db}.dim_carrier_los",
        "optimize": True,
        "optimize_columns": "CARRIER_LOS_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,CARRIER_LOS_SDUK"
    },
    "dim_geo_location": {
        "table_name": f"{silver_db}.dim_geo_location",
        "optimize": True,
        "optimize_columns": "GEO_LOCATION_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,GEO_LOCATION_SDUK"
    },
    "dim_service": {
        "table_name": f"{silver_db}.dim_service",
        "optimize": True,
        "optimize_columns": "SERVICE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SERVICE_SDUK"
    },
    "fact_order": {
        "table_name": f"{silver_db}.fact_order",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,ORDER_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "fact_order_line": {
        "table_name": f"{silver_db}.fact_order_line",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,ORDER_LINE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER"
    },
    "fact_order_line_details": {
        "table_name": f"{silver_db}.fact_order_line_details",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,ORDER_LINE_DETAILS_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,client_sduk"
    },
    "fact_shipment": {
        "table_name": f"{silver_db}.fact_shipment",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,SHIPMENT_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,tracking_number"
    },
    "fact_transportation_exception": {
        "table_name": f"{silver_db}.fact_transportation_exception",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,TRANSPORTATION_EXCEPTION_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,TRANSPORTATION_EXCEPTION_SDUK"
    },
    "fact_transportation": {
        "table_name": f"{silver_db}.fact_transportation",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,TRANSPORTATION_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,UPS_WMS_ORDER_NUMBER"
    },
    "fact_milestone_activity": {
        "table_name": f"{silver_db}.fact_milestone_activity",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,LOAD_TRACK_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "fact_inventory_snapshot": {
        "table_name": f"{silver_db}.fact_inventory_snapshot",
        "optimize": False,
        "optimize_columns": "CLIENT_KEY,ITEM_KEY", #c1.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "digital_summary_milestone_activity": {
        "table_name": f"{gold_db}.digital_summary_milestone_activity",
        "optimize": True,
        #"optimize_columns": "SourceSystemKey,UPSOrderNumber",
        "optimize_columns": "UPSOrderNumber",  #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UpsOrderNumber"
    },
    "digital_summary_orders": {
        "table_name": f"{gold_db}.digital_summary_orders",
        "optimize": True,
        "optimize_columns": "UPSOrderNumber", #c2.0
       # "optimize_columns": "SourceSystemKey,UPSOrderNumber", #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "digital_summary_inventory": {
        "table_name": f"{gold_db}.digital_summary_inventory",
        "optimize": False,
        # "optimize_columns": "SourceSystemKey,itemNumber", #c1.0
        "optimize_columns": "itemNumber", #c12.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "wip_activity_agg": {
        "table_name": f"{gold_db}.wip_activity_agg",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "digital_summary_order_lines": {
        "table_name": f"{gold_db}.digital_summary_order_lines",
        "optimize": True,
        #"optimize_columns": "SourceSystemKey,UPSOrderNumber",
        "optimize_columns": "UPSOrderNumber", #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    #added for MGate Optimization
    "fact_transport_details": {
        "table_name": f"{silver_db}.fact_transport_details",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,SHIPMENT_SDUK", #c1.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,CLIENT_ASN"
    },
    "fact_transportation_rates_charges": {
        "table_name": f"{silver_db}.fact_transportation_rates_charges",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,CHARGE_SDUK", #c1.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "fact_shipment_document_details": {
        "table_name": f"{silver_db}.fact_shipment_document_details",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,DOCUMENT_DETAILS_SDUK", #c1.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "fact_transportation_references": {
        "table_name": f"{silver_db}.fact_transportation_references",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,REFERENCE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "fact_transportation_callcheck": {
        "table_name": f"{silver_db}.fact_transportation_callcheck",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,CALLCHECK_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "digital_shipment_document_details": {
        "table_name": f"{gold_db}.digital_shipment_document_details",
        "optimize": True,
        "optimize_columns": "ShipmentID", #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "CreationDate"
    },
    "digital_summary_transport_details": {
        "table_name": f"{gold_db}.digital_summary_transport_details",
        "optimize": True,
        "optimize_columns": "UPSOrderNumber", #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "digital_summary_transportation_callcheck": {
        "table_name": f"{gold_db}.digital_summary_transportation_callcheck",
        "optimize": True,
        "optimize_columns": "UPSOrderNumber", #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "digital_summary_transportation_rates_charges": {
        "table_name": f"{gold_db}.digital_summary_transportation_rates_charges",
        "optimize": True,
        "optimize_columns": "UPSOrderNumber", #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "digital_summary_transportation_references": {
        "table_name": f"{gold_db}.digital_summary_transportation_references",
        "optimize": True,
        "optimize_columns": "UPSOrderNumber", #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    },
    "uspzn_address": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_address",
        "optimize": False,
        "optimize_columns": "ADDR_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,ADDR_ID"
    },
"uspzn_picking_log": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_batch_picking_log",
        "optimize": False,
        "optimize_columns": "PICK_LOG_SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,PICK_LOG_SEQ_NO,WHSE_ID,BLDG_ID"
    },
"uspzn_carr_delivery": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_carr_delivery",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD,CARR_DELV_TYPE"
    },
"uspzn_storage_uspzn_ccnt_verify": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_ccnt_verify",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO,VERIFY_SEQ_NO"
    },
"uspzn_company": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_company",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO"
    },
"uspzn_carrier": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_carrier",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD"
    },	
"uspzn_order_detail": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_detail",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_LINE_NO,SKU"
    },
"uspzn_location_info": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_location_info",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,AISLE,ROW_ID,TIER"
    },
	"uspzn_loc_type_info": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_loc_type_info",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,LOC_GROUP,LOC_TYPE"
    },
	"uspzn_loc_pal": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_loc_pal",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
	"uspzn_inv_transaction": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_inv_transaction",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,TRANS_NO"
    },
	"uspzn_edi_receipt_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_edi_receipt_dtl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RECPT_BATCH_NO,SEQ_NO"
    },
	"uspzn_company_bldg_map": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_company_bldg_map",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,BLDG_ID"
    },
	"uspzn_ccnt_gen": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_ccnt_gen",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO"
    },
	"uspzn_ccnt_schedule": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_ccnt_schedule",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO"
    },
	"uspzn_order_status_history": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_status_history",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_STATUS,ORD_SUB_STATUS,PROCESS_TSTAMP,CREATE_TSTAMP"
    },
	"uspzn_order_release_instance": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_release_instance",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
	"uspzn_order_header": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_header",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_SUBTYPE,ORD_GROUP_NO,WHSE_ID,BLDG_ID"
    },
	"uspzn_order_group_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_group_hdr",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ORD_GROUP_NO,COMPANY_NO,BLDG_ID,CLOSE_TSTAMP"
    },
"uspzn_uspzn_pallet_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pallet_dtl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PALLET_ID,SKU,BLDG_ID"
    },


"uspzn_order_sub_type_info": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_order_sub_type_info",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True, 
        "analyze_column": "dl_update_timestamp,REF_KEY1,REF_KEY2,REF_KEY3,ORD_SUB_TYPE,COMPANY_NO,ORD_SUB_TYPE_DESC"
    },
"uspzn_pallet_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pallet_hdr",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
"uspzn_pallet_hold_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pallet_hold_dtl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID,SKU,HOLD_REASON_CD"
    },
"uspzn_pcn_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pcn_dtl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO"
    },
"uspzn_pcn_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pcn_hdr",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO"
    },
"uspzn_pcn_order_map": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pcn_order_map",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO,COMPANY_NO,ORD_NO,ORD_LINE_NO"
    },
"uspzn_pcn_srlno_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pcn_srlno_dtl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,PCN_SEQ_NO,SEQ_NO"
    }	,
"uspzn_rcv_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_rcv_dtl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PALLET_ID,SKU"
    }	,
"uspzn_po_header": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_po_header",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SUPPLIER_ID,PO_NO,ISSUE_NO,BLDG_ID,COMPANY_NO"
    }	,
"uspzn_zone_grp_map": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_pick_route_zone_grp_map",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2_TYPE,PICK_TYPE,ZONE_TYPE,SEQ_NO,COMPANY_NO,SKU,SKU_GRP,BLDG_ID"
    }	,
"uspzn_rcv_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_rcv_hdr",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO"
    },
"uspzn_po_asn_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_rcv_po_asn_dtl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PO_NO,SUPPLIER_ID,ISSUE_NO,PO_LINE_NO,PALLET_ID,BLDG_ID,SHIPMENT_REF_NO,SEQ_NO"
    },
"uspzn_uspzn_replenishment_param": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_replenishment_param",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REF_ID"
    },
"uspzn_replenishment_request": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_replenishment_request",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID"
    },
"uspzn_replenishment_request_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_replenishment_request_dtl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID,SEQ_NO"
    },
"uspzn_shipper_header": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_shipper_header",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SHIPPER_TYPE,BLDG_ID"
    },
"uspzn_sku_group_inv": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_sku_group_inv",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ACCT_COMPANY_NO,LOC_INV_GRP2,SKU,REF_VALUE1,REF_VALUE2,REF_VALUE3"
    },
"uspzn_sku_groups": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_sku_groups",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,SKU_GRP_TYPE,SKU_GRP_ID"
    },
"uspzn_sku_profile": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_sku_profile",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SKU,COMPANY_NO"
    },
"uspzn_work_group2_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_work_group2_hdr",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2"
    },
"uspzn_group2_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_work_group2_dtl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2,WORK_LINE_NO"
    },
"uspzn_work_group": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_work_group",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP"
    },
"uspzn_spn_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_spn_hdr",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SPN_NO"
    },
"uspzn_task_mgr_dtl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_task_mgr_dtl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID,TASK_DTL_SEQ"
    },
"uspzn_task_mgr_hdr": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_task_mgr_hdr",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID"
    },
"uspzn_trans_cd_gl": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_trans_cd_gl",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRANS_CD,COMPANY_NO"
    },
"uspzn_order_group_map": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_truck_order_group_map",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRUCK_REF_NO,ORD_GROUP_NO"
    },
"uspzn_launch_instance": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_wave_launch_instance",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
"uspzn_whse_bldg": {
        "table_name": f"{uspzn_bronze_db}.__apply_changes_storage_uspzn_whse_bldg",
        "optimize": False,
        "optimize_columns": "",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID"
    },
    "uspzn2_address": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_address",
        "optimize": False,
        "optimize_columns": "ADDR_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,ADDR_ID"
    },
"uspzn2_batch_picking_log": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_batch_picking_log",
        "optimize": False,
        "optimize_columns": "PICK_LOG_SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,PICK_LOG_SEQ_NO,WHSE_ID,BLDG_ID"
    },
"uspzn2_carr_delivery": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_carr_delivery",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD,CARR_DELV_TYPE"
    },
"uspzn2_carrier": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_carrier",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD"
    },
"uspzn2_ccnt_gen": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_ccnt_gen",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO"
    },
"uspzn2_ccnt_schedule": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_ccnt_schedule",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO"
    },
"uspzn2_ccnt_verify": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_ccnt_verify",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO,VERIFY_SEQ_NO"
    },
"uspzn2_company": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_company",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO"
    },
"uspzn2_company_bldg_map": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_company_bldg_map",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,BLDG_ID"
    },
"uspzn2_edi_receipt_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_edi_receipt_dtl",
        "optimize": False,
        "optimize_columns": "RECPT_BATCH_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RECPT_BATCH_NO,SEQ_NO"
    },
"uspzn2_inv_transaction": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_inv_transaction",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,TRANS_NO"
    },
"uspzn2_loc_pal": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_loc_pal",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
"uspzn2_loc_type_info": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_loc_type_info",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,LOC_GROUP,LOC_TYPE"
    },
"uspzn2_location_info": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_location_info",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,AISLE,ROW_ID,TIER"
    },
"uspzn2_order_detail": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_detail",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_LINE_NO"
    },
"uspzn2_order_group_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_group_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ORD_GROUP_NO"
    },
"uspzn2_order_header": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_header",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO"
    },
"uspzn2_order_release_instance": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_release_instance",
        "optimize": False,
        "optimize_columns": "INSTANCE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
"uspzn2_order_status_history": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_status_history",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_STATUS,ORD_SUB_STATUS,PROCESS_TSTAMP,CREATE_TSTAMP"
    },
"uspzn2_order_sub_type_info": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_order_sub_type_info",
        "optimize": False,
        "optimize_columns": "REF_KEY1",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,REF_KEY1,REF_KEY2,REF_KEY3,ORD_SUB_TYPE"
    },
"uspzn2_pallet_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pallet_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PALLET_ID,SKU,BLDG_ID"
    },
"uspzn2_pallet_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pallet_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
"uspzn2_pallet_hold_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pallet_hold_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID,SKU,HOLD_REASON_CD"
    },
"uspzn2_pcn_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pcn_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO"
    },
"uspzn2_pcn_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pcn_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO"
    },
"uspzn2_pcn_order_map": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pcn_order_map",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO,COMPANY_NO,ORD_NO,ORD_LINE_NO"
    },
"uspzn2_pcn_srlno_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pcn_srlno_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,PCN_SEQ_NO,SEQ_NO"
    },
"uspzn2_pick_route_zone_grp_map": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_pick_route_zone_grp_map",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2_TYPE,PICK_TYPE,ZONE_TYPE,SEQ_NO,COMPANY_NO,SKU,SKU_GRP,BLDG_ID"
    },
"uspzn2_po_header": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_po_header",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SUPPLIER_ID,PO_NO,ISSUE_NO,BLDG_ID,COMPANY_NO"
    },
"uspzn2_rcv_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_rcv_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PALLET_ID,SKU"
    },
"uspzn2_rcv_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_rcv_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO"
    },
"uspzn2_rcv_po_asn_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_rcv_po_asn_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PO_NO,SUPPLIER_ID,ISSUE_NO,PO_LINE_NO,PALLET_ID,BLDG_ID,SHIPMENT_REF_NO,SEQ_NO"
    },
"uspzn2_replenishment_param": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_replenishment_param",
        "optimize": False,
        "optimize_columns": "RPL_REF_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REF_ID"
    },
"uspzn2_replenishment_request": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_replenishment_request",
        "optimize": False,
        "optimize_columns": "RPL_REQ_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID"
    },
"uspzn2_replenishment_request_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_replenishment_request_dtl",
        "optimize": False,
        "optimize_columns": "RPL_REQ_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID,SEQ_NO"
    },
"uspzn2_shipper_header": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_shipper_header",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SHIPPER_TYPE,BLDG_ID"
    },
"uspzn2_sku_group_inv": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_sku_group_inv",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ACCT_COMPANY_NO,LOC_INV_GRP2,SKU,REF_VALUE1,REF_VALUE2,REF_VALUE3"
    },
"uspzn2_sku_groups": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_sku_groups",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,SKU_GRP_TYPE,SKU_GRP_ID"
    },
"uspzn2_sku_profile": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_sku_profile",
        "optimize": False,
        "optimize_columns": "SKU",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SKU,COMPANY_NO"
    },
"uspzn2_spn_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_spn_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SPN_NO"
    },
"uspzn2_task_mgr_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_task_mgr_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID,TASK_ID,TASK_DTL_SEQ",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID,TASK_DTL_SEQ"
    },
"uspzn2_task_mgr_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_task_mgr_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID"
    },
"uspzn2_trans_cd_gl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_trans_cd_gl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRANS_CD,COMPANY_NO"
    },
"uspzn2_truck_order_group_map": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_truck_order_group_map",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRUCK_REF_NO,ORD_GROUP_NO"
    },
"uspzn2_wave_launch_instance": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_wave_launch_instance",
        "optimize": False,
        "optimize_columns": "INSTANCE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
"uspzn2_whse_bldg": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_whse_bldg",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID"
    },
"uspzn2_work_group": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_work_group",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP"
    },
"uspzn2_work_group2_dtl": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_work_group2_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2,WORK_LINE_NO"
    },
"uspzn2_work_group2_hdr": {
        "table_name": f"{uspzn2_bronze_db}.__apply_changes_storage_uspzn2_work_group2_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2"
    },
    "uspzn3_address": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_address",
        "optimize": False,
        "optimize_columns": "ADDR_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,ADDR_ID"
    },
"uspzn3_batch_picking_log": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_batch_picking_log",
        "optimize": False,
        "optimize_columns": "PICK_LOG_SEQ_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,PICK_LOG_SEQ_NO,WHSE_ID,BLDG_ID"
    },
"uspzn3_carr_delivery": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_carr_delivery",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD,CARR_DELV_TYPE"
    },
"uspzn3_carrier": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_carrier",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,CARR_CD"
    },
"uspzn3_ccnt_gen": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_ccnt_gen",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO"
    },
"uspzn3_ccnt_schedule": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_ccnt_schedule",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO"
    },
"uspzn3_ccnt_verify": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_ccnt_verify",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,SCHEDULE_NO,SEQ_NO,VERIFY_SEQ_NO"
    },
"uspzn3_company": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_company",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO"
    },
"uspzn3_company_bldg_map": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_company_bldg_map",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,BLDG_ID"
    },
"uspzn3_edi_receipt_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_edi_receipt_dtl",
        "optimize": False,
        "optimize_columns": "RECPT_BATCH_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RECPT_BATCH_NO,SEQ_NO"
    },
"uspzn3_inv_transaction": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_inv_transaction",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,TRANS_NO"
    },
"uspzn3_loc_pal": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_loc_pal",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
"uspzn3_loc_type_info": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_loc_type_info",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,LOC_GROUP,LOC_TYPE"
    },
"uspzn3_location_info": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_location_info",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,AISLE,ROW_ID,TIER"
    },
"uspzn3_order_detail": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_detail",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_LINE_NO"
    },
"uspzn3_order_group_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_group_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ORD_GROUP_NO"
    },
"uspzn3_order_header": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_header",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO"
    },
"uspzn3_order_release_instance": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_release_instance",
        "optimize": False,
        "optimize_columns": "INSTANCE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
"uspzn3_order_status_history": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_status_history",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,ORD_NO,ORD_STATUS,ORD_SUB_STATUS,PROCESS_TSTAMP,CREATE_TSTAMP"
    },
"uspzn3_order_sub_type_info": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_order_sub_type_info",
        "optimize": False,
        "optimize_columns": "REF_KEY1",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,REF_KEY1,REF_KEY2,REF_KEY3,ORD_SUB_TYPE"
    },
"uspzn3_pallet_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pallet_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PALLET_ID,SKU,BLDG_ID"
    },
"uspzn3_pallet_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pallet_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID"
    },
"uspzn3_pallet_hold_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pallet_hold_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID,PALLET_ID,SKU,HOLD_REASON_CD"
    },
"uspzn3_pcn_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pcn_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO"
    },
"uspzn3_pcn_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pcn_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO"
    },
"uspzn3_pcn_order_map": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pcn_order_map",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,SEQ_NO,COMPANY_NO,ORD_NO,ORD_LINE_NO"
    },
"uspzn3_pcn_srlno_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pcn_srlno_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,PCN_NO,PCN_SEQ_NO,SEQ_NO"
    },
"uspzn3_pick_route_zone_grp_map": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_pick_route_zone_grp_map",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2_TYPE,PICK_TYPE,ZONE_TYPE,SEQ_NO,COMPANY_NO,SKU,SKU_GRP,BLDG_ID"
    },
"uspzn3_po_header": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_po_header",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SUPPLIER_ID,PO_NO,ISSUE_NO,BLDG_ID,COMPANY_NO"
    },
"uspzn3_rcv_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_rcv_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PALLET_ID,SKU"
    },
"uspzn3_rcv_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_rcv_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO"
    },
"uspzn3_rcv_po_asn_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_rcv_po_asn_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,RECEIPT_NO,PO_NO,SUPPLIER_ID,ISSUE_NO,PO_LINE_NO,PALLET_ID,BLDG_ID,SHIPMENT_REF_NO,SEQ_NO"
    },
"uspzn3_replenishment_param": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_replenishment_param",
        "optimize": False,
        "optimize_columns": "RPL_REF_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REF_ID"
    },
"uspzn3_replenishment_request": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_replenishment_request",
        "optimize": False,
        "optimize_columns": "RPL_REQ_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID"
    },
"uspzn3_replenishment_request_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_replenishment_request_dtl",
        "optimize": False,
        "optimize_columns": "RPL_REQ_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,RPL_REQ_ID,SEQ_NO"
    },
"uspzn3_shipper_header": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_shipper_header",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SHIPPER_TYPE,BLDG_ID"
    },
"uspzn3_sku_group_inv": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_sku_group_inv",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,ACCT_COMPANY_NO,LOC_INV_GRP2,SKU,REF_VALUE1,REF_VALUE2,REF_VALUE3"
    },
"uspzn3_sku_groups": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_sku_groups",
        "optimize": False,
        "optimize_columns": "COMPANY_NO",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,COMPANY_NO,SKU_GRP_TYPE,SKU_GRP_ID"
    },
"uspzn3_sku_profile": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_sku_profile",
        "optimize": False,
        "optimize_columns": "SKU",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SKU,COMPANY_NO"
    },
"uspzn3_spn_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_spn_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,SPN_NO"
    },
"uspzn3_task_mgr_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_task_mgr_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID,TASK_ID,TASK_DTL_SEQ",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID,TASK_DTL_SEQ"
    },
"uspzn3_task_mgr_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_task_mgr_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TASK_ID"
    },
"uspzn3_trans_cd_gl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_trans_cd_gl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRANS_CD,COMPANY_NO"
    },
"uspzn3_truck_order_group_map": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_truck_order_group_map",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,TRUCK_REF_NO,ORD_GROUP_NO"
    },
"uspzn3_wave_launch_instance": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_wave_launch_instance",
        "optimize": False,
        "optimize_columns": "INSTANCE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INSTANCE_ID"
    },
"uspzn3_whse_bldg": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_whse_bldg",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,BLDG_ID"
    },
"uspzn3_work_group": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_work_group",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP"
    },
"uspzn3_work_group2_dtl": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_work_group2_dtl",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2,WORK_LINE_NO"
    },
"uspzn3_work_group2_hdr": {
        "table_name": f"{uspzn3_bronze_db}.__apply_changes_storage_uspzn3_work_group2_hdr",
        "optimize": False,
        "optimize_columns": "WHSE_ID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WHSE_ID,WORK_GRP2"
    }

}

# COMMAND ----------

audit_result ={
    "process_id": None
    ,"process_name": None
    ,"process_type": None
    ,"layer": None
    ,"table_name": None
    ,"status": None
    ,"process_date": None
    ,"start_time": None
    ,"end_time": None
    ,"numSourceRows": None
    ,"numTargetRowsInserted": None
    ,"numTargetRowsUpdated": None
    ,"numTargetRowsDeleted": None
    ,"numTargetRowsCopied": None
    ,"numTargetFilesRemoved": None
    ,"numTargetFilesAdded": None
    ,"executionTimeMs": None
    ,"scanTimeMs": None
    ,"rewriteTimeMs": None
    ,"dataRead_byte": None
    ,"dataWritten_byte": None
    ,"throughput": None
    ,"ERROR_MESSAGE": None
    ,"userName": None
    ,"operationParameters": None
    ,"operation": None
}

# COMMAND ----------

# DBTITLE 1,For Emerson Load
source_optimize_emerson = {
    "shipment_device_details": {
        "table_name": f"{bronze_db}.__apply_changes_storage_emerson_shipment_device_details",
        "optimize": False,
        "optimize_columns": "TripStatusSequenceID",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp"
    }}

# COMMAND ----------

#This is for getting container list and cosmos hwm table list for our automated cosmos script
#cosmos_database_name = "SAIL"
container_list = [['digital_summary_inventory','/itemNumber',100000,True],
                  ['digital_summary_inventory_aggregated','/AccountId',10000,False],
                  ['digital_summary_orders','/UPSOrderNumber', 100000,True],
                  ['digital_summary_order_lines','/UpsOrderNumber', 100000,True],
                  ['digital_summary_milestone_activity','/UpsOrderNumber',100000,True],
                  ['digital_summary_transportation_rates_charges','/UpsOrderNumber',100000,True],
                  ['fact_shipment_document_details','/ShipmentID',10000,False],
                  ['wip_activities_agg','/AccountId',10000,True],
                  ['dim_customer','/AccountId',10000,False],
                  ['dim_warehouse','/AccountId',10000,False],
                  ['digital_summary_transport_details','/UpsOrderNumber',10000,False],
                  ['digital_summary_transportation_callcheck','/UPSOrderNumber',10000,True],
                  ['digital_event_watchlist','/AccountId',5000,True],
                  ['digital_summary_event_notifications','/AccountId',5000,True],
                  ['digital_symphony_documents','/accountId',1000,False],
                  ['digital_symphony_order_template','/accountId',1000,False],
                  ['digital_symphony_orders','/accountId',1000,False],
                  ['throughput_control_container','/groupId',1000,True],
                  ['digital_summary_order_lines_delete','/id',10000,False],
                  ['digital_summary_order_lines_delete_leases','/id',1000,False],
                  ['digital_summary_orders_delete','/id',10000,False],
                  ['digital_summary_orders_delete_leases','/id',1000,False],
                  ['digital_summary_shipment_master','/AccountId',8000,False]
                  ]




# COMMAND ----------

#This is for updating indexes of cosmos used by automated cosmos script

index_dict = {
 'digital_summary_inventory' :  { "indexingPolicy": 
                                {
                                "indexingMode": "consistent",
                                "automatic": True,
                                "includedPaths": [
                                    {
                                        "path": "/*"
                                    }
                                ],
                                "excludedPaths": [
                                    {
                                        "path": "/\"_etag\"/?"
                                    }
                                ],
                                "compositeIndexes": [
                                    [
                                        {
                                            "path": "/AccountId",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/FacilityId",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/is_deleted",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/itemNumber",
                                            "order": "ascending"
                                        }
                                    ],
                                    [
                                        {
                                            "path": "/BatchHoldReason",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/itemNumber",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/itemDescription",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/warehouseCode",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/VendorLotNumber",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/ExpirationDate",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/nvl_batchStatus",
                                            "order": "ascending"
                                        }
                                    ]
                                ]
                            }
                            },
 'digital_summary_inventory_aggregated' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },


 'digital_summary_orders' : { "indexingPolicy":
    {
    "indexingMode": "consistent",
    "automatic": True,
    "includedPaths": [
        {
            "path": "/*"
        }
    ],
    "excludedPaths": [
        {
            "path": "/\"_etag\"/?"
        }
    ],
    "compositeIndexes": [
        [
            {
                "path": "/AccountId",
                "order": "ascending"
            },
            {
                "path": "/DP_SERVICELINE_KEY",
                "order": "ascending"
            },
            {
                "path": "/DateTimeReceived",
                "order": "ascending"
            },
            {
                "path": "/IS_INBOUND",
                "order": "ascending"
            },
            {
                "path": "/is_managed",
                "order": "ascending"
            },
            {
                "path": "/shipmentType",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/ServiceMode",
                "order": "ascending"
            },
            {
                "path": "/deliveryStatus",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/OriginCity",
                "order": "ascending"
            },
            {
                "path": "/DestinationCity",
                "order": "ascending"
            },
            {
                "path": "/OriginCountry",
                "order": "ascending"
            },
            {
                "path": "/DestinationCountry",
                "order": "ascending"
            },
            {
                "path": "/deliveryStatus",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/Carrier",
                "order": "ascending"
            },
            {
                "path": "/deliveryStatus",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/Carrier",
                "order": "ascending"
            },
            {
                "path": "/TemperatureThreshold",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/Upper_OriginCity",
                "order": "ascending"
            },
            {
                "path": "/Upper_DestinationCity",
                "order": "ascending"
            },
            {
                "path": "/Upper_OriginCountry",
                "order": "ascending"
            },
            {
                "path": "/Upper_DestinationCountry",
                "order": "ascending"
            },
            {
                "path": "/deliveryStatus",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/Upper_OriginCity",
                "order": "ascending"
            },
            {
                "path": "/Upper_OriginCountry",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/Upper_DestinationCity",
                "order": "ascending"
            },
            {
                "path": "/Upper_DestinationCountry",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/Carrier",
                "order": "ascending"
            },
            {
                "path": "/totalcurency_financial",
                "order": "ascending"
            },
            {
                "path": "/TotalCustomerCharge_financial",
                "order": "ascending"
            },
            {
                "path": "/ShipmentQnty",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/OriginCity",
                "order": "ascending"
            },
            {
                "path": "/OriginCountry",
                "order": "ascending"
            },
            {
                "path": "/DestinationCity",
                "order": "ascending"
            },
            {
                "path": "/DestinationCountry",
                "order": "ascending"
            },
            {
                "path": "/totalCharge",
                "order": "ascending"
            },
            {
                "path": "/totalcurency_financial",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/ServiceMode",
                "order": "ascending"
            },
            {
                "path": "/TotalCustomerCharge_financial",
                "order": "ascending"
            },
            {
                "path": "/ShipmentQnty",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/ServiceMode",
                "order": "ascending"
            },
            {
                "path": "/deliveryStatus_managed",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/ShipmentCreationDate",
                "order": "ascending"
            },
            {
                "path": "/ServiceMode",
                "order": "ascending"
            },
            {
                "path": "/TotalCustomerCharge_financial",
                "order": "ascending"
            },
            {
                "path": "/ShipmentQnty",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/consignee",
                "order": "ascending"
            },
            {
                "path": "/shipmentNumber",
                "order": "ascending"
            },
            {
                "path": "/upsTransportShipmentNumber",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/OriginCity",
                "order": "ascending"
            },
            {
                "path": "/OriginCountry",
                "order": "ascending"
            },
            {
                "path": "/DestinationCity",
                "order": "ascending"
            },
            {
                "path": "/DestinationCountry",
                "order": "ascending"
            },
            {
                "path": "/Sum_shipmenquantity",
                "order": "ascending"
            },
            {
                "path": "/onTimeDelivery",
                "order": "ascending"
            },
            {
                "path": "/errorShipments",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/exceptionType",
                "order": "ascending"
            },
            {
                "path": "/exceptionStatus",
                "order": "ascending"
            }
        ],
        [
            {
                "path": "/SourceSystemKey",
                "order": "ascending"
            },
            {
                "path": "/AccountId",
                "order": "ascending"
            },
            {
                "path": "/IS_INBOUND",
                "order": "ascending"
            },
            {
                "path": "/IS_SMALLPACK_FLAG",
                "order": "ascending"
            },
            {
                "path": "/IS_COYOTE_FLAG",
                "order": "ascending"
            }
        ],
        [
           {
                "path": "/SummaryDateTimeReceived",
                "order": "ascending"
           },
           {
                "path": "/is_deleted",
                "order": "ascending"
           }
       ],
       [
			{
                "path": "/AccountId",
                "order": "ascending"
            },
			{
                "path": "/DP_SERVICELINE_KEY",
                "order": "ascending"
            },
			{
                "path": "/DateTimeReceived",
                "order": "ascending"
            },
			{
                "path": "/IS_INBOUND IN",
                "order": "ascending"
            },
			{
                "path": "/OrderStatusName",
                "order": "ascending"
            },
			{
                "path": "/financial_flag",
                "order": "ascending"
            },
			{
                "path": "/is_deleted",
                "order": "ascending"
            }

		]
    ]
    }
								
},
 
 'digital_summary_order_lines' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ],
                                    "compositeIndexes": [
                                    [
                                        {
                                            "path": "/SourceSystemKey",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/AccountId",
                                            "order": "ascending"
                                        },
                                        {
                                            "path": "/is_inbound",
                                            "order": "ascending"
                                        }
                                    ]
                                    ]
                                }   
                            },
 'digital_summary_milestone_activity' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'digital_summary_transport_details' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'digital_summary_transportation_callcheck' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'digital_summary_transportation_rates_charges' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'dim_customer' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'dim_warehouse' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'fact_shipment_document_details' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'wip_activities_agg' : { "indexingPolicy": 
                                {
                                            "indexingMode": "consistent",
                                            "automatic": True,
                                            "includedPaths": [
                                                {
                                                    "path": "/*"
                                                }
                                            ],
                                            "excludedPaths": [
                                                {
                                                    "path": "/\"_etag\"/?"
                                                }
                                            ],
                                            "compositeIndexes": [
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ShipmentMode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/DateShipped",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/Count",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ShipmentMode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/DateReceived",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/Count",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ShipmentMode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/DateShipped",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/LinesCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ShipmentMode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/DateReceived",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/LinesCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ShipmentMode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/DateShipped",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/UnitsCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ShipmentMode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/DateReceived",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/UnitsCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/DateReceived",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ASNCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/DateReceived",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/LinesCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/DateReceived",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/UnitsCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/DateReceived",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/CasesCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityDate_received",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ASNCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityDate_received",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/LinesCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityDate_received",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/UnitsCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityDate_received",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/CasesCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ASNCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/LinesCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/UnitsCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/CasesCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityDate_creation",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ASNCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityDate_creation",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/LinesCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityDate_creation",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/UnitsCount",
                                                        "order": "ascending"
                                                    }
                                                ],
                                                [
                                                    {
                                                        "path": "/ActivityOrderId",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityName",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/warehouseCode",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/ActivityDate_creation",
                                                        "order": "ascending"
                                                    },
                                                    {
                                                        "path": "/CasesCount",
                                                        "order": "ascending"
                                                    }
                                                ]
                                            ]
                                        }


                                },
	 'digital_event_watchlist' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'digital_summary_event_notifications' : { "indexingPolicy": 
                                {
									"indexingMode": "consistent",
									"automatic": True,
									"includedPaths": [
										{
											"path": "/*"
										}
									],
									"excludedPaths": [
										{
											"path": "/\"_etag\"/?"
										}
									],
									"compositeIndexes": [
										[
											{
												"path": "/AccountId",
												"order": "ascending"
											},
											{
												"path": "/serviceLineKey",
												"order": "ascending"
											},
											{
												"path": "/isDeleted",
												"order": "ascending"
											},
											{
												"path": "/isLatest",
												"order": "descending"
											},
											{
												"path": "/createdTimeStamp",
												"order": "descending"
											}
										]
									]
								}
								},
 'digital_symphony_documents' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'digital_symphony_order_template' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },

 'digital_symphony_orders' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'digital_summary_order_lines_delete_leases' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'digital_summary_orders_delete_leases' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'throughput_control_container' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ]
                                }   
                            },
 'digital_summary_orders_delete' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ],
                            "compositeIndexes": [
                                                    [
                                                        {
                                                            "path": "/Status",
                                                            "order": "ascending"
                                                        },
                                                        {
                                                            "path": "/id",
                                                            "order": "ascending"
                                                        }
                                                    ]
                                                ]
                                }   
                            },
 'digital_summary_shipment_master' : {"indexingMode": "consistent",
                                        "automatic": True,
                                        "includedPaths": [
                                                {
                                                "path": "/*"
                                                }
                                                         ],
                                        "excludedPaths": [
                                                {
                                                    "path": "/\"_etag\"/?"
                                                }
                                            ],  
                                    "compositeIndexes": [
                                        [
                                            {
                                                "path": "/AccountId",
                                                "order": "ascending"
                                            },
                                            {
                                                "path": "/DP_SERVICELINE_KEY",
                                                "order": "ascending"
                                            }
                                        ],
                                        [
                                            {
                                                "path": "/Upper_OriginCity",
                                                "order": "ascending"
                                            },
                                            {
                                                "path": "/Upper_OriginCountry",
                                                "order": "ascending"
                                            }
                                        ],
                                        [
                                            {
                                                "path": "/Upper_DestinationCity",
                                                "order": "ascending"
                                            },
                                            {
                                                "path": "/Upper_DestinationCountry",
                                                "order": "ascending"
                                            }
                                        ],
                                        [
                                            {
                                                "path": "/OriginCity",
                                                "order": "ascending"
                                            },
                                            {
                                                "path": "/OriginCountry",
                                                "order": "ascending"
                                            },
                                            {
                                                "path": "/DestinationCity",
                                                "order": "ascending"
                                            },
                                            {
                                                "path": "/DestinationCountry",
                                                "order": "ascending"
                                            },
                                            {
                                                "path": "/consignee",
                                                "order": "ascending"
                                            }
                                        ],
                                        [
                                            {
                                                "path": "/SourceSystemKey",
                                                "order": "ascending"
                                            },
                                            {
                                                "path": "/AccountId",
                                                "order": "ascending"
                                            },
                                            {
                                                "path": "/IS_INBOUND",
                                                "order": "ascending"
                                            }
                                        ]
                                    ]
                                },
 'digital_summary_order_lines_delete' : { "indexingPolicy": 
                                {
                                    "indexingMode": "consistent",
                                    "automatic": True,
                                    "includedPaths": [
                                        {
                                            "path": "/*"
                                        }
                                    ],
                                    "excludedPaths": [
                                        {
                                            "path": "/\"_etag\"/?"
                                        }
                                    ],
                            "compositeIndexes": [
                                                    [
                                                        {
                                                            "path": "/Status",
                                                            "order": "ascending"
                                                        },
                                                        {
                                                            "path": "/id",
                                                            "order": "ascending"
                                                        }
                                                    ]
                                                ]
                                }   
                            }
}


# COMMAND ----------

# MAGIC %md ###END
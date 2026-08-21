# Databricks notebook source
# MAGIC %md
# MAGIC | Version | Date | UPS Id | Employee Name | Description |
# MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
# MAGIC | PS-0.1 | 2023-oct-17 | cw000001745 | Nikhil Dhand | Initial version for premium storage |
# MAGIC | PS-0.2 | 2023-Dec-11 | CW000001745 | Nikhil Dhand | variables for retry_decorator |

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
# MAGIC c13.0 : CW000004231@ups.com - added account_system_serviceline table </br>
# MAGIC c14.0 : CW000001914@ups.com - Changed the schema for account type digital table </br>
# MAGIC c15.0 : CW000003111@ups.com - Added a new bronze table splwms_wms_tracking_number

# COMMAND ----------

# MAGIC %md ###START

# COMMAND ----------

from pytz import timezone
import pytz
from datetime import datetime,timedelta
import uuid
from pyspark.sql.functions import date_format, current_timestamp, from_utc_timestamp, lit ,col ,expr ,input_file_name,split ,size,concat,when,sha1,row_number,collect_set, coalesce, md5, concat_ws #v0.3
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
bronze_db='sc360_uat.sc360_bronze_ps'
bronze_ec_db = 'sc360_uat.sc360_bronze'
silver_db='sc360_uat.sc360_silver_ps'
gold_db='sc360_uat.sc360_gold_ps'
gold_enhanced_db='sc360_gold'
metadata_db_en='sc360_uat.sc360_metadata'
metadata_db='sc360_uat.sc360_metadata_ps'
bronze_mailinnovations_db='sc360_uat.bronze_mailinnovations_ps'
bronze_smallpack_db='sc360_uat.bronze_smallpack'
bronze_coyote_db='sc360_uat.bronze_coyote'
gold_db_standard = 'sc360_uat.sc360_gold'
silver_db_standard='sc360_prd.sc360_silver'   #T1.0

# COMMAND ----------

# DBTITLE 1,Source to capture high watermarks
# splus_ec_source = 'splus_ec_ps'
splus_source = 'splus_ps'
# cosmos_source = 'sc360_cosmos_ps'
# mailinnovations_source = 'mailinnovations_ps' # Add by sanjay
# #coyote_source = 'coyote_ps'
# smallpack_source='smallpack_ps'

# COMMAND ----------

# DBTITLE 1,Base Paths premium
splus_interface_landing_incremental  = '/mnt/premium_storage/sc360/{region}/sasc360int/inbound/splus/incremental'
splus_interface_landing_historical   = '/mnt/premium_storage/sc360/{region}/sasc360int/inbound/splus/initial'
splus_dlt_errorFiles_initial         = '/mnt/premium_storage/sc360/{region}/sasc360int/inbound/splus/errorfiles/initial'
splus_dlt_errorFiles_incremental     = '/mnt/premium_storage/sc360/{region}/sasc360int/inbound/splus/errorfiles/incremental'
splus_dlt_checkpoints_initial        = '/mnt/premium_storage/sc360/{region}/sasc360/metadata/checkpoints/bronze/splus/initial'
splus_dlt_checkpoints_incremental    = '/mnt/premium_storage/sc360/{region}/sasc360/metadata/checkpoints/bronze/splus/incremental'
splus_dlt_metadata                   = '/mnt/premium_storage/sc360/{region}/sasc360/metadata/dlt/splus/dlt_control_splus.json'
splus_bronze_tables                  = '/mnt/premium_storage/sc360/{region}/sasc360/sc360/bronze/splus/'
splus_silver_tables                  = 'abfss://svs@sasc360slvuateastus2.dfs.core.windows.net/sc360_silver_ps/'
splus_gold_tables                    = 'abfss://svs@sasc360glduateastus2.dfs.core.windows.net/sc360_gold_ps/'
static_tables                        = '/mnt/premium_storage/sc360/{region}/sasc360/metadata/static_tables/sc360'
########################  Path for SPLUS EC #########################
splus_ec_interface_landing_incremental  = '/mnt/premium_storage/sc360/{region}/sasc360int/inbound/splus_ec/incremental'
splus_ec_interface_landing_historical   = '/mnt/premium_storage/sc360/{region}/sasc360int/inbound/splus_ec/initial'
splus_ec_dlt_errorFiles_initial         = '/mnt/premium_storage/sc360/{region}/sasc360int/inbound/splus_ec/errorfiles/initial'
splus_ec_dlt_errorFiles_incremental     = '/mnt/premium_storage/sc360/{region}/sasc360int/inbound/splus_ec/errorfiles/incremental'
splus_ec_dlt_checkpoints_initial        = '/mnt/premium_storage/sc360/{region}/sasc360/metadata/checkpoints/bronze/splus_ec/initial'
splus_ec_dlt_checkpoints_incremental    = '/mnt/premium_storage/sc360/{region}/sasc360/metadata/checkpoints/bronze/splus_ec/incremental'
splus_ec_dlt_metadata                   = '/mnt/premium_storage/sc360/{region}/sasc360/metadata/dlt/splus/dlt_control_ec.json'
splus_ec_bronze_tables                  = '/mnt/premium_storage/sc360/{region}/sasc360/sc360/bronze/splus_ec/'


# COMMAND ----------

# DBTITLE 1,master tables
master_tables ={
         'account_contact_map' : f'{metadata_db}.account_contact_map'
        ,'account_system' : f'{metadata_db}.account_system'
        ,'account_system_sl' : 'sc360_uat.sc360_metadata.account_system_serviceline' #c13.0
        ,'account_type_digital' : 'sc360_uat.sc360_metadata.account_type_digital'    #c14.0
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
       ,'splus_splwms_wms_tracking_number' : f'{bronze_db}.splus_splwms_wms_tracking_number'  #c15.0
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
    # ,'fact_carton' : f'{silver_db}.fact_carton'  #Added for sc360 access and governance
    # ,'fact_asn' : f'{silver_db}.fact_asn'  #Added for sc360 access and governance
    # ,'fact_inventory_replenishment' : f'{silver_db}.fact_inventory_replenishment'  #Added for sc360 access and governance
    # ,'fact_order_type' : f'{silver_db}.fact_order_type'  #Added for sc360 access and governance
    # ,'fact_receive_line' : f'{silver_db}.fact_receive_line'  #Added for sc360 access and governance
    # ,'fact_return' : f'{silver_db}.fact_return'  #Added for sc360 access and governance
    # ,'fact_cycle_count_scheduled' : f'{silver_db}.fact_cycle_count_scheduled'  #Added for sc360 access and governance
    # ,'fact_cycle_count_verified' : f'{silver_db}.fact_cycle_count_verified'  #Added for sc360 access and governance
    # ,'fact_replenishment' : f'{silver_db}.fact_replenishment'  #Added for sc360 access and governance
    # ,'fact_task_mgr' : f'{silver_db}.fact_task_mgr'  #Added for sc360 access and governance
    # ,'fact_wave' : f'{silver_db}.fact_wave'  #Added for sc360 access and governance
    # ,'fact_inventory' : f'{silver_db}.fact_inventory'  #Added for sc360 access and governance
    # ,'fact_cycle_count' : f'{silver_db}.fact_cycle_count'  #Added for sc360 access and governance
    # ,'fact_inventory_adjustment' : f'{silver_db}.fact_inventory_adjustment'  #Added for sc360 access and governance
    # ,'fact_putaway' : f'{silver_db}.fact_putaway'  #Added for sc360 access and governance
   }

# COMMAND ----------

# DBTITLE 1,gold tables
gold_table={
  'digital_summary_milestone_activity' : f'{gold_db}.digital_summary_milestone_activity'
 , 'digital_summary_milestone_activity_test' : f'{gold_db}.digital_summary_milestone_activity_test'
 ,'digital_summary_orders' : f'{gold_db}.digital_summary_orders'
 ,'digital_summary_inventory' : f'{gold_db}.digital_summary_inventory'
 ,'wip_activity_agg' : f'{gold_db}.wip_activity_agg'
 ,'wip_activity_agg_in' : f'{gold_db}.wip_activity_agg_in'
 ,'digital_summary_order_lines' : f'{gold_db}.digital_summary_order_lines'
 ,'digital_summary_transportation_references' : f'{gold_db}.digital_summary_transportation_references' #Added for Mercurygate
 ,'digital_summary_transportation_rates_charges' : f'{gold_db}.digital_summary_transportation_rates_charges' #Added for Mercurygate
 ,'digital_summary_transportation_callcheck' : f'{gold_db}.digital_summary_transportation_callcheck' #Added for Mercurygate
 ,'digital_summary_transport_details' : f'{gold_db}.digital_summary_transport_details' #Added for Mercurygate
#  ,'digital_shipment_document_details' : f'{gold_db}.digital_shipment_document_details' #Added for Mercurygate
,'digital_summary_orders_standard' : f'{gold_db_standard}.digital_summary_orders'
,'digital_summary_smallpack_orch' : f'{gold_db_standard}.digital_summary_smallpack_orch'
,'digital_summary_milestone_activity_orch' : f'{gold_db}.digital_summary_milestone_activity_orch'
}

# COMMAND ----------

# DBTITLE 1,Emerson Bronze Tables
emerson_tables ={
                   'emerson_shipment_device_details': f'{bronze_db}.__apply_changes_storage_emerson_shipment_device_details'
                }

# COMMAND ----------

#T2.0
standard_tables = {
    'dim_customer_standard' : f'{silver_db_standard}.dim_customer'
    ,'fact_order_standard'        : f'{silver_db_standard}.fact_order'
    ,'fact_milestone_activity_standard'        : f'{silver_db_standard}.fact_milestone_activity'
    ,'digital_summary_orders_standard' : f'{gold_db_standard}.digital_summary_orders'
    ,'digital_summary_smallpack_orch' : f'{gold_db_standard}.digital_summary_smallpack_orch'
    ,'map_milestone_activity_standard' : f'{metadata_db_en}.map_milestone_activity'
}

# COMMAND ----------

# DBTITLE 1,All source tables
source_tables={}
source_tables.update(master_tables)
source_tables.update(splus_tables)
source_tables.update(splus_ec_tables)
source_tables.update(bronze_mailinnovations_tables) #UPSIT_MIv1.0
source_tables.update(silver_tables)
source_tables.update(gold_table)
source_tables.update(standard_tables) #T2.0

# COMMAND ----------

source_optimize = {
 "map_carrierlevelofservice": {
         "table_name": f"{metadata_db}.map_carrierlevelofservice",
         "optimize": False,
         "optimize_columns": "MasterCarrierCode,MasterLevelOfServiceCode",
         "optimize_file_size": 134217728,
         "analyze": True,
         "analyze_column": "MasterCarrierCode,MasterLevelOfServiceCode"
     },
 "master_carrierlevelofservice": {
         "table_name": f"{metadata_db}.master_carrierlevelofservice",
         "optimize": False,
         "optimize_columns": "CarrierCode,ServiceLevelCode",
         "optimize_file_size": 134217728,
         "analyze": True,
         "analyze_column": "CarrierCode,ServiceLevelCode"
    },
  "wh_wip_mapping_activity": {
         "table_name": f"{metadata_db}.wh_wip_mapping_activity",
         "optimize": False,
         "optimize_columns": "",
         "optimize_file_size": 134217728,
         "analyze": True,
         "analyze_column": "ActivityName,ActivityCode,SOURCE_SYSTEM_KEY,MilestoneName"
     },
#  "map_multileg_customer": {
#          "table_name": f"{metadata_db}.map_multileg_customer",
#          "optimize": False,
#          "optimize_columns": "",
#          "optimize_file_size": 134217728,
#          "analyze": True,
#          "analyze_column": "CustomerAccountNumber"
#     }, 
  "map_transactiontype_milestone": {
         "table_name": f"{metadata_db}.map_transactiontype_milestone",
         "optimize": False,
         "optimize_columns": "",
         "optimize_file_size": 134217728,
         "analyze": True,
         "analyze_column": "TransactionTypeId,MilestoneOrder,MilestoneName"
     },
#  "map_carrier_srvclevel_ccg": {
#          "table_name": f"{metadata_db}.map_carrier_srvclevel_ccg",
#          "optimize": False,
#          "optimize_columns": "",
#          "optimize_file_size": 134217728,
#          "analyze": True,
#          "analyze_column": "ServiceLevel,Carrier"
#     },
  "account_type_digital": {
         "table_name": f"{metadata_db}.account_type_digital",
         "optimize": False,
         "optimize_columns": "",
         "optimize_file_size": 134217728,
         "analyze": True,
         "analyze_column": "Account_ID"
    },
#  "account_system_sl": {
#          "table_name": f"{metadata_db}.account_system_serviceline",
#          "optimize": False,
#          "optimize_columns": "ACCOUNT_NUMBER,SYSTEM_NAME",
#          "optimize_file_size": 134217728,
#          "analyze": True,
#          "analyze_column": "ACCOUNT_NUMBER,SYSTEM_NAME"
#      },
 "facility_system": {
         "table_name": f"{metadata_db}.facility_system",
         "optimize": False,
         "optimize_columns": "FACILITY_CODE,SYSTEM_NAME",
         "optimize_file_size": 134217728,
         "analyze": True,
         "analyze_column": "FACILITY_CODE,SYSTEM_NAME"
     },
 "map_milestone_activity": {
         "table_name": f"{metadata_db}.map_milestone_activity",
         "optimize": False,
         "optimize_columns": "ActivityCode,SOURCE_SYSTEM_KEY",
         "optimize_file_size": 134217728,
         "analyze": True,
         "analyze_column": "ActivityCode,SOURCE_SYSTEM_KEY,ActivityName"
     },

    "dim_customer": {
        "table_name": f"{silver_db}.dim_customer",
        "optimize": True,
        "optimize_columns": "CUSTOMER_ACCOUNT_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,CUSTOMER_ACCOUNT_SDUK,SOURCE_SYSTEM_KEY"
    },
    "dim_warehouse": {
        "table_name": f"{silver_db}.dim_warehouse",
        "optimize": True,
        "optimize_columns": "WAREHOUSE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,WAREHOUSE_SDUK,SOURCE_SYSTEM_KEY,GLD_WAREHOUSE_MAPPED_KEY"
    },
    "dim_item": {
        "table_name": f"{silver_db}.dim_item",
        "optimize": True,
        "optimize_columns": "ITEM_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,ITEM_SDUK,SOURCE_SYSTEM_KEY"
    },
    "fact_order_reference": {
        "table_name": f"{silver_db}.fact_order_reference",
        "optimize": True,
        "optimize_columns": "ORDER_REFERENCE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,SOURCE_SYSTEM_KEY,client_sduk"
    },
    "fact_inbound_line": {
        "table_name": f"{silver_db}.fact_inbound_line",
        "optimize": True,
        "optimize_columns": "INBOUND_LINE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,INBOUND_LINE_SDUK,ASN_HEADER_NUMBER,RCPT_HEADER_NUMBER,SOURCE_INBOUND_HEADER_NUMBER,CLIENT_SDUK"
    },
    "dim_carrier_los": {
        "table_name": f"{silver_db}.dim_carrier_los",
        "optimize": True,
        "optimize_columns": "CARRIER_LOS_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,CARRIER_LOS_SDUK,SOURCE_SYSTEM_KEY"
    },
    "dim_geo_location": {
        "table_name": f"{silver_db}.dim_geo_location",
        "optimize": True,
        "optimize_columns": "GEO_LOCATION_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,GEO_LOCATION_SDUK,SOURCE_SYSTEM_KEY"
    },
    "dim_service": {
        "table_name": f"{silver_db}.dim_service",
        "optimize": True,
        "optimize_columns": "SERVICE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SERVICE_SDUK,SOURCE_SYSTEM_KEY"
    },
    "fact_order": {
        "table_name": f"{silver_db}.fact_order",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,ORDER_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,SOURCE_SYSTEM_KEY,client_sduk,CUSTOMER_ORDER_NUMBER"
    },
    "fact_order_line": {
        "table_name": f"{silver_db}.fact_order_line",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,ORDER_LINE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,SOURCE_SYSTEM_KEY,CLIENT_SDUK,ITEM_SDUK"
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
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,tracking_number,source_system_key,client_sduk,order_sduk,LOAD_ID"
    },
    "fact_transportation_exception": {
        "table_name": f"{silver_db}.fact_transportation_exception",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,TRANSPORTATION_EXCEPTION_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,TRANSPORTATION_EXCEPTION_SDUK,SOURCE_SYSTEM_KEY,EXCEPTION_EVENT,client_sduk"
    },
    "fact_transportation": {
        "table_name": f"{silver_db}.fact_transportation",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,TRANSPORTATION_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,UPS_WMS_ORDER_NUMBER,SOURCE_SYSTEM_KEY,UPS_WMS_SOURCE_SYSTEM_KEY,client_sduk"
    },
    "fact_milestone_activity": {
        "table_name": f"{silver_db}.fact_milestone_activity",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,LOAD_TRACK_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UPS_ORDER_NUMBER,SOURCE_SYSTEM_KEY,CLIENT_SDUK,ACTIVITY_CODE"
    },
    "fact_inventory_snapshot": {
        "table_name": f"{silver_db}.fact_inventory_snapshot",
        "optimize": False,
        "optimize_columns": "CLIENT_KEY,ITEM_KEY", #c1.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,ITEM_KEY,SOURCE_SYSTEM_KEY,WAREHOUSE_SDUK"
    },
    "digital_summary_milestone_activity_test": {
        "table_name": f"{gold_db}.digital_summary_milestone_activity_test",
        "optimize": True,
        #"optimize_columns": "SourceSystemKey,UPSOrderNumber",
        "optimize_columns": "UPSOrderNumber",  #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UpsOrderNumber,SourceSystemKey,AccountId,MilestoneOrder,client_sduk,ActivityDate,ActivityName,ActivityCode,MilestoneName"
    },
    "digital_summary_milestone_activity": {
        "table_name": f"{gold_db}.digital_summary_milestone_activity",
        "optimize": True,
        #"optimize_columns": "SourceSystemKey,UPSOrderNumber",
        "optimize_columns": "UPSOrderNumber",  #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UpsOrderNumber,SourceSystemKey,AccountId,MilestoneOrder,client_sduk,ActivityDate,ActivityName,ActivityCode,MilestoneName"
    },
    "digital_summary_milestone_activity_orch": {
        "table_name": f"{gold_db}.digital_summary_milestone_activity_orch",
        "optimize": True,
        #"optimize_columns": "SourceSystemKey,UPSOrderNumber",
        "optimize_columns": "UPSOrderNumber",  #c2.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,UpsOrderNumber,SourceSystemKey,AccountId,MilestoneOrder,client_sduk,ActivityDate,ActivityName,ActivityCode,MilestoneName"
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
        "analyze_column": "dl_update_timestamp,upsordernumber,SourceSystemKey,ReceiptNumber"
    },
    #added for MGate Optimization
    "fact_transport_details": {
        "table_name": f"{silver_db}.fact_transport_details",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,SHIPMENT_SDUK", #c1.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,CLIENT_ASN,source_system_key,UPS_ORDER_NUMBER,SHIPMENT_SDUK"
    },
    "fact_transportation_rates_charges": {
        "table_name": f"{silver_db}.fact_transportation_rates_charges",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,CHARGE_SDUK", #c1.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SOURCE_SYSTEM_KEY,UPS_ORDER_NUMBER"
    },
    "fact_shipment_document_details": {
        "table_name": f"{silver_db}.fact_shipment_document_details",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,DOCUMENT_DETAILS_SDUK", #c1.0
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SOURCE_SYSTEM_KEY,UPS_ORDER_NUMBER"
    },
    "fact_transportation_references": {
        "table_name": f"{silver_db}.fact_transportation_references",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,REFERENCE_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SOURCE_SYSTEM_KEY,UPS_ORDER_NUMBER,LOAD_ID"
    },
    "fact_transportation_callcheck": {
        "table_name": f"{silver_db}.fact_transportation_callcheck",
        "optimize": True,
        "optimize_columns": "UPS_ORDER_NUMBER,CALLCHECK_SDUK",
        "optimize_file_size": 134217728,
        "analyze": True,
        "analyze_column": "dl_update_timestamp,SOURCE_SYSTEM_KEY,UPS_ORDER_NUMBER"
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
        "analyze_column": "dl_update_timestamp,UPSOrderNumber,SOURCESYSTEMKEY,client_sduk"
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
                                            "path": "/IS_INBOUND",
                                            "order": "ascending"
                                        }
                                    ]
                                    ]
                                }   
                            },
 'digital_summary_milestone_activity_test' : { "indexingPolicy": 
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
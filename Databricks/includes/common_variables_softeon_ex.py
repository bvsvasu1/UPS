# Databricks notebook source
# MAGIC %md
# MAGIC <b>Amit Srivastava - cw000008661
# MAGIC <br>Common variables for Ex tables

# COMMAND ----------

bronze_sfteu_db='sc360_uat.bronze_sfteu'
silver_db='sc360_uat.sc360_silver' 

# COMMAND ----------

# DBTITLE 1,bronze EU tables
sfteu_tables = {
        'SFTEU_CARRIER_EX' : f'{bronze_sfteu_db}.SFTEU_CARRIER_EX_TBL'
        ,'SFTEU_CARR_DELIVERY_EX' : f'{bronze_sfteu_db}.SFTEU_CARR_DELIVERY_EX_TBL'
        ,'SFTEU_COMPANY_EX' : f'{bronze_sfteu_db}.SFTEU_COMPANY_EX_TBL'
        ,'SFTEU_ADDRESS_EX' : f'{bronze_sfteu_db}.SFTEU_ADDRESS_EX_TBL'
        ,'SFTEU_SKU_PROFILE_EX' : f'{bronze_sfteu_db}.SFTEU_SKU_PROFILE_EX_TBL'
        ,'SFTEU_WHSE_BLDG_EX' : f'{bronze_sfteu_db}.SFTEU_WHSE_BLDG_EX_TBL'
        ,'SFTEU_RCV_PO_ASN_DTL_EX' : f'{bronze_sfteu_db}.SFTEU_RCV_PO_ASN_DTL_EX_TBL'
        ,'SFTEU_PCN_DTL_EX' : f'{bronze_sfteu_db}.SFTEU_PCN_DTL_EX_TBL'
        ,'SFTEU_PCN_HDR_EX' : f'{bronze_sfteu_db}.SFTEU_PCN_HDR_EX_TBL'
        ,'SFTEU_ORDER_GROUP_HDR_EX' : f'{bronze_sfteu_db}.SFTEU_ORDER_GROUP_HDR_EX_TBL'
        ,'SFTEU_SPN_HDR_EX' : f'{bronze_sfteu_db}.SFTEU_SPN_HDR_EX_TBL'
        ,'SFTEU_LOCATION_INFO_EX' : f'{bronze_sfteu_db}.SFTEU_LOCATION_INFO_EX_TBL'
        ,'SFTEU_CCNT_GEN_EX' : f'{bronze_sfteu_db}.SFTEU_CCNT_GEN_EX_TBL'
        ,'SFTEU_CCNT_SCHEDULE_EX' : f'{bronze_sfteu_db}.SFTEU_CCNT_SCHEDULE_EX_TBL'
        ,'SFTEU_CCNT_VERIFY_EX' : f'{bronze_sfteu_db}.SFTEU_CCNT_VERIFY_EX_TBL'
        ,'SFTEU_RCV_HDR_EX' : f'{bronze_sfteu_db}.SFTEU_RCV_HDR_EX_TBL'
        ,'SFTEU_RCV_DTL_EX' : f'{bronze_sfteu_db}.SFTEU_RCV_DTL_EX_TBL'
        ,'SFTEU_PALLET_DTL_EX' : f'{bronze_sfteu_db}.SFTEU_PALLET_DTL_EX_TBL'
        ,'SFTEU_PALLET_HDR_EX' : f'{bronze_sfteu_db}.SFTEU_PALLET_HDR_EX_TBL'
        ,'SFTEU_LOC_PAL_EX' : f'{bronze_sfteu_db}.SFTEU_LOC_PAL_EX_TBL'
        ,'SFTEU_LOC_TYPE_INFO_EX' : f'{bronze_sfteu_db}.SFTEU_LOC_TYPE_INFO_EX_TBL'
        ,'SFTEU_INV_TRANSACTION_EX' : f'{bronze_sfteu_db}.SFTEU_INV_TRANSACTION_EX_TBL'
        ,'SFTEU_TRANS_CD_GL_EX' : f'{bronze_sfteu_db}.SFTEU_TRANS_CD_GL_EX_TBL'
        ,'SFTEU_REPLENISHMENT_REQUEST_EX' : f'{bronze_sfteu_db}.SFTEU_REPLENISHMENT_REQUEST_EX_TBL'
        ,'SFTEU_REPLENISHMENT_REQUEST_DTL_EX' : f'{bronze_sfteu_db}.SFTEU_REPLENISHMENT_REQUEST_DTL_EX_TBL'
        ,'SFTEU_PO_HEADER_EX' : f'{bronze_sfteu_db}.SFTEU_PO_HEADER_EX_TBL'
        ,'SFTEU_ORDER_SUB_TYPE_INFO_EX' : f'{bronze_sfteu_db}.SFTEU_ORDER_SUB_TYPE_INFO_EX_TBL'
        ,'SFTEU_COMPANY_BLDG_MAP_EX' : f'{bronze_sfteu_db}.SFTEU_COMPANY_BLDG_MAP_EX_TBL'
        ,'SFTEU_ORDER_DETAIL_EX' : f'{bronze_sfteu_db}.SFTEU_ORDER_DETAIL_EX_TBL'
        ,'SFTEU_ORDER_HEADER_EX' : f'{bronze_sfteu_db}.SFTEU_ORDER_HEADER_EX_TBL'
        ,'SFTEU_PCN_ORDER_MAP_EX' : f'{bronze_sfteu_db}.SFTEU_PCN_ORDER_MAP_EX_TBL'
        ,'SFTEU_PCN_SRLNO_DTL_EX' : f'{bronze_sfteu_db}.SFTEU_PCN_SRLNO_DTL_EX_TBL'
        ,'SFTEU_SKU_GROUPS_EX' : f'{bronze_sfteu_db}.SFTEU_SKU_GROUPS_EX_TBL'
        ,'SFTEU_PALLET_XFER_LOG_EX' : f'{bronze_sfteu_db}.SFTEU_PALLET_XFER_LOG_EX_TBL'
        ,'SFTEU_REPLENISHMENT_PARAM_EX' : f'{bronze_sfteu_db}.SFTEU_REPLENISHMENT_PARAM_EX_TBL'
        ,'SFTEU_TRUCK_ORDER_GROUP_MAP_EX' : f'{bronze_sfteu_db}.SFTEU_TRUCK_ORDER_GROUP_MAP_EX_TBL'
        ,'SFTEU_EDI_RECEIPT_DTL_EX' : f'{bronze_sfteu_db}.SFTEU_EDI_RECEIPT_DTL_EX_TBL'
        ,'SFTEU_TASK_MGR_HDR_EX' : f'{bronze_sfteu_db}.SFTEU_TASK_MGR_HDR_EX_TBL'
        ,'SFTEU_TASK_MGR_DTL_EX' : f'{bronze_sfteu_db}.SFTEU_TASK_MGR_DTL_EX_TBL'
        ,'SFTEU_ORDER_RELEASE_INSTANCE_EX' : f'{bronze_sfteu_db}.SFTEU_ORDER_RELEASE_INSTANCE_EX_TBL'
        ,'SFTEU_WORK_GROUP_EX' : f'{bronze_sfteu_db}.SFTEU_WORK_GROUP_EX_TBL'
        ,'SFTEU_WAVE_LAUNCH_INSTANCE_EX' : f'{bronze_sfteu_db}.SFTEU_WAVE_LAUNCH_INSTANCE_EX_TBL'
        ,'SFTEU_WORK_GROUP2_HDR_EX' : f'{bronze_sfteu_db}.SFTEU_WORK_GROUP2_HDR_EX_TBL'
        ,'SFTEU_WORK_GROUP2_DTL_EX' : f'{bronze_sfteu_db}.SFTEU_WORK_GROUP2_DTL_EX_TBL'
        ,'SFTEU_PICK_ROUTE_ZONE_GRP_MAP_EX' : f'{bronze_sfteu_db}.SFTEU_PICK_ROUTE_ZONE_GRP_MAP_EX_TBL'
        ,'SFTEU_SHIPPER_HEADER_EX' : f'{bronze_sfteu_db}.SFTEU_SHIPPER_HEADER_EX_TBL'
        ,'SFTEU_BATCH_PICKING_LOG_EX' : f'{bronze_sfteu_db}.SFTEU_BATCH_PICKING_LOG_EX_TBL'
        ,'SFTEU_ORDER_STATUS_HISTORY_EX' : f'{bronze_sfteu_db}.SFTEU_ORDER_STATUS_HISTORY_EX_TBL'
        ,'SFTEU_PALLET_HOLD_DTL_EX' : f'{bronze_sfteu_db}.SFTEU_PALLET_HOLD_DTL_EX_TBL'
        ,'SFTEU_SKU_GROUP_INV_EX' : f'{bronze_sfteu_db}.SFTEU_SKU_GROUP_INV_EX_TBL'
}

# COMMAND ----------

sfteu_inv_tables = {
        'SFTEU_SKU_PROFILE_EX_INV' : f'{bronze_sfteu_db}.SFTEU_SKU_PROFILE_EX_TBL_INV'
        ,'SFTEU_LOCATION_INFO_EX_INV' : f'{bronze_sfteu_db}.SFTEU_LOCATION_INFO_EX_TBL_INV'
        ,'SFTEU_LOC_PAL_EX_INV' : f'{bronze_sfteu_db}.SFTEU_LOC_PAL_EX_TBL_INV'
        ,'SFTEU_LOC_TYPE_INFO_EX_INV' : f'{bronze_sfteu_db}.SFTEU_LOC_TYPE_INFO_EX_TBL_INV'
        ,'SFTEU_PALLET_HOLD_DTL_EX_INV' : f'{bronze_sfteu_db}.SFTEU_PALLET_HOLD_DTL_EX_TBL_INV'
        ,'SFTEU_SKU_GROUPS_EX_INV' : f'{bronze_sfteu_db}.SFTEU_SKU_GROUPS_EX_TBL_INV'
        ,'SFTEU_SKU_GROUP_INV_EX_INV' : f'{bronze_sfteu_db}.SFTEU_SKU_GROUP_INV_EX_TBL_INV'
        ,'SFTEU_PALLET_DTL_EX_INV' : f'{bronze_sfteu_db}.SFTEU_PALLET_DTL_EX_TBL_INV'
        ,'SFTEU_PALLET_HDR_EX_INV' : f'{bronze_sfteu_db}.SFTEU_PALLET_HDR_EX_TBL_INV'
}

# COMMAND ----------

# DBTITLE 1,silver tables Override
silver_tables ={
       'dim_customer_ex' : f'{silver_db}.dim_customer'
      ,'dim_warehouse_ex': f'{silver_db}.dim_warehouse'
      ,'dim_item_ex'     : f'{silver_db}.dim_item'
      ,'fact_order_reference_ex'     : f'{silver_db}.fact_order_reference'
      ,'fact_inbound_line_ex'        : f'{silver_db}.fact_inbound_line'
      ,'dim_carrier_los_ex'        : f'{silver_db}.dim_carrier_los'
      ,'dim_geo_location_ex'        : f'{silver_db}.dim_geo_location'
      ,'dim_service_ex'        : f'{silver_db}.dim_service'
      ,'fact_order_ex'        : f'{silver_db}.fact_order'
      ,'fact_order_line_ex'        : f'{silver_db}.fact_order_line'
      ,'fact_order_line_details_ex'        : f'{silver_db}.fact_order_line_details'
      ,'fact_shipment_ex'        : f'{silver_db}.fact_shipment'
      ,'fact_transportation_exception_ex'        : f'{silver_db}.fact_transportation_exception'
      ,'fact_transportation_ex'        : f'{silver_db}.fact_transportation'
      ,'fact_milestone_activity_ex'        : f'{silver_db}.fact_milestone_activity',
      'fact_inventory_snapshot_ex'        : f'{silver_db}.fact_inventory_snapshot_ex',
      'dim_codes_dtl_master_ex'        : f'{silver_db}.dim_codes_dtl_master',    # Added for sfteon DOM
      'dim_custom_codes_dtl_master_ex'        : f'{silver_db}.dim_custom_codes_dtl_master'    # Added for sfteon DOM
   }

# COMMAND ----------

volumes_path ={
        'softeon_uspzn_dlt_metadata' : f'/Volumes/sc360_uat/default/softeon-sfteu_volume/dlt_control_sfteu_DML.json'
        ,'purge_details_dlt_metadata' : f'/Volumes/sc360_uat/default/purge_config_volume/purge_config_softeon.json'
   }

# COMMAND ----------

source_tables_sfteu_ex ={}
source_tables_sfteu_ex.update(sfteu_tables)
source_tables_sfteu_ex.update(silver_tables)
source_tables_sfteu_ex.update(volumes_path)
source_tables_sfteu_ex.update(sfteu_inv_tables)
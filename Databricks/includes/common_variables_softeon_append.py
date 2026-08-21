# Databricks notebook source
# DBTITLE 1,Overrride Databases
#bronze_db='bronze_softeon'
# silver_db='sc360_silver_uspzn'  #temporary
# silver_db='sc360_silver_uspzn_new'  #temporary
#gold_db='sc360_gold_softeon'
#metadata_db='sc360_metadata'
#bronze_ec_db = 'bronze_ec'

# COMMAND ----------

# DBTITLE 1,Bronze Databases
# bronze_uspzn_db='bronze_uspzn'
bronze_uspzn_db='sc360_uat.bronze_uspzn_latency'
bronze_uspzn2_db='sc360_uat.bronze_uspzn2'
bronze_swaroski_db='sc360_uat.bronze_swaroski'
bronze_sftbrik_db='sc360_uat.bronze_sftbrik'
bronze_sftapac_db='sc360_uat.bronze_sftapac'
bronze_sftapac2_db='sc360_uat.bronze_sftapac2'
bronze_sfteu_db='sc360_uat.bronze_sfteu'
bronze_dom_db='sc360_uat.bronze_dom'
bronze_softeon_postsales_db='sc360_uat.bronze_softeon_postsales'
bronze_uspzn3_db='sc360_uat.bronze_uspzn3'
#gold_db='sc360_gold_softeon'

# COMMAND ----------

# DBTITLE 1,bronze USPZN tables
uspzn_tables ={
         'USPZN_CARRIER' : f'{bronze_uspzn_db}.USPZN_CARRIER'
        ,'USPZN_CARR_DELIVERY' : f'{bronze_uspzn_db}.USPZN_CARR_DELIVERY'
        ,'USPZN_COMPANY' : f'{bronze_uspzn_db}.USPZN_COMPANY'
        ,'USPZN_ADDRESS' : f'{bronze_uspzn_db}.USPZN_ADDRESS'
        ,'USPZN_SKU_PROFILE' : f'{bronze_uspzn_db}.USPZN_SKU_PROFILE'
        ,'USPZN_WHSE_BLDG' : f'{bronze_uspzn_db}.USPZN_WHSE_BLDG'
        ,'USPZN_RCV_PO_ASN_DTL' : f'{bronze_uspzn_db}.USPZN_RCV_PO_ASN_DTL'
        ,'USPZN_PCN_DTL' : f'{bronze_uspzn_db}.USPZN_PCN_DTL'
        ,'USPZN_PCN_HDR' : f'{bronze_uspzn_db}.USPZN_PCN_HDR'
        ,'USPZN_ORDER_GROUP_HDR' : f'{bronze_uspzn_db}.USPZN_ORDER_GROUP_HDR'
        ,'USPZN_SPN_HDR' : f'{bronze_uspzn_db}.USPZN_SPN_HDR'
        ,'USPZN_LOCATION_INFO' : f'{bronze_uspzn_db}.USPZN_LOCATION_INFO'
        ,'USPZN_CCNT_GEN' : f'{bronze_uspzn_db}.USPZN_CCNT_GEN'
        ,'USPZN_CCNT_SCHEDULE' : f'{bronze_uspzn_db}.USPZN_CCNT_SCHEDULE'
        ,'USPZN_CCNT_VERIFY' : f'{bronze_uspzn_db}.USPZN_CCNT_VERIFY'
        ,'USPZN_RCV_HDR' : f'{bronze_uspzn_db}.USPZN_RCV_HDR'
        ,'USPZN_RCV_DTL' : f'{bronze_uspzn_db}.USPZN_RCV_DTL'
        ,'USPZN_PALLET_DTL' : f'{bronze_uspzn_db}.USPZN_PALLET_DTL'
        ,'USPZN_PALLET_HDR' : f'{bronze_uspzn_db}.USPZN_PALLET_HDR'
        ,'USPZN_LOC_PAL' : f'{bronze_uspzn_db}.USPZN_LOC_PAL'
        ,'USPZN_LOC_TYPE_INFO' : f'{bronze_uspzn_db}.USPZN_LOC_TYPE_INFO'
        ,'USPZN_INV_TRANSACTION' : f'{bronze_uspzn_db}.USPZN_INV_TRANSACTION'
        ,'USPZN_TRANS_CD_GL' : f'{bronze_uspzn_db}.USPZN_TRANS_CD_GL'
        ,'USPZN_REPLENISHMENT_REQUEST' : f'{bronze_uspzn_db}.USPZN_REPLENISHMENT_REQUEST'
        ,'USPZN_REPLENISHMENT_REQUEST_DTL' : f'{bronze_uspzn_db}.USPZN_REPLENISHMENT_REQUEST_DTL'
        ,'USPZN_PO_HEADER' : f'{bronze_uspzn_db}.USPZN_PO_HEADER'
        ,'USPZN_ORDER_SUB_TYPE_INFO' : f'{bronze_uspzn_db}.USPZN_ORDER_SUB_TYPE_INFO'
        ,'USPZN_COMPANY_BLDG_MAP' : f'{bronze_uspzn_db}.USPZN_COMPANY_BLDG_MAP'
        ,'USPZN_ORDER_DETAIL' : f'{bronze_uspzn_db}.USPZN_ORDER_DETAIL'
        ,'USPZN_ORDER_HEADER' : f'{bronze_uspzn_db}.USPZN_ORDER_HEADER'
        ,'USPZN_PCN_ORDER_MAP' : f'{bronze_uspzn_db}.USPZN_PCN_ORDER_MAP'
        ,'USPZN_PCN_SRLNO_DTL' : f'{bronze_uspzn_db}.USPZN_PCN_SRLNO_DTL'
        ,'USPZN_SKU_GROUPS' : f'{bronze_uspzn_db}.USPZN_SKU_GROUPS'
        ,'USPZN_PALLET_XFER_LOG' : f'{bronze_uspzn_db}.USPZN_PALLET_XFER_LOG'
        ,'USPZN_REPLENISHMENT_PARAM' : f'{bronze_uspzn_db}.USPZN_REPLENISHMENT_PARAM'
        ,'USPZN_TRUCK_ORDER_GROUP_MAP' : f'{bronze_uspzn_db}.USPZN_TRUCK_ORDER_GROUP_MAP'
        ,'USPZN_EDI_RECEIPT_DTL' : f'{bronze_uspzn_db}.USPZN_EDI_RECEIPT_DTL'
        ,'USPZN_TASK_MGR_HDR' : f'{bronze_uspzn_db}.USPZN_TASK_MGR_HDR'
        ,'USPZN_TASK_MGR_DTL' : f'{bronze_uspzn_db}.USPZN_TASK_MGR_DTL'
        ,'USPZN_ORDER_RELEASE_INSTANCE' : f'{bronze_uspzn_db}.USPZN_ORDER_RELEASE_INSTANCE'
        ,'USPZN_WORK_GROUP' : f'{bronze_uspzn_db}.USPZN_WORK_GROUP'
        ,'USPZN_WAVE_LAUNCH_INSTANCE' : f'{bronze_uspzn_db}.USPZN_WAVE_LAUNCH_INSTANCE'
        ,'USPZN_WORK_GROUP2_HDR' : f'{bronze_uspzn_db}.USPZN_WORK_GROUP2_HDR'
        ,'USPZN_WORK_GROUP2_DTL' : f'{bronze_uspzn_db}.USPZN_WORK_GROUP2_DTL'
        ,'USPZN_PICK_ROUTE_ZONE_GRP_MAP' : f'{bronze_uspzn_db}.USPZN_PICK_ROUTE_ZONE_GRP_MAP'
        ,'USPZN_SHIPPER_HEADER' : f'{bronze_uspzn_db}.USPZN_SHIPPER_HEADER'
        ,'USPZN_BATCH_PICKING_LOG' : f'{bronze_uspzn_db}.USPZN_BATCH_PICKING_LOG'
        ,'USPZN_ORDER_STATUS_HISTORY' : f'{bronze_uspzn_db}.USPZN_ORDER_STATUS_HISTORY'
        ,'USPZN_PALLET_HOLD_DTL' : f'{bronze_uspzn_db}.uspzn_PALLET_HOLD_DTL'
        ,'USPZN_SKU_GROUP_INV' : f'{bronze_uspzn_db}.uspzn_SKU_GROUP_INV'
}

# COMMAND ----------

# DBTITLE 1,bronze SWAROSKI tables
swaroski_tables ={
         'SWAROSKI_CARRIER' : f'{bronze_swaroski_db}.SWAROSKI_CARRIER'
        ,'SWAROSKI_CARR_DELIVERY' : f'{bronze_swaroski_db}.SWAROSKI_CARR_DELIVERY'
        ,'SWAROSKI_COMPANY' : f'{bronze_swaroski_db}.SWAROSKI_COMPANY'
        ,'SWAROSKI_ADDRESS' : f'{bronze_swaroski_db}.SWAROSKI_ADDRESS'
        ,'SWAROSKI_SKU_PROFILE' : f'{bronze_swaroski_db}.SWAROSKI_SKU_PROFILE'
        ,'SWAROSKI_WHSE_BLDG' : f'{bronze_swaroski_db}.SWAROSKI_WHSE_BLDG'
        ,'SWAROSKI_RCV_PO_ASN_DTL' : f'{bronze_swaroski_db}.SWAROSKI_RCV_PO_ASN_DTL'
        ,'SWAROSKI_PCN_DTL' : f'{bronze_swaroski_db}.SWAROSKI_PCN_DTL'
        ,'SWAROSKI_PCN_HDR' : f'{bronze_swaroski_db}.SWAROSKI_PCN_HDR'
        ,'SWAROSKI_ORDER_GROUP_HDR' : f'{bronze_swaroski_db}.SWAROSKI_ORDER_GROUP_HDR'
        ,'SWAROSKI_SPN_HDR' : f'{bronze_swaroski_db}.SWAROSKI_SPN_HDR'
        ,'SWAROSKI_LOCATION_INFO' : f'{bronze_swaroski_db}.SWAROSKI_LOCATION_INFO'
        ,'SWAROSKI_CCNT_GEN' : f'{bronze_swaroski_db}.SWAROSKI_CCNT_GEN'
        ,'SWAROSKI_CCNT_SCHEDULE' : f'{bronze_swaroski_db}.SWAROSKI_CCNT_SCHEDULE'
        ,'SWAROSKI_CCNT_VERIFY' : f'{bronze_swaroski_db}.SWAROSKI_CCNT_VERIFY'
        ,'SWAROSKI_RCV_HDR' : f'{bronze_swaroski_db}.SWAROSKI_RCV_HDR'
        ,'SWAROSKI_RCV_DTL' : f'{bronze_swaroski_db}.SWAROSKI_RCV_DTL'
        ,'SWAROSKI_PALLET_DTL' : f'{bronze_swaroski_db}.SWAROSKI_PALLET_DTL'
        ,'SWAROSKI_PALLET_HDR' : f'{bronze_swaroski_db}.SWAROSKI_PALLET_HDR'
        ,'SWAROSKI_LOC_PAL' : f'{bronze_swaroski_db}.SWAROSKI_LOC_PAL'
        ,'SWAROSKI_LOC_TYPE_INFO' : f'{bronze_swaroski_db}.SWAROSKI_LOC_TYPE_INFO'
        ,'SWAROSKI_INV_TRANSACTION' : f'{bronze_swaroski_db}.SWAROSKI_INV_TRANSACTION'
        ,'SWAROSKI_TRANS_CD_GL' : f'{bronze_swaroski_db}.SWAROSKI_TRANS_CD_GL'
        ,'SWAROSKI_REPLENISHMENT_REQUEST' : f'{bronze_swaroski_db}.SWAROSKI_REPLENISHMENT_REQUEST'
        ,'SWAROSKI_REPLENISHMENT_REQUEST_DTL' : f'{bronze_swaroski_db}.SWAROSKI_REPLENISHMENT_REQUEST_DTL'
        ,'SWAROSKI_PO_HEADER' : f'{bronze_swaroski_db}.SWAROSKI_PO_HEADER'
        ,'SWAROSKI_ORDER_SUB_TYPE_INFO' : f'{bronze_swaroski_db}.SWAROSKI_ORDER_SUB_TYPE_INFO'
        ,'SWAROSKI_COMPANY_BLDG_MAP' : f'{bronze_swaroski_db}.SWAROSKI_COMPANY_BLDG_MAP'
        ,'SWAROSKI_ORDER_DETAIL' : f'{bronze_swaroski_db}.SWAROSKI_ORDER_DETAIL'
        ,'SWAROSKI_ORDER_HEADER' : f'{bronze_swaroski_db}.SWAROSKI_ORDER_HEADER'
        ,'SWAROSKI_PCN_ORDER_MAP' : f'{bronze_swaroski_db}.SWAROSKI_PCN_ORDER_MAP'
        ,'SWAROSKI_PCN_SRLNO_DTL' : f'{bronze_swaroski_db}.SWAROSKI_PCN_SRLNO_DTL'
        ,'SWAROSKI_SKU_GROUPS' : f'{bronze_swaroski_db}.SWAROSKI_SKU_GROUPS'
        ,'SWAROSKI_PALLET_XFER_LOG' : f'{bronze_swaroski_db}.SWAROSKI_PALLET_XFER_LOG'
        ,'SWAROSKI_REPLENISHMENT_PARAM' : f'{bronze_swaroski_db}.SWAROSKI_REPLENISHMENT_PARAM'
        ,'SWAROSKI_TRUCK_ORDER_GROUP_MAP' : f'{bronze_swaroski_db}.SWAROSKI_TRUCK_ORDER_GROUP_MAP'
        ,'SWAROSKI_EDI_RECEIPT_DTL' : f'{bronze_swaroski_db}.SWAROSKI_EDI_RECEIPT_DTL'
        ,'SWAROSKI_TASK_MGR_HDR' : f'{bronze_swaroski_db}.SWAROSKI_TASK_MGR_HDR'
        ,'SWAROSKI_TASK_MGR_DTL' : f'{bronze_swaroski_db}.SWAROSKI_TASK_MGR_DTL'
        ,'SWAROSKI_ORDER_RELEASE_INSTANCE' : f'{bronze_swaroski_db}.SWAROSKI_ORDER_RELEASE_INSTANCE'
        ,'SWAROSKI_WORK_GROUP' : f'{bronze_swaroski_db}.SWAROSKI_WORK_GROUP'
        ,'SWAROSKI_WAVE_LAUNCH_INSTANCE' : f'{bronze_swaroski_db}.SWAROSKI_WAVE_LAUNCH_INSTANCE'
        ,'SWAROSKI_WORK_GROUP2_HDR' : f'{bronze_swaroski_db}.SWAROSKI_WORK_GROUP2_HDR'
        ,'SWAROSKI_WORK_GROUP2_DTL' : f'{bronze_swaroski_db}.SWAROSKI_WORK_GROUP2_DTL'
        ,'SWAROSKI_PICK_ROUTE_ZONE_GRP_MAP' : f'{bronze_swaroski_db}.SWAROSKI_PICK_ROUTE_ZONE_GRP_MAP'
        ,'SWAROSKI_SHIPPER_HEADER' : f'{bronze_swaroski_db}.SWAROSKI_SHIPPER_HEADER'
        ,'SWAROSKI_BATCH_PICKING_LOG' : f'{bronze_swaroski_db}.SWAROSKI_BATCH_PICKING_LOG'
        ,'SWAROSKI_ORDER_STATUS_HISTORY' : f'{bronze_swaroski_db}.SWAROSKI_ORDER_STATUS_HISTORY'
        ,'SWAROSKI_PALLET_HOLD_DTL' : f'{bronze_swaroski_db}.SWAROSKI_PALLET_HOLD_DTL'
        ,'SWAROSKI_SKU_GROUP_INV' : f'{bronze_swaroski_db}.SWAROSKI_SKU_GROUP_INV'
}

# COMMAND ----------

# DBTITLE 1,bronze BRIKSTOCK tables
sftbrik_tables ={
         'SFTBRIK_CARRIER' : f'{bronze_sftbrik_db}.SFTBRIK_CARRIER'
        ,'SFTBRIK_CARR_DELIVERY' : f'{bronze_sftbrik_db}.SFTBRIK_CARR_DELIVERY'
        ,'SFTBRIK_COMPANY' : f'{bronze_sftbrik_db}.SFTBRIK_COMPANY'
        ,'SFTBRIK_ADDRESS' : f'{bronze_sftbrik_db}.SFTBRIK_ADDRESS'
        ,'SFTBRIK_SKU_PROFILE' : f'{bronze_sftbrik_db}.SFTBRIK_SKU_PROFILE'
        ,'SFTBRIK_WHSE_BLDG' : f'{bronze_sftbrik_db}.SFTBRIK_WHSE_BLDG'
        ,'SFTBRIK_RCV_PO_ASN_DTL' : f'{bronze_sftbrik_db}.SFTBRIK_RCV_PO_ASN_DTL'
        ,'SFTBRIK_PCN_DTL' : f'{bronze_sftbrik_db}.SFTBRIK_PCN_DTL'
        ,'SFTBRIK_PCN_HDR' : f'{bronze_sftbrik_db}.SFTBRIK_PCN_HDR'
        ,'SFTBRIK_ORDER_GROUP_HDR' : f'{bronze_sftbrik_db}.SFTBRIK_ORDER_GROUP_HDR'
        ,'SFTBRIK_SPN_HDR' : f'{bronze_sftbrik_db}.SFTBRIK_SPN_HDR'
        ,'SFTBRIK_LOCATION_INFO' : f'{bronze_sftbrik_db}.SFTBRIK_LOCATION_INFO'
        ,'SFTBRIK_CCNT_GEN' : f'{bronze_sftbrik_db}.SFTBRIK_CCNT_GEN'
        ,'SFTBRIK_CCNT_SCHEDULE' : f'{bronze_sftbrik_db}.SFTBRIK_CCNT_SCHEDULE'
        ,'SFTBRIK_CCNT_VERIFY' : f'{bronze_sftbrik_db}.SFTBRIK_CCNT_VERIFY'
        ,'SFTBRIK_RCV_HDR' : f'{bronze_sftbrik_db}.SFTBRIK_RCV_HDR'
        ,'SFTBRIK_RCV_DTL' : f'{bronze_sftbrik_db}.SFTBRIK_RCV_DTL'
        ,'SFTBRIK_PALLET_DTL' : f'{bronze_sftbrik_db}.SFTBRIK_PALLET_DTL'
        ,'SFTBRIK_PALLET_HDR' : f'{bronze_sftbrik_db}.SFTBRIK_PALLET_HDR'
        ,'SFTBRIK_LOC_PAL' : f'{bronze_sftbrik_db}.SFTBRIK_LOC_PAL'
        ,'SFTBRIK_LOC_TYPE_INFO' : f'{bronze_sftbrik_db}.SFTBRIK_LOC_TYPE_INFO'
        ,'SFTBRIK_INV_TRANSACTION' : f'{bronze_sftbrik_db}.SFTBRIK_INV_TRANSACTION'
        ,'SFTBRIK_TRANS_CD_GL' : f'{bronze_sftbrik_db}.SFTBRIK_TRANS_CD_GL'
        ,'SFTBRIK_REPLENISHMENT_REQUEST' : f'{bronze_sftbrik_db}.SFTBRIK_REPLENISHMENT_REQUEST'
        ,'SFTBRIK_REPLENISHMENT_REQUEST_DTL' : f'{bronze_sftbrik_db}.SFTBRIK_REPLENISHMENT_REQUEST_DTL'
        ,'SFTBRIK_PO_HEADER' : f'{bronze_sftbrik_db}.SFTBRIK_PO_HEADER'
        ,'SFTBRIK_ORDER_SUB_TYPE_INFO' : f'{bronze_sftbrik_db}.SFTBRIK_ORDER_SUB_TYPE_INFO'
        ,'SFTBRIK_COMPANY_BLDG_MAP' : f'{bronze_sftbrik_db}.SFTBRIK_COMPANY_BLDG_MAP'
        ,'SFTBRIK_ORDER_DETAIL' : f'{bronze_sftbrik_db}.SFTBRIK_ORDER_DETAIL'
        ,'SFTBRIK_ORDER_HEADER' : f'{bronze_sftbrik_db}.SFTBRIK_ORDER_HEADER'
        ,'SFTBRIK_PCN_ORDER_MAP' : f'{bronze_sftbrik_db}.SFTBRIK_PCN_ORDER_MAP'
        ,'SFTBRIK_PCN_SRLNO_DTL' : f'{bronze_sftbrik_db}.SFTBRIK_PCN_SRLNO_DTL'
        ,'SFTBRIK_SKU_GROUPS' : f'{bronze_sftbrik_db}.SFTBRIK_SKU_GROUPS'
        ,'SFTBRIK_PALLET_XFER_LOG' : f'{bronze_sftbrik_db}.SFTBRIK_PALLET_XFER_LOG'
        ,'SFTBRIK_REPLENISHMENT_PARAM' : f'{bronze_sftbrik_db}.SFTBRIK_REPLENISHMENT_PARAM'
        ,'SFTBRIK_TRUCK_ORDER_GROUP_MAP' : f'{bronze_sftbrik_db}.SFTBRIK_TRUCK_ORDER_GROUP_MAP'
        ,'SFTBRIK_EDI_RECEIPT_DTL' : f'{bronze_sftbrik_db}.SFTBRIK_EDI_RECEIPT_DTL'
        ,'SFTBRIK_TASK_MGR_HDR' : f'{bronze_sftbrik_db}.SFTBRIK_TASK_MGR_HDR'
        ,'SFTBRIK_TASK_MGR_DTL' : f'{bronze_sftbrik_db}.SFTBRIK_TASK_MGR_DTL'
        ,'SFTBRIK_ORDER_RELEASE_INSTANCE' : f'{bronze_sftbrik_db}.SFTBRIK_ORDER_RELEASE_INSTANCE'
        ,'SFTBRIK_WORK_GROUP' : f'{bronze_sftbrik_db}.SFTBRIK_WORK_GROUP'
        ,'SFTBRIK_WAVE_LAUNCH_INSTANCE' : f'{bronze_sftbrik_db}.SFTBRIK_WAVE_LAUNCH_INSTANCE'
        ,'SFTBRIK_WORK_GROUP2_HDR' : f'{bronze_sftbrik_db}.SFTBRIK_WORK_GROUP2_HDR'
        ,'SFTBRIK_WORK_GROUP2_DTL' : f'{bronze_sftbrik_db}.SFTBRIK_WORK_GROUP2_DTL'
        ,'SFTBRIK_PICK_ROUTE_ZONE_GRP_MAP' : f'{bronze_sftbrik_db}.SFTBRIK_PICK_ROUTE_ZONE_GRP_MAP'
        ,'SFTBRIK_SHIPPER_HEADER' : f'{bronze_sftbrik_db}.SFTBRIK_SHIPPER_HEADER'
        ,'SFTBRIK_BATCH_PICKING_LOG' : f'{bronze_sftbrik_db}.SFTBRIK_BATCH_PICKING_LOG'
        ,'SFTBRIK_ORDER_STATUS_HISTORY' : f'{bronze_sftbrik_db}.SFTBRIK_ORDER_STATUS_HISTORY'
        ,'SFTBRIK_PALLET_HOLD_DTL' : f'{bronze_sftbrik_db}.sftbrik_PALLET_HOLD_DTL'
        ,'SFTBRIK_SKU_GROUP_INV' : f'{bronze_sftbrik_db}.sftbrik_SKU_GROUP_INV'
}

# COMMAND ----------

# DBTITLE 1,bronze APAC tables
sftapac_tables ={
         'SFTAPAC_CARRIER' : f'{bronze_sftapac_db}.SFTAPAC_CARRIER'
        ,'SFTAPAC_CARR_DELIVERY' : f'{bronze_sftapac_db}.SFTAPAC_CARR_DELIVERY'
        ,'SFTAPAC_COMPANY' : f'{bronze_sftapac_db}.SFTAPAC_COMPANY'
        ,'SFTAPAC_ADDRESS' : f'{bronze_sftapac_db}.SFTAPAC_ADDRESS'
        ,'SFTAPAC_SKU_PROFILE' : f'{bronze_sftapac_db}.SFTAPAC_SKU_PROFILE'
        ,'SFTAPAC_WHSE_BLDG' : f'{bronze_sftapac_db}.SFTAPAC_WHSE_BLDG'
        ,'SFTAPAC_RCV_PO_ASN_DTL' : f'{bronze_sftapac_db}.SFTAPAC_RCV_PO_ASN_DTL'
        ,'SFTAPAC_PCN_DTL' : f'{bronze_sftapac_db}.SFTAPAC_PCN_DTL'
        ,'SFTAPAC_PCN_HDR' : f'{bronze_sftapac_db}.SFTAPAC_PCN_HDR'
        ,'SFTAPAC_ORDER_GROUP_HDR' : f'{bronze_sftapac_db}.SFTAPAC_ORDER_GROUP_HDR'
        ,'SFTAPAC_SPN_HDR' : f'{bronze_sftapac_db}.SFTAPAC_SPN_HDR'
        ,'SFTAPAC_LOCATION_INFO' : f'{bronze_sftapac_db}.SFTAPAC_LOCATION_INFO'
        ,'SFTAPAC_CCNT_GEN' : f'{bronze_sftapac_db}.SFTAPAC_CCNT_GEN'
        ,'SFTAPAC_CCNT_SCHEDULE' : f'{bronze_sftapac_db}.SFTAPAC_CCNT_SCHEDULE'
        ,'SFTAPAC_CCNT_VERIFY' : f'{bronze_sftapac_db}.SFTAPAC_CCNT_VERIFY'
        ,'SFTAPAC_RCV_HDR' : f'{bronze_sftapac_db}.SFTAPAC_RCV_HDR'
        ,'SFTAPAC_RCV_DTL' : f'{bronze_sftapac_db}.SFTAPAC_RCV_DTL'
        ,'SFTAPAC_PALLET_DTL' : f'{bronze_sftapac_db}.SFTAPAC_PALLET_DTL'
        ,'SFTAPAC_PALLET_HDR' : f'{bronze_sftapac_db}.SFTAPAC_PALLET_HDR'
        ,'SFTAPAC_LOC_PAL' : f'{bronze_sftapac_db}.SFTAPAC_LOC_PAL'
        ,'SFTAPAC_LOC_TYPE_INFO' : f'{bronze_sftapac_db}.SFTAPAC_LOC_TYPE_INFO'
        ,'SFTAPAC_INV_TRANSACTION' : f'{bronze_sftapac_db}.SFTAPAC_INV_TRANSACTION'
        ,'SFTAPAC_TRANS_CD_GL' : f'{bronze_sftapac_db}.SFTAPAC_TRANS_CD_GL'
        ,'SFTAPAC_REPLENISHMENT_REQUEST' : f'{bronze_sftapac_db}.SFTAPAC_REPLENISHMENT_REQUEST'
        ,'SFTAPAC_REPLENISHMENT_REQUEST_DTL' : f'{bronze_sftapac_db}.SFTAPAC_REPLENISHMENT_REQUEST_DTL'
        ,'SFTAPAC_PO_HEADER' : f'{bronze_sftapac_db}.SFTAPAC_PO_HEADER'
        ,'SFTAPAC_ORDER_SUB_TYPE_INFO' : f'{bronze_sftapac_db}.SFTAPAC_ORDER_SUB_TYPE_INFO'
        ,'SFTAPAC_COMPANY_BLDG_MAP' : f'{bronze_sftapac_db}.SFTAPAC_COMPANY_BLDG_MAP'
        ,'SFTAPAC_ORDER_DETAIL' : f'{bronze_sftapac_db}.SFTAPAC_ORDER_DETAIL'
        ,'SFTAPAC_ORDER_HEADER' : f'{bronze_sftapac_db}.SFTAPAC_ORDER_HEADER'
        ,'SFTAPAC_PCN_ORDER_MAP' : f'{bronze_sftapac_db}.SFTAPAC_PCN_ORDER_MAP'
        ,'SFTAPAC_PCN_SRLNO_DTL' : f'{bronze_sftapac_db}.SFTAPAC_PCN_SRLNO_DTL'
        ,'SFTAPAC_SKU_GROUPS' : f'{bronze_sftapac_db}.SFTAPAC_SKU_GROUPS'
        ,'SFTAPAC_PALLET_XFER_LOG' : f'{bronze_sftapac_db}.SFTAPAC_PALLET_XFER_LOG'
        ,'SFTAPAC_REPLENISHMENT_PARAM' : f'{bronze_sftapac_db}.SFTAPAC_REPLENISHMENT_PARAM'
        ,'SFTAPAC_TRUCK_ORDER_GROUP_MAP' : f'{bronze_sftapac_db}.SFTAPAC_TRUCK_ORDER_GROUP_MAP'
        ,'SFTAPAC_EDI_RECEIPT_DTL' : f'{bronze_sftapac_db}.SFTAPAC_EDI_RECEIPT_DTL'
        ,'SFTAPAC_TASK_MGR_HDR' : f'{bronze_sftapac_db}.SFTAPAC_TASK_MGR_HDR'
        ,'SFTAPAC_TASK_MGR_DTL' : f'{bronze_sftapac_db}.SFTAPAC_TASK_MGR_DTL'
        ,'SFTAPAC_ORDER_RELEASE_INSTANCE' : f'{bronze_sftapac_db}.SFTAPAC_ORDER_RELEASE_INSTANCE'
        ,'SFTAPAC_WORK_GROUP' : f'{bronze_sftapac_db}.SFTAPAC_WORK_GROUP'
        ,'SFTAPAC_WAVE_LAUNCH_INSTANCE' : f'{bronze_sftapac_db}.SFTAPAC_WAVE_LAUNCH_INSTANCE'
        ,'SFTAPAC_WORK_GROUP2_HDR' : f'{bronze_sftapac_db}.SFTAPAC_WORK_GROUP2_HDR'
        ,'SFTAPAC_WORK_GROUP2_DTL' : f'{bronze_sftapac_db}.SFTAPAC_WORK_GROUP2_DTL'
        ,'SFTAPAC_PICK_ROUTE_ZONE_GRP_MAP' : f'{bronze_sftapac_db}.SFTAPAC_PICK_ROUTE_ZONE_GRP_MAP'
        ,'SFTAPAC_SHIPPER_HEADER' : f'{bronze_sftapac_db}.SFTAPAC_SHIPPER_HEADER'
        ,'SFTAPAC_BATCH_PICKING_LOG' : f'{bronze_sftapac_db}.SFTAPAC_BATCH_PICKING_LOG'
        ,'SFTAPAC_ORDER_STATUS_HISTORY' : f'{bronze_sftapac_db}.SFTAPAC_ORDER_STATUS_HISTORY'
        ,'SFTAPAC_PALLET_HOLD_DTL' : f'{bronze_sftapac_db}.sftapac_PALLET_HOLD_DTL'
        ,'SFTAPAC_SKU_GROUP_INV' : f'{bronze_sftapac_db}.sftapac_SKU_GROUP_INV'
}

# COMMAND ----------

sftapac2_tables ={
         'SFTAPAC2_CARRIER' : f'{bronze_sftapac2_db}.SFTAPAC2_CARRIER'
        ,'SFTAPAC2_CARR_DELIVERY' : f'{bronze_sftapac2_db}.SFTAPAC2_CARR_DELIVERY'
        ,'SFTAPAC2_COMPANY' : f'{bronze_sftapac2_db}.SFTAPAC2_COMPANY'
        ,'SFTAPAC2_ADDRESS' : f'{bronze_sftapac2_db}.SFTAPAC2_ADDRESS'
        ,'SFTAPAC2_SKU_PROFILE' : f'{bronze_sftapac2_db}.SFTAPAC2_SKU_PROFILE'
        ,'SFTAPAC2_WHSE_BLDG' : f'{bronze_sftapac2_db}.SFTAPAC2_WHSE_BLDG'
        ,'SFTAPAC2_RCV_PO_ASN_DTL' : f'{bronze_sftapac2_db}.SFTAPAC2_RCV_PO_ASN_DTL'
        ,'SFTAPAC2_PCN_DTL' : f'{bronze_sftapac2_db}.SFTAPAC2_PCN_DTL'
        ,'SFTAPAC2_PCN_HDR' : f'{bronze_sftapac2_db}.SFTAPAC2_PCN_HDR'
        ,'SFTAPAC2_ORDER_GROUP_HDR' : f'{bronze_sftapac2_db}.SFTAPAC2_ORDER_GROUP_HDR'
        ,'SFTAPAC2_SPN_HDR' : f'{bronze_sftapac2_db}.SFTAPAC2_SPN_HDR'
        ,'SFTAPAC2_LOCATION_INFO' : f'{bronze_sftapac2_db}.SFTAPAC2_LOCATION_INFO'
        ,'SFTAPAC2_CCNT_GEN' : f'{bronze_sftapac2_db}.SFTAPAC2_CCNT_GEN'
        ,'SFTAPAC2_CCNT_SCHEDULE' : f'{bronze_sftapac2_db}.SFTAPAC2_CCNT_SCHEDULE'
        ,'SFTAPAC2_CCNT_VERIFY' : f'{bronze_sftapac2_db}.SFTAPAC2_CCNT_VERIFY'
        ,'SFTAPAC2_RCV_HDR' : f'{bronze_sftapac2_db}.SFTAPAC2_RCV_HDR'
        ,'SFTAPAC2_RCV_DTL' : f'{bronze_sftapac2_db}.SFTAPAC2_RCV_DTL'
        ,'SFTAPAC2_PALLET_DTL' : f'{bronze_sftapac2_db}.SFTAPAC2_PALLET_DTL'
        ,'SFTAPAC2_PALLET_HDR' : f'{bronze_sftapac2_db}.SFTAPAC2_PALLET_HDR'
        ,'SFTAPAC2_LOC_PAL' : f'{bronze_sftapac2_db}.SFTAPAC2_LOC_PAL'
        ,'SFTAPAC2_LOC_TYPE_INFO' : f'{bronze_sftapac2_db}.SFTAPAC2_LOC_TYPE_INFO'
        ,'SFTAPAC2_INV_TRANSACTION' : f'{bronze_sftapac2_db}.SFTAPAC2_INV_TRANSACTION'
        ,'SFTAPAC2_TRANS_CD_GL' : f'{bronze_sftapac2_db}.SFTAPAC2_TRANS_CD_GL'
        ,'SFTAPAC2_REPLENISHMENT_REQUEST' : f'{bronze_sftapac2_db}.SFTAPAC2_REPLENISHMENT_REQUEST'
        ,'SFTAPAC2_REPLENISHMENT_REQUEST_DTL' : f'{bronze_sftapac2_db}.SFTAPAC2_REPLENISHMENT_REQUEST_DTL'
        ,'SFTAPAC2_PO_HEADER' : f'{bronze_sftapac2_db}.SFTAPAC2_PO_HEADER'
        ,'SFTAPAC2_ORDER_SUB_TYPE_INFO' : f'{bronze_sftapac2_db}.SFTAPAC2_ORDER_SUB_TYPE_INFO'
        ,'SFTAPAC2_COMPANY_BLDG_MAP' : f'{bronze_sftapac2_db}.SFTAPAC2_COMPANY_BLDG_MAP'
        ,'SFTAPAC2_ORDER_DETAIL' : f'{bronze_sftapac2_db}.SFTAPAC2_ORDER_DETAIL'
        ,'SFTAPAC2_ORDER_HEADER' : f'{bronze_sftapac2_db}.SFTAPAC2_ORDER_HEADER'
        ,'SFTAPAC2_PCN_ORDER_MAP' : f'{bronze_sftapac2_db}.SFTAPAC2_PCN_ORDER_MAP'
        ,'SFTAPAC2_PCN_SRLNO_DTL' : f'{bronze_sftapac2_db}.SFTAPAC2_PCN_SRLNO_DTL'
        ,'SFTAPAC2_SKU_GROUPS' : f'{bronze_sftapac2_db}.SFTAPAC2_SKU_GROUPS'
        ,'SFTAPAC2_PALLET_XFER_LOG' : f'{bronze_sftapac2_db}.SFTAPAC2_PALLET_XFER_LOG'
        ,'SFTAPAC2_REPLENISHMENT_PARAM' : f'{bronze_sftapac2_db}.SFTAPAC2_REPLENISHMENT_PARAM'
        ,'SFTAPAC2_TRUCK_ORDER_GROUP_MAP' : f'{bronze_sftapac2_db}.SFTAPAC2_TRUCK_ORDER_GROUP_MAP'
        ,'SFTAPAC2_EDI_RECEIPT_DTL' : f'{bronze_sftapac2_db}.SFTAPAC2_EDI_RECEIPT_DTL'
        ,'SFTAPAC2_TASK_MGR_HDR' : f'{bronze_sftapac2_db}.SFTAPAC2_TASK_MGR_HDR'
        ,'SFTAPAC2_TASK_MGR_DTL' : f'{bronze_sftapac2_db}.SFTAPAC2_TASK_MGR_DTL'
        ,'SFTAPAC2_ORDER_RELEASE_INSTANCE' : f'{bronze_sftapac2_db}.SFTAPAC2_ORDER_RELEASE_INSTANCE'
        ,'SFTAPAC2_WORK_GROUP' : f'{bronze_sftapac2_db}.SFTAPAC2_WORK_GROUP'
        ,'SFTAPAC2_WAVE_LAUNCH_INSTANCE' : f'{bronze_sftapac2_db}.SFTAPAC2_WAVE_LAUNCH_INSTANCE'
        ,'SFTAPAC2_WORK_GROUP2_HDR' : f'{bronze_sftapac2_db}.SFTAPAC2_WORK_GROUP2_HDR'
        ,'SFTAPAC2_WORK_GROUP2_DTL' : f'{bronze_sftapac2_db}.SFTAPAC2_WORK_GROUP2_DTL'
        ,'SFTAPAC2_PICK_ROUTE_ZONE_GRP_MAP' : f'{bronze_sftapac2_db}.SFTAPAC2_PICK_ROUTE_ZONE_GRP_MAP'
        ,'SFTAPAC2_SHIPPER_HEADER' : f'{bronze_sftapac2_db}.SFTAPAC2_SHIPPER_HEADER'
        ,'SFTAPAC2_BATCH_PICKING_LOG' : f'{bronze_sftapac2_db}.SFTAPAC2_BATCH_PICKING_LOG'
        ,'SFTAPAC2_ORDER_STATUS_HISTORY' : f'{bronze_sftapac2_db}.SFTAPAC2_ORDER_STATUS_HISTORY'
        ,'SFTAPAC2_PALLET_HOLD_DTL' : f'{bronze_sftapac2_db}.sftapac2_PALLET_HOLD_DTL'
        ,'SFTAPAC2_SKU_GROUP_INV' : f'{bronze_sftapac2_db}.sftapac2_SKU_GROUP_INV'
}

# COMMAND ----------

# DBTITLE 1,bronze EU tables
sfteu_tables ={
         'SFTEU_CARRIER' : f'{bronze_sfteu_db}.SFTEU_CARRIER'
        ,'SFTEU_CARR_DELIVERY' : f'{bronze_sfteu_db}.SFTEU_CARR_DELIVERY'
        ,'SFTEU_COMPANY' : f'{bronze_sfteu_db}.SFTEU_COMPANY'
        ,'SFTEU_ADDRESS' : f'{bronze_sfteu_db}.SFTEU_ADDRESS'
        ,'SFTEU_SKU_PROFILE' : f'{bronze_sfteu_db}.SFTEU_SKU_PROFILE'
        ,'SFTEU_WHSE_BLDG' : f'{bronze_sfteu_db}.SFTEU_WHSE_BLDG'
        ,'SFTEU_RCV_PO_ASN_DTL' : f'{bronze_sfteu_db}.SFTEU_RCV_PO_ASN_DTL'
        ,'SFTEU_PCN_DTL' : f'{bronze_sfteu_db}.SFTEU_PCN_DTL'
        ,'SFTEU_PCN_HDR' : f'{bronze_sfteu_db}.SFTEU_PCN_HDR'
        ,'SFTEU_ORDER_GROUP_HDR' : f'{bronze_sfteu_db}.SFTEU_ORDER_GROUP_HDR'
        ,'SFTEU_SPN_HDR' : f'{bronze_sfteu_db}.SFTEU_SPN_HDR'
        ,'SFTEU_LOCATION_INFO' : f'{bronze_sfteu_db}.SFTEU_LOCATION_INFO'
        ,'SFTEU_CCNT_GEN' : f'{bronze_sfteu_db}.SFTEU_CCNT_GEN'
        ,'SFTEU_CCNT_SCHEDULE' : f'{bronze_sfteu_db}.SFTEU_CCNT_SCHEDULE'
        ,'SFTEU_CCNT_VERIFY' : f'{bronze_sfteu_db}.SFTEU_CCNT_VERIFY'
        ,'SFTEU_RCV_HDR' : f'{bronze_sfteu_db}.SFTEU_RCV_HDR'
        ,'SFTEU_RCV_DTL' : f'{bronze_sfteu_db}.SFTEU_RCV_DTL'
        ,'SFTEU_PALLET_DTL' : f'{bronze_sfteu_db}.SFTEU_PALLET_DTL'
        ,'SFTEU_PALLET_HDR' : f'{bronze_sfteu_db}.SFTEU_PALLET_HDR'
        ,'SFTEU_LOC_PAL' : f'{bronze_sfteu_db}.SFTEU_LOC_PAL'
        ,'SFTEU_LOC_TYPE_INFO' : f'{bronze_sfteu_db}.SFTEU_LOC_TYPE_INFO'
        ,'SFTEU_INV_TRANSACTION' : f'{bronze_sfteu_db}.SFTEU_INV_TRANSACTION'
        ,'SFTEU_TRANS_CD_GL' : f'{bronze_sfteu_db}.SFTEU_TRANS_CD_GL'
        ,'SFTEU_REPLENISHMENT_REQUEST' : f'{bronze_sfteu_db}.SFTEU_REPLENISHMENT_REQUEST'
        ,'SFTEU_REPLENISHMENT_REQUEST_DTL' : f'{bronze_sfteu_db}.SFTEU_REPLENISHMENT_REQUEST_DTL'
        ,'SFTEU_PO_HEADER' : f'{bronze_sfteu_db}.SFTEU_PO_HEADER'
        ,'SFTEU_ORDER_SUB_TYPE_INFO' : f'{bronze_sfteu_db}.SFTEU_ORDER_SUB_TYPE_INFO'
        ,'SFTEU_COMPANY_BLDG_MAP' : f'{bronze_sfteu_db}.SFTEU_COMPANY_BLDG_MAP'
        ,'SFTEU_ORDER_DETAIL' : f'{bronze_sfteu_db}.SFTEU_ORDER_DETAIL'
        ,'SFTEU_ORDER_HEADER' : f'{bronze_sfteu_db}.SFTEU_ORDER_HEADER'
        ,'SFTEU_PCN_ORDER_MAP' : f'{bronze_sfteu_db}.SFTEU_PCN_ORDER_MAP'
        ,'SFTEU_PCN_SRLNO_DTL' : f'{bronze_sfteu_db}.SFTEU_PCN_SRLNO_DTL'
        ,'SFTEU_SKU_GROUPS' : f'{bronze_sfteu_db}.SFTEU_SKU_GROUPS'
        ,'SFTEU_PALLET_XFER_LOG' : f'{bronze_sfteu_db}.SFTEU_PALLET_XFER_LOG'
        ,'SFTEU_REPLENISHMENT_PARAM' : f'{bronze_sfteu_db}.SFTEU_REPLENISHMENT_PARAM'
        ,'SFTEU_TRUCK_ORDER_GROUP_MAP' : f'{bronze_sfteu_db}.SFTEU_TRUCK_ORDER_GROUP_MAP'
        ,'SFTEU_EDI_RECEIPT_DTL' : f'{bronze_sfteu_db}.SFTEU_EDI_RECEIPT_DTL'
        ,'SFTEU_TASK_MGR_HDR' : f'{bronze_sfteu_db}.SFTEU_TASK_MGR_HDR'
        ,'SFTEU_TASK_MGR_DTL' : f'{bronze_sfteu_db}.SFTEU_TASK_MGR_DTL'
        ,'SFTEU_ORDER_RELEASE_INSTANCE' : f'{bronze_sfteu_db}.SFTEU_ORDER_RELEASE_INSTANCE'
        ,'SFTEU_WORK_GROUP' : f'{bronze_sfteu_db}.SFTEU_WORK_GROUP'
        ,'SFTEU_WAVE_LAUNCH_INSTANCE' : f'{bronze_sfteu_db}.SFTEU_WAVE_LAUNCH_INSTANCE'
        ,'SFTEU_WORK_GROUP2_HDR' : f'{bronze_sfteu_db}.SFTEU_WORK_GROUP2_HDR'
        ,'SFTEU_WORK_GROUP2_DTL' : f'{bronze_sfteu_db}.SFTEU_WORK_GROUP2_DTL'
        ,'SFTEU_PICK_ROUTE_ZONE_GRP_MAP' : f'{bronze_sfteu_db}.SFTEU_PICK_ROUTE_ZONE_GRP_MAP'
        ,'SFTEU_SHIPPER_HEADER' : f'{bronze_sfteu_db}.SFTEU_SHIPPER_HEADER'
        ,'SFTEU_BATCH_PICKING_LOG' : f'{bronze_sfteu_db}.SFTEU_BATCH_PICKING_LOG'
        ,'SFTEU_ORDER_STATUS_HISTORY' : f'{bronze_sfteu_db}.SFTEU_ORDER_STATUS_HISTORY'
        ,'SFTEU_PALLET_HOLD_DTL' : f'{bronze_sfteu_db}.sfteu_PALLET_HOLD_DTL'
        ,'SFTEU_SKU_GROUP_INV' : f'{bronze_sfteu_db}.sfteu_SKU_GROUP_INV'
}



# COMMAND ----------

# DBTITLE 1,bronze DOM tables
dom_tables ={
         'DOM_ACTUAL_RECEIPT_INFO' : f'{bronze_dom_db}.DOM_ACTUAL_RECEIPT_INFO'
         ,'DOM_ADDRESS' : f'{bronze_dom_db}.DOM_ADDRESS'
         ,'DOM_ASN_DTL' : f'{bronze_dom_db}.DOM_ASN_DTL'
         ,'DOM_ASN_HDR' : f'{bronze_dom_db}.DOM_ASN_HDR'
         ,'DOM_CARR_DELIVERY' : f'{bronze_dom_db}.DOM_CARR_DELIVERY'
         ,'DOM_CARRIER' : f'{bronze_dom_db}.DOM_CARRIER'
         ,'DOM_CODES_DTL_MASTER' : f'{bronze_dom_db}.DOM_CODES_DTL_MASTER'
         ,'DOM_COMPANY' : f'{bronze_dom_db}.DOM_COMPANY'
         ,'DOM_CUST_GROUP2' : f'{bronze_dom_db}.DOM_CUST_GROUP2'
         ,'DOM_CUSTOMER' : f'{bronze_dom_db}.DOM_CUSTOMER'
         ,'DOM_DOWNLOAD_BATCH_INFO' : f'{bronze_dom_db}.DOM_DOWNLOAD_BATCH_INFO'
         ,'DOM_INV_TRANSACTION' : f'{bronze_dom_db}.DOM_INV_TRANSACTION'
         ,'DOM_ORDER_DETAIL' : f'{bronze_dom_db}.DOM_ORDER_DETAIL'
         ,'DOM_ORDER_HEADER' : f'{bronze_dom_db}.DOM_ORDER_HEADER'
         ,'DOM_ORDER_HOLDRSN' : f'{bronze_dom_db}.DOM_ORDER_HOLDRSN'
         ,'DOM_ORDER_STATUS_HISTORY' : f'{bronze_dom_db}.DOM_ORDER_STATUS_HISTORY'
         ,'DOM_PO_DETAIL' : f'{bronze_dom_db}.DOM_PO_DETAIL'
         ,'DOM_PO_HEADER' : f'{bronze_dom_db}.DOM_PO_HEADER'
         ,'DOM_SHIP_CONFIRM_HDR' : f'{bronze_dom_db}.DOM_SHIP_CONFIRM_HDR'
         ,'DOM_SHIP_CONTAINER_DTL' : f'{bronze_dom_db}.DOM_SHIP_CONTAINER_DTL'
         ,'DOM_SHIP_CONTAINER_HDR' : f'{bronze_dom_db}.DOM_SHIP_CONTAINER_HDR'
         ,'DOM_SKU_INV_DTL' : f'{bronze_dom_db}.DOM_SKU_INV_DTL'
         ,'DOM_SKU_PROFILE' : f'{bronze_dom_db}.DOM_SKU_PROFILE'
         ,'DOM_UPLOAD_BATCH_CNTL' : f'{bronze_dom_db}.DOM_UPLOAD_BATCH_CNTL'
         ,'DOM_WHSE_BLDG' : f'{bronze_dom_db}.DOM_WHSE_BLDG'
         ,'DOM_CUSTOM_CODES_DTL_MASTER' : f'{bronze_dom_db}.DOM_CUSTOM_CODES_DTL_MASTER'  
}

# COMMAND ----------

# DBTITLE 1,bronze Softeon PostSales tables
postsales_tables ={
         'POSTSALES_CARRIER' : f'{bronze_softeon_postsales_db}.POSTSALES_CARRIER'
        ,'POSTSALES_CARR_DELIVERY' : f'{bronze_softeon_postsales_db}.POSTSALES_CARR_DELIVERY'
        ,'POSTSALES_COMPANY' : f'{bronze_softeon_postsales_db}.POSTSALES_COMPANY'
        ,'POSTSALES_ADDRESS' : f'{bronze_softeon_postsales_db}.POSTSALES_ADDRESS'
        ,'POSTSALES_SKU_PROFILE' : f'{bronze_softeon_postsales_db}.POSTSALES_SKU_PROFILE'
        ,'POSTSALES_WHSE_BLDG' : f'{bronze_softeon_postsales_db}.POSTSALES_WHSE_BLDG'
        ,'POSTSALES_RCV_PO_ASN_DTL' : f'{bronze_softeon_postsales_db}.POSTSALES_RCV_PO_ASN_DTL'
        ,'POSTSALES_PCN_DTL' : f'{bronze_softeon_postsales_db}.POSTSALES_PCN_DTL'
        ,'POSTSALES_PCN_HDR' : f'{bronze_softeon_postsales_db}.POSTSALES_PCN_HDR'
        ,'POSTSALES_ORDER_GROUP_HDR' : f'{bronze_softeon_postsales_db}.POSTSALES_ORDER_GROUP_HDR'
        ,'POSTSALES_SPN_HDR' : f'{bronze_softeon_postsales_db}.POSTSALES_SPN_HDR'
        ,'POSTSALES_LOCATION_INFO' : f'{bronze_softeon_postsales_db}.POSTSALES_LOCATION_INFO'
        ,'POSTSALES_CCNT_GEN' : f'{bronze_softeon_postsales_db}.POSTSALES_CCNT_GEN'
        ,'POSTSALES_CCNT_SCHEDULE' : f'{bronze_softeon_postsales_db}.POSTSALES_CCNT_SCHEDULE'
        ,'POSTSALES_CCNT_VERIFY' : f'{bronze_softeon_postsales_db}.POSTSALES_CCNT_VERIFY'
        ,'POSTSALES_RCV_HDR' : f'{bronze_softeon_postsales_db}.POSTSALES_RCV_HDR'
        ,'POSTSALES_RCV_DTL' : f'{bronze_softeon_postsales_db}.POSTSALES_RCV_DTL'
        ,'POSTSALES_PALLET_DTL' : f'{bronze_softeon_postsales_db}.POSTSALES_PALLET_DTL'
        ,'POSTSALES_PALLET_HDR' : f'{bronze_softeon_postsales_db}.POSTSALES_PALLET_HDR'
        ,'POSTSALES_LOC_PAL' : f'{bronze_softeon_postsales_db}.POSTSALES_LOC_PAL'
        ,'POSTSALES_LOC_TYPE_INFO' : f'{bronze_softeon_postsales_db}.POSTSALES_LOC_TYPE_INFO'
        ,'POSTSALES_INV_TRANSACTION' : f'{bronze_softeon_postsales_db}.POSTSALES_INV_TRANSACTION'
        ,'POSTSALES_TRANS_CD_GL' : f'{bronze_softeon_postsales_db}.POSTSALES_TRANS_CD_GL'
        ,'POSTSALES_REPLENISHMENT_REQUEST' : f'{bronze_softeon_postsales_db}.POSTSALES_REPLENISHMENT_REQUEST'
        ,'POSTSALES_REPLENISHMENT_REQUEST_DTL' : f'{bronze_softeon_postsales_db}.POSTSALES_REPLENISHMENT_REQUEST_DTL'
        ,'POSTSALES_PO_HEADER' : f'{bronze_softeon_postsales_db}.POSTSALES_PO_HEADER'
        ,'POSTSALES_ORDER_SUB_TYPE_INFO' : f'{bronze_softeon_postsales_db}.POSTSALES_ORDER_SUB_TYPE_INFO'
        ,'POSTSALES_COMPANY_BLDG_MAP' : f'{bronze_softeon_postsales_db}.POSTSALES_COMPANY_BLDG_MAP'
        ,'POSTSALES_ORDER_DETAIL' : f'{bronze_softeon_postsales_db}.POSTSALES_ORDER_DETAIL'
        ,'POSTSALES_ORDER_HEADER' : f'{bronze_softeon_postsales_db}.POSTSALES_ORDER_HEADER'
        ,'POSTSALES_PCN_ORDER_MAP' : f'{bronze_softeon_postsales_db}.POSTSALES_PCN_ORDER_MAP'
        ,'POSTSALES_PCN_SRLNO_DTL' : f'{bronze_softeon_postsales_db}.POSTSALES_PCN_SRLNO_DTL'
        ,'POSTSALES_SKU_GROUPS' : f'{bronze_softeon_postsales_db}.POSTSALES_SKU_GROUPS'
        ,'POSTSALES_PALLET_XFER_LOG' : f'{bronze_softeon_postsales_db}.POSTSALES_PALLET_XFER_LOG'
        ,'POSTSALES_REPLENISHMENT_PARAM' : f'{bronze_softeon_postsales_db}.POSTSALES_REPLENISHMENT_PARAM'
        ,'POSTSALES_TRUCK_ORDER_GROUP_MAP' : f'{bronze_softeon_postsales_db}.POSTSALES_TRUCK_ORDER_GROUP_MAP'
        ,'POSTSALES_EDI_RECEIPT_DTL' : f'{bronze_softeon_postsales_db}.POSTSALES_EDI_RECEIPT_DTL'
        ,'POSTSALES_TASK_MGR_HDR' : f'{bronze_softeon_postsales_db}.POSTSALES_TASK_MGR_HDR'
        ,'POSTSALES_TASK_MGR_DTL' : f'{bronze_softeon_postsales_db}.POSTSALES_TASK_MGR_DTL'
        ,'POSTSALES_ORDER_RELEASE_INSTANCE' : f'{bronze_softeon_postsales_db}.POSTSALES_ORDER_RELEASE_INSTANCE'
        ,'POSTSALES_WORK_GROUP' : f'{bronze_softeon_postsales_db}.POSTSALES_WORK_GROUP'
        ,'POSTSALES_WAVE_LAUNCH_INSTANCE' : f'{bronze_softeon_postsales_db}.POSTSALES_WAVE_LAUNCH_INSTANCE'
        ,'POSTSALES_WORK_GROUP2_HDR' : f'{bronze_softeon_postsales_db}.POSTSALES_WORK_GROUP2_HDR'
        ,'POSTSALES_WORK_GROUP2_DTL' : f'{bronze_softeon_postsales_db}.POSTSALES_WORK_GROUP2_DTL'
        ,'POSTSALES_PICK_ROUTE_ZONE_GRP_MAP' : f'{bronze_softeon_postsales_db}.POSTSALES_PICK_ROUTE_ZONE_GRP_MAP'
        ,'POSTSALES_SHIPPER_HEADER' : f'{bronze_softeon_postsales_db}.POSTSALES_SHIPPER_HEADER'
        ,'POSTSALES_BATCH_PICKING_LOG' : f'{bronze_softeon_postsales_db}.POSTSALES_BATCH_PICKING_LOG'
        ,'POSTSALES_ORDER_STATUS_HISTORY' : f'{bronze_softeon_postsales_db}.POSTSALES_ORDER_STATUS_HISTORY'
        ,'POSTSALES_PALLET_HOLD_DTL' : f'{bronze_softeon_postsales_db}.POSTSALES_PALLET_HOLD_DTL'
        ,'POSTSALES_SKU_GROUP_INV' : f'{bronze_softeon_postsales_db}.POSTSALES_SKU_GROUP_INV'
}

# COMMAND ----------

# DBTITLE 1,silver tables Override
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
    'dim_codes_dtl_master'        : f'{silver_db}.dim_codes_dtl_master',    # Added for sfteon DOM
    'dim_custom_codes_dtl_master'        : f'{silver_db}.dim_custom_codes_dtl_master'    # Added for sfteon DOM
   }

# COMMAND ----------

# DBTITLE 1,USPZN3
uspzn3_tables ={
         'USPZN3_CARRIER' : f'{bronze_uspzn3_db}.USPZN3_CARRIER'
        ,'USPZN3_CARR_DELIVERY' : f'{bronze_uspzn3_db}.USPZN3_CARR_DELIVERY'
        ,'USPZN3_COMPANY' : f'{bronze_uspzn3_db}.USPZN3_COMPANY'
        ,'USPZN3_ADDRESS' : f'{bronze_uspzn3_db}.USPZN3_ADDRESS'
        ,'USPZN3_SKU_PROFILE' : f'{bronze_uspzn3_db}.USPZN3_SKU_PROFILE'
        ,'USPZN3_WHSE_BLDG' : f'{bronze_uspzn3_db}.USPZN3_WHSE_BLDG'
        ,'USPZN3_RCV_PO_ASN_DTL' : f'{bronze_uspzn3_db}.USPZN3_RCV_PO_ASN_DTL'
        ,'USPZN3_PCN_DTL' : f'{bronze_uspzn3_db}.USPZN3_PCN_DTL'
        ,'USPZN3_PCN_HDR' : f'{bronze_uspzn3_db}.USPZN3_PCN_HDR'
        ,'USPZN3_ORDER_GROUP_HDR' : f'{bronze_uspzn3_db}.USPZN3_ORDER_GROUP_HDR'
        ,'USPZN3_SPN_HDR' : f'{bronze_uspzn3_db}.USPZN3_SPN_HDR'
        ,'USPZN3_LOCATION_INFO' : f'{bronze_uspzn3_db}.USPZN3_LOCATION_INFO'
        ,'USPZN3_CCNT_GEN' : f'{bronze_uspzn3_db}.USPZN3_CCNT_GEN'
        ,'USPZN3_CCNT_SCHEDULE' : f'{bronze_uspzn3_db}.USPZN3_CCNT_SCHEDULE'
        ,'USPZN3_CCNT_VERIFY' : f'{bronze_uspzn3_db}.USPZN3_CCNT_VERIFY'
        ,'USPZN3_RCV_HDR' : f'{bronze_uspzn3_db}.USPZN3_RCV_HDR'
        ,'USPZN3_RCV_DTL' : f'{bronze_uspzn3_db}.USPZN3_RCV_DTL'
        ,'USPZN3_PALLET_DTL' : f'{bronze_uspzn3_db}.USPZN3_PALLET_DTL'
        ,'USPZN3_PALLET_HDR' : f'{bronze_uspzn3_db}.USPZN3_PALLET_HDR'
        ,'USPZN3_LOC_PAL' : f'{bronze_uspzn3_db}.USPZN3_LOC_PAL'
        ,'USPZN3_LOC_TYPE_INFO' : f'{bronze_uspzn3_db}.USPZN3_LOC_TYPE_INFO'
        ,'USPZN3_INV_TRANSACTION' : f'{bronze_uspzn3_db}.USPZN3_INV_TRANSACTION'
        ,'USPZN3_TRANS_CD_GL' : f'{bronze_uspzn3_db}.USPZN3_TRANS_CD_GL'
        ,'USPZN3_REPLENISHMENT_REQUEST' : f'{bronze_uspzn3_db}.USPZN3_REPLENISHMENT_REQUEST'
        ,'USPZN3_REPLENISHMENT_REQUEST_DTL' : f'{bronze_uspzn3_db}.USPZN3_REPLENISHMENT_REQUEST_DTL'
        ,'USPZN3_PO_HEADER' : f'{bronze_uspzn3_db}.USPZN3_PO_HEADER'
        ,'USPZN3_ORDER_SUB_TYPE_INFO' : f'{bronze_uspzn3_db}.USPZN3_ORDER_SUB_TYPE_INFO'
        ,'USPZN3_COMPANY_BLDG_MAP' : f'{bronze_uspzn3_db}.USPZN3_COMPANY_BLDG_MAP'
        ,'USPZN3_ORDER_DETAIL' : f'{bronze_uspzn3_db}.USPZN3_ORDER_DETAIL'
        ,'USPZN3_ORDER_HEADER' : f'{bronze_uspzn3_db}.USPZN3_ORDER_HEADER'
        ,'USPZN3_PCN_ORDER_MAP' : f'{bronze_uspzn3_db}.USPZN3_PCN_ORDER_MAP'
        ,'USPZN3_PCN_SRLNO_DTL' : f'{bronze_uspzn3_db}.USPZN3_PCN_SRLNO_DTL'
        ,'USPZN3_SKU_GROUPS' : f'{bronze_uspzn3_db}.USPZN3_SKU_GROUPS'
        ,'USPZN3_PALLET_XFER_LOG' : f'{bronze_uspzn3_db}.USPZN3_PALLET_XFER_LOG'
        ,'USPZN3_REPLENISHMENT_PARAM' : f'{bronze_uspzn3_db}.USPZN3_REPLENISHMENT_PARAM'
        ,'USPZN3_TRUCK_ORDER_GROUP_MAP' : f'{bronze_uspzn3_db}.USPZN3_TRUCK_ORDER_GROUP_MAP'
        ,'USPZN3_EDI_RECEIPT_DTL' : f'{bronze_uspzn3_db}.USPZN3_EDI_RECEIPT_DTL'
        ,'USPZN3_TASK_MGR_HDR' : f'{bronze_uspzn3_db}.USPZN3_TASK_MGR_HDR'
        ,'USPZN3_TASK_MGR_DTL' : f'{bronze_uspzn3_db}.USPZN3_TASK_MGR_DTL'
        ,'USPZN3_ORDER_RELEASE_INSTANCE' : f'{bronze_uspzn3_db}.USPZN3_ORDER_RELEASE_INSTANCE'
        ,'USPZN3_WORK_GROUP' : f'{bronze_uspzn3_db}.USPZN3_WORK_GROUP'
        ,'USPZN3_WAVE_LAUNCH_INSTANCE' : f'{bronze_uspzn3_db}.USPZN3_WAVE_LAUNCH_INSTANCE'
        ,'USPZN3_WORK_GROUP2_HDR' : f'{bronze_uspzn3_db}.USPZN3_WORK_GROUP2_HDR'
        ,'USPZN3_WORK_GROUP2_DTL' : f'{bronze_uspzn3_db}.USPZN3_WORK_GROUP2_DTL'
        ,'USPZN3_PICK_ROUTE_ZONE_GRP_MAP' : f'{bronze_uspzn3_db}.USPZN3_PICK_ROUTE_ZONE_GRP_MAP'
        ,'USPZN3_SHIPPER_HEADER' : f'{bronze_uspzn3_db}.USPZN3_SHIPPER_HEADER'
        ,'USPZN3_BATCH_PICKING_LOG' : f'{bronze_uspzn3_db}.USPZN3_BATCH_PICKING_LOG'
        ,'USPZN3_ORDER_STATUS_HISTORY' : f'{bronze_uspzn3_db}.USPZN3_ORDER_STATUS_HISTORY'
        ,'USPZN3_PALLET_HOLD_DTL' : f'{bronze_uspzn3_db}.USPZN3_PALLET_HOLD_DTL'
        ,'USPZN3_SKU_GROUP_INV' : f'{bronze_uspzn3_db}.USPZN3_SKU_GROUP_INV'
}

# COMMAND ----------

uspzn_tables_view ={
         'USPZN_CARRIER' : f'{bronze_uspzn_db}.USPZN_CARRIER_temp_df'
        ,'USPZN_CARR_DELIVERY' : f'{bronze_uspzn_db}.USPZN_CARR_DELIVERY_temp_df'
        ,'USPZN_COMPANY' : f'{bronze_uspzn_db}.USPZN_COMPANY_temp_df'
        ,'USPZN_ADDRESS' : f'{bronze_uspzn_db}.USPZN_ADDRESS_temp_df'
        ,'USPZN_SKU_PROFILE' : f'{bronze_uspzn_db}.USPZN_SKU_PROFILE_temp_df'
        ,'USPZN_WHSE_BLDG' : f'{bronze_uspzn_db}.USPZN_WHSE_BLDG_temp_df'
        ,'USPZN_RCV_PO_ASN_DTL' : f'{bronze_uspzn_db}.USPZN_RCV_PO_ASN_DTL_temp_df'
        ,'USPZN_PCN_DTL' : f'{bronze_uspzn_db}.USPZN_PCN_DTL_temp_df'
        ,'USPZN_PCN_HDR' : f'{bronze_uspzn_db}.USPZN_PCN_HDR_temp_df'
        ,'USPZN_ORDER_GROUP_HDR' : f'{bronze_uspzn_db}.USPZN_ORDER_GROUP_HDR_temp_df'
        ,'USPZN_SPN_HDR' : f'{bronze_uspzn_db}.USPZN_SPN_HDR_temp_df'
        ,'USPZN_LOCATION_INFO' : f'{bronze_uspzn_db}.USPZN_LOCATION_INFO_temp_df'
        ,'USPZN_CCNT_GEN' : f'{bronze_uspzn_db}.USPZN_CCNT_GEN_temp_df'
        ,'USPZN_CCNT_SCHEDULE' : f'{bronze_uspzn_db}.USPZN_CCNT_SCHEDULE_temp_df'
        ,'USPZN_CCNT_VERIFY' : f'{bronze_uspzn_db}.USPZN_CCNT_VERIFY_temp_df'
        ,'USPZN_RCV_HDR' : f'{bronze_uspzn_db}.USPZN_RCV_HDR_temp_df'
        ,'USPZN_RCV_DTL' : f'{bronze_uspzn_db}.USPZN_RCV_DTL_temp_df'
        ,'USPZN_PALLET_DTL' : f'{bronze_uspzn_db}.USPZN_PALLET_DTL_temp_df'
        ,'USPZN_PALLET_HDR' : f'{bronze_uspzn_db}.USPZN_PALLET_HDR_temp_df'
        ,'USPZN_LOC_PAL' : f'{bronze_uspzn_db}.USPZN_LOC_PAL_temp_df'
        ,'USPZN_LOC_TYPE_INFO' : f'{bronze_uspzn_db}.USPZN_LOC_TYPE_INFO_temp_df'
        ,'USPZN_INV_TRANSACTION' : f'{bronze_uspzn_db}.USPZN_INV_TRANSACTION_temp_df'
        ,'USPZN_TRANS_CD_GL' : f'{bronze_uspzn_db}.USPZN_TRANS_CD_GL_temp_df'
        ,'USPZN_REPLENISHMENT_REQUEST' : f'{bronze_uspzn_db}.USPZN_REPLENISHMENT_REQUESTv'
        ,'USPZN_REPLENISHMENT_REQUEST_DTL' : f'{bronze_uspzn_db}.USPZN_REPLENISHMENT_REQUEST_DTL_temp_df'
        ,'USPZN_PO_HEADER' : f'{bronze_uspzn_db}.USPZN_PO_HEADER_temp_df'
        ,'USPZN_ORDER_SUB_TYPE_INFO' : f'{bronze_uspzn_db}.USPZN_ORDER_SUB_TYPE_INFO_temp_df'
        ,'USPZN_COMPANY_BLDG_MAP' : f'{bronze_uspzn_db}.USPZN_COMPANY_BLDG_MAP_temp_df'
        ,'USPZN_ORDER_DETAIL' : f'{bronze_uspzn_db}.USPZN_ORDER_DETAIL_temp_df'
        ,'USPZN_ORDER_HEADER' : f'{bronze_uspzn_db}.USPZN_ORDER_HEADER_temp_df'
        ,'USPZN_PCN_ORDER_MAP' : f'{bronze_uspzn_db}.USPZN_PCN_ORDER_MAP_temp_df'
        ,'USPZN_PCN_SRLNO_DTL' : f'{bronze_uspzn_db}.USPZN_PCN_SRLNO_DTL_temp_df'
        ,'USPZN_SKU_GROUPS' : f'{bronze_uspzn_db}.USPZN_SKU_GROUPS_temp_df'
        ,'USPZN_PALLET_XFER_LOG' : f'{bronze_uspzn_db}.USPZN_PALLET_XFER_LOG_temp_df'
        ,'USPZN_REPLENISHMENT_PARAM' : f'{bronze_uspzn_db}.USPZN_REPLENISHMENT_PARAM_temp_df'
        ,'USPZN_TRUCK_ORDER_GROUP_MAP' : f'{bronze_uspzn_db}.USPZN_TRUCK_ORDER_GROUP_MAP_temp_df'
        ,'USPZN_EDI_RECEIPT_DTL' : f'{bronze_uspzn_db}.USPZN_EDI_RECEIPT_DTL_temp_df'
        ,'USPZN_TASK_MGR_HDR' : f'{bronze_uspzn_db}.USPZN_TASK_MGR_HDR_temp_df'
        ,'USPZN_TASK_MGR_DTL' : f'{bronze_uspzn_db}.USPZN_TASK_MGR_DTL_temp_df'
        ,'USPZN_ORDER_RELEASE_INSTANCE' : f'{bronze_uspzn_db}.USPZN_ORDER_RELEASE_INSTANCE_temp_df'
        ,'USPZN_WORK_GROUP' : f'{bronze_uspzn_db}.USPZN_WORK_GROUP_temp_df'
        ,'USPZN_WAVE_LAUNCH_INSTANCE' : f'{bronze_uspzn_db}.USPZN_WAVE_LAUNCH_INSTANCE_temp_df'
        ,'USPZN_WORK_GROUP2_HDR' : f'{bronze_uspzn_db}.USPZN_WORK_GROUP2_HDR_temp_df'
        ,'USPZN_WORK_GROUP2_DTL' : f'{bronze_uspzn_db}.USPZN_WORK_GROUP2_DTL_temp_df'
        ,'USPZN_PICK_ROUTE_ZONE_GRP_MAP' : f'{bronze_uspzn_db}.USPZN_PICK_ROUTE_ZONE_GRP_MAP_temp_df'
        ,'USPZN_SHIPPER_HEADER' : f'{bronze_uspzn_db}.USPZN_SHIPPER_HEADER_temp_df'
        ,'USPZN_BATCH_PICKING_LOG' : f'{bronze_uspzn_db}.USPZN_BATCH_PICKING_LOG_temp_df'
        ,'USPZN_ORDER_STATUS_HISTORY' : f'{bronze_uspzn_db}.USPZN_ORDER_STATUS_HISTORY_temp_df'
        ,'USPZN_PALLET_HOLD_DTL' : f'{bronze_uspzn_db}.uspzn_PALLET_HOLD_DTL_temp_df'
        ,'USPZN_SKU_GROUP_INV' : f'{bronze_uspzn_db}.uspzn_SKU_GROUP_INV_temp_df'
}

# COMMAND ----------

# DBTITLE 1,All source tables Override-USPZN
source_tables_append={}
source_tables_append.update(master_tables)
source_tables_append.update(uspzn_tables_view)
source_tables_append.update(silver_tables)
source_tables_append.update(gold_table)

# COMMAND ----------

# DBTITLE 1,All source tables Override-USPZN2
source_tables_uspzn2={}
source_tables_uspzn2.update(master_tables)
source_tables_uspzn2.update(uspzn2_tables)
source_tables_uspzn2.update(silver_tables)
source_tables_uspzn2.update(gold_table)

# COMMAND ----------

# DBTITLE 1,All source tables Override-SWAROSKI
source_tables_swaroski={}
source_tables_swaroski.update(master_tables)
source_tables_swaroski.update(swaroski_tables)
source_tables_swaroski.update(silver_tables)
source_tables_swaroski.update(gold_table)

# COMMAND ----------

# DBTITLE 1,All source tables Override-BRIKSTOCK
source_tables_sftbrik={}
source_tables_sftbrik.update(master_tables)
source_tables_sftbrik.update(sftbrik_tables)
source_tables_sftbrik.update(silver_tables)
source_tables_sftbrik.update(gold_table)

# COMMAND ----------

# DBTITLE 1,All source tables Override-APAC
source_tables_sftapac={}
source_tables_sftapac.update(master_tables)
source_tables_sftapac.update(sftapac_tables)
source_tables_sftapac.update(silver_tables)
source_tables_sftapac.update(gold_table)


# COMMAND ----------

source_tables_sftapac2={}
source_tables_sftapac2.update(master_tables)
source_tables_sftapac2.update(sftapac2_tables)
source_tables_sftapac2.update(silver_tables)
source_tables_sftapac2.update(gold_table)

# COMMAND ----------

# DBTITLE 1,All source tables Override-EU
source_tables_sfteu={}
source_tables_sfteu.update(master_tables)
source_tables_sfteu.update(sfteu_tables)
source_tables_sfteu.update(silver_tables)
source_tables_sfteu.update(gold_table)

# COMMAND ----------

# DBTITLE 1,All source tables Override-DOM
source_tables_dom={}
source_tables_dom.update(master_tables)
source_tables_dom.update(dom_tables)
source_tables_dom.update(silver_tables)
source_tables_dom.update(gold_table)

# COMMAND ----------

# DBTITLE 1,All source tables Override-PostSales
source_tables_postsales={}
source_tables_postsales.update(master_tables)
source_tables_postsales.update(postsales_tables)
source_tables_postsales.update(silver_tables)
source_tables_postsales.update(gold_table)

# COMMAND ----------

# DBTITLE 1,All source tables Override-USPZN3
source_tables_uspzn3={}
source_tables_uspzn3.update(master_tables)
source_tables_uspzn3.update(uspzn3_tables)
source_tables_uspzn3.update(silver_tables)
source_tables_uspzn3.update(gold_table)

# COMMAND ----------

source_tables_uspzn_append={}
source_tables_uspzn_append.update(uspzn_tables_view)
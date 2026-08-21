# Databricks notebook source
# import json
# d = json.loads(open('/dbfs/mnt/sail/metadata/sc360/dlt_control.json').read())
# d1 = {}
# for k,v in d.items():
#     d2={}
#     for k1,v1 in v.items():
#         if k1 in ['primary_key','order_by_column','partition_cols']:
#             d2[k1]=v1
#             d2['table_properties'] = {"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
#                         "pipelines.autoOptimize.managed":'true','pipelines.autoOptimize.zOrderCols': d2['primary_key'],
#                         "pipelines.reset.allowed":"true"
#                        }

#     d1[k] = d2
# d1

# COMMAND ----------

# DBTITLE 1,Dictionary of Tables with OrderBy Column, Primary Keys and Partition Columns
#!/usr/bin/python
# -*- coding: utf-8 -*-
source_dlt = {
    "ACCOUNT_CONTACT_MAP": {
        "primary_key": "CONTACT_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "CONTACT_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "CONTACT_ID",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "ACCOUNT_SYSTEM": {
        "primary_key": "ACCOUNT_SYSTEM_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ACCOUNT_SYSTEM_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "ACCOUNT_SYSTEM_ID",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "ACCOUNT_TYPE_DIGITAL": {
        "primary_key": "ACCOUNT_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ACCOUNT_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "ACCOUNT_ID",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "APPS_HR_LOCATIONS": {
        "primary_key": "LOCATION_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "LOCATION_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "DIM_SOURCE_SYSTEM": {
        "primary_key": "SOURCE_SYSTEM_KEY",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "SOURCE_SYSTEM_KEY",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "SOURCE_SYSTEM_KEY",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "FACILITY_SYSTEM": {
        "primary_key": "FACILITY_SYSTEM_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "FACILITY_SYSTEM_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "FACILITY_ID",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "FACT_INVENTORY_SNAPSHOT": {
        "primary_key": "LPN_NUMBER,BATCH_STATUS,VENDOR_SERIAL_NUMBER,EXPIRATION_DATE",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "LPN_NUMBER,BATCH_STATUS,VENDOR_SERIAL_NUMBER,EXPIRATION_DATE",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "LPN_NUMBER,BATCH_STATUS,VENDOR_SERIAL_NUMBER,EXPIRATION_DATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "FACT_TRANSPORT_DETAILS": {
        "primary_key": "SHIPMENT_SDUK",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "SHIPMENT_SDUK",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "SHIPMENT_SDUK",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "FACT_TRANSPORTATION_CALLCHECK": {
        "primary_key": "CALLCHECK_SDUK",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "CALLCHECK_SDUK",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "CALLCHECK_SDUK",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "FACT_TRANSPORTATION_EXCEPTION": {
        "primary_key": "TRANSPORTATION_EXCEPTION_SDUK",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "TRANSPORTATION_EXCEPTION_SDUK",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "TRANSPORTATION_EXCEPTION_SDUK",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "FACT_TRANSPORTATION_RATES_CHARGES": {
        "primary_key": "CHARGE_SDUK",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "CHARGE_SDUK",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "CHARGE_SDUK",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "FACT_TRANSPORTATION_REFERENCES": {
        "primary_key": "REFERENCE_SDUK",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "REFERENCE_SDUK",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "REFERENCE_SDUK",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "HR_HR_LOCATIONS_ALL": {
        "primary_key": "LOCATION_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "LOCATION_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "HR_HR_LOCATIONS_ALL_TL": {
        "primary_key": "LANGUAGE,LOCATION_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "LANGUAGE,LOCATION_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "INV_MTL_MATERIAL_TRANSACTIONS": {
        "primary_key": "TRANSACTION_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "TRANSACTION_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATION_DATE",
    },
    "INV_MTL_SERIAL_NUMBERS": {
        "primary_key": "INVENTORY_ITEM_ID,SERIAL_NUMBER",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "INVENTORY_ITEM_ID,SERIAL_NUMBER",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATION_DATE",
    },
    "INV_MTL_SYSTEM_ITEMS_B": {
        "primary_key": "INVENTORY_ITEM_ID,ORGANIZATION_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "INVENTORY_ITEM_ID,ORGANIZATION_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATION_DATE",
    },
    "INV_MTL_TRANSACTION_LOT_NUMBERS": {
        "primary_key": "TRANSACTION_ID,LOT_NUMBER",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "TRANSACTION_ID,LOT_NUMBER",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATION_DATE",
    },
    "INV_MTL_UNIT_TRANSACTIONS": {
        "primary_key": "INVENTORY_ITEM_ID,LOCATOR_ID,ORGANIZATION_ID,SERIAL_NUMBER,SUBINVENTORY_CODE,TRANSACTION_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "INVENTORY_ITEM_ID,LOCATOR_ID,ORGANIZATION_ID,SERIAL_NUMBER,SUBINVENTORY_CODE,TRANSACTION_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATION_DATE",
    },
    "Local_Courier_Service": {
        "primary_key": "ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "ID",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "MAP_TIME_ZONE": {
        "primary_key": "TIME_ZONE_NM",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "TIME_ZONE_NM",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "TIME_ZONE_NM",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "Map_CarrierLevelOfService": {
        "primary_key": "SourceSystemName,CarrierCode,LevelOfService",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "SourceSystemName,CarrierCode,LevelOfService",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "CarrierCode",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "Map_Milestone_Activity": {
        "primary_key": "ActivityName,SOURCE_SYSTEM_KEY,ActivityCode",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ActivityName,SOURCE_SYSTEM_KEY,ActivityCode",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "ActivityName,SOURCE_SYSTEM_KEY,ActivityCode",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "Map_OrderSearchStatus": {
        "primary_key": "OrderStatusCode,SOURCE_SYSTEM_KEY",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "OrderStatusCode,SOURCE_SYSTEM_KEY",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "OrderStatusCode,SOURCE_SYSTEM_KEY",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "Map_Temperature_Range_Details": {
        "primary_key": "CarrierCode,LevelOfService",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "CarrierCode,LevelOfService",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "CarrierCode,LevelOfService",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "Map_TransactionType_Milestone": {
        "primary_key": "TransactionTypeId,MilestoneName",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "TransactionTypeId,MilestoneName",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "TransactionTypeId,MilestoneName",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "Master_CarrierLevelOfService": {
        "primary_key": "CarrierCode,ServiceLevelCode",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "CarrierCode,ServiceLevelCode",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "CarrierCode",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_ACCOUNT": {
        "primary_key": "ACCOUNT_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ACCOUNT_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "VERSION",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_ACCOUNT_AUTHORIZER": {
        "primary_key": "ACCOUNT_AUTHORIZER_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ACCOUNT_AUTHORIZER_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_ACCOUNT_KPI_ATTRIBUTES": {
        "primary_key": "ACCOUNT_ID,KPI_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ACCOUNT_ID,KPI_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_CONTACT": {
        "primary_key": "CONTACT_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "CONTACT_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATED_DTM",
    },
    "NJ_ENTERPRISE_INVENTORY_LINE": {
        "primary_key": "INVENTORY_LINE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "INVENTORY_LINE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "INVENTORY_LINE_STATUS_CD",
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_INVENTORY_LINE_DETAIL": {
        "primary_key": "INVENTORY_LINE_DETAIL_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "INVENTORY_LINE_DETAIL_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_INVENTORY_LINE_DISPOSITION": {
        "primary_key": "DISPOSITION_ID,INVENTORY_LINE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "DISPOSITION_ID,INVENTORY_LINE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_INVENTORY_LINE_REFERENCE_FIELD": {
        "primary_key": "INVENTORY_LINE_ID,REFERENCE_FIELD_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "INVENTORY_LINE_ID,REFERENCE_FIELD_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_INVENTORY_ORDER": {
        "primary_key": "ORDER_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ORDER_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATED_DTM",
    },
    "NJ_ENTERPRISE_INVENTORY_ORDER_STATUS_HISTORY": {
        "primary_key": "ORDER_ID,STATUS_CD,STATUS_CHANGE_DTM",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ORDER_ID,STATUS_CD,STATUS_CHANGE_DTM",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "STATUS_CHANGE_DTM",
    },
    "NJ_ENTERPRISE_LOCATION_CODE_TYPE": {
        "primary_key": "LOCATION_CODE_TYPE_CD",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "LOCATION_CODE_TYPE_CD",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_ORDERS": {
        "primary_key": "ORDER_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ORDER_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "VERSION",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATED_DTM",
    },
    "NJ_ENTERPRISE_ORDER_NOTES": {
        "primary_key": "ORDER_NOTE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ORDER_NOTE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "NOTE_DTM",
    },
    "NJ_ENTERPRISE_ORDER_STATE": {
        "primary_key": "ORDER_STATE_CD",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ORDER_STATE_CD",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_ORDER_TYPE": {
        "primary_key": "ORDER_TYPE_CD",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ORDER_TYPE_CD",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_PACKAGE": {
        "primary_key": "ORDER_ID,PACKAGE_SEQ_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ORDER_ID,PACKAGE_SEQ_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "VERSION",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATED_DTM",
    },
    "NJ_ENTERPRISE_PACKAGE_SHIPPING_BILL": {
        "primary_key": "CARRIER_CD,FILTERED_SEGMENT_ID,ORDER_ID,PACKAGE_SEQUENCE_ID,SHIPPING_BILL_NUMBER,SHIPPING_BILL_OCCURRENCE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "CARRIER_CD,FILTERED_SEGMENT_ID,ORDER_ID,PACKAGE_SEQUENCE_ID,SHIPPING_BILL_NUMBER,SHIPPING_BILL_OCCURRENCE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "VERSION",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATED_DTM",
    },
    "NJ_ENTERPRISE_QC_EVENT_TYPE": {
        "primary_key": "QC_EVENT_CD",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "QC_EVENT_CD",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_QC_NOTE": {
        "primary_key": "QC_NOTE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "QC_NOTE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "VERSION",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_QC_REASON": {
        "primary_key": "QC_REASON_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "QC_REASON_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "VERSION",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_QC_REASON_TYPE": {
        "primary_key": "QC_REASON_TYPE_CD",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "QC_REASON_TYPE_CD",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_REFERENCE_FIELD": {
        "primary_key": "ORDER_ID,SEQUENCE_NUMBER,VALUE_SEQUENCE",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ORDER_ID,SEQUENCE_NUMBER,VALUE_SEQUENCE",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "VERSION",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATED_DTM",
    },
    "NJ_ENTERPRISE_ROUTE_SEGMENT": {
        "primary_key": "SCHEDULE_ID,SEGMENT_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "SCHEDULE_ID,SEGMENT_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "VERSION",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATED_DTM",
    },
    "NJ_ENTERPRISE_ROUTE_SEGMENT_LOCATION": {
        "primary_key": "ROUTE_SEGMENT_LOCATION_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ROUTE_SEGMENT_LOCATION_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATED_DTM",
    },
    "NJ_ENTERPRISE_SCHEDULE": {
        "primary_key": "SCHEDULE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "SCHEDULE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATED_DTM",
    },
    "NJ_ENTERPRISE_SERVICE": {
        "primary_key": "SERVICE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "SERVICE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_VENDOR": {
        "primary_key": "VENDOR_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "VENDOR_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_VENDOR_SERVICE": {
        "primary_key": "SERVICE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "SERVICE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_VENDOR_TYPE": {
        "primary_key": "VENDOR_TYPE_CD",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "VENDOR_TYPE_CD",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "NJ_ENTERPRISE_WAREHOUSE": {
        "primary_key": "WAREHOUSE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "WAREHOUSE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "WAREHOUSE_CD",
        "source_partition_col": None,
    },
    "NJ_ROUTE_SERVICE_PROVIDER_SERVICE": {
        "primary_key": "SERVICE_NM,SERVICE_PROVIDER_CD",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "SERVICE_NM,SERVICE_PROVIDER_CD",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "PO_PO_HAZARD_CLASSES_TL": {
        "primary_key": "HAZARD_CLASS_ID,LANGUAGE",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "HAZARD_CLASS_ID,LANGUAGE",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "PO_PO_UN_NUMBERS_TL": {
        "primary_key": "LANGUAGE,UN_NUMBER_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "LANGUAGE,UN_NUMBER_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "PO_RCV_SHIPMENT_HEADERS": {
        "primary_key": "SHIPMENT_HEADER_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "SHIPMENT_HEADER_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATION_DATE",
    },
    "PO_RCV_SHIPMENT_LINES": {
        "primary_key": "SHIPMENT_LINE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "SHIPMENT_LINE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATION_DATE",
    },
    "PO_RCV_TRANSACTIONS": {
        "primary_key": "TRANSACTION_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "TRANSACTION_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATION_DATE",
    },
    "SPLDAT_SPL_ACCOUNT_MAP": {
        "primary_key": "CONT_CD,CUSTOMER",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "CONT_CD,CUSTOMER",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CONT_CD",
        "source_partition_col": None,
    },
    "SPLDAT_SPL_ITEM_TEMPLATES": {
        "primary_key": "ACCT_NBR,BIN_BULK,PRIMARY_ACCT,CREATION_DATE",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ACCT_NBR,BIN_BULK,PRIMARY_ACCT,CREATION_DATE",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "SPLDAT_SPL_REQUEST_LINES_EXT": {
        "primary_key": "LINE_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "LINE_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "SPLREP_PO_HEADERS_ALL": {
        "primary_key": "PO_HEADER_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "PO_HEADER_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "WH_WIP_MAPPING_Activity": {
        "primary_key": "ActivityCode,SOURCE_SYSTEM_KEY",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ActivityCode,SOURCE_SYSTEM_KEY",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "ActivityCode,SOURCE_SYSTEM_KEY",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "INV_MTL_LOT_NUMBERS": {
        "primary_key": "GEN_OBJECT_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "GEN_OBJECT_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "SPLDAT_SPL_INTERNAL_ASN_INTRANS": {
        "primary_key": "",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": "CREATION_DATE_KEY",
        "source_partition_col": "CREATION_DATE",
    },
    "INV_MTL_ITEM_LOCATIONS": {
        "primary_key": "INVENTORY_LOCATION_ID,ORGANIZATION_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "INVENTORY_LOCATION_ID,ORGANIZATION_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "INV_MTL_ONHAND_QUANTITIES_DETAIL": {
        "primary_key": "ONHAND_QUANTITIES_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "ONHAND_QUANTITIES_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "INV_MTL_MATERIAL_TRANSACTIONS_TEMP": {
        "primary_key": "TRANSACTION_TEMP_ID",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "TRANSACTION_TEMP_ID",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "INV_MTL_TRANSACTION_LOTS_TEMP": {
        "primary_key": "TRANSACTION_TEMP_ID,LOT_NUMBER",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "TRANSACTION_TEMP_ID,LOT_NUMBER",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
    "INV_MTL_SERIAL_NUMBERS_TEMP": {
        "primary_key": "TRANSACTION_TEMP_ID,FM_SERIAL_NUMBER",
        "table_properties": {
            "dataSkippingNumIndexedCols": "10",
            "targetFileSize": "134217728",
            "tuneFileSizesForRewrites": "true",
            "pipelines.autoOptimize.managed": "true",
            "pipelines.autoOptimize.zOrderCols": "TRANSACTION_TEMP_ID,FM_SERIAL_NUMBER",
            "pipelines.reset.allowed": "true",
        },
        "order_by_column": "DMLDATE",
        "partition_cols": None,
        "source_partition_col": None,
    },
}



# COMMAND ----------

# source_columns_for_partitions = {'NJ_ENTERPRISE_PACKAGE_SHIPPING_BILL'	               : 'CREATED_DTM'
# ,'NJ_ENTERPRISE_INVENTORY_ORDER'	                       : 'CREATED_DTM'
# ,'NJ_ENTERPRISE_ROUTE_SEGMENT'	                       : 'CREATED_DTM'
# ,'NJ_ENTERPRISE_SCHEDULE'	                           : 'CREATED_DTM'
# ,'NJ_ENTERPRISE_ORDERS'	                               : 'CREATED_DTM'
# ,'NJ_ENTERPRISE_PACKAGE'	                               : 'CREATED_DTM'
# ,'INV_MTL_TRANSACTION_LOT_NUMBERS'	                   : 'CREATION_DATE'
# ,'PO_RCV_SHIPMENT_HEADERS'	                           : 'CREATION_DATE'
# ,'NJ_ENTERPRISE_INVENTORY_ORDER_STATUS_HISTORY'	       : 'STATUS_CHANGE_DTM'
# ,'PO_RCV_SHIPMENT_LINES'	                               : 'CREATION_DATE'
# ,'PO_RCV_TRANSACTIONS'	                               : 'CREATION_DATE'
# ,'INV_MTL_SERIAL_NUMBERS'	                           : 'CREATION_DATE'
# ,'INV_MTL_SYSTEM_ITEMS_B'	                           : 'CREATION_DATE'
# ,'NJ_ENTERPRISE_ROUTE_SEGMENT_LOCATION'	               : 'CREATED_DTM'
# ,'INV_MTL_UNIT_TRANSACTIONS'	                           : 'CREATION_DATE'
# ,'NJ_ENTERPRISE_CONTACT'	                               : 'CREATED_DTM'
# ,'INV_MTL_MATERIAL_TRANSACTIONS'	                       : 'CREATION_DATE'
# ,'NJ_ENTERPRISE_ORDER_NOTES'	                           : 'NOTE_DTM'
# ,'NJ_ENTERPRISE_REFERENCE_FIELD'	                       : 'CREATED_DTM'}
# for table_name in source_dlt:
#     if table_name not in source_columns_for_partitions:
#         source_dlt[table_name]['source_partition_col'] = None
#     else:
#         source_dlt[table_name]['source_partition_col'] = source_columns_for_partitions[table_name]
# source_dlt

# COMMAND ----------

# DBTITLE 1,Dictionary of Tables with OrderBy Column, Primary Keys and Partition Columns
# source_dlt = {
#     "NJ_ENTERPRISE_CONTACT": {
#         "primaryKeys": ["CONTACT_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": ["LOCATION_CODE_TYPE_CD"],
#       "table_properties":{"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
#                         "pipelines.autoOptimize.managed":'true','pipelines.autoOptimize.zOrderCols': "CONTACT_ID",
#                         "pipelines.reset.allowed":"true"
#                        }
#     },
#     "NJ_ENTERPRISE_VENDOR": {
#         "primaryKeys": ["VENDOR_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#         "table_properties":{"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
#                         "pipelines.autoOptimize.managed":'true','pipelines.autoOptimize.zOrderCols': "VENDOR_ID",
#                         "pipelines.reset.allowed":"true"
#                        }
#     },
#     "NJ_ENTERPRISE_SERVICE": {
#         "primaryKeys": ["SERVICE_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#         "table_properties":{"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
#                         "pipelines.autoOptimize.managed":'true','pipelines.autoOptimize.zOrderCols': "SERVICE_ID",
#                         "pipelines.reset.allowed":"true"
#                        }
#     },
#     "NJ_ENTERPRISE_ORDERS": {
#         "primaryKeys": ["ORDER_ID"],
#         "orderByColumn": "VERSION",
#         "partition_cols": [
#             "CANCELLED_IND",
#             "ORDER_TYPE_CD",
#             "ACCOUNT_ID",
#             "ORIGIN_TIME_ZONE_NM",
#             "DEST_TIME_ZONE_NM",
#         ],
#         "table_properties":{"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
#                         "pipelines.autoOptimize.managed":'true','pipelines.autoOptimize.zOrderCols': "ORDER_ID",
#                         "pipelines.reset.allowed":"true"
#                        }
#     },
#     "NJ_ENTERPRISE_PACKAGE": {
#         "primaryKeys": ["ORDER_ID", "PACKAGE_SEQ_ID"],
#         "orderByColumn": "VERSION",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_PACKAGE_SHIPPING_BILL": {
#         "primaryKeys": [
#             "CARRIER_CD",
#             "FILTERED_SEGMENT_ID",
#             "ORDER_ID",
#             "PACKAGE_SEQUENCE_ID",
#             "SHIPPING_BILL_NUMBER",
#             "SHIPPING_BILL_OCCURRENCE_ID",
#         ],
#         "orderByColumn": "VERSION",
#         "partition_cols": None,
#     },
#     "MAP_TIME_ZONE": {
#         "primaryKeys": ["TIME_ZONE_NM"],
#         "orderByColumn": "TIME_ZONE_NM",
#         "partition_cols": None,
#     },
#     "HR_HR_LOCATIONS_ALL": {
#         "primaryKeys": ["LOCATION_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "HR_HR_LOCATIONS_ALL_TL": {
#         "primaryKeys": ["LANGUAGE", "LOCATION_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_WAREHOUSE": {
#         "primaryKeys": ["WAREHOUSE_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": ["WAREHOUSE_CD"],
#     },
#     "FACILITY_SYSTEM": {
#         "primaryKeys": ["FACILITY_SYSTEM_ID"],
#         "orderByColumn": "FACILITY_ID",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_SCHEDULE": {
#         "primaryKeys": ["SCHEDULE_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_ROUTE_SEGMENT": {
#         "primaryKeys": ["SCHEDULE_ID", "SEGMENT_ID"],
#         "orderByColumn": "VERSION",
#         "partition_cols": ["VENDOR_TYPE_CD", "SEGMENT_ID"],
#     },
#     "NJ_ENTERPRISE_LOCATION_CODE_TYPE": {
#         "primaryKeys": ["LOCATION_CODE_TYPE_CD"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_REFERENCE_FIELD": {
#         "primaryKeys": ["ORDER_ID", "SEQUENCE_NUMBER", "VALUE_SEQUENCE"],
#         "orderByColumn": "VERSION",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_ACCOUNT": {
#         "primaryKeys": ["ACCOUNT_ID"],
#         "orderByColumn": "VERSION",
#         "partition_cols": None,
#     },
#     "SPLDAT_SPL_ACCOUNT_MAP": {
#         "primaryKeys": ["CONT_CD", "CUSTOMER"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": ["CONT_CD"],
#     },
#     "NJ_ENTERPRISE_ACCOUNT_KPI_ATTRIBUTES": {
#         "primaryKeys": ["ACCOUNT_ID", "KPI_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_QC_NOTE": {
#         "primaryKeys": ["QC_NOTE_ID"],
#         "orderByColumn": "VERSION",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_QC_REASON": {
#         "primaryKeys": ["QC_REASON_ID"],
#         "orderByColumn": "VERSION",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_QC_REASON_TYPE": {
#         "primaryKeys": ["QC_REASON_TYPE_CD"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_QC_EVENT_TYPE": {
#         "primaryKeys": ["QC_EVENT_CD"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "ACCOUNT_CONTACT_MAP": {
#         "primaryKeys": ["CONTACT_ID"],
#         "orderByColumn": "CONTACT_ID",
#         "partition_cols": None,
#     },
#     "ACCOUNT_SYSTEM": {
#         "primaryKeys": ["ACCOUNT_SYSTEM_ID"],
#         "orderByColumn": "ACCOUNT_SYSTEM_ID",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_VENDOR_SERVICE": {
#         "primaryKeys": ["SERVICE_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ROUTE_SERVICE_PROVIDER_SERVICE": {
#         "primaryKeys": ["SERVICE_NM", "SERVICE_PROVIDER_CD"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "Map_CarrierLevelOfService": {
#         "primaryKeys": ["SourceSystemName", "CarrierCode", "LevelOfService"],
#         "orderByColumn": "CarrierCode",
#         "partition_cols": None,
#     },
#     "Master_CarrierLevelOfService": {
#         "primaryKeys": ["CarrierCode", "ServiceLevelCode"],
#         "orderByColumn": "CarrierCode",
#         "partition_cols": None,
#     },
#     "PO_RCV_SHIPMENT_HEADERS": {
#         "primaryKeys": ["SHIPMENT_HEADER_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "INV_MTL_SYSTEM_ITEMS_B": {
#         "primaryKeys": ["INVENTORY_ITEM_ID", "ORGANIZATION_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_ORDER_TYPE": {
#         "primaryKeys": ["ORDER_TYPE_CD"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_ROUTE_SEGMENT_LOCATION": {
#         "primaryKeys": ["ROUTE_SEGMENT_LOCATION_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_VENDOR_TYPE": {
#         "primaryKeys": ["VENDOR_TYPE_CD"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "PO_RCV_SHIPMENT_LINES": {
#         "primaryKeys": ["SHIPMENT_LINE_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": ["TO_SUBINVENTORY"],
#     },
#     "PO_RCV_TRANSACTIONS": {
#         "primaryKeys": ["TRANSACTION_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": ["TRANSACTION_TYPE"],
#     },
#     "APPS_HR_LOCATIONS": {
#         "primaryKeys": ["LOCATION_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "SPLDAT_SPL_REQUEST_LINES_EXT": {
#         "primaryKeys": ["LINE_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_INVENTORY_LINE_REFERENCE_FIELD": {
#         "primaryKeys": ["INVENTORY_LINE_ID", "REFERENCE_FIELD_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_INVENTORY_LINE": {
#         "primaryKeys": ["INVENTORY_LINE_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": ["INVENTORY_LINE_STATUS_CD"],
#     },
#     "NJ_ENTERPRISE_INVENTORY_LINE_DETAIL": {
#         "primaryKeys": ["INVENTORY_LINE_DETAIL_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "PO_PO_UN_NUMBERS_TL": {
#         "primaryKeys": ["LANGUAGE", "UN_NUMBER_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "PO_PO_HAZARD_CLASSES_TL": {
#         "primaryKeys": ["HAZARD_CLASS_ID", "LANGUAGE"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "SPLDAT_SPL_ITEM_TEMPLATES": {
#         "primaryKeys": ["ACCT_NBR", "BIN_BULK", "PRIMARY_ACCT", "CREATION_DATE"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_ORDER_STATE": {
#         "primaryKeys": ["ORDER_STATE_CD"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_INVENTORY_ORDER": {
#         "primaryKeys": ["ORDER_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_ACCOUNT_AUTHORIZER": {
#         "primaryKeys": ["ACCOUNT_AUTHORIZER_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_INVENTORY_ORDER_STATUS_HISTORY": {
#         "primaryKeys": ["ORDER_ID", "STATUS_CD", "STATUS_CHANGE_DTM"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "INV_MTL_MATERIAL_TRANSACTIONS": {
#         "primaryKeys": ["TRANSACTION_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "INV_MTL_TRANSACTION_LOT_NUMBERS": {
#         "primaryKeys": ["TRANSACTION_ID", "LOT_NUMBER"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "INV_MTL_UNIT_TRANSACTIONS": {
#         "primaryKeys": [
#             "INVENTORY_ITEM_ID",
#             "LOCATOR_ID",
#             "ORGANIZATION_ID",
#             "SERIAL_NUMBER",
#             "SUBINVENTORY_CODE",
#             "TRANSACTION_ID",
#         ],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "INV_MTL_SERIAL_NUMBERS": {
#         "primaryKeys": ["INVENTORY_ITEM_ID", "SERIAL_NUMBER"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "NJ_ENTERPRISE_INVENTORY_LINE_DISPOSITION": {
#         "primaryKeys": ["DISPOSITION_ID", "INVENTORY_LINE_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "SPLREP_PO_HEADERS_ALL": {
#         "primaryKeys": ["PO_HEADER_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
# 	"PO_PO_HEADERS_ALL": {
#         "primaryKeys": ["PO_HEADER_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
	
#     "NJ_ENTERPRISE_ORDER_NOTES": {
#         "primaryKeys": ["ORDER_NOTE_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "ACCOUNT_TYPE_DIGITAL": {
#         "primaryKeys": ["ACCOUNT_ID"],
#         "orderByColumn": "ACCOUNT_ID",
#         "partition_cols": None,
#     },
#     "FACT_INVENTORY_SNAPSHOT": {
#         "primaryKeys": [
#             "LPN_NUMBER",
#             "BATCH_STATUS",
#             "VENDOR_SERIAL_NUMBER",
#             "EXPIRATION_DATE",
#         ],
#         "orderByColumn": "LPN_NUMBER,BATCH_STATUS,VENDOR_SERIAL_NUMBER,EXPIRATION_DATE",
#         "partition_cols": None,
#     },
#     "FACT_TRANSPORTATION_CALLCHECK": {
#         "primaryKeys": ["CALLCHECK_SDUK"],
#         "orderByColumn": "CALLCHECK_SDUK",
#         "partition_cols": None,
#     },
#     "FACT_TRANSPORTATION_EXCEPTION": {
#         "primaryKeys": ["TRANSPORTATION_EXCEPTION_SDUK"],
#         "orderByColumn": "TRANSPORTATION_EXCEPTION_SDUK",
#         "partition_cols": None,
#     },
#     "FACT_TRANSPORTATION_RATES_CHARGES": {
#         "primaryKeys": ["CHARGE_SDUK"],
#         "orderByColumn": "CHARGE_SDUK",
#         "partition_cols": None,
#     },
#     "FACT_TRANSPORTATION_REFERENCES": {
#         "primaryKeys": ["REFERENCE_SDUK"],
#         "orderByColumn": "REFERENCE_SDUK",
#         "partition_cols": None,
#     },
#     "Local_Courier_Service": {
#         "primaryKeys": ["ID"],
#         "orderByColumn": "ID",
#         "partition_cols": None,
#     },
#     "Map_Milestone_Activity": {
#         "primaryKeys": ["ActivityName", "SOURCE_SYSTEM_KEY", "ActivityCode"],
#         "orderByColumn": "ActivityName,SOURCE_SYSTEM_KEY,ActivityCode",
#         "partition_cols": None,
#     },
#     "Map_OrderSearchStatus": {
#         "primaryKeys": ["OrderStatusCode", "SOURCE_SYSTEM_KEY"],
#         "orderByColumn": "OrderStatusCode,SOURCE_SYSTEM_KEY",
#         "partition_cols": None,
#     },
#     "Map_Temperature_Range_Details": {
#         "primaryKeys": ["CarrierCode", "LevelOfService"],
#         "orderByColumn": "CarrierCode,LevelOfService",
#         "partition_cols": None,
#     },
#     "Map_TransactionType_Milestone": {
#         "primaryKeys": ["TransactionTypeId", "MilestoneName"],
#         "orderByColumn": "TransactionTypeId,MilestoneName",
#         "partition_cols": None,
#     },
#     "WH_WIP_MAPPING_Activity": {
#         "primaryKeys": ["ActivityCode", "SOURCE_SYSTEM_KEY"],
#         "orderByColumn": "ActivityCode,SOURCE_SYSTEM_KEY",
#         "partition_cols": None,
#     },
#     "DIM_SOURCE_SYSTEM": {
#         "primaryKeys": ["SOURCE_SYSTEM_KEY"],
#         "orderByColumn": "SOURCE_SYSTEM_KEY",
#         "partition_cols": None,
#     },
#     "INV_MTL_LOT_NUMBERS": {
#         "primaryKeys": ["GEN_OBJECT_ID"],
#         "orderByColumn": "DMLDATE",
#         "partition_cols": None,
#     },
#     "FACT_TRANSPORT_DETAILS": {
#         "primaryKeys": ["SHIPMENT_SDUK"],
#         "orderByColumn": "SHIPMENT_SDUK",
#         "partition_cols": None,
#     },
# }

# COMMAND ----------

# DBTITLE 1,Tables flowing from Striim-SPLUS
striim_table_names =[
     ["HR","HR_LOCATIONS_ALL"]
    ,["HR","HR_LOCATIONS_ALL_TL"]
    ,["INV","MTL_LOT_NUMBERS"]
    ,["INV","MTL_MATERIAL_TRANSACTIONS"]
    ,["INV","MTL_SERIAL_NUMBERS"]
    ,["INV","MTL_SYSTEM_ITEMS_B"]
    ,["INV","MTL_TRANSACTION_LOT_NUMBERS"]
    ,["INV","MTL_UNIT_TRANSACTIONS"]
    ,["NJ_ENTERPRISE","ACCOUNT"]
    ,["NJ_ENTERPRISE","ACCOUNT_AUTHORIZER"]
    ,["NJ_ENTERPRISE","CONTACT"]
    ,["NJ_ENTERPRISE","INVENTORY_LINE"]
    ,["NJ_ENTERPRISE","INVENTORY_LINE_DETAIL"]
    ,["NJ_ENTERPRISE","INVENTORY_LINE_DISPOSITION"]
    ,["NJ_ENTERPRISE","INVENTORY_LINE_REFERENCE_FIELD"]
    ,["NJ_ENTERPRISE","INVENTORY_ORDER"]
    ,["NJ_ENTERPRISE","INVENTORY_ORDER_STATUS_HISTORY"]
    ,["NJ_ENTERPRISE","ORDERS"]
    ,["NJ_ENTERPRISE","ORDER_NOTES"]
    ,["NJ_ENTERPRISE","PACKAGE"]
    ,["NJ_ENTERPRISE","PACKAGE_SHIPPING_BILL"]
    ,["NJ_ENTERPRISE","QC_NOTE"]
    ,["NJ_ENTERPRISE","REFERENCE_FIELD"]
    ,["NJ_ENTERPRISE","ROUTE_SEGMENT"]
    ,["NJ_ENTERPRISE","ROUTE_SEGMENT_LOCATION"]
    ,["NJ_ENTERPRISE","SCHEDULE"]
    ,["NJ_ENTERPRISE","VENDOR"]
    ,["NJ_ENTERPRISE","VENDOR_SERVICE"]
    ,["NJ_ENTERPRISE","WAREHOUSE"]
    ,["PO","PO_HEADERS_ALL"]
    ,["PO","RCV_SHIPMENT_HEADERS"]
    ,["PO","RCV_SHIPMENT_LINES"]
    ,["PO","RCV_TRANSACTIONS"]
    ,["SPLDAT","SPL_ACCOUNT_MAP"]
    ,["SPLDAT","SPL_ITEM_TEMPLATES"]
    ,["SPLDAT","SPL_REQUEST_LINES_EXT"]
    ,["APPS","HR_LOCATIONS"]
    ,["NJ_ENTERPRISE","ACCOUNT_KPI_ATTRIBUTES"]
    ,["NJ_ENTERPRISE","LOCATION_CODE_TYPE"]
    ,["NJ_ENTERPRISE","ORDER_STATE"]
    ,["NJ_ENTERPRISE","ORDER_TYPE"]
    ,["NJ_ENTERPRISE","QC_EVENT_TYPE"]
    ,["NJ_ENTERPRISE","QC_REASON"]
    ,["NJ_ENTERPRISE","QC_REASON_TYPE"]
    ,["NJ_ENTERPRISE","SERVICE"]
    ,["NJ_ENTERPRISE","VENDOR_TYPE"]
    ,["NJ_ROUTE","SERVICE_PROVIDER_SERVICE"]
    ,["PO","PO_HAZARD_CLASSES_TL"]
    ,["PO","PO_UN_NUMBERS_TL"]
    ,["INV","MTL_SERIAL_NUMBERS_TEMP"]
    ,["INV","MTL_TRANSACTION_LOTS_TEMP"]
    ,["INV","MTL_MATERIAL_TRANSACTIONS_TEMP"]
    ,["INV","MTL_ONHAND_QUANTITIES_DETAIL"]
    ,["INV","MTL_ITEM_LOCATIONS"]
    ,["SPLDAT","SPL_INTERNAL_ASN_INTRANS"]
]


striim_table_names_dict = {}
for i in striim_table_names:
    striim_table_names_dict['_'.join(i)] = '.'.join(i)
    

# COMMAND ----------

# DBTITLE 1,All Tables List
all_tables_list = [
 'ACCOUNT_CONTACT_MAP'
,'ACCOUNT_SYSTEM'
,'ACCOUNT_TYPE_DIGITAL'
,'APPS_HR_LOCATIONS'
,'DIM_SOURCE_SYSTEM'
,'FACILITY_SYSTEM'
,'FACT_INVENTORY_SNAPSHOT'
,'FACT_TRANSPORT_DETAILS'
,'FACT_TRANSPORTATION_CALLCHECK'
,'FACT_TRANSPORTATION_EXCEPTION'
,'FACT_TRANSPORTATION_RATES_CHARGES'
,'FACT_TRANSPORTATION_REFERENCES'
,'HR_HR_LOCATIONS_ALL'
,'HR_HR_LOCATIONS_ALL_TL'
,'INV_MTL_MATERIAL_TRANSACTIONS'
,'INV_MTL_SERIAL_NUMBERS'
,'INV_MTL_SYSTEM_ITEMS_B'
,'INV_MTL_TRANSACTION_LOT_NUMBERS'
,'INV_MTL_UNIT_TRANSACTIONS'
,'Local_Courier_Service'
,'MAP_TIME_ZONE'
,'Map_CarrierLevelOfService'
,'Map_Milestone_Activity'
,'Map_OrderSearchStatus'
,'Map_Temperature_Range_Details'
,'Map_TransactionType_Milestone'
,'Master_CarrierLevelOfService'
,'NJ_ENTERPRISE_ACCOUNT'
,'NJ_ENTERPRISE_ACCOUNT_AUTHORIZER'
,'NJ_ENTERPRISE_ACCOUNT_KPI_ATTRIBUTES'
,'NJ_ENTERPRISE_CONTACT'
,'NJ_ENTERPRISE_INVENTORY_LINE'
,'NJ_ENTERPRISE_INVENTORY_LINE_DETAIL'
,'NJ_ENTERPRISE_INVENTORY_LINE_DISPOSITION'
,'NJ_ENTERPRISE_INVENTORY_LINE_REFERENCE_FIELD'
,'NJ_ENTERPRISE_INVENTORY_ORDER'
,'NJ_ENTERPRISE_INVENTORY_ORDER_STATUS_HISTORY'
,'NJ_ENTERPRISE_LOCATION_CODE_TYPE'
,'NJ_ENTERPRISE_ORDERS'
,'NJ_ENTERPRISE_ORDER_NOTES'
,'NJ_ENTERPRISE_ORDER_STATE'
,'NJ_ENTERPRISE_ORDER_TYPE'
,'NJ_ENTERPRISE_PACKAGE'
,'NJ_ENTERPRISE_PACKAGE_SHIPPING_BILL'
,'NJ_ENTERPRISE_QC_EVENT_TYPE'
,'NJ_ENTERPRISE_QC_NOTE'
,'NJ_ENTERPRISE_QC_REASON'
,'NJ_ENTERPRISE_QC_REASON_TYPE'
,'NJ_ENTERPRISE_REFERENCE_FIELD'
,'NJ_ENTERPRISE_ROUTE_SEGMENT'
,'NJ_ENTERPRISE_ROUTE_SEGMENT_LOCATION'
,'NJ_ENTERPRISE_SCHEDULE'
,'NJ_ENTERPRISE_SERVICE'
,'NJ_ENTERPRISE_VENDOR'
,'NJ_ENTERPRISE_VENDOR_SERVICE'
,'NJ_ENTERPRISE_VENDOR_TYPE'
,'NJ_ENTERPRISE_WAREHOUSE'
,'NJ_ROUTE_SERVICE_PROVIDER_SERVICE'
,'PO_PO_HAZARD_CLASSES_TL'
,'PO_PO_UN_NUMBERS_TL'
,'PO_RCV_SHIPMENT_HEADERS'
,'PO_RCV_SHIPMENT_LINES'
,'PO_RCV_TRANSACTIONS'
,'SPLREP_PO_HEADERS_ALL'
,'SPLDAT_SPL_ACCOUNT_MAP'
,'SPLDAT_SPL_ITEM_TEMPLATES'
,'SPLDAT_SPL_REQUEST_LINES_EXT'
,'SPLREP_PO_HEADERS_ALL'
,'WH_WIP_MAPPING_Activity'
,'INV_MTL_LOT_NUMBERS'
,'INV_MTL_SERIAL_NUMBERS_TEMP'
,'INV_MTL_TRANSACTION_LOTS_TEMP'
,'INV_MTL_MATERIAL_TRANSACTIONS_TEMP'
,'INV_MTL_ONHAND_QUANTITIES_DETAIL'
,'INV_MTL_ITEM_LOCATIONS'
,'SPLDAT_SPL_INTERNAL_ASN_INTRANS'
]

# COMMAND ----------

# DBTITLE 1,master tables
master_tables = ['ACCOUNT_CONTACT_MAP'
,'ACCOUNT_SYSTEM'
,'ACCOUNT_TYPE_DIGITAL'
,'DIM_SOURCE_SYSTEM'
,'FACILITY_SYSTEM'
,'LOCAL_COURIER_SERVICE'
,'MAP_CARRIERLEVELOFSERVICE'
,'MAP_MILESTONE_ACTIVITY'
,'MAP_ORDERSEARCHSTATUS'
,'MAP_TEMPERATURE_RANGE_DETAILS'
,'MAP_TIME_ZONE'
,'MAP_TRANSACTIONTYPE_MILESTONE'
,'MASTER_CARRIERLEVELOFSERVICE'
,'WH_WIP_MAPPING_ACTIVITY'
# ,'MAP_DP_SERVICELINE_KEY'
]

# COMMAND ----------

new_tables = [
     'INV_MTL_LOT_NUMBERS'
    ,'INV_MTL_SERIAL_NUMBERS_TEMP'
    ,'INV_MTL_TRANSACTION_LOTS_TEMP'
    ,'INV_MTL_MATERIAL_TRANSACTIONS_TEMP'
    ,'INV_MTL_ONHAND_QUANTITIES_DETAIL'
    ,'INV_MTL_ITEM_LOCATIONS'
    ,'SPLDAT_SPL_INTERNAL_ASN_INTRANS'
]

# COMMAND ----------

source_dlt

# COMMAND ----------

# data_lst = []
# for table_name in source_dlt:
#     if source_dlt[table_name]['partition_cols'] == 'CREATION_DATE_KEY':
#         striim_folder_name = striim_table_names_dict.get(table_name, None)
#         data_lst.append([table_name, 'CREATION_DATE_KEY', 'date', striim_folder_name, 'N', 'N', 3, 'Y'])
# CREATION_DATE_KEY_df = spark.createDataFrame(data_lst, schema = 'table_name string, col_name string, data_type string, table_name_striim string, extra_col string, pk string, target_schema_seq int, striim_table string')
# CREATION_DATE_KEY_df.display()

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from sc360_metadata.info_schema_splus where col_name = 'CREATION_DATE_KEY'

# COMMAND ----------

# DBTITLE 1,Info Schema Creation Script for SPLUS
# from pyspark.sql.functions import lit, when, col, expr
# information_schema = spark.createDataFrame([], schema = 'table_name string, col_name string, data_type string, table_name_striim string, extra_col string, pk string, target_schema_seq int, striim_table string')
# for table_name in new_tables:
#     print(table_name)
#     striim_folder_name = striim_table_names_dict.get(table_name, None)
# #     striim_full_load_folder_name = striim_full_load_dict.get(table_name, None)
#     striim_table_yn = 'N' if table_name.upper() in master_tables else 'Y'
#     file_name_row = [[table_name, 'dl_file_name', 'string', striim_folder_name, 'N', 'N', 3], 
#                      [table_name, 'dl_update_timestamp', 'timestamp', striim_folder_name, 'N', 'N', 3],
#                      [table_name, 'is_deleted', 'int', striim_folder_name, 'N', 'N', 3]]
# #     file_name_row.append([table_name, 'DML_DATEKEY', 'date', striim_folder_name, 'Y', 'N', 2]) if source_dlt[table_name]["orderByColumn"] == "DMLDATE" else file_name_row
    
#     pk = ','.join(["'"+i+"'" for i in source_dlt[table_name]['primaryKeys']]).upper()
#     spark.sql(f"""select * from parquet.`/mnt/sail/interface/inbound/landing/splus_prod/{table_name if table_name != "PO_PO_HEADERS_ALL" else "SPLREP_PO_HEADERS_ALL"}/`""").createOrReplaceTempView('prod_data')
#     spark.sql("""desc prod_data""").withColumn('extra_col', lit('N')).createOrReplaceTempView('prod_col_data')
    
#     if striim_folder_name:
#         spark.sql(f"""select * from parquet.`/mnt/sail/interface/inbound/splus/{striim_folder_name}/`""").createOrReplaceTempView('striim_data')
#         spark.sql("""desc striim_data""").createOrReplaceTempView('striim_col_data')
#         spark.sql("select * from striim_col_data where upper(col_name) not in (select upper(col_name) from prod_col_data)").withColumn('extra_col', lit('Y')).createOrReplaceTempView('extra_col_data')
#         spark.sql("select * from prod_col_data union select * from extra_col_data").createOrReplaceTempView('all_col_data')
#     else:
#         spark.sql("select * from prod_col_data").createOrReplaceTempView('all_col_data')
    
#     table_info_schema = (spark.sql("select * from all_col_data")
#                              .withColumn('table_name', lit(table_name))
#                              .withColumn('pk', expr(f"""case when upper(col_name) in ({pk}) then 'Y' else 'N' end"""))
#                              .withColumn('target_schema_seq', expr(f"""case when upper(col_name) in ({pk}) then 1
#                                                                             when upper(col_name) = 'DMLDATE' then 2        
#                                                                             else 3 
#                                                                             end"""))
#                         )
    
#     if striim_folder_name:
#         table_info_schema = table_info_schema.withColumn('table_name_striim', lit(striim_folder_name))\
#                                             .select(['table_name' , 'col_name' , 'data_type' , 'table_name_striim' , 'extra_col', 'pk', 'target_schema_seq'])
#     else:
#         table_info_schema = table_info_schema.withColumn('table_name_striim', lit(striim_full_load_folder_name))\
#                                             .select(['table_name' , 'col_name' , 'data_type' , 'table_name_striim' , 'extra_col', 'pk', 'target_schema_seq'])
    
#     dl_file_name_row = spark.createDataFrame(file_name_row, schema = 'table_name string, col_name string, data_type string, table_name_striim string, extra_col string, pk string, target_schema_seq int')
#     table_info_schema = table_info_schema.union(dl_file_name_row).withColumn('striim_table', lit(striim_table_yn))
#     information_schema = information_schema.union(table_info_schema)
# information_schema.cache()


# # information_schema.write.mode('overwrite').format('delta').save('/mnt/sail/metadata/sc360/INFO_SCHEMA_TEST')

# information_schema.display()

# COMMAND ----------

# DBTITLE 1,Dlt Control Creation Script for Splus
from delta.tables import *
from pyspark.sql.functions import lit
import json

res = {}
# control_df = spark.createDataFrame([], schema="table_name string,prod_schema string,target_schema string,prod_cast_list string,striim_cast_list string,striim_schema string, striim_table string")
for table_name in all_tables_list:
#     if table_name == 'APPS_HR_LOCATIONS':
#         table_name = table_name if table_name != 'PO_PO_HEADERS_ALL' else 'SPLREP_PO_HEADERS_ALL'   
    if table_name not in master_tables:
        
        print(table_name)
        table_name_upper = table_name.upper()

        if table_name in striim_table_names_dict:
            striim_folder_name = striim_table_names_dict[table_name]
        else:
            striim_folder_name = None

        primary_key = source_dlt[table_name]["primary_key"]
        order_by_column = source_dlt[table_name]["order_by_column"]
    #     partition_cols = ','.join(['DML_DATEKEY']+source_dlt[table_name]['partition_cols'] if order_by_column == 'DMLDATE' else source_dlt[table_name]['partition_cols'])
        partition_cols = source_dlt[table_name]["partition_cols"] if source_dlt[table_name]["partition_cols"] is not None else None
        table_properties = source_dlt[table_name]["table_properties"]
        

    #     res.append([table_name, primary_key, order_by_column, partition_cols, striim_folder_name])
#         spark.sql("cache select * from sc360_metadata.info_schema_splus")

        control_df = (spark.sql(f"""
                    with cte1 as (
                          select 
                            "`" || col_name || "` " || UPPER(data_type) as out_schema_col, 
                            table_name as table_name 
                          from 
                            sc360_metadata.info_schema_splus 
                          where 
                            upper(table_name) = upper('{table_name}') 
                            and extra_col = 'N'
                            and col_name != 'dl_update_timestamp'
                            and col_name != 'is_deleted'
                            and col_name != 'dl_file_name'
                            and col_name != 'CREATION_DATE_KEY'
                        ), 
                        cte2 as (
                          select 
                            first(table_name) as table_name, 
                            concat_ws(
                              ',', 
                              collect_list(out_schema_col)
                            ) as prod_schema 
                          from 
                            cte1
                        ), 
                        cte3 as (
                          select
                          case when upper(col_name) = 'VERSION' then 'VERSION TIMESTAMP'
                          else "`" || col_name || "` " || UPPER(data_type) 
                          end as out_schema_col, 
                            table_name as table_name
                          from 
                            sc360_metadata.info_schema_splus 
                          where 
                            upper(table_name) = upper('{table_name}')
                          order by target_schema_seq
                        ), 
                        cte4 as (
                          select 
                            first(table_name) as table_name, 
                            concat_ws(
                              ',', 
                              collect_list(out_schema_col)
                            ) as target_schema 
                          from 
                            cte3
                        ), 
                        cte5 as (
                          select 
                            case when extra_col = 'Y' then 'cast(NULL as STRING) AS ' || col_name 
                            when upper(col_name) = "VERSION" then 'cast((cast(dmldate as timestamp) + make_interval(0, 0, 0, 0, 0, 0, version)) as timestamp) version'
                            when upper(col_name) = 'DL_UPDATE_TIMESTAMP' then 'current_timestamp() dl_update_timestamp'
                            when upper(col_name) = 'IS_DELETED' then '0 is_deleted'
                            when upper(col_name) = 'DL_FILE_NAME' then 'input_file_name() dl_file_name'
                            when upper(col_name) = 'DMLDATE' then 'to_utc_timestamp(cast (DMLDATE as timestamp),\\'America/New_York\\') DMLDATE'
                            when upper(col_name) = 'CREATION_DATE_KEY' then 'to_date({source_dlt[table_name]['source_partition_col']}) as CREATION_DATE_KEY'
                            else 'cast (' || col_name || ' as ' || data_type || ') ' || col_name end as cast_list, 
                            table_name as table_name 
                          from 
                            sc360_metadata.info_schema_splus 
                          where 
                            upper(table_name) = upper('{table_name}')
                        ), 
                        cte6 as (
                          select 
                            first(table_name) as table_name, 
                            concat_ws(
                              '|', 
                              collect_list(cast_list)
                            ) as prod_cast_list 
                          from 
                            cte5
                        ), 
                        cte7 as (
                          select 
                            case when upper(col_name) = "VERSION" then 'cast(substr(to_timestamp(from_unixtime(DMLDATE/1000)) from 1 for 23) as timestamp) + make_interval(0, 0, 0, 0, 0, 0, version) version'
                            when upper(col_name) = 'DL_UPDATE_TIMESTAMP' then 'current_timestamp() dl_update_timestamp'
                            when upper(col_name) = 'IS_DELETED' and (select upper(col_name) from sc360_metadata.info_schema_splus where upper(table_name) = upper('{table_name}') and upper(col_name) = 'OPNAME')='OPNAME' then 'case when opname = \\'DELETE\\' then 1 else 0 end as is_deleted'
                            when upper(col_name) = 'IS_DELETED' and (select count(*) from sc360_metadata.info_schema_splus where upper(table_name) = upper('{table_name}') and upper(col_name) = 'OPNAME') = 0 then '0 as is_deleted'
                            when upper(col_name) = 'DL_FILE_NAME' then 'input_file_name() dl_file_name'
                            when upper(col_name) = 'DMLDATE' then 'cast (substr(to_timestamp(from_unixtime(DMLDATE/1000)) from 1 for 23) as timestamp) DMLDATE'
                            when upper(col_name) = 'CREATION_DATE_KEY' then 'to_date(cast(substr({source_dlt[table_name]['source_partition_col']} from 1 for 23) as timestamp)) as CREATION_DATE_KEY'
                            when data_type = 'timestamp' then 'cast ( substr(' || col_name || ' from 1 for 23) as ' || data_type || ') ' || col_name
                            else 'cast (' || col_name || ' as ' || data_type || ') ' || col_name
                            end as cast_list, 
                            table_name as table_name 
                          from 
                            sc360_metadata.info_schema_splus 
                          where 
                            upper(table_name) = upper('{table_name}')
                        ), 
                        cte8 as (
                          select 
                            first(table_name) as table_name, 
                            concat_ws(
                              '|', 
                              collect_list(cast_list)
                            ) as striim_cast_list 
                          from 
                            cte7
                        ), 
                        cte9 as (
                          select 
                            "`" || col_name || "` " || 'STRING' as out_schema_col, 
                            table_name as table_name 
                          from 
                            sc360_metadata.info_schema_splus 
                          where 
                            upper(table_name) = upper('{table_name}') 
                            and upper(col_name) != 'DL_FILE_NAME'
                            and upper(col_name) != 'DML_DATEKEY'
                            and upper(col_name) != 'DL_UPDATE_TIMESTAMP'
                            and upper(col_name) != 'IS_DELETED'
                            and upper(col_name) != 'CREATION_DATE_KEY'
                        ), 
                        cte10 as (
                          select 
                            first(table_name) as table_name, 
                            concat_ws(
                              ',', 
                              collect_list(out_schema_col)
                            ) as striim_schema 
                          from 
                            cte9
                        ),
                        cte11 as (
                            select distinct
                                table_name,
                                striim_table
                            from
                                sc360_metadata.info_schema_splus 
                        )
                        select 
                          cte2.table_name, 
                          cte2.prod_schema, 
                          cte4.target_schema, 
                          cte6.prod_cast_list, 
                          cte8.striim_cast_list, 
                          cte10.striim_schema,
                          cte11.striim_table
                        from 
                          cte2 
                          join cte4 on cte2.table_name = cte4.table_name 
                          join cte6 on cte2.table_name = cte6.table_name 
                          join cte8 on cte2.table_name = cte8.table_name 
                          join cte10 on cte2.table_name = cte10.table_name
                          join cte11 on cte2.table_name = cte11.table_name
                    """))
        
    #     control_df.display()
        [schema_list] = control_df.rdd.map(lambda x: [x[0],x[1],x[2],x[3],x[4],x[5],x[6]]).collect()
        res[schema_list[0]] = {
            'primary_key': primary_key,
            'order_by_column': order_by_column,
            'partition_cols': partition_cols,
            'striim_folder_name': striim_folder_name,
            'table_properties': table_properties,
            'prod_schema': schema_list[1],
            'target_schema': schema_list[2],
            'prod_cast_list': schema_list[3],
            'striim_cast_list': schema_list[4],
            'striim_schema': schema_list[5],
            'striim_table': schema_list[6]
        }
    
with open('/dbfs/mnt/sail/metadata/sc360/dlt_control_new.json', 'w') as fp:
    json.dump(res, fp,  indent=4)

# COMMAND ----------

from delta.tables import *
from pyspark.sql.functions import lit
import json

res = {}
# control_df = spark.createDataFrame([], schema="table_name string,prod_schema string,target_schema string,prod_cast_list string,striim_cast_list string,striim_schema string, striim_table string")
for table_name in all_tables_list:
#     if table_name == 'APPS_HR_LOCATIONS':
#         table_name = table_name if table_name != 'PO_PO_HEADERS_ALL' else 'SPLREP_PO_HEADERS_ALL'   
    if table_name not in master_tables:
        
        print(table_name)
        table_name_upper = table_name.upper()

        if table_name in striim_table_names_dict:
            striim_folder_name = striim_table_names_dict[table_name]
        else:
            striim_folder_name = None

        primary_key = source_dlt[table_name]["primary_key"]
        order_by_column = source_dlt[table_name]["order_by_column"]
    #     partition_cols = ','.join(['DML_DATEKEY']+source_dlt[table_name]['partition_cols'] if order_by_column == 'DMLDATE' else source_dlt[table_name]['partition_cols'])
        partition_cols = source_dlt[table_name]["partition_cols"] if source_dlt[table_name]["partition_cols"] is not None else None
        table_properties = source_dlt[table_name]["table_properties"]
        

    #     res.append([table_name, primary_key, order_by_column, partition_cols, striim_folder_name])
#         spark.sql("cache select * from sc360_metadata.info_schema_splus")

        control_df = (spark.sql(f"""
                    with cte1 as (
                          select 
                            "`" || col_name || "` " || UPPER(data_type) as out_schema_col, 
                            table_name as table_name 
                          from 
                            sc360_metadata.info_schema_splus 
                          where 
                            upper(table_name) = upper('{table_name}') 
                            and extra_col = 'N'
                            and col_name != 'dl_update_timestamp'
                            and col_name != 'is_deleted'
                            and col_name != 'dl_file_name'
                            and col_name != 'CREATION_DATE_KEY'
                        ), 
                        cte2 as (
                          select 
                            first(table_name) as table_name, 
                            concat_ws(
                              ',', 
                              collect_list(out_schema_col)
                            ) as prod_schema 
                          from 
                            cte1
                        ), 
                        cte3 as (
                          select
                          case when upper(col_name) = 'VERSION' then 'VERSION TIMESTAMP'
                          else "`" || col_name || "` " || UPPER(data_type) 
                          end as out_schema_col, 
                            table_name as table_name
                          from 
                            sc360_metadata.info_schema_splus 
                          where 
                            upper(table_name) = upper('{table_name}')
                          order by target_schema_seq
                        ), 
                        cte4 as (
                          select 
                            first(table_name) as table_name, 
                            concat_ws(
                              ',', 
                              collect_list(out_schema_col)
                            ) as target_schema 
                          from 
                            cte3
                        ), 
                        cte5 as (
                          select 
                            case when extra_col = 'Y' then 'cast(NULL as STRING) AS ' || col_name 
                            when upper(col_name) = "VERSION" then 'cast((cast(dmldate as timestamp) + make_interval(0, 0, 0, 0, 0, 0, version)) as timestamp) version'
                            when upper(col_name) = 'DL_UPDATE_TIMESTAMP' then 'current_timestamp() dl_update_timestamp'
                            when upper(col_name) = 'IS_DELETED' then '0 is_deleted'
                            when upper(col_name) = 'DL_FILE_NAME' then 'input_file_name() dl_file_name'
                            when upper(col_name) = 'DMLDATE' then 'to_utc_timestamp(cast (DMLDATE as timestamp),\\'America/New_York\\') DMLDATE'
                            when upper(col_name) = 'CREATION_DATE_KEY' then 'to_date({source_dlt[table_name]['source_partition_col']}) as CREATION_DATE_KEY'
                            when upper(col_name) = 'CREATION_MONTH_KEY' then 'date_format({source_dlt[table_name]['source_partition_col']}, \\'yyyy-MM\\') as CREATION_MONTH_KEY'
                            else 'cast (' || col_name || ' as ' || data_type || ') ' || col_name end as cast_list, 
                            table_name as table_name 
                          from 
                            sc360_metadata.info_schema_splus 
                          where 
                            upper(table_name) = upper('{table_name}')
                        ), 
                        cte6 as (
                          select 
                            first(table_name) as table_name, 
                            concat_ws(
                              '|', 
                              collect_list(cast_list)
                            ) as prod_cast_list 
                          from 
                            cte5
                        ), 
                        cte7 as (
                          select 
                            case when upper(col_name) = "VERSION" then 'cast(substr(to_timestamp(from_unixtime(DMLDATE/1000)) from 1 for 23) as timestamp) + make_interval(0, 0, 0, 0, 0, 0, version) version'
                            when upper(col_name) = 'DL_UPDATE_TIMESTAMP' then 'current_timestamp() dl_update_timestamp'
                            when upper(col_name) = 'IS_DELETED' and (select upper(col_name) from sc360_metadata.info_schema_splus where upper(table_name) = upper('{table_name}') and upper(col_name) = 'OPNAME')='OPNAME' then 'case when opname = \\'DELETE\\' then 1 else 0 end as is_deleted'
                            when upper(col_name) = 'IS_DELETED' and (select count(*) from sc360_metadata.info_schema_splus where upper(table_name) = upper('{table_name}') and upper(col_name) = 'OPNAME') = 0 then '0 as is_deleted'
                            when upper(col_name) = 'DL_FILE_NAME' then 'input_file_name() dl_file_name'
                            when upper(col_name) = 'DMLDATE' then 'cast (substr(to_timestamp(from_unixtime(DMLDATE/1000)) from 1 for 23) as timestamp) DMLDATE'
                            when upper(col_name) = 'CREATION_DATE_KEY' then 'to_date(cast(substr({source_dlt[table_name]['source_partition_col']} from 1 for 23) as timestamp)) as CREATION_DATE_KEY'
                            when upper(col_name) = 'CREATION_MONTH_KEY' then 'date_format(cast(substr({source_dlt[table_name]['source_partition_col']} from 1 for 23) as timestamp), \\'yyyy-MM\\') as CREATION_MONTH_KEY'
                            when data_type = 'timestamp' then 'cast ( substr(' || col_name || ' from 1 for 23) as ' || data_type || ') ' || col_name
                            else 'cast (' || col_name || ' as ' || data_type || ') ' || col_name
                            end as cast_list, 
                            table_name as table_name 
                          from 
                            sc360_metadata.info_schema_splus 
                          where 
                            upper(table_name) = upper('{table_name}')
                        ), 
                        cte8 as (
                          select 
                            first(table_name) as table_name, 
                            concat_ws(
                              '|', 
                              collect_list(cast_list)
                            ) as striim_cast_list 
                          from 
                            cte7
                        ), 
                        cte9 as (
                          select 
                            "`" || col_name || "` " || 'STRING' as out_schema_col, 
                            table_name as table_name 
                          from 
                            sc360_metadata.info_schema_splus 
                          where 
                            upper(table_name) = upper('{table_name}') 
                            and upper(col_name) != 'DL_FILE_NAME'
                            and upper(col_name) != 'DML_DATEKEY'
                            and upper(col_name) != 'DL_UPDATE_TIMESTAMP'
                            and upper(col_name) != 'IS_DELETED'
                            and upper(col_name) != 'CREATION_DATE_KEY'
                            and upper(col_name) != 'CREATION_MONTH_KEY'
                        ), 
                        cte10 as (
                          select 
                            first(table_name) as table_name, 
                            concat_ws(
                              ',', 
                              collect_list(out_schema_col)
                            ) as striim_schema 
                          from 
                            cte9
                        ),
                        cte11 as (
                            select distinct
                                table_name,
                                striim_table
                            from
                                sc360_metadata.info_schema_splus 
                        )
                        select 
                          cte2.table_name, 
                          cte2.prod_schema, 
                          cte4.target_schema, 
                          cte6.prod_cast_list, 
                          cte8.striim_cast_list, 
                          cte10.striim_schema,
                          cte11.striim_table
                        from 
                          cte2 
                          join cte4 on cte2.table_name = cte4.table_name 
                          join cte6 on cte2.table_name = cte6.table_name 
                          join cte8 on cte2.table_name = cte8.table_name 
                          join cte10 on cte2.table_name = cte10.table_name
                          join cte11 on cte2.table_name = cte11.table_name
                    """))
        
    #     control_df.display()
        [schema_list] = control_df.rdd.map(lambda x: [x[0],x[1],x[2],x[3],x[4],x[5],x[6]]).collect()
        res[schema_list[0]] = {
            'primary_key': primary_key,
            'order_by_column': order_by_column,
            'partition_cols': partition_cols,
            'striim_folder_name': striim_folder_name,
            'table_properties': table_properties,
            'prod_schema': schema_list[1],
            'target_schema': schema_list[2],
            'prod_cast_list': schema_list[3],
            'striim_cast_list': schema_list[4],
            'striim_schema': schema_list[5],
            'striim_table': schema_list[6]
        }
    
with open('/dbfs/mnt/sail/metadata/sc360/dlt_control_with_month_key.json', 'w') as fp:
    json.dump(res, fp,  indent=4)
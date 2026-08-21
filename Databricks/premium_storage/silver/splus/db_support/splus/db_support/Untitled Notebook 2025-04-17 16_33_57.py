# Databricks notebook source
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# MAGIC %run "../../includes/common_udfs"

# COMMAND ----------

dbutils.widgets.text("log_debug_mode", "","")
dbutils.widgets.get("log_debug_mode")
log_debug_mode = getArgument("log_debug_mode").strip()

if log_debug_mode == "Y":
  logger = _get_logger(time_zone,logging.DEBUG)
else:
  logger = _get_logger(time_zone,logging.INFO)

# COMMAND ----------

"""
Global Parameters
"""

dbutils.widgets.text("silver_fact_order_line_details_override_hwm", "","")
dbutils.widgets.get("silver_fact_order_line_details_override_hwm")
override_hwm = getArgument("silver_fact_order_line_details_override_hwm").strip()
logger.debug("silver_fact_order_line_details_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)


dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

#PS-0.3
dbutils.widgets.text("Account_id", "","")
dbutils.widgets.get("Account_id")
Account_id = getArgument("Account_id").strip()
Account_id = "','".join(Account_id.split(','))
Account_id = Account_id if Account_id == "" else f"('{Account_id}')"
logger.debug("Account_id: " + Account_id)

# COMMAND ----------

# MAGIC %sql
# MAGIC with cte_inb_line as (
# MAGIC   select
# MAGIC     rl.shipment_header_id,
# MAGIC     rl.to_subinventory,
# MAGIC     rl.item_id,
# MAGIC     rl.po_header_id,
# MAGIC     rl.shipment_line_id,
# MAGIC     rl.is_deleted
# MAGIC   from
# MAGIC     { splus_po_rcv_shipment_lines } RL
# MAGIC   where
# MAGIC     RL.dl_update_timestamp >= '{hwm}'
# MAGIC ),
# MAGIC INB AS (
# MAGIC   SELECT
# MAGIC             DISTINCT 1002 AS SOURCE_SYSTEM_KEY,
# MAGIC             CAST(
# MAGIC               COALESCE(
# MAGIC                 CAST(RH.SHIPMENT_NUM AS VARCHAR(128)),
# MAGIC                 CAST(L.INT_ASN_NBR AS VARCHAR(128))
# MAGIC               ) AS VARCHAR(128)
# MAGIC             ) AS UPS_ORDER_NUMBER -- Modified as part of sprint 51 replace RECEIPT_NUM with SHIPMENT_NUM
# MAGIC ,
# MAGIC             CAST(RH.RECEIPT_NUM AS VARCHAR(128)) AS RECEIPT_NUMBER -- Added as part of sprint 51
# MAGIC ,
# MAGIC             RL.SHIPMENT_LINE_ID AS UPS_ORDER_LINE_NUMBER,
# MAGIC             NULL AS UPS_ORDER_LINE_DETAIL_NUMBER,
# MAGIC             CAST(RL.SHIPMENT_LINE_ID AS VARCHAR(255)) AS ORDER_LINE_SDUK,CASE
# MAGIC               WHEN RH.SHIPMENT_NUM IS NULL
# MAGIC               AND L.ASN_LINE_ID IS NOT NULL
# MAGIC               AND L.INT_ASN_NBR IS NOT NULL THEN concat_ws(' || ', L.ASN_LINE_ID, L.INT_ASN_NBR)
# MAGIC               WHEN RH.SHIPMENT_NUM IS NULL
# MAGIC               AND L.ASN_LINE_ID IS NULL
# MAGIC               AND L.INT_ASN_NBR IS NULL THEN CAST(
# MAGIC                 CAST(RT.TRANSACTION_ID AS VARCHAR(255)) || ' || ' || CAST(
# MAGIC                   IFNULL(
# MAGIC                     CASE
# MAGIC                       WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MSN.VENDOR_SERIAL_NUMBER
# MAGIC                       WHEN ITM.LOT_CONTROL_CODE = 2 THEN NULL
# MAGIC                     END,
# MAGIC                     '0'
# MAGIC                   ) AS VARCHAR(255)
# MAGIC                 ) || ' || ' || CAST(
# MAGIC                   IFNULL(
# MAGIC                     CASE
# MAGIC                       WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MSN.VENDOR_LOT_NUMBER
# MAGIC                       WHEN ITM.LOT_CONTROL_CODE = 2 THEN MLN.SUPPLIER_LOT_NUMBER
# MAGIC                     END,
# MAGIC                     '0'
# MAGIC                   ) AS VARCHAR(255)
# MAGIC                 ) || ' || ' || CAST(
# MAGIC                   IFNULL(
# MAGIC                     CASE
# MAGIC                       WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MUT.C_ATTRIBUTE1
# MAGIC                       WHEN ITM.LOT_CONTROL_CODE = 2 THEN MTL.C_ATTRIBUTE1
# MAGIC                     END,
# MAGIC                     '0'
# MAGIC                   ) AS VARCHAR(255)
# MAGIC                 ) || ' || ' || CAST(
# MAGIC                   IFNULL(
# MAGIC                     CASE
# MAGIC                       WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MUT.SERIAL_NUMBER
# MAGIC                       WHEN ITM.LOT_CONTROL_CODE = 2 THEN MTL.LOT_NUMBER
# MAGIC                     END,
# MAGIC                     '0'
# MAGIC                   ) AS VARCHAR(255)
# MAGIC                 ) AS VARCHAR(255)
# MAGIC               )
# MAGIC               ELSE CAST(
# MAGIC                 CAST(RT.TRANSACTION_ID AS VARCHAR(255)) || ' || ' || CAST(
# MAGIC                   IFNULL(
# MAGIC                     CASE
# MAGIC                       WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MSN.VENDOR_SERIAL_NUMBER
# MAGIC                       WHEN ITM.LOT_CONTROL_CODE = 2 THEN NULL
# MAGIC                     END,
# MAGIC                     '0'
# MAGIC                   ) AS VARCHAR(255)
# MAGIC                 ) || ' || ' || CAST(
# MAGIC                   IFNULL(
# MAGIC                     CASE
# MAGIC                       WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MSN.VENDOR_LOT_NUMBER
# MAGIC                       WHEN ITM.LOT_CONTROL_CODE = 2 THEN MLN.SUPPLIER_LOT_NUMBER
# MAGIC                     END,
# MAGIC                     '0'
# MAGIC                   ) AS VARCHAR(255)
# MAGIC                 ) || ' || ' || CAST(
# MAGIC                   IFNULL(
# MAGIC                     CASE
# MAGIC                       WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MUT.C_ATTRIBUTE1
# MAGIC                       WHEN ITM.LOT_CONTROL_CODE = 2 THEN MTL.C_ATTRIBUTE1
# MAGIC                     END,
# MAGIC                     '0'
# MAGIC                   ) AS VARCHAR(255)
# MAGIC                 ) || ' || ' || CAST(
# MAGIC                   IFNULL(
# MAGIC                     CASE
# MAGIC                       WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MUT.SERIAL_NUMBER
# MAGIC                       WHEN ITM.LOT_CONTROL_CODE = 2 THEN MTL.LOT_NUMBER
# MAGIC                     END,
# MAGIC                     '0'
# MAGIC                   ) AS VARCHAR(255)
# MAGIC                 ) AS VARCHAR(255)
# MAGIC               )
# MAGIC             END AS ORDER_LINE_DETAILS_SDUK,
# MAGIC             1 AS SDUK_Flag,
# MAGIC             CAST(ITM.SEGMENT2 AS VARCHAR(255)) AS CLIENT_SDUK,
# MAGIC             CAST(
# MAGIC               IFNULL(
# MAGIC                 CASE
# MAGIC                   WHEN RH.SHIPMENT_NUM IS NOT NULL THEN CAST(
# MAGIC                     CASE
# MAGIC                       WHEN CHARINDEX('-', RL.TO_SUBINVENTORY) = 0 THEN RL.TO_SUBINVENTORY
# MAGIC                       ELSE LEFT(
# MAGIC                         RL.TO_SUBINVENTORY,
# MAGIC                         CHARINDEX('-', RL.TO_SUBINVENTORY) - 1
# MAGIC                       )
# MAGIC                     END AS VARCHAR(255)
# MAGIC                   )
# MAGIC                   ELSE CASE
# MAGIC                     WHEN CHARINDEX('-', MT.SUBINVENTORY_CODE) = 0 THEN MT.SUBINVENTORY_CODE
# MAGIC                     ELSE LEFT(
# MAGIC                       MT.SUBINVENTORY_CODE,
# MAGIC                       CHARINDEX('-', MT.SUBINVENTORY_CODE) - 1
# MAGIC                     )
# MAGIC                   END
# MAGIC                 END,
# MAGIC                 CASE
# MAGIC                   WHEN CHARINDEX('-', L.SHIPPED_TO_WHSE) = 0 THEN L.SHIPPED_TO_WHSE
# MAGIC                   ELSE LEFT(
# MAGIC                     L.SHIPPED_TO_WHSE,
# MAGIC                     CHARINDEX('-', L.SHIPPED_TO_WHSE) - 1
# MAGIC                   )
# MAGIC                 END
# MAGIC               ) AS VARCHAR(255)
# MAGIC             ) AS WAREHOUSE_SDUK,
# MAGIC             CAST(RL.ITEM_ID AS VARCHAR(255)) AS ITEM_SDUK,
# MAGIC             CAST(
# MAGIC               CASE
# MAGIC                 WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MSN.VENDOR_SERIAL_NUMBER
# MAGIC                 WHEN ITM.LOT_CONTROL_CODE = 2 THEN NULL
# MAGIC               END AS VARCHAR(200)
# MAGIC             ) AS VENDOR_SERIAL_NUMBER,
# MAGIC             CAST(
# MAGIC               CASE
# MAGIC                 WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MSN.VENDOR_LOT_NUMBER
# MAGIC                 WHEN ITM.LOT_CONTROL_CODE = 2 THEN MLN.SUPPLIER_LOT_NUMBER
# MAGIC               END AS VARCHAR(200)
# MAGIC             ) AS VENDOR_LOT_NUMBER,
# MAGIC             CAST(
# MAGIC               CASE
# MAGIC                 WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MUT.SERIAL_NUMBER
# MAGIC                 WHEN ITM.LOT_CONTROL_CODE = 2 THEN MTL.LOT_NUMBER
# MAGIC               END AS VARCHAR(200)
# MAGIC             ) AS LPN,
# MAGIC             CAST(
# MAGIC               CASE
# MAGIC                 WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5 THEN MUT.C_ATTRIBUTE1
# MAGIC                 WHEN ITM.LOT_CONTROL_CODE = 2 THEN MTL.C_ATTRIBUTE1
# MAGIC               END AS VARCHAR(128)
# MAGIC             ) AS DISPOSITION_VALUE ---designator  -- As per INT ASN changelog
# MAGIC ,
# MAGIC             greatest(RH.is_deleted, RL.is_deleted) AS is_deleted,
# MAGIC             RT.dl_update_timestamp AS dl_update_timestamp
# MAGIC           FROM
# MAGIC             { splus_po_rcv_shipment_headers } RH
# MAGIC             INNER JOIN cte_inb_line RL ON (RH.SHIPMENT_HEADER_ID = RL.SHIPMENT_HEADER_ID) --c0.1
# MAGIC             LEFT OUTER JOIN { splus_inv_mtl_system_items_b } ITM ON RL.ITEM_ID = ITM.INVENTORY_ITEM_ID
# MAGIC             AND ITM.ORGANIZATION_ID = 543
# MAGIC             LEFT JOIN (
# MAGIC               SELECT
# MAGIC                 TRANSACTION_ID,
# MAGIC                 SHIPMENT_LINE_ID,
# MAGIC                 TRANSACTION_TYPE,
# MAGIC                 dl_update_timestamp
# MAGIC               FROM
# MAGIC                 { splus_po_rcv_transactions } qualify row_number() over(
# MAGIC                   partition by TRANSACTION_TYPE,
# MAGIC                   SHIPMENT_LINE_ID
# MAGIC                   order by
# MAGIC                     TRANSACTION_ID desc
# MAGIC                 ) <= 20 -- v0.2
# MAGIC             ) RT ON RL.SHIPMENT_LINE_ID = RT.SHIPMENT_LINE_ID
# MAGIC             LEFT JOIN { splus_inv_mtl_material_transactions } MT ON RT.TRANSACTION_ID = MT.RCV_TRANSACTION_ID
# MAGIC             LEFT JOIN { splus_inv_mtl_transaction_lot_numbers } MTL ON MT.TRANSACTION_ID = MTL.TRANSACTION_ID
# MAGIC             LEFT JOIN { splus_inv_mtl_unit_transactions } MUT ON MT.TRANSACTION_ID = MUT.TRANSACTION_ID
# MAGIC             LEFT JOIN { splus_inv_mtl_serial_numbers } MSN ON MUT.SERIAL_NUMBER = MSN.SERIAL_NUMBER
# MAGIC             AND MT.INVENTORY_ITEM_ID = MSN.INVENTORY_ITEM_ID
# MAGIC             AND MSN.CURRENT_ORGANIZATION_ID = 543
# MAGIC             LEFT JOIN { splus_inv_mtl_lot_numbers } MLN ON MTL.LOT_NUMBER = MLN.LOT_NUMBER --tobe join
# MAGIC             AND MT.INVENTORY_ITEM_ID = MLN.INVENTORY_ITEM_ID
# MAGIC             AND MLN.ORGANIZATION_ID = 543
# MAGIC             LEFT JOIN { splus_spldat_spl_internal_asn_intrans } L ON RH.RECEIPT_NUM = L.RECEIPT_NBR
# MAGIC             AND UPPER(L.ASN_STATUS_CODE) = 'FULLY RECEIVED'
# MAGIC             AND CAST(L.CREATION_DATE AS DATE) >= CAST(CURRENT_DATE - 365 AS DATE)
# MAGIC           WHERE
# MAGIC             RT.TRANSACTION_TYPE = 'DELIVER'
# MAGIC           UNION
# MAGIC           SELECT
# MAGIC             DISTINCT 1002 AS SOURCE_SYSTEM_KEY,
# MAGIC             CAST(L.INT_ASN_NBR AS VARCHAR(128)) AS UPS_ORDER_NUMBER -- Modified as part of sprint 51 replace RECEIPT_NUM with SHIPMENT_NUM
# MAGIC ,
# MAGIC             CAST(L.RECEIPT_NBR AS VARCHAR(128)) AS RECEIPT_NUMBER -- Added as part of sprint 51 replace RECEIPT_NUM with SHIPMENT_NUM
# MAGIC ,
# MAGIC             L.ASN_LINE_ID AS UPS_ORDER_LINE_NUMBER,
# MAGIC             NULL AS UPS_ORDER_LINE_DETAIL_NUMBER,
# MAGIC             CAST(L.ASN_LINE_ID AS VARCHAR(255)) ORDER_LINE_SDUK,
# MAGIC             concat_ws(' || ', L.ASN_LINE_ID, L.INT_ASN_NBR) AS ORDER_LINE_DETAILS_SDUK --        CAST(CONCAT (
# MAGIC             --				CAST(L.ASN_LINE_ID AS VARCHAR(128))
# MAGIC             --				,' || '
# MAGIC             --				,CAST(IFNULL(L.VENDOR_SERIAL_NBR, '0') AS VARCHAR(128))
# MAGIC             --				,' || '
# MAGIC             --				,CAST(IFNULL(L.VENDOR_LOT_NBR, '0') AS VARCHAR(128))
# MAGIC             --				,' || '
# MAGIC             --				,CAST(COALESCE(MSN.ATTRIBUTE1, MTL.ATTRIBUTE1, '0') AS VARCHAR(128))
# MAGIC             --				,' || '
# MAGIC             --				,CAST(IFNULL(L.LPN_NBR, '0') AS VARCHAR(128))
# MAGIC             --				) AS VARCHAR(128)) AS ORDER_LINE_DETAILS_SDUK
# MAGIC ,
# MAGIC             2 AS SDUK_Flag,
# MAGIC             CAST(L.ACCT_NBR AS VARCHAR(255)) CLIENT_SDUK,
# MAGIC             CAST(
# MAGIC               CASE
# MAGIC                 WHEN CHARINDEX('-', L.SHIPPED_TO_WHSE) = 0 THEN L.SHIPPED_TO_WHSE
# MAGIC                 ELSE LEFT(
# MAGIC                   L.SHIPPED_TO_WHSE,
# MAGIC                   CHARINDEX('-', L.SHIPPED_TO_WHSE) - 1
# MAGIC                 )
# MAGIC               END AS VARCHAR(255)
# MAGIC             ) AS WAREHOUSE_SDUK --tobe code need to check for ASN record for which rcpt is null
# MAGIC ,
# MAGIC             L.INVENTORY_ITEM_ID AS ITEM_SDUK,
# MAGIC             CAST(L.VENDOR_SERIAL_NBR AS VARCHAR(200)) AS VENDOR_SERIAL_NUMBER,
# MAGIC             CAST(L.VENDOR_LOT_NBR AS VARCHAR(200)) AS VENDOR_LOT_NUMBER,
# MAGIC             CAST(L.LPN_NBR AS VARCHAR(200)) AS LPN,
# MAGIC             CAST(
# MAGIC               IFNULL(MSN.ATTRIBUTE1, MTL.ATTRIBUTE1) AS VARCHAR(128)
# MAGIC             ) AS DISPOSITION_VALUE ---designator
# MAGIC ,
# MAGIC             nvl(L.is_deleted, 0) AS is_deleted,
# MAGIC             L.dl_update_timestamp AS dl_update_timestamp
# MAGIC           FROM
# MAGIC             { splus_spldat_spl_internal_asn_intrans } L
# MAGIC             LEFT JOIN { splus_inv_mtl_serial_numbers } MSN ON L.INVENTORY_ITEM_ID = MSN.INVENTORY_ITEM_ID
# MAGIC             AND L.LPN_NBR = MSN.SERIAL_NUMBER
# MAGIC             LEFT JOIN { splus_inv_mtl_lot_numbers } MTL ON L.INVENTORY_ITEM_ID = MTL.INVENTORY_ITEM_ID
# MAGIC             AND L.LPN_NBR = MTL.LOT_NUMBER
# MAGIC           WHERE
# MAGIC             --    L.ASN_STATUS_CODE IN (
# MAGIC             --		'EXPECTED'
# MAGIC             --		,'INTRANSIT'
# MAGIC             --		)
# MAGIC             --	AND
# MAGIC             L.WAREHOUSE_ID = 543
# MAGIC             AND CAST(L.CREATION_DATE AS DATE) >= CAST(CURRENT_DATE - 365 AS DATE)
# MAGIC             AND COALESCE(L.LAST_UPDATE_DATE, L.CREATION_DATE) > CURRENT_DATE - 360
# MAGIC             and L.dl_update_timestamp >= '{hwm}' qualify ! ARRAY_contains(
# MAGIC               collect_set(UPPER(ASN_STATUS_CODE)) over(
# MAGIC                 partition by int_asn_nbr
# MAGIC                 order by
# MAGIC                   int_asn_nbr
# MAGIC               ),
# MAGIC               'FULLY RECEIVED'
# MAGIC             )
# MAGIC )
# MAGIC inbound as (
# MAGIC   SELECT
# MAGIC     *
# MAGIC   FROM
# MAGIC     (
# MAGIC       SELECT
# MAGIC         SOURCE_SYSTEM_KEY,
# MAGIC         UPS_ORDER_NUMBER,
# MAGIC         RECEIPT_NUMBER,
# MAGIC         UPS_ORDER_LINE_NUMBER,
# MAGIC         UPS_ORDER_LINE_DETAIL_NUMBER,
# MAGIC         ORDER_LINE_SDUK,
# MAGIC         ORDER_LINE_DETAILS_SDUK,
# MAGIC         CLIENT_SDUK,
# MAGIC         WAREHOUSE_SDUK,
# MAGIC         ITEM_SDUK,
# MAGIC         VENDOR_SERIAL_NUMBER,
# MAGIC         VENDOR_LOT_NUMBER,
# MAGIC         LPN,
# MAGIC         DISPOSITION_VALUE,
# MAGIC         1 AS IS_INBOUND,
# MAGIC         is_deleted,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC           PARTITION BY ORDER_LINE_DETAILS_SDUK
# MAGIC           ORDER BY
# MAGIC             dl_update_timestamp desc
# MAGIC         ) ROW_NUM,
# MAGIC         dl_update_timestamp
# MAGIC       FROM INB
# MAGIC     )
# MAGIC   where
# MAGIC     ROW_NUM = 1
# MAGIC )
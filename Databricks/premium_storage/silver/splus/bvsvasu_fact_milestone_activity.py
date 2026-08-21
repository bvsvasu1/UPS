# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Ankan Mukherjee CW000001750
# MAGIC <br>v0.2  Srijina Kongatan Added 'CREATED' Milestone for Transportation Data </br>
# MAGIC <br>c1.0  Nihanth UPSGLD-29543 updated mapping for Activity date for inbound</br>
# MAGIC <br>c1.1  Sai Kumar UPSGLD-30803 updated mapping from LAST_UPDATED_DTM to ORDER_COMPLETION_TIME</br>
# MAGIC <br>c1.2  Supriyo GD000002596 replace DROPOFF_TIMEZONE_NM column with PICKUP_TIMEZONE_NM and also MTZD to MTZP</br>
# MAGIC <br>c1.3  Venkata Updated mapping from ACT_DROPOFF_DTM to ORDER_COMPLETION_TIME for the Delivered Milestone<br>
# MAGIC <br>1.4 Nikhil Dhand  Added account id filter</br>
# MAGIC <br> s1.0 Sanjay Singh CW000006256
# MAGIC <br>c1.4 Added offset value cw000001913</br>
# MAGIC <br>c1.5 Bug_Fix_223940 Order Showing as Delivered and Cancelled ITC Data Team</br>
# MAGIC <br>T0.1 Bug_Fix Changed Logic gor ACTIVITY_DATE ---Amit T(CW000006193)</br>
# MAGIC <br>UPSIT1.1 Updated optimize function for liquid clustering- Yamini Potturi

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
# MAGIC %run "../../includes/common_udfs"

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

dbutils.widgets.text("silver_fact_milestone_activity_override_hwm", "","")
dbutils.widgets.get("silver_fact_milestone_activity_override_hwm")
override_hwm = getArgument("silver_fact_milestone_activity_override_hwm").strip()
logger.debug("silver_fact_milestone_activity_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

#PS-1.4
dbutils.widgets.text("Account_id", "","")
dbutils.widgets.get("Account_id")
Account_id = getArgument("Account_id").strip()
Account_id = "','".join(Account_id.split(','))
Account_id = Account_id if Account_id == "" else f"('{Account_id}')"
logger.debug("Account_id: " + Account_id)

# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select
                   R.CREATION_MONTH_KEY
                FROM
                  {splus_nj_enterprise_route_segment} R
                WHERE
                  R.dl_update_timestamp >= '{hwm}'
                  UNION 
              select  O.CREATION_MONTH_KEY
                FROM
                  {splus_nj_enterprise_orders} O
                WHERE
                  O.dl_update_timestamp >= '{hwm}'
                  UNION 
              select  RH.CREATION_MONTH_KEY
               FROM 
                {splus_po_rcv_shipment_headers} RH 
                  WHERE 
                  RH.dl_update_timestamp >= '{hwm}'
                  UNION
              select  OSH.CREATION_MONTH_KEY
               FROM 
                  {splus_nj_enterprise_inventory_order_status_history} OSH 
              WHERE OSH.dl_update_timestamp >= '{hwm}'
                  UNION
			  select  AI.CREATION_MONTH_KEY
               FROM 
                  {splus_spldat_spl_internal_asn_intrans} AI 
              WHERE AI.dl_update_timestamp >= '{hwm}'
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Cache Tables
def cache_tables(hwm,part_key):
    logger.info("Starting cache")
    final_cte_query = """
             WITH MAX_SCH_CTE AS (
              SELECT
                S.ORDER_ID,
                MAX(S.SCHEDULE_ID) MAX_SCHEDULE_ID
              FROM
                {splus_nj_enterprise_schedule} S
                INNER JOIN {splus_nj_enterprise_route_segment} R ON (S.SCHEDULE_ID = R.SCHEDULE_ID)
              WHERE
                S.HISTORY_SEQ_ID = 0
              GROUP BY
                S.ORDER_ID
            ),
            MAX_SEG_CTE AS (
              SELECT
                S.*,
                R.*,
                V.DESCRIPTION
              FROM
                MAX_SCH_CTE S
                INNER JOIN {splus_nj_enterprise_route_segment} R ON (S.MAX_SCHEDULE_ID = R.SCHEDULE_ID)
                INNER JOIN {splus_nj_enterprise_vendor_type} V ON (R.VENDOR_TYPE_CD = V.VENDOR_TYPE_CD) --WHERE S.ORDER_ID = '82501574'
                WHERE R.{part_key} 
                R.dl_update_timestamp >= '{hwm}' -- added hwm in cte instead of unions
            ),
            MAX_CTE AS (
              SELECT
                MAX(SEGMENT_ID) MAX_SEGMENT_ID,
                MAX_SCHEDULE_ID MAX_SCHEDULEID
              FROM
                MAX_SEG_CTE
              GROUP BY
                MAX_SCHEDULE_ID
            ),
            FINAL_CTE AS (
              SELECT
                *,
                CASE
                  WHEN MAX_CTE.MAX_SEGMENT_ID IS NULL THEN 1
                  ELSE 0
                END FLAG,
                CASE
                  WHEN MAX_SEG_CTE.AUTO_DISPATCH_STATUS IN ('AD') THEN 'Y'
                  ELSE 'N'
                END AS LOGI_NEXT_FLAG
              FROM
                MAX_SEG_CTE
                LEFT JOIN MAX_CTE ON MAX_SEG_CTE.MAX_SCHEDULE_ID = MAX_CTE.MAX_SCHEDULEID
                AND MAX_SEG_CTE.SEGMENT_ID = MAX_CTE.MAX_SEGMENT_ID
            )
            select
              SEGMENT_ID,
              ORDER_ID,
              ACT_PICKUP_DTM,
              ACT_DROPOFF_DTM,
              DROPOFF_LOCATION_ID,
              DROPOFF_TIMEZONE_NM,
              FLAG,
              PICKUP_LOCATION_ID,
              PICKUP_TIMEZONE_NM,
              VENDOR_NM,
              DESCRIPTION,
              LOGI_NEXT_FLAG,
              dl_update_timestamp,
              CREATION_DATE_KEY,
              CREATION_MONTH_KEY,
              is_deleted
              from FINAL_CTE 
              where FINAL_CTE.dl_update_timestamp > '{hwm}'
              """.format(**source_tables,hwm=hwm,part_key=part_key)
    logger.info("final_cte_query : " + final_cte_query)
    
    df_final_cte = spark.sql(final_cte_query)
    
    df_final_cte.cache()  ############    Caching df_final_cte
    df_final_cte.createOrReplaceTempView('SPLUS_FNL_CTE')
    df_system_items = spark.sql("""select 
                                   INVENTORY_ITEM_ID
                                   ,ORGANIZATION_ID
                                   ,SEGMENT2
                                   from {splus_inv_mtl_system_items_b} 
                                   where ORGANIZATION_ID = 543
                                   """.format(**source_tables,hwm=hwm,part_key=part_key))
    df_system_items.cache()
    df_system_items.createOrReplaceTempView('splus_inv_mtl_system_items_b')

    
    logger.info("Cache completed")

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key):
    logger.debug("hwm: " + str(hwm))
    query =("""
--inbound
SELECT
  mile1.RANK,
  mile1.SOURCE_SYSTEM_KEY,
  cast(NULL as int) as SEGMENT_ID,
  mile1.UPS_ORDER_NUMBER,
  mile1.ACTIVITY_CODE,
  mile1.ACTIVITY_DATE,
  mile1.UTC_ACTIVITY_DATE, --c1.4
  mile1.TZ_OFFSET_ACTIVITY_DATE, --c1.4
  cast(NULL as string) as TRACKING_NUMBER,
  mile1.TIME_ZONE,
  mile1.LOAD_TRACK_SDUK,
  cast(NULL as string) CUSTOMER_ACCOUNT_SDUK,
  mile1.CLIENT_SDUK,
  mile1.WAREHOUSE_SDUK,
  mile1.ITEM_SDUK,
  cast(NULL as string) SERVICE_SDUK,
  cast(NULL as string) ORIGIN_LOCATION_SDUK,
  cast(NULL as string) DESTINATION_LOCATION_SDUK,
  cast(NULL as string) as ACTIVITY_NOTES,
  cast(NULL as string) as PROOF_OF_DELIVERY_NAME,
  cast(NULL as string) as VENDOR_NAME,
  cast(NULL as string) as CARRIER_TYPE,
  cast(NULL as string) as LOGI_NEXT_FLAG,
  cast(NULL as string) PROOF_OF_DELIVERY_LOCATION,
  mile1.CREATION_DATE_KEY,
  mile1.CREATION_MONTH_KEY,
            mile1.is_deleted,
            NULL AS PICKUP_CITY,   --s1.0
            NULL AS PICKUP_COUNTRY --s1.0
FROM
  (
    SELECT
      ROW_NUMBER() OVER (
        PARTITION BY CAST(
          NVL(
            CAST(
              COALESCE(
                CAST (RH.SHIPMENT_NUM AS STRING),
                CAST(L.INT_ASN_NBR AS STRING)
              ) AS STRING
            ),
            ''
          ) || ' || ' || NVL(
            CAST(
              CASE
                WHEN RT.TRANSACTION_TYPE = 'DELIVER' THEN 'PUTA'
                WHEN RT.TRANSACTION_TYPE = 'RECEIVE' THEN 'RECS'
                ELSE RT.TRANSACTION_TYPE
              END AS STRING
            ),
            ''
          ) AS VARCHAR(255)
        )
        ORDER BY
          COALESCE(
            RH.SHIPMENT_NUM,
            L.INT_ASN_NBR
          ) DESC
      ) RANK,
      1002 SOURCE_SYSTEM_KEY,
      COALESCE(
        CAST(RH.SHIPMENT_NUM AS STRING),
        CAST(L.INT_ASN_NBR AS STRING)
      ) AS UPS_ORDER_NUMBER,
      CAST(
        CASE
          WHEN RT.TRANSACTION_TYPE = 'DELIVER' THEN 'PUTA'
          WHEN RT.TRANSACTION_TYPE = 'RECEIVE' THEN 'RECS'
          ELSE RT.TRANSACTION_TYPE
        END AS VARCHAR(128)
      ) AS ACTIVITY_CODE,
      -- from_utc_timestamp(RT.TRANSACTION_DATE, CASE
      --    WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan'
      --     ELSE MTZD.MAPPED_TIME_ZONE_NM
      --   END) AS ACTIVITY_DATE,--c1.4
      from_utc_timestamp(
        RT.TRANSACTION_DATE,
        NVL(CASE
            WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan'
            ELSE MTZD.MAPPED_TIME_ZONE_NM
          END,'+00:00')
      ) AS ACTIVITY_DATE, --T0.1
        RT.TRANSACTION_DATE AS UTC_ACTIVITY_DATE, --c1.4
      cast((timestampdiff(minute,RT.TRANSACTION_DATE,from_utc_timestamp(RT.TRANSACTION_DATE, CASE
          WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan'
          ELSE MTZD.MAPPED_TIME_ZONE_NM
        END))/60) as decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE, --c1.4
      --RT.TRANSACTION_DATE AS ACTIVITY_DATE,--c1.0
      MTZD.TIME_ZONE_NM TIME_ZONE,
      CAST(
        COALESCE(
          CAST(RH.SHIPMENT_NUM AS STRING),
          CAST(L.INT_ASN_NBR AS STRING)
        ) || ' || ' || NVL(
          CAST(
            CASE
              WHEN rt.TRANSACTION_TYPE = 'DELIVER' THEN 'PUTA'
              WHEN rt.TRANSACTION_TYPE = 'RECEIVE' THEN 'RECS'
              ELSE rt.TRANSACTION_TYPE
            END AS STRING
          ),
          ''
        ) AS VARCHAR(255)
      ) LOAD_TRACK_SDUK,
      -- Modified as part of sprint 51 replace ---RECEIPT_NUM with SHIPMENT_NUM
      CAST(ITM.SEGMENT2 AS VARCHAR(255)) CLIENT_SDUK,
      CAST(
        IFNULL(
          CASE
            WHEN RH.SHIPMENT_NUM IS NOT NULL THEN CAST(
              CASE
                WHEN CHARINDEX('-', RL.TO_SUBINVENTORY) = 0 THEN RL.TO_SUBINVENTORY
                ELSE LEFT(
                  RL.TO_SUBINVENTORY,
                  CHARINDEX('-', RL.TO_SUBINVENTORY) -1
                )
              END AS STRING
            )
            ELSE CASE
              WHEN CHARINDEX('-', MT.SUBINVENTORY_CODE) = 0 THEN MT.SUBINVENTORY_CODE
              ELSE LEFT(
                MT.SUBINVENTORY_CODE,
                CHARINDEX('-', MT.SUBINVENTORY_CODE) -1
              )
            end
          END,
          CASE
            WHEN CHARINDEX('-', L.SHIPPED_TO_WHSE) = 0 THEN L.SHIPPED_TO_WHSE
            ELSE LEFT(
              L.SHIPPED_TO_WHSE,
              CHARINDEX('-', L.SHIPPED_TO_WHSE) -1
            )
          END
        ) AS STRING
      ) AS WAREHOUSE_SDUK,
      CAST(RL.ITEM_ID AS VARCHAR(255)) ITEM_SDUK,
      COALESCE(RH.CREATION_DATE_KEY, L.CREATION_DATE_KEY) CREATION_DATE_KEY,
      COALESCE(RH.CREATION_MONTH_KEY, L.CREATION_MONTH_KEY) CREATION_MONTH_KEY,
      RH.is_deleted
    FROM
      {splus_po_rcv_shipment_headers} RH
      LEFT JOIN {splus_po_rcv_shipment_lines} RL ON RH.SHIPMENT_HEADER_ID = RL.SHIPMENT_HEADER_ID --LEFT JOIN {splus_splrep_po_headers_all} SPH on RL.PO_HEADER_ID = SPH.PO_HEADER_ID
      LEFT JOIN {splus_spldat_spl_internal_asn_intrans} L ON L.RECEIPT_NBR = RH.RECEIPT_NUM
      AND NVL(L.LAST_UPDATE_DATE, L.CREATION_DATE) > current_date - 360
      AND UPPER(L.ASN_STATUS_CODE) = 'FULLY RECEIVED'
      LEFT JOIN {splus_po_rcv_transactions} RT ON RH.SHIPMENT_HEADER_ID = RT.SHIPMENT_HEADER_ID
      LEFT JOIN (
        SELECT
          MAX(TRANSACTION_ID) AS TRANSACTION_ID,
          SHIPMENT_LINE_ID,
          TRANSACTION_TYPE
        FROM
          {splus_po_rcv_transactions}
        GROUP BY
          SHIPMENT_LINE_ID,
          TRANSACTION_TYPE
      ) RTT ON RL.SHIPMENT_LINE_ID = RTT.SHIPMENT_LINE_ID
      LEFT JOIN {splus_inv_mtl_material_transactions} MT ON RT.TRANSACTION_ID = MT.RCV_TRANSACTION_ID
      LEFT JOIN {splus_apps_hr_locations} WHSE ON (
        IFNULL(
          RL.TO_SUBINVENTORY,
          CASE
            WHEN CHARINDEX('-', L.SHIPPED_TO_WHSE) = 0 THEN L.SHIPPED_TO_WHSE
            ELSE LEFT(
              L.SHIPPED_TO_WHSE,
              CHARINDEX('-', L.SHIPPED_TO_WHSE) -1
            )
          END
        ) = WHSE.LOCATION_CODE
      ) --(RL.TO_SUBINVENTORY = WHSE.LOCATION_CODE) -- changes done to replace false location code
      LEFT OUTER JOIN {splus_nj_enterprise_warehouse} W ON (
        WHSE.LOCATION_CODE = W.WAREHOUSE_CD
        AND W.ACCOUNT_ID IS NULL
        AND W.CONTACT_ID IS NOT NULL
      )
      LEFT OUTER JOIN {splus_nj_enterprise_contact} C ON (W.CONTACT_ID = C.CONTACT_ID) --LEFT JOIN MAP_TIME_ZONE MTZ (NOLOCK) ON (C.TIME_ZONE_NM = MTZ.TIME_ZONE_NM )
      LEFT JOIN {map_time_zone} MTZD ON (
        IFNULL(WHSE.ATTRIBUTE3, C.TIME_ZONE_NM) = MTZD.TIME_ZONE_NM
      )
      LEFT OUTER JOIN splus_inv_mtl_system_items_b ITM ON RL.ITEM_ID = ITM.INVENTORY_ITEM_ID --AND ITM.ORGANIZATION_ID = 543
    WHERE
      RH.{part_key} RH.dl_update_timestamp >= '{hwm}' QUALIFY RANK = 1 -- The below block of code would be equired later when POs are enabled . The block above has to be changed including POs and this block remains same.
      --              UNION
      --
      --              SELECT
      --
      --                ROW_NUMBER() OVER (
      --                  PARTITION BY CAST(
      --                    CAST(RH.Shipment_Num AS STRING) || ' || ' || 'ASNC' AS VARCHAR(255)
      --                  )
      --                  ORDER BY
      --                    --RH.Shipment_Num DESC,
      --                      RH.dl_update_timestamp DESC
      --                ) RANK,
      --                1002 AS SOURCE_SYSTEM_KEY,
      --                CAST(RH.Shipment_Num AS STRING) UPS_ORDER_NUMBER,
      --                CAST('ASNC' AS STRING) AS ACTIVITY_CODE,
      --                from_utc_timestamp(
      --                RH.CREATION_DATE,
      --                CASE
      --              WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan'
      --              ELSE MTZD.MAPPED_TIME_ZONE_NM
      --            END
      --                  )--,CONVERT(DATETIME2, SWITCHOFFSET(RH.CREATION_DATE, DATEPART(TZOFFSET,RH.CREATION_DATE AT TIME ZONE MTZ.MAPPED_TIME_ZONE_NM_SQL))) [ACTIVITY_DATE]
      --                ,
      --                CAST(MTZD.TIME_ZONE_NM AS STRING) TIME_ZONE,
      --                CAST(
      --                  CAST(RH.Shipment_Num AS STRING) || ' || ' || 'ASNC' AS VARCHAR(255)
      --                ) LOAD_TRACK_SDUK,
      --                CAST(ITM.SEGMENT2 AS STRING) CLIENT_SDUK,
      --                CAST(RL.TO_SUBINVENTORY AS STRING) WAREHOUSE_SDUK,
      --                CAST(RL.ITEM_ID AS STRING) ITEM_SDUK,
      --                RH.CREATION_DATE_KEY,
      --                RH.is_deleted
      --              FROM
      --                {splus_po_rcv_shipment_headers} RH
      --                LEFT JOIN {splus_po_rcv_shipment_lines} RL ON RH.SHIPMENT_HEADER_ID = RL.SHIPMENT_HEADER_ID
      --                LEFT JOIN {splus_po_rcv_transactions} RT ON RH.SHIPMENT_HEADER_ID = RT.SHIPMENT_HEADER_ID
      --                LEFT JOIN {splus_apps_hr_locations} WHSE ON (RL.TO_SUBINVENTORY = WHSE.LOCATION_CODE)
      --                LEFT OUTER JOIN {splus_nj_enterprise_warehouse} W ON (
      --                  WHSE.LOCATION_CODE = W.WAREHOUSE_CD
      --                  AND W.ACCOUNT_ID IS NULL
      --                  AND W.CONTACT_ID IS NOT NULL
      --                )
      --                LEFT OUTER JOIN {splus_nj_enterprise_contact} C ON (W.CONTACT_ID = C.CONTACT_ID) --LEFT JOIN MAP_TIME_ZONE MTZ ON (C.TIME_ZONE_NM = MTZ.TIME_ZONE_NM )
      --                LEFT JOIN {map_time_zone} MTZD ON (
      --                  IFNULL(WHSE.ATTRIBUTE3, C.TIME_ZONE_NM) = MTZD.TIME_ZONE_NM
      --                )
      --                LEFT OUTER JOIN splus_inv_mtl_system_items_b ITM ON RL.ITEM_ID = ITM.INVENTORY_ITEM_ID
      --                --AND ITM.ORGANIZATION_ID = 543
      --              WHERE RH.{part_key}
      --                RH.dl_update_timestamp >= '{hwm}' QUALIFY RANK = 1
    UNION
    SELECT
      ROW_NUMBER() OVER (
        PARTITION BY AI.INT_ASN_NBR
        ORDER BY
          --AI.INT_ASN_NBR DESC
          AI.dl_update_timestamp DESC
      ) RANK,
      1002 AS SOURCE_SYSTEM_KEY,
      CAST(AI.INT_ASN_NBR AS STRING) AS UPS_ORDER_NUMBER,
      CAST('ASNC' AS STRING) AS ACTIVITY_CODE,
      --CAST(AI.CREATION_DATE as TIMESTAMP) AS ACTIVITY_DATE,
      --from_utc_timestamp(CAST(AI.CREATION_DATE as TIMESTAMP), CASE
         -- WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan'
         -- ELSE MTZD.MAPPED_TIME_ZONE_NM
        --END) AS ACTIVITY_DATE, --c1.4
      from_utc_timestamp(CAST(AI.CREATION_DATE as TIMESTAMP), NVL(CASE WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan' ELSE MTZD.MAPPED_TIME_ZONE_NM END,'+00:00')) AS ACTIVITY_DATE, --T0.1
      CAST(AI.CREATION_DATE as TIMESTAMP) AS UTC_ACTIVITY_DATE, --c1.4
      cast((timestampdiff(minute,CAST(AI.CREATION_DATE as TIMESTAMP),from_utc_timestamp(CAST(AI.CREATION_DATE as TIMESTAMP), CASE
          WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan'
          ELSE MTZD.MAPPED_TIME_ZONE_NM
        END))/60) as decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE, --c1.4
      CAST(MTZD.TIME_ZONE_NM AS STRING) AS TIME_ZONE,
      CAST(
        CAST(AI.INT_ASN_NBR AS STRING) || ' || ' || 'ASNC' AS VARCHAR(255)
      ) LOAD_TRACK_SDUK,
      CAST(AI.ACCT_NBR AS STRING) AS CLIENT_SDUK,
      CAST(
        CASE
          WHEN CHARINDEX('-', AI.SHIPPED_TO_WHSE) = 0 THEN AI.SHIPPED_TO_WHSE
          ELSE LEFT(
            AI.SHIPPED_TO_WHSE,
            CHARINDEX('-', AI.SHIPPED_TO_WHSE) -1
          )
        END AS STRING
      ) AS WAREHOUSE_SDUK,
      CAST(AI.INVENTORY_ITEM_ID as STRING) ITEM_SDUK,
      AI.CREATION_DATE_KEY,
      AI.CREATION_MONTH_KEY,
      AI.is_deleted
    FROM
      {splus_spldat_spl_internal_asn_intrans} AI
      LEFT OUTER JOIN splus_inv_mtl_system_items_b ITM ON AI.INVENTORY_ITEM_ID = ITM.INVENTORY_ITEM_ID --AND ITM.ORGANIZATION_ID = 543
      LEFT JOIN {splus_apps_hr_locations} WHSE ON (AI.SHIPPED_FROM_WHSE = WHSE.LOCATION_CODE)
      LEFT JOIN {map_time_zone} MTZD ON WHSE.ATTRIBUTE3 = MTZD.TIME_ZONE_NM -- WHERE IFNULL(AI.LAST_UPDATE_DATE,AI.CREATION_DATE)
      and AI.ASN_STATUS_CODE IN ('EXPECTED', 'INTRANSIT', 'FULLY RECEIVED') --AND AI.WAREHOUSE_ID = '543'
    WHERE
      AI.{part_key} AI.dl_update_timestamp >= '{hwm}' QUALIFY RANK = 1
  ) mile1
WHERE
  mile1.LOAD_TRACK_SDUK IS NOT NULL
UNION ALL
SELECT
  mile2.RANK,
  mile2.SOURCE_SYSTEM_KEY,
  cast(NULL as int) as SEGMENT_ID,
  mile2.UPS_ORDER_NUMBER,
  mile2.ACTIVITY_CODE,
  mile2.ACTIVITY_DATE,
  mile2.UTC_ACTIVITY_DATE,  --c1.4
  mile2.TZ_OFFSET_ACTIVITY_DATE,    --c1.4
  cast(NULL as string) as TRACKING_NUMBER,
  mile2.TIME_ZONE,
  mile2.LOAD_TRACK_SDUK,
  cast(NULL as string) CUSTOMER_ACCOUNT_SDUK,
  mile2.CLIENT_SDUK,
  mile2.WAREHOUSE_SDUK,
  mile2.ITEM_SDUK,
  cast(NULL as string) SERVICE_SDUK,
  cast(NULL as string) ORIGIN_LOCATION_SDUK,
  cast(NULL as string) DESTINATION_LOCATION_SDUK,
  cast(NULL as string) as ACTIVITY_NOTES,
  cast(NULL as string) as PROOF_OF_DELIVERY_NAME,
  cast(NULL as string) as VENDOR_NAME,
  cast(NULL as string) as CARRIER_TYPE,
  cast(NULL as string) as LOGI_NEXT_FLAG,
  cast(NULL as string) PROOF_OF_DELIVERY_LOCATION,
  mile2.CREATION_DATE_KEY,
  mile2.CREATION_MONTH_KEY,
            mile2.is_deleted,
            NULL AS PICKUP_CITY,  --s1.0
            NULL AS PICKUP_COUNTRY--s1.0
FROM
  (
    SELECT
      ROW_NUMBER() OVER (
        PARTITION BY CONCAT (
          RH.Shipment_Num,
          ' || ',
          'ASNC'
        )
        ORDER BY
          RH.Shipment_Num DESC --RH.dl_update_timestamp DESC
      ) RANK,
      1002 AS SOURCE_SYSTEM_KEY,
      RH.Shipment_Num UPS_ORDER_NUMBER,
      'ASNC' AS ACTIVITY_CODE,
      --from_utc_timestamp(RH.CREATION_DATE, CASE
      --   WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan'
      --    ELSE MTZD.MAPPED_TIME_ZONE_NM
      --  END) ACTIVITY_DATE, --c1.4
      from_utc_timestamp(RH.CREATION_DATE, NVL(CASE WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan' ELSE MTZD.MAPPED_TIME_ZONE_NM END,'+00:00')) AS ACTIVITY_DATE, --T0.1
      RH.CREATION_DATE UTC_ACTIVITY_DATE,   --c1.4
      cast((timestampdiff(minute,RH.CREATION_DATE,from_utc_timestamp(RH.CREATION_DATE, CASE
          WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan'
          ELSE MTZD.MAPPED_TIME_ZONE_NM
        END))/60) as decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE,  --c1.4
      MTZD.TIME_ZONE_NM TIME_ZONE,
      CONCAT (
        RH.Shipment_Num,
        ' || ',
        'ASNC'
      ) LOAD_TRACK_SDUK,
      ITM.SEGMENT2 CLIENT_SDUK,
      RL.TO_SUBINVENTORY WAREHOUSE_SDUK,
      RL.ITEM_ID ITEM_SDUK,
      RH.CREATION_DATE_KEY,
      RH.CREATION_MONTH_KEY,
      RH.is_deleted
    FROM
      {splus_po_rcv_shipment_headers} RH
      LEFT JOIN {splus_po_rcv_shipment_lines} RL ON RH.SHIPMENT_HEADER_ID = RL.SHIPMENT_HEADER_ID
      LEFT JOIN {splus_po_rcv_transactions} RT ON RH.SHIPMENT_HEADER_ID = RT.SHIPMENT_HEADER_ID
      LEFT JOIN {splus_apps_hr_locations} WHSE ON (
        SPLIT(RL.TO_SUBINVENTORY, '-') [0] = WHSE.LOCATION_CODE
      ) -- changes done to replace false location code
      LEFT OUTER JOIN {splus_nj_enterprise_warehouse} W ON (
        WHSE.LOCATION_CODE = W.WAREHOUSE_CD
        AND W.ACCOUNT_ID IS NULL
        AND W.CONTACT_ID IS NOT NULL
      )
      LEFT OUTER JOIN {splus_nj_enterprise_contact} C ON (W.CONTACT_ID = C.CONTACT_ID)
      LEFT JOIN {map_time_zone} MTZD ON (
        IFNULL(WHSE.ATTRIBUTE3, C.TIME_ZONE_NM) = MTZD.TIME_ZONE_NM
      )
      LEFT OUTER JOIN splus_inv_mtl_system_items_b ITM ON RL.ITEM_ID = ITM.INVENTORY_ITEM_ID
    WHERE
      RH.{part_key} RH.dl_update_timestamp >= '{hwm}' QUALIFY RANK = 1
  ) mile2
WHERE
  mile2.LOAD_TRACK_SDUK IS NOT NULL
UNION ALL
SELECT
  mile3.RANK,
  mile3.SOURCE_SYSTEM_KEY,
  cast(NULL as int) as SEGMENT_ID,
  mile3.UPS_ORDER_NUMBER,
  mile3.ACTIVITY_CODE,
  mile3.ACTIVITY_DATE,
  mile3.UTC_ACTIVITY_DATE,  --c1.4
  mile3.TZ_OFFSET_ACTIVITY_DATE,    --c1.4
  cast(NULL as string) as TRACKING_NUMBER,
  mile3.TIME_ZONE,
  mile3.LOAD_TRACK_SDUK,
  cast(NULL as string) CUSTOMER_ACCOUNT_SDUK,
  mile3.CLIENT_SDUK,
  mile3.WAREHOUSE_SDUK,
  cast(NULL as string) as ITEM_SDUK,
  cast(NULL as string) SERVICE_SDUK,
  cast(NULL as string) ORIGIN_LOCATION_SDUK,
  cast(NULL as string) DESTINATION_LOCATION_SDUK,
  cast(NULL as string) as ACTIVITY_NOTES,
  cast(NULL as string) as PROOF_OF_DELIVERY_NAME,
  cast(NULL as string) as VENDOR_NAME,
  cast(NULL as string) as CARRIER_TYPE,
  cast(NULL as string) as LOGI_NEXT_FLAG,
  cast(NULL as string) PROOF_OF_DELIVERY_LOCATION,
  mile3.CREATION_DATE_KEY,
  mile3.CREATION_MONTH_KEY,
            mile3.is_deleted,
            NULL AS PICKUP_CITY,  --s1.0
            NULL AS PICKUP_COUNTRY--s1.0
FROM
  (
    SELECT
      ROW_NUMBER() OVER (
        PARTITION BY CONCAT (
          OSH.ORDER_ID,
          ' || ',
          NVL(OSH.STATUS_CD, '')
        )
        ORDER BY
          -- OSH.STATUS_CHANGE_DTM DESC
          OSH.dl_update_timestamp DESC
      ) RANK,
      1002 AS SOURCE_SYSTEM_KEY,
      OSH.ORDER_ID UPS_ORDER_NUMBER,
      OSH.STATUS_CD AS ACTIVITY_CODE,
      --from_utc_timestamp(
       -- OSH.STATUS_CHANGE_DTM,
        --CASE
         -- WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan'
        --  ELSE MTZO.MAPPED_TIME_ZONE_NM
      --  END
      --) ACTIVITY_DATE,
      from_utc_timestamp(OSH.STATUS_CHANGE_DTM, NVL(CASE WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan' ELSE MTZO.MAPPED_TIME_ZONE_NM END,'+00:00')) AS ACTIVITY_DATE, --T0.1
      OSH.STATUS_CHANGE_DTM UTC_ACTIVITY_DATE,  --c1.4
      cast((timestampdiff(minute,OSH.STATUS_CHANGE_DTM,from_utc_timestamp(
        OSH.STATUS_CHANGE_DTM,
        CASE
          WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan'
          ELSE MTZO.MAPPED_TIME_ZONE_NM
        END
      ))/60) as decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE,  --c1.4
      MTZO.TIME_ZONE_NM TIME_ZONE,
      CONCAT (
        OSH.ORDER_ID,
        ' || ',
        NVL(OSH.STATUS_CD, '')
      ) AS LOAD_TRACK_SDUK,
      O.ACCOUNT_ID CUSTOMER_ACCOUNT_SDUK,CASE
        WHEN UPPER(CO.LOCATION_CODE_TYPE_CD) = 'WH' THEN CO.LOCATION_CODE
        ELSE NULL
      END WAREHOUSE_SDUK,
      O.ACCOUNT_ID CLIENT_SDUK,
      O.SERVICE_ID SERVICE_SDUK,
      CO.CONTACT_ID ORIGIN_LOCATION_SDUK,
      CD.CONTACT_ID DESTINATION_LOCATION_SDUK,
      cast(NULL as string) PROOF_OF_DELIVERY_LOCATION,
      NVL(OSH.CREATION_DATE_KEY, O.CREATION_DATE_KEY) CREATION_DATE_KEY,
      NVL(OSH.CREATION_MONTH_KEY, O.CREATION_MONTH_KEY) CREATION_MONTH_KEY,
      OSH.is_deleted
    FROM
      {splus_nj_enterprise_inventory_order_status_history} OSH
      INNER JOIN {splus_nj_enterprise_orders} O ON OSH.ORDER_ID = O.ORDER_ID
      INNER JOIN {splus_nj_enterprise_order_type} OT ON (O.ORDER_TYPE_CD = OT.ORDER_TYPE_CD)
      INNER JOIN {splus_nj_enterprise_account} ACC ON (O.ACCOUNT_ID = ACC.ACCOUNT_ID)
      LEFT JOIN {splus_nj_enterprise_contact} CO ON (O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
      LEFT JOIN {splus_nj_enterprise_contact} CD ON (O.DEST_CONTACT_ID = CD.CONTACT_ID)
      LEFT JOIN {map_time_zone} MTZO ON (
        IFNULL(O.ORIGIN_TIME_ZONE_NM, CO.TIME_ZONE_NM) = MTZO.TIME_ZONE_NM
      )
    WHERE
      OSH.{part_key} OSH.dl_update_timestamp > '{hwm}' QUALIFY RANK = 1
  ) mile3
WHERE
  mile3.LOAD_TRACK_SDUK IS NOT NULL
 
UNION ALL
  --transportation
SELECT
  DISTINCT 1 AS RANK,
  1002 AS SOURCE_SYSTEM_KEY,
  SEGMENT_ID,
  SPLUS_FNL_CTE.ORDER_ID AS UPS_ORDER_NUMBER,
  CONCAT('PU', SEGMENT_ID) AS ACTIVITY_CODE,
  --from_utc_timestamp(
   -- ACT_PICKUP_DTM,case
   --   when MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' then 'Canada/Saskatchewan'
    --  else MTZO.MAPPED_TIME_ZONE_NM
   -- end
  --) ACTIVITY_DATE,
  from_utc_timestamp(ACT_PICKUP_DTM, NVL(CASE WHEN MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan' ELSE MTZO.MAPPED_TIME_ZONE_NM END,'+00:00')) AS ACTIVITY_DATE, --T0.1
  ACT_PICKUP_DTM UTC_ACTIVITY_DATE, --c1.4
  cast((timestampdiff(minute,ACT_PICKUP_DTM,from_utc_timestamp(
    ACT_PICKUP_DTM,case
      when MTZO.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' then 'Canada/Saskatchewan'
      else MTZO.MAPPED_TIME_ZONE_NM
    end
  ))/60) as decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE,  --c1.4
  PS.SHIPPING_BILL_NUMBER TRACKING_NUMBER,
  MTZO.TIME_ZONE_NM TIME_ZONE,
  CONCAT(
    SPLUS_FNL_CTE.ORDER_ID,
    ' || ',
    'PU',
    NVL(SEGMENT_ID, ''),
    ' || ',
    NVL(PS.SHIPPING_BILL_NUMBER, '')
  ) AS LOAD_TRACK_SDUK,
  NULL AS CUSTOMER_ACCOUNT_SDUK,
  O.ACCOUNT_ID CLIENT_SDUK,
  CASE
    WHEN UPPER(CO.LOCATION_CODE_TYPE_CD) = 'WH' THEN CO.LOCATION_CODE
    ELSE NULL
  END WAREHOUSE_SDUK,
  NULL AS ITEM_SDUK,
  NULL AS SERVICE_SDUK,
  CO.CONTACT_ID ORIGIN_LOCATION_SDUK,
  CD.CONTACT_ID DESTINATION_LOCATION_SDUK,
  CONCAT(SL.CITY, ',', SL.COUNTRY_CD) AS ACTIVITY_NOTES,
  '' PROOF_OF_DELIVERY_NAME,
  SPLUS_FNL_CTE.VENDOR_NM AS VENDOR_NAME,
  SPLUS_FNL_CTE.DESCRIPTION AS CARRIER_TYPE,
  LOGI_NEXT_FLAG,
  '' AS PROOF_OF_DELIVERY_LOCATION,
  SPLUS_FNL_CTE.CREATION_DATE_KEY,
  SPLUS_FNL_CTE.CREATION_MONTH_KEY,
            SPLUS_FNL_CTE.is_deleted,
            SL.CITY AS PICKUP_CITY,        --s1.0
            SL.COUNTRY_CD AS PICKUP_COUNTRY--s1.0

FROM
  SPLUS_FNL_CTE
  JOIN {splus_nj_enterprise_orders} O ON SPLUS_FNL_CTE.ORDER_ID = O.ORDER_ID
  INNER JOIN {splus_nj_enterprise_order_type} OT ON(O.ORDER_TYPE_CD = OT.ORDER_TYPE_CD)
  INNER JOIN {splus_nj_enterprise_account} ACC ON (O.ACCOUNT_ID = ACC.ACCOUNT_ID)
  LEFT JOIN {splus_nj_enterprise_contact} CO ON (O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
  LEFT JOIN {splus_nj_enterprise_contact} CD ON (O.DEST_CONTACT_ID = CD.CONTACT_ID)
  LEFT JOIN {splus_nj_enterprise_route_segment_location} SL ON (
    SPLUS_FNL_CTE.PICKUP_LOCATION_ID = SL.ROUTE_SEGMENT_LOCATION_ID
  )
  LEFT JOIN {splus_nj_enterprise_package_shipping_bill} PS ON O.ORDER_ID = PS.ORDER_ID --LEFT JOIN MAP_TIME_ZONE MTZO  ON (ISNULL(O.ORIGIN_TIME_ZONE_NM,CO.TIME_ZONE_NM) = MTZO.TIME_ZONE_NM )
  LEFT JOIN {map_time_zone} MTZO ON (
    IFNULL(
      SPLUS_FNL_CTE.PICKUP_TIMEZONE_NM,
      CO.TIME_ZONE_NM
    ) = MTZO.TIME_ZONE_NM
  )
WHERE
  SPLUS_FNL_CTE.dl_update_timestamp >= '{hwm}'
  
UNION ALL
SELECT
  DISTINCT 1 RANK,
  1002 AS SOURCE_SYSTEM_KEY,
  SEGMENT_ID,
  SPLUS_FNL_CTE.ORDER_ID AS UPS_ORDER_NUMBER,
  CONCAT('DO', SEGMENT_ID) AS ACTIVITY_CODE,
  --from_utc_timestamp(
   -- ACT_DROPOFF_DTM,case
    --  when MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' then 'Canada/Saskatchewan'
    --  else MTZD.MAPPED_TIME_ZONE_NM
    --end
  --) ACTIVITY_DATE,
  from_utc_timestamp(ACT_DROPOFF_DTM, NVL(CASE WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan' ELSE MTZD.MAPPED_TIME_ZONE_NM END,'+00:00')) AS ACTIVITY_DATE, --T0.1
  ACT_DROPOFF_DTM UTC_ACTIVITY_DATE,    --c1.4
  cast((timestampdiff(minute,ACT_DROPOFF_DTM,from_utc_timestamp(
    ACT_DROPOFF_DTM,case
      when MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' then 'Canada/Saskatchewan'
      else MTZD.MAPPED_TIME_ZONE_NM
    end
  ))/60) as decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE,  --c1.4
  PS.SHIPPING_BILL_NUMBER TRACKING_NUMBER,
  MTZD.TIME_ZONE_NM TIME_ZONE,
  CONCAT(
    SPLUS_FNL_CTE.ORDER_ID,
    ' || ',
    'DO',
    NVL(SEGMENT_ID, ''),
    ' || ',
    NVL(PS.SHIPPING_BILL_NUMBER, '')
  ) AS LOAD_TRACK_SDUK,
  O.ACCOUNT_ID CLIENT_SDUK,
  NULL AS CUSTOMER_ACCOUNT_SDUK,
  CASE
    WHEN UPPER(CO.LOCATION_CODE_TYPE_CD) = 'WH' THEN CO.LOCATION_CODE
    ELSE NULL
  END WAREHOUSE_SDUK,
  NULL AS ITEM_SDUK,
  NULL AS SERVICE_SDUK,
  CO.CONTACT_ID ORIGIN_LOCATION_SDUK,
  CD.CONTACT_ID DESTINATION_LOCATION_SDUK,
  CONCAT(SL.CITY, ',', SL.COUNTRY_CD) AS ACTIVITY_NOTES,
  '' PROOF_OF_DELIVERY_NAME,
  SPLUS_FNL_CTE.VENDOR_NM AS VENDOR_NAME,
  SPLUS_FNL_CTE.DESCRIPTION AS CARRIER_TYPE,
  LOGI_NEXT_FLAG,
  '' AS PROOF_OF_DELIVERY_LOCATION,
  SPLUS_FNL_CTE.CREATION_DATE_KEY,
  SPLUS_FNL_CTE.CREATION_MONTH_KEY,
            SPLUS_FNL_CTE.is_deleted,
            SL.CITY AS PICKUP_CITY,         --s1.0
            SL.COUNTRY_CD AS PICKUP_COUNTRY --s1.0
FROM
  SPLUS_FNL_CTE
  JOIN {splus_nj_enterprise_orders} O ON SPLUS_FNL_CTE.ORDER_ID = O.ORDER_ID
  INNER JOIN {splus_nj_enterprise_order_type} OT ON(O.ORDER_TYPE_CD = OT.ORDER_TYPE_CD)
  INNER JOIN {splus_nj_enterprise_account} ACC ON (O.ACCOUNT_ID = ACC.ACCOUNT_ID)
  LEFT JOIN {splus_nj_enterprise_contact} CO ON (O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
  LEFT JOIN {splus_nj_enterprise_contact} CD ON (O.DEST_CONTACT_ID = CD.CONTACT_ID)
  LEFT JOIN {splus_nj_enterprise_route_segment_location} SL ON (
    SPLUS_FNL_CTE.DROPOFF_LOCATION_ID = SL.ROUTE_SEGMENT_LOCATION_ID
  )
  LEFT JOIN {splus_nj_enterprise_package_shipping_bill} PS ON O.ORDER_ID = PS.ORDER_ID
  LEFT JOIN {map_time_zone} MTZD ON (
    IFNULL(
      SPLUS_FNL_CTE.DROPOFF_TIMEZONE_NM,
      CD.TIME_ZONE_NM
    ) = MTZD.TIME_ZONE_NM
  ) -- route_segment.Drop off time zone
WHERE
  FLAG <> 0
  AND SPLUS_FNL_CTE.dl_update_timestamp >= '{hwm}'
  AND SPLUS_FNL_CTE.ORDER_ID IS NOT NULL
  
UNION ALL
SELECT
  DISTINCT *
FROM
  (
    SELECT
      ROW_NUMBER () OVER (
        PARTITION BY CONCAT(
          SPLUS_FNL_CTE.ORDER_ID,
          ' || ',
          'DELIVER',
          ' || ',
          NVL(PS.SHIPPING_BILL_NUMBER, '')
        )
        ORDER BY
          --SEGMENT_ID DESC
          SPLUS_FNL_CTE.dl_update_timestamp DESC,
          SEGMENT_ID DESC
      ) RANK,
      1002 AS SOURCE_SYSTEM_KEY,
      SEGMENT_ID SEGMENT_ID,
      SPLUS_FNL_CTE.ORDER_ID AS UPS_ORDER_NUMBER,
      'DELIVER' AS ACTIVITY_CODE,
      --from_utc_timestamp(
        --O.ORDER_COMPLETION_TIME,
      --  CASE WHEN O.CANCELLED_IND = 1 THEN NULL ELSE O.ORDER_COMPLETION_TIME END,
        --c1.3
       -- case
        --  when MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' then 'Canada/Saskatchewan'
        --  else MTZD.MAPPED_TIME_ZONE_NM
      --  end
      --) ACTIVITY_DATE,
       from_utc_timestamp(CASE WHEN O.CANCELLED_IND = 1 THEN NULL ELSE O.ORDER_COMPLETION_TIME END, NVL(CASE WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan' ELSE MTZD.MAPPED_TIME_ZONE_NM END,'+00:00')) AS ACTIVITY_DATE, --T0.1
      --O.ORDER_COMPLETION_TIME UTC_ACTIVITY_DATE,    --c1.4
      CASE WHEN O.CANCELLED_IND = 1 THEN NULL ELSE O.ORDER_COMPLETION_TIME END UTC_ACTIVITY_DATE,
      cast((timestampdiff(minute,O.ORDER_COMPLETION_TIME,from_utc_timestamp(
        O.ORDER_COMPLETION_TIME,
        --c1.3
        case
          when MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' then 'Canada/Saskatchewan'
          else MTZD.MAPPED_TIME_ZONE_NM
        end
      ))/60) as decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE,  --c1.4
      PS.SHIPPING_BILL_NUMBER TRACKING_NUMBER,
      MTZD.TIME_ZONE_NM TIME_ZONE,
      CONCAT(
        SPLUS_FNL_CTE.ORDER_ID,
        ' || ',
        'DELIVER',
        ' || ',
        NVL(PS.SHIPPING_BILL_NUMBER, '')
      ) AS LOAD_TRACK_SDUK,
      NULL AS CUSTOMER_ACCOUNT_SDUK,
      O.ACCOUNT_ID CLIENT_SDUK,
      CASE
        WHEN UPPER(CO.LOCATION_CODE_TYPE_CD) = 'WH' THEN CO.LOCATION_CODE
        ELSE NULL
      END WAREHOUSE_SDUK,
      NULL AS ITEM_SDUK,
      NULL AS SERVICE_SDUK,
      CO.CONTACT_ID ORIGIN_LOCATION_SDUK,
      CD.CONTACT_ID DESTINATION_LOCATION_SDUK,
      CONCAT(SL.CITY, ',', SL.COUNTRY_CD) AS ACTIVITY_NOTES,
      O.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME,
      SPLUS_FNL_CTE.VENDOR_NM AS VENDOR_NAME,
      SPLUS_FNL_CTE.DESCRIPTION AS CARRIER_TYPE,
      LOGI_NEXT_FLAG,CASE
        WHEN O.PROOF_DELIVERY_NM IS NOT NULL THEN O.PROOF_DELIVERY_DEPT
      END PROOF_OF_DELIVERY_LOCATION,
      SPLUS_FNL_CTE.CREATION_DATE_KEY,
      SPLUS_FNL_CTE.CREATION_MONTH_KEY,
                SPLUS_FNL_CTE.is_deleted,
                SL.CITY AS PICKUP_CITY,        --s1.0
                SL.COUNTRY_CD AS PICKUP_COUNTRY--s1.0
    FROM
      SPLUS_FNL_CTE
      JOIN {splus_nj_enterprise_orders} O on SPLUS_FNL_CTE.ORDER_ID = O.ORDER_ID
      INNER JOIN {splus_nj_enterprise_order_type} OT ON(O.ORDER_TYPE_CD = OT.ORDER_TYPE_CD)
      INNER JOIN {splus_nj_enterprise_account} ACC ON (O.ACCOUNT_ID = ACC.ACCOUNT_ID)
      LEFT JOIN {splus_nj_enterprise_contact} CO ON (O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
      LEFT JOIN {splus_nj_enterprise_contact} CD ON (O.DEST_CONTACT_ID = CD.CONTACT_ID)
      LEFT JOIN {splus_nj_enterprise_route_segment_location} SL ON (
        SPLUS_FNL_CTE.DROPOFF_LOCATION_ID = SL.ROUTE_SEGMENT_LOCATION_ID
      )
      LEFT JOIN {splus_nj_enterprise_package_shipping_bill} PS ON O.ORDER_ID = PS.ORDER_ID --LEFT JOIN MAP_TIME_ZONE MTZO ON (ISNULL(O.ORIGIN_TIME_ZONE_NM,CO.TIME_ZONE_NM) = MTZO.TIME_ZONE_NM )
      LEFT JOIN {map_time_zone} MTZD ON (
        IFNULL(
          SPLUS_FNL_CTE.DROPOFF_TIMEZONE_NM,
          CD.TIME_ZONE_NM
        ) = MTZD.TIME_ZONE_NM
      )
    WHERE
      (SPLUS_FNL_CTE.dl_update_timestamp >= '{hwm}' or O.dl_update_timestamp >= '{hwm}')
      AND SPLUS_FNL_CTE.ORDER_ID IS NOT NULL
      
  )
WHERE
  RANK = 1
UNION ALL
SELECT
  DISTINCT *
FROM
  (
    SELECT
      ROW_NUMBER () OVER (
        PARTITION BY CONCAT(
          O.ORDER_ID,
          ' || ',
          'DELIVER_CP',
          ' || ',
          NVL(PS.SHIPPING_BILL_NUMBER, '')
        )
        ORDER BY
          --SEGMENT_ID DESC
          O.dl_update_timestamp DESC,
          SEGMENT_ID DESC
      ) RANK,
      1002 AS SOURCE_SYSTEM_KEY,CASE
        WHEN SEGMENT_ID IS NOT NULL THEN SEGMENT_ID
        ELSE 0
      END SEGMENT_ID,
      O.ORDER_ID AS UPS_ORDER_NUMBER,
      'DELIVER' AS ACTIVITY_CODE,
      --from_utc_timestamp(
        --O.ORDER_COMPLETION_TIME --c1.1
       -- CASE WHEN O.CANCELLED_IND = 1 THEN NULL ELSE O.ORDER_COMPLETION_TIME END, --c1.5
       -- case
        --  when MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' then 'Canada/Saskatchewan'
         -- else MTZD.MAPPED_TIME_ZONE_NM
       -- end
      --) ACTIVITY_DATE,
      from_utc_timestamp(CASE WHEN O.CANCELLED_IND = 1 THEN NULL ELSE O.ORDER_COMPLETION_TIME END, NVL(CASE WHEN MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan' ELSE MTZD.MAPPED_TIME_ZONE_NM END,'+00:00')) AS ACTIVITY_DATE, --T0.1
      --O.ORDER_COMPLETION_TIME UTC_ACTIVITY_DATE,    --c1.4
      CASE WHEN O.CANCELLED_IND = 1 THEN NULL ELSE O.ORDER_COMPLETION_TIME END UTC_ACTIVITY_DATE, --c1.5
      cast((timestampdiff(minute,ORDER_COMPLETION_TIME,from_utc_timestamp(
        O.ORDER_COMPLETION_TIME --c1.1
,case
          when MTZD.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' then 'Canada/Saskatchewan'
          else MTZD.MAPPED_TIME_ZONE_NM
        end
      ))/60) as decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE,  --c1.4
      PS.SHIPPING_BILL_NUMBER TRACKING_NUMBER,
      MTZD.TIME_ZONE_NM TIME_ZONE,
      CONCAT(
        O.ORDER_ID,
        ' || ',
        'DELIVER_CP',
        ' || ',
        NVL(PS.SHIPPING_BILL_NUMBER, '')
      ) AS LOAD_TRACK_SDUK,
      NULL AS CUSTOMER_ACCOUNT_SDUK,
      O.ACCOUNT_ID CLIENT_SDUK,
      CASE
        WHEN UPPER(CO.LOCATION_CODE_TYPE_CD) = 'WH' THEN CO.LOCATION_CODE
        ELSE NULL
      END WAREHOUSE_SDUK,
      NULL AS ITEM_SDUK,
      NULL AS SERVICE_SDUK,
      CO.CONTACT_ID ORIGIN_LOCATION_SDUK,
      CD.CONTACT_ID DESTINATION_LOCATION_SDUK,
      CONCAT(SL.CITY, ',', SL.COUNTRY_CD) AS ACTIVITY_NOTES,
      O.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME,
      SPLUS_FNL_CTE.VENDOR_NM AS VENDOR_NAME,
      SPLUS_FNL_CTE.DESCRIPTION AS CARRIER_TYPE,
      LOGI_NEXT_FLAG,CASE
        WHEN O.PROOF_DELIVERY_NM IS NOT NULL THEN O.PROOF_DELIVERY_DEPT
      END PROOF_OF_DELIVERY_LOCATION,
      O.CREATION_DATE_KEY,
      o.CREATION_MONTH_KEY,
                O.is_deleted,
                SL.CITY AS PICKUP_CITY,        --s1.0
                SL.COUNTRY_CD AS PICKUP_COUNTRY--s1.0
    FROM
      {splus_nj_enterprise_orders} O
      LEFT JOIN SPLUS_FNL_CTE on SPLUS_FNL_CTE.ORDER_ID = O.ORDER_ID
      INNER JOIN {splus_nj_enterprise_order_type} OT ON(O.ORDER_TYPE_CD = OT.ORDER_TYPE_CD)
      INNER JOIN {splus_nj_enterprise_account} ACC ON (O.ACCOUNT_ID = ACC.ACCOUNT_ID)
      LEFT JOIN {splus_nj_enterprise_contact} CO ON (O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
      LEFT JOIN {splus_nj_enterprise_contact} CD ON (O.DEST_CONTACT_ID = CD.CONTACT_ID)
      LEFT JOIN {splus_nj_enterprise_route_segment_location} SL ON (
        SPLUS_FNL_CTE.DROPOFF_LOCATION_ID = SL.ROUTE_SEGMENT_LOCATION_ID
      )
      LEFT JOIN {splus_nj_enterprise_package_shipping_bill} PS ON O.ORDER_ID = PS.ORDER_ID
      LEFT JOIN {map_time_zone} MTZD ON (
        IFNULL(
          SPLUS_FNL_CTE.DROPOFF_TIMEZONE_NM,
          CD.TIME_ZONE_NM
        ) = MTZD.TIME_ZONE_NM
      )
      LEFT JOIN {splus_nj_enterprise_service} S ON O.SERVICE_ID = S.SERVICE_ID
    WHERE
      S.SERVICE_NM IN ('Labor - Warehouse Transfer', 'Customer Pickup')
      AND IFNULL(O.PROOF_DELIVERY_NM, '') <> ''
      AND O.dl_update_timestamp >= '{hwm}'
      AND O.ORDER_ID IS NOT NULL
      
  )
WHERE
  RANK = 1 --Splus Transportation 'CREATED Milestone' Start v0.2
UNION ALL
SELECT
  DISTINCT *
FROM
  (
    SELECT
      ROW_NUMBER () OVER (
        PARTITION BY CONCAT(
          O.ORDER_ID,
          ' || ',
          'CREATED'
        )
        ORDER BY
          O.dl_update_timestamp DESC,
          SEGMENT_ID DESC
      ) RANK,
      1002 AS SOURCE_SYSTEM_KEY,CASE
        WHEN SEGMENT_ID IS NOT NULL THEN SEGMENT_ID
        ELSE 0
      END SEGMENT_ID,
      O.ORDER_ID AS UPS_ORDER_NUMBER,
      'entered' AS ACTIVITY_CODE,
      --from_utc_timestamp(
      --  O.DISPATCHED_DTM,case
        --  when MTZP.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' then 'Canada/Saskatchewan' --c1.2
        --  else MTZP.MAPPED_TIME_ZONE_NM --c1.2
      --  end
     -- ) ACTIVITY_DATE,
      from_utc_timestamp(O.DISPATCHED_DTM, NVL(CASE WHEN MTZP.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' THEN 'Canada/Saskatchewan' ELSE MTZP.MAPPED_TIME_ZONE_NM END,'+00:00')) AS ACTIVITY_DATE, --T0.1
      O.DISPATCHED_DTM UTC_ACTIVITY_DATE,   --c1.4
      cast((timestampdiff(minute,O.DISPATCHED_DTM,from_utc_timestamp(
        O.DISPATCHED_DTM,case
          when MTZP.MAPPED_TIME_ZONE_NM = 'Canada/East-Saskatchewan' then 'Canada/Saskatchewan' --c1.2
          else MTZP.MAPPED_TIME_ZONE_NM --c1.2
        end
      ))/60) as decimal(4,2)) AS TZ_OFFSET_ACTIVITY_DATE,  --c1.4
      NULL AS TRACKING_NUMBER,
      MTZP.TIME_ZONE_NM TIME_ZONE,
      --c1.2
      CONCAT(
        O.ORDER_ID,
        ' || ',
        'CREATED'
      ) AS LOAD_TRACK_SDUK,
      NULL AS CUSTOMER_ACCOUNT_SDUK,
      O.ACCOUNT_ID CLIENT_SDUK,
      CASE
        WHEN UPPER(CO.LOCATION_CODE_TYPE_CD) = 'WH' THEN CO.LOCATION_CODE
        ELSE NULL
      END WAREHOUSE_SDUK,
      NULL AS ITEM_SDUK,
      NULL AS SERVICE_SDUK,
      CO.CONTACT_ID ORIGIN_LOCATION_SDUK,
      CD.CONTACT_ID DESTINATION_LOCATION_SDUK,
      NULL AS ACTIVITY_NOTES,
      O.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME,
      SPLUS_FNL_CTE.VENDOR_NM AS VENDOR_NAME,
      SPLUS_FNL_CTE.DESCRIPTION AS CARRIER_TYPE,
      LOGI_NEXT_FLAG,CASE
        WHEN O.PROOF_DELIVERY_NM IS NOT NULL THEN O.PROOF_DELIVERY_DEPT
      END PROOF_OF_DELIVERY_LOCATION,
      O.CREATION_DATE_KEY,
      o.CREATION_MONTH_KEY,
                O.is_deleted,
                NULL AS PICKUP_CITY,  --s1.0
                NULL AS PICKUP_COUNTRY--s1.0
    FROM
      {splus_nj_enterprise_orders} O
      LEFT JOIN SPLUS_FNL_CTE on SPLUS_FNL_CTE.ORDER_ID = O.ORDER_ID
      INNER JOIN {splus_nj_enterprise_order_type} OT ON(O.ORDER_TYPE_CD = OT.ORDER_TYPE_CD)
      INNER JOIN {splus_nj_enterprise_account} ACC ON (O.ACCOUNT_ID = ACC.ACCOUNT_ID)
      LEFT JOIN {splus_nj_enterprise_contact} CO ON (O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
      LEFT JOIN {splus_nj_enterprise_contact} CD ON (O.DEST_CONTACT_ID = CD.CONTACT_ID)
      LEFT JOIN {map_time_zone} MTZP ON (
        IFNULL(
          SPLUS_FNL_CTE.PICKUP_TIMEZONE_NM,
          -- c1.2 Replace DROPOFF_TIMEZONE_NM column with PICKUP_TIMEZONE_NM and also MTZD to MTZP
          CD.TIME_ZONE_NM
        ) = MTZP.TIME_ZONE_NM
      )
      LEFT JOIN {splus_nj_enterprise_service} S ON O.SERVICE_ID = S.SERVICE_ID
    WHERE
      O.dl_update_timestamp >= '{hwm}'
      AND O.ORDER_ID IS NOT NULL
      AND OT.DESCRIPTION = 'Transportation'
      AND nvl(S.TRANS_NOT_REQUIRED_IND, 0) = 0
    
  )
WHERE
  RANK = 1 --Splus Transportation 'CREATED Milestone' End v0.2
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'bvsvasu_fact_milestone_activity'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'bvsvasu_fact_milestone_activity' ####Notebook name
    audit_result['process_type'] = source
    audit_result['layer'] = schema
    audit_result['table_name'] = table_name
    audit_result['process_date'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d")
    audit_result['start_time'] = start_time
    ##################################################################################################
  
                
    try:
                
        ############################ GET HWM #########################################################
        logger.info('getting hwm')
        if override_hwm == '' and overall_override_hwm == '':
            logger.info('getting hwm from sql server')
            hwm = get_hwm(source,table_name)
        else:
            logger.info('getting override hwm')
            if override_hwm == '':
                hwm = overall_override_hwm
            else:
                hwm = override_hwm
        logger.info('hwm: {hwm}'.format(hwm=hwm))
        ##################################################################################################
        
        
        
        ############################ GET source partitions ###############################################
        part_df = spark.sql(get_query_part(hwm,days_back))
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')
        ##################################################################################################
        
        ############################ CACHE TABLES ###############################################
        cache_tables(hwm,part_key)
        ##################################################################################################

        logger.info('Getting source query')
        
        source_query = get_query(hwm,days_back,part_key)

        logger.info('Reading source data...')
        #PS-1.4
        if Account_id == "":
          src_df = spark.sql(source_query)
        else:
          src_df = spark.sql(source_query)
          logger.info('Filtering out source data based on account ids...')
          src_df = src_df.filter(expr('''CLIENT_SDUK in (select CUSTOMER_ACCOUNT_SDUK from {dim_customer} ACC where nvl(ACC.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') in {Account_id})'''.format(**source_tables,Account_id=Account_id)))
        
        ############################ SCD1 Preparation ####################################################
        ## SCD1 dl_hash
        logger.debug("Generating hash")
        columns = src_df.schema.fieldNames()
        logger.debug("columns: {columns}".format(columns=columns))
        hash_exclude_col = []
        logger.debug("hash_exclude_col: {hash_exclude_col}".format(hash_exclude_col=hash_exclude_col))
        hash_col = subtract_list(columns,hash_exclude_col)
        logger.debug("hash_col: {hash_col}".format(hash_col=hash_col))

        logger.debug("Adding hash")
        src_df = src_df.withColumn("dl_hash", sha1_concat(hash_col))
        
        # SCD1 primary keys
        primary_keys = ['SOURCE_SYSTEM_KEY','LOAD_TRACK_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1002 and '
        partition_keys_value_string = unique_partitions
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ###################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ########################### SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                
        ### Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        ### Audit success
        audit_result['status'] = 'success'
        logger.info('Process finished successfully.')
        
        #optimize
        #optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')
        #optimize_clustered_table(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')    #UPSIT1.1



    except Exception as e:
        ### Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        raise
    finally:
        #audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        #audit(audit_result)

# COMMAND ----------

main()

# COMMAND ----------


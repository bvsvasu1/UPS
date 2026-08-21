# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC <br>v0.1  Ankan Mukherjee CW000001750 
# MAGIC <br>c0.2 Supriyo GD000002596  ACTUAL_DELIVERY_DATE is based on ORDER_COMPLETION_TIME new logic
# MAGIC <br>PS-0.3 Nikhil Dhand Added account id filter</br>
# MAGIC <br>c1.0 added offset value cw000001913</br>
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

dbutils.widgets.text("silver_fact_transportation_override_hwm", "","")
dbutils.widgets.get("silver_fact_transportation_override_hwm")
override_hwm = getArgument("silver_fact_transportation_override_hwm").strip()
logger.debug("silver_fact_transportation_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)


dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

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
    query =("""
              select O.CREATION_MONTH_KEY
                FROM
                  {splus_nj_enterprise_orders} O
                WHERE
                  O.dl_update_timestamp >= '{hwm}'
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

def get_enterprise_account_vw(hwm):
  
  query ="""
        create or replace temp view delta_nj_enterprise_account_vw 
        as
         select CO.CONTACT_ID, CO.FIRST_NM, CO.LAST_NM,COMPANY,CO.LOCATION_CODE_TYPE_CD,CO.LOCATION_CODE from 
         {splus_nj_enterprise_orders} O 
         
         LEFT JOIN {splus_nj_enterprise_contact} CO ON ((O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
         OR (O.DEST_CONTACT_ID = CO.CONTACT_ID))
         where O.dl_update_timestamp>='{hwm}'
         
        """.format(**source_tables,hwm=hwm,days_back=days_back)
  logger.debug("query : " + query)
  return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,cond):
    logger.debug("hwm: " + str(hwm))
    query =("""
              WITH MAX_SCH_CTE AS (
            SELECT
              S.ORDER_ID,
              MAX(S.SCHEDULE_ID) MAX_SCHEDULE_ID,
              MIN(S.SCHEDULE_ID) MIN_SCHEDULE_ID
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
              S.ORDER_ID,
              S.MAX_SCHEDULE_ID,
              MAX(R.SEGMENT_ID) MAX_SEGMENT_ID
            FROM
              MAX_SCH_CTE S
              INNER JOIN {splus_nj_enterprise_route_segment} R ON (S.MAX_SCHEDULE_ID = R.SCHEDULE_ID)
            GROUP BY
              S.ORDER_ID,
              S.MAX_SCHEDULE_ID
          ),
          # MIN_SCH_CTE AS (
          #   SELECT
          #     S.ORDER_ID,
          #     MIN(S.SCHEDULE_ID) MIN_SCHEDULE_ID
          #   FROM
          #     {splus_nj_enterprise_schedule} S
          #     INNER JOIN {splus_nj_enterprise_route_segment} R ON (S.SCHEDULE_ID = R.SCHEDULE_ID)
          #   WHERE
          #     S.HISTORY_SEQ_ID = 0
          #   GROUP BY
          #     S.ORDER_ID
          # ),
          MIN_MAX_SEG_CTE AS (
            SELECT
              S.ORDER_ID,
              S.MIN_SCHEDULE_ID,
              MAX(R.SEGMENT_ID) MAX_SEGMENT_ID
            FROM
              MAX_SCH_CTE S
              INNER JOIN {splus_nj_enterprise_route_segment} R ON (S.MIN_SCHEDULE_ID = R.SCHEDULE_ID)
            GROUP BY
              S.ORDER_ID,
              S.MIN_SCHEDULE_ID
          ),
          ORIG_DELIVERY_CTE AS (
            SELECT
              RM.ORDER_ID,
              R.SCH_DROPOFF_DTM ORIGINAL_SCHEDULED_DELIVERY_DATE
            FROM
              MIN_MAX_SEG_CTE RM
              INNER JOIN {splus_nj_enterprise_route_segment} R ON (
                RM.MIN_SCHEDULE_ID = R.SCHEDULE_ID
                AND RM.MAX_SEGMENT_ID = R.SEGMENT_ID
              )
          ),
          FRST_SEG_CARR_CTE AS (
            SELECT
              S.ORDER_ID,
              NVL(R.VENDOR_CD, R.VENDOR_ID) || ' || ' || NVL(R.VENDOR_SERVICE_NM, 'N/A') PICKUP_CARRIER_LOS_SDUK
            FROM
              MAX_SCH_CTE S
              INNER JOIN {splus_nj_enterprise_route_segment} R ON (S.MAX_SCHEDULE_ID = R.SCHEDULE_ID)
              AND R.SEGMENT_ID = 0
          ),
          LST_SEG_CARR_CTE AS (
            SELECT
              RM.ORDER_ID,
              NVL(R.VENDOR_CD, R.VENDOR_ID) || ' || ' || nvl(R.VENDOR_SERVICE_NM, 'N/A') DROPOFF_CARRIER_LOS_SDUK
            FROM
              MAX_SEG_CTE RM
              INNER JOIN {splus_nj_enterprise_route_segment} R ON (
                RM.MAX_SCHEDULE_ID = R.SCHEDULE_ID
                AND RM.MAX_SEGMENT_ID = R.SEGMENT_ID
              ) --AND R.dl_update_timestamp > '{hwm}' -- here replace with proper delta logic -- commented as a part of optimization
          ),
          CARRIER_LOS_SDUK AS (
            SELECT
              1002 SOURCE_SYSTEM_KEY,
              F.ORDER_ID TRANSPORTATION_SDUK,
              F.PICKUP_CARRIER_LOS_SDUK PICKUP_CARRIER_LOS_SDUK,
              L.DROPOFF_CARRIER_LOS_SDUK DROPOFF_CARRIER_LOS_SDUK
            FROM
              FRST_SEG_CARR_CTE F
              INNER JOIN LST_SEG_CARR_CTE L ON (F.ORDER_ID = L.ORDER_ID)
          ),
          SHIPPED_DATE AS (
            SELECT
              1002 SOURCE_SYSTEM_KEY,
              IOSH.ORDER_ID TRANSPORTATION_SDUK,
              from_utc_timestamp(
                MAX(IOSH.STATUS_CHANGE_DTM),
                MAX(MTZO.MAPPED_TIME_ZONE_NM)
              ) ORDER_SHIPPED_DATE,
              MAX(IOSH.STATUS_CHANGE_DTM) UTC_ORDER_SHIPPED_DATE,
              cast((timestampdiff(minute,MAX(IOSH.STATUS_CHANGE_DTM),from_utc_timestamp(
                MAX(IOSH.STATUS_CHANGE_DTM),
                MAX(MTZO.MAPPED_TIME_ZONE_NM)
              ))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_SHIPPED_DATE, ---c1.0
              MAX(IOSH.STATUS_CHANGE_DTM) LOFST_ORDER_SHIPPED_DATE
            FROM
              {splus_nj_enterprise_inventory_order_status_history} IOSH
              INNER JOIN {splus_nj_enterprise_orders} O ON (IOSH.ORDER_ID = O.ORDER_ID)
              LEFT JOIN {map_time_zone} MTZO ON (O.ORIGIN_TIME_ZONE_NM = MTZO.TIME_ZONE_NM)
            WHERE IOSH.dl_update_timestamp > '{hwm}'
             AND UPPER(IOSH.STATUS_CD) = 'SHIPPED'
            GROUP BY
              IOSH.ORDER_ID
            UNION ALL
            SELECT
              1002 SOURCE_SYSTEM_KEY,
              O.ORDER_ID TRANSPORTATION_SDUK,
              from_utc_timestamp(
                MAX(R.SCH_PICKUP_DTM),
                MAX(MTZO.MAPPED_TIME_ZONE_NM)
              ) ORDER_SHIPPED_DATE,
              MAX(R.SCH_PICKUP_DTM) UTC_ORDER_SHIPPED_DATE,
              cast((timestampdiff(minute,MAX(R.SCH_PICKUP_DTM),from_utc_timestamp(
                MAX(R.SCH_PICKUP_DTM),
                MAX(MTZO.MAPPED_TIME_ZONE_NM)
              ))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_SHIPPED_DATE,  --c1.0
              MAX(R.SCH_PICKUP_DTM) LOFST_ORDER_SHIPPED_DATE
            FROM
              {splus_nj_enterprise_orders} O
              INNER JOIN {splus_nj_enterprise_schedule} S ON (O.ORDER_ID = S.ORDER_ID)
              INNER JOIN {splus_nj_enterprise_route_segment} R ON (S.SCHEDULE_ID = R.SCHEDULE_ID)
              LEFT JOIN {map_time_zone} MTZO ON (O.ORIGIN_TIME_ZONE_NM = MTZO.TIME_ZONE_NM)
            WHERE
              S.HISTORY_SEQ_ID = 0
              AND R.SEGMENT_ID = 0
              AND UPPER(O.ORDER_TYPE_CD) = 'TRA'
              AND O.dl_update_timestamp > '{hwm}'
            GROUP BY
              O.ORDER_ID
          ),
          SHIPMENT_CTE AS (
            SELECT
              S.ORDER_ID,
              R.SCH_PICKUP_DTM SCHEDULED_SHIPMENT_DATE,
              R.ACT_PICKUP_DTM ACTUAL_SHIPMENT_DATE,
              R.ACT_ASSIGN_DTM ACTUAL_ASSIGN_DATE,
              R.VENDOR_TYPE_CD,
              R.CREATED_DTM
            FROM
              MAX_SCH_CTE S
              INNER JOIN {splus_nj_enterprise_route_segment} R ON (S.MAX_SCHEDULE_ID = R.SCHEDULE_ID)
              AND R.SEGMENT_ID = 0
          ),
            -- c0.2  --  
          DELIVERY_CTE AS (
            SELECT
              RM.ORDER_ID,
              R.SCH_DROPOFF_DTM SCHEDULED_DELIVERY_DATE,
              O.ORDER_COMPLETION_TIME ACTUAL_DELIVERY_DATE
               FROM
              MAX_SEG_CTE RM
              INNER JOIN {splus_nj_enterprise_orders} O ON (O.ORDER_ID=RM.ORDER_ID)
              INNER JOIN {splus_nj_enterprise_route_segment} R ON (
                RM.MAX_SCHEDULE_ID = R.SCHEDULE_ID
                AND RM.MAX_SEGMENT_ID = R.SEGMENT_ID
              )
          ), 
          -- c0.2  -- 
          TRANS_DATES AS (
            SELECT
              --S.ORDER_ID TRANSPORTATION_SDUK,
              S.ORDER_ID,
              --from_utc_timestamp(S.SCHEDULED_SHIPMENT_DATE, MTZO.MAPPED_TIME_ZONE_NM ) SCHEDULED_SHIPMENT_DATE, --left join maptimezone
              S.SCHEDULED_SHIPMENT_DATE SCHEDULED_SHIPMENT_DATE,
              --from_utc_timestamp(S.ACTUAL_SHIPMENT_DATE, MTZO.MAPPED_TIME_ZONE_NM) ACTUAL_SHIPMENT_DATE, --left join maptimezone
              S.ACTUAL_SHIPMENT_DATE ACTUAL_SHIPMENT_DATE,
              --from_utc_timestamp(D.SCHEDULED_DELIVERY_DATE,MTZD.MAPPED_TIME_ZONE_NM) SCHEDULED_DELIVERY_DATE, --left join maptimezone
              D.SCHEDULED_DELIVERY_DATE SCHEDULED_DELIVERY_DATE,
              --left join maptimezone
              D.SCHEDULED_DELIVERY_DATE UTC_SCHEDULED_DELIVERY_DATE,
              D.SCHEDULED_DELIVERY_DATE LOFST_SCHEDULED_DELIVERY_DATE,
              --from_utc_timestamp(D.ACTUAL_DELIVERY_DATE, MTZD.MAPPED_TIME_ZONE_NM) ACTUAL_DELIVERY_DATE, --left join maptimezone
              D.ACTUAL_DELIVERY_DATE ACTUAL_DELIVERY_DATE,
              --left join maptimezone
              D.ACTUAL_DELIVERY_DATE UTC_ACTUAL_DELIVERY_DATE,
              D.ACTUAL_DELIVERY_DATE LOFST_ACTUAL_DELIVERY_DATE,
              CASE
                WHEN (
                  CASE
                    WHEN S.VENDOR_TYPE_CD = 'pud' THEN S.ACTUAL_ASSIGN_DATE
                    WHEN S.VENDOR_TYPE_CD = 'tpc' THEN S.CREATED_DTM
                  END
                ) IS NOT NULL THEN 'InTransit to Pickup'
              END TRANSPORT_MILESTONE_1,
              CASE
                WHEN S.VENDOR_TYPE_CD = 'pud' THEN S.ACTUAL_ASSIGN_DATE
                WHEN S.VENDOR_TYPE_CD = 'tpc' THEN S.CREATED_DTM
              END TRANSPORT_MILESTONEDATE_1,
              CASE
                WHEN S.ACTUAL_SHIPMENT_DATE IS NOT NULL THEN 'InTransit'
              END TRANSPORT_MILESTONE_2,
              --from_utc_timestamp(S.ACTUAL_SHIPMENT_DATE, MTZO.MAPPED_TIME_ZONE_NM) TRANSPORT_MILESTONEDATE_2,
              S.ACTUAL_SHIPMENT_DATE TRANSPORT_MILESTONEDATE_2,
              CASE
                WHEN D.ACTUAL_DELIVERY_DATE IS NOT NULL THEN 'Delivered'
              END TRANSPORT_MILESTONE_3,
              --from_utc_timestamp(D.ACTUAL_DELIVERY_DATE, MTZD.MAPPED_TIME_ZONE_NM) TRANSPORT_MILESTONEDATE_3,
              D.ACTUAL_DELIVERY_DATE UTC_TRANSPORT_MILESTONEDATE_3,
              D.ACTUAL_DELIVERY_DATE LOFST_TRANSPORT_MILESTONEDATE_3
            FROM
              SHIPMENT_CTE S
              INNER JOIN DELIVERY_CTE D ON (S.ORDER_ID = D.ORDER_ID)
          )
          SELECT
            FT.SOURCE_SYSTEM_KEY,
            FT.UPS_ORDER_NUMBER,
            FT.SOURCE_ORDER_TYPE,
            FT.SOURCE_ORDER_SUB_TYPE,
            FT.ORIGIN_COMPANY,
            FT.DESTINATION_COMPANY,
            FT.ORIGIN_TIME_ZONE,
            FT.DESTINATION_TIME_ZONE,
            FT.SOURCE_ORDER_STATE,
            FT.SOURCE_ORDER_STATUS,
            FT.ORDER_CANCELLED_FLAG,
            FT.ORDER_REC_CREATED_DATE,
            FT.UTC_ORDER_REC_CREATED_DATE,
            FT.TZ_OFFSET_ORDER_REC_CREATED_DATE,--c1.0
            FT.LOFST_REC_CREATED_DATE,
            FT.ORDER_PLACED_DATE,
            FT.UTC_ORDER_PLACED_DATE,
            FT.TZ_OFFSET_ORDER_PLACED_DATE,  --c1.0
            date_format(FT.UTC_ORDER_PLACED_DATE, 'yyyyMM') UTC_ORDER_PLACED_MONTH_PART_KEY,
            FT.LOFST_ORDER_PLACED_DATE,
            FT.ORDER_CANCELLED_DATE,
            FT.UTC_ORDER_CANCELLED_DATE,
            FT.TZ_OFFSET_ORDER_CANCELLED_DATE, --c1.0
            FT.LOFST_ORDER_CANCELLED_DATE,
            date_format(FT.ORDER_REC_CREATED_DATE, 'yyyyMMdd') ORDER_REC_CREATED_DATE_KEY,
            hour(FT.ORDER_REC_CREATED_DATE) ORDER_REC_CREATED_TIME_KEY,
            date_format(FT.ORDER_PLACED_DATE, 'yyyyMMdd') ORDER_PLACED_DATE_KEY,
            hour(FT.ORDER_PLACED_DATE) ORDER_PLACED_TIME_KEY,
            date_format(FT.ORDER_CANCELLED_DATE, 'yyyyMMdd') ORDER_CANCELLED_DATE_KEY,
            hour(FT.ORDER_CANCELLED_DATE) ORDER_CANCELLED_TIME_KEY,
            FT.ORDER_COUNT,
            FT.TRANSPORTATION_SDUK,
            FT.CUSTOMER_ACCOUNT_SDUK CLIENT_SDUK,
            FT.WAREHOUSE_SDUK,
            FT.SERVICE_SDUK,
            FT.ORIGIN_LOCATION_SDUK,
            FT.DESTINATION_LOCATION_SDUK,
            CL.PICKUP_CARRIER_LOS_SDUK,
            CL.DROPOFF_CARRIER_LOS_SDUK,
            --,-1 PICKUP_CARRIER_LOS_KEY
            --,-1 DROPOFF_CARRIER_LOS_KEY
            SD.ORDER_SHIPPED_DATE,
            SD.UTC_ORDER_SHIPPED_DATE,
            SD.TZ_OFFSET_ORDER_SHIPPED_DATE, --c1.0
            SD.LOFST_ORDER_SHIPPED_DATE,
            --,IFNULL(C.CUSTOMERKEY,-1) CUSTOMERKEY
            --,IFNULL(W.WAREHOUSE_KEY,-1) WAREHOUSE_KEY
            --,IFNULL(S.SERVICE_KEY,-1) SERVICE_KEY
            --,IFNULL(OL.GEO_LOCATION_KEY,-1)  ORIGIN_LOCATION_KEY
            --,IFNULL(DL.GEO_LOCATION_KEY,-1) DESTINATION_LOCATION_KEY,
            --FT.QC_REASON_CODE,
            FT.AUTHORIZER_NAME,
            FT.DESTINATION_CONTACT,
            FT.CARRIER_CODE,
            --FT.WAYBILL_AIRBILL_NO,
            FT.DELIVERY_INSTRUCTIONS,
            FT.PROOF_OF_DELIVERY_NAME,
            FT.SCHEDULED_SHIPMENT_DATE,
            FT.UTC_SCHEDULED_SHIPMENT_DATE,
            FT.TZ_OFFSET_SCHEDULED_SHIPMENT_DATE, --c1.0
            FT.LOFST_SCHEDULED_SHIPMENT_DATE,
            date_format(FT.SCHEDULED_SHIPMENT_DATE, 'yyyyMMdd') SCHEDULED_SHIPMENT_DATE_KEY,
            hour(FT.SCHEDULED_SHIPMENT_DATE) SCHEDULED_SHIPMENT_TIME_KEY,
            FT.ACTUAL_SHIPMENT_DATE,
            FT.UTC_ACTUAL_SHIPMENT_DATE,
            FT.TZ_OFFSET_ACTUAL_SHIPMENT_DATE, --c1.0
            FT.LOFST_ACTUAL_SHIPMENT_DATE,
            date_format(FT.ACTUAL_SHIPMENT_DATE, 'yyyyMMdd') ACTUAL_SHIPMENT_DATE_KEY,
            hour(FT.ACTUAL_SHIPMENT_DATE) ACTUAL_SHIPMENT_TIME_KEY,
            FT.TRANSPORT_MILESTONE_1,
            FT.TRANSPORT_MILESTONEDATE_1,
            FT.UTC_TRANSPORT_MILESTONEDATE_1,
            FT.TZ_OFFSET_TRANSPORT_MILESTONEDATE_1, --c1.0
            FT.LOFST_TRANSPORT_MILESTONEDATE_1,
            FT.TRANSPORT_MILESTONE_2,
            FT.TRANSPORT_MILESTONEDATE_2,
            FT.UTC_TRANSPORT_MILESTONEDATE_2,
            FT.TZ_OFFSET_TRANSPORT_MILESTONEDATE_2, --c1.0
            FT.LOFST_TRANSPORT_MILESTONEDATE_2,
            FT.SCHEDULED_DELIVERY_DATE,
            FT.UTC_SCHEDULED_DELIVERY_DATE,
            FT.TZ_OFFSET_SCHEDULED_DELIVERY_DATE,   --c1.0
            FT.LOFST_SCHEDULED_DELIVERY_DATE,
            FT.ACTUAL_DELIVERY_DATE,
            FT.UTC_ACTUAL_DELIVERY_DATE,
            FT.TZ_OFFSET_ACTUAL_DELIVERY_DATE, --c1.0
            FT.LOFST_ACTUAL_DELIVERY_DATE,
            FT.TRANSPORT_MILESTONE_3,
            FT.TRANSPORT_MILESTONEDATE_3,
            FT.UTC_TRANSPORT_MILESTONEDATE_3,
            FT.TZ_OFFSET_TRANSPORT_MILESTONEDATE_3, --c1.0
            FT.LOFST_TRANSPORT_MILESTONEDATE_3,
            FT.ORIGINAL_SCHEDULED_DELIVERY_DATE,
            FT.UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE,
            FT.TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE, --c1.0
            FT.LOFST_ORIGINAL_SCHEDULED_DELIVERY_DATE,
            cast(NULL as string) AS TRANS_ONLY_FLAG,
            cast(NULL as string) AS UPS_WMS_SOURCE_SYSTEM_KEY,
            cast(NULL as string) AS UPS_WMS_ORDER_NUMBER,
            CAST(NULL as string) AS LEVEL_OF_SERVICE_CODE,
            CAST(NULL as string) AS LOAD_ID,
            CAST(NULL as string) AS CARRIER_MODE,
            CAST(NULL as string) AS SHIPMENT_NOTES,
            CAST(NULL as string) AS GFF_SHIPMENT_NUMBER,
            CAST(NULL as string) AS GFF_SHIPMENT_INSTANCE_NUMBER,
            CAST(NULL as string) AS EQUIPMENT_TYPE,
            CAST(NULL as string) AS LOAD_EARLIEST_PICKUP_DATE,
            CAST(NULL as string) AS LOAD_LATEST_PICKUP_DATE,
            CAST(NULL as string) AS COLD_CHAIN_INDICATOR,
            CAST(NULL as string) AS SHIPMENT_ORDER_NUMBER,
            FT.CREATION_DATE_KEY,
            FT.CREATION_MONTH_KEY,
            FT.is_deleted
          FROM
            (
              SELECT
                ROW_NUMBER() OVER (
                  PARTITION BY O.ORDER_ID
                  ORDER BY
                    O.LAST_UPDATED_DTM DESC
                ) RANK,
                1002 SOURCE_SYSTEM_KEY,
                O.ORDER_ID UPS_ORDER_NUMBER,
                OT.DESCRIPTION SOURCE_ORDER_TYPE,
                O.ORDER_SUBTYPE SOURCE_ORDER_SUB_TYPE,
                CO.COMPANY ORIGIN_COMPANY,
                CD.COMPANY DESTINATION_COMPANY,
                MTZO.TIME_ZONE_NM ORIGIN_TIME_ZONE,
                MTZD.TIME_ZONE_NM DESTINATION_TIME_ZONE,
                OS.ORDER_STATE_NM SOURCE_ORDER_STATE,
                CASE
                  WHEN UPPER(O.ORDER_TYPE_CD) = 'TRA' THEN OS.ORDER_STATE_NM
                  WHEN UPPER(O.ORDER_TYPE_CD) = 'INV' THEN IO.INVENTORY_ORDER_STATUS_CD
                END SOURCE_ORDER_STATUS,CASE
                  WHEN O.CANCELLED_IND = 1 THEN 'Y'
                  ELSE 'N'
                END ORDER_CANCELLED_FLAG,
                from_utc_timestamp(O.CREATED_DTM, MTZO.MAPPED_TIME_ZONE_NM) ORDER_REC_CREATED_DATE,
                O.CREATED_DTM UTC_ORDER_REC_CREATED_DATE,
                cast((timestampdiff(minute,O.CREATED_DTM,from_utc_timestamp(O.CREATED_DTM, MTZO.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_REC_CREATED_DATE, ---c1.0
                O.CREATED_DTM LOFST_REC_CREATED_DATE,
                from_utc_timestamp(O.DISPATCHED_DTM, MTZO.MAPPED_TIME_ZONE_NM) ORDER_PLACED_DATE,
                O.DISPATCHED_DTM UTC_ORDER_PLACED_DATE,
                cast((timestampdiff(minute,O.DISPATCHED_DTM,from_utc_timestamp(O.DISPATCHED_DTM, MTZO.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_PLACED_DATE, --c1.0
                O.DISPATCHED_DTM LOFST_ORDER_PLACED_DATE,
                CASE
                  WHEN O.CANCELLED_IND = 1 THEN from_utc_timestamp(
                    O.ORDER_COMPLETION_TIME,
                    MTZO.MAPPED_TIME_ZONE_NM
                  )
                  ELSE NULL
                END ORDER_CANCELLED_DATE,CASE
                  WHEN O.CANCELLED_IND = 1 THEN O.ORDER_COMPLETION_TIME
                  ELSE NULL
                END UTC_ORDER_CANCELLED_DATE,
                cast((timestampdiff(minute,CASE
                  WHEN O.CANCELLED_IND = 1 THEN O.ORDER_COMPLETION_TIME
                  ELSE NULL
                END,CASE
                  WHEN O.CANCELLED_IND = 1 THEN from_utc_timestamp(
                    O.ORDER_COMPLETION_TIME,
                    MTZO.MAPPED_TIME_ZONE_NM
                  )
                  ELSE NULL
                END)/60) as decimal(4,2)) AS TZ_OFFSET_ORDER_CANCELLED_DATE, ---c1.0
                CASE
                  WHEN O.CANCELLED_IND = 1 THEN O.ORDER_COMPLETION_TIME
                  ELSE NULL
                END LOFST_ORDER_CANCELLED_DATE,
                1 ORDER_COUNT,
                O.ORDER_ID TRANSPORTATION_SDUK,
                O.ACCOUNT_ID CUSTOMER_ACCOUNT_SDUK,
                -- TO BE USED TO MAP CUSTOMER_KEY
                CASE
                  WHEN UPPER(CO.LOCATION_CODE_TYPE_CD) = 'WH' THEN CO.LOCATION_CODE
                  ELSE NULL
                END WAREHOUSE_SDUK,
                -- TO BE USED TO MAP WAREHOUSE_KEY
                O.SERVICE_ID SERVICE_SDUK,
                -- TO BE USED TO MAP SERVICE_KEY
                CO.CONTACT_ID ORIGIN_LOCATION_SDUK,
                O.PROOF_DELIVERY_NM PROOF_OF_DELIVERY_NAME,
                CD.CONTACT_ID DESTINATION_LOCATION_SDUK,
                -- TO BE USED TO MAP DESTINATION_LOCATION_KEY
                --,CONVERT(VARCHAR(255),QRT.DESCRIPTION) AS QC_REASON_CODE,
                O.TAKEN_BY AS AUTHORIZER_NAME,
                --,CONVERT(VARCHAR(255),AA.FIRST_NM + ' ' + AA.LAST_NM) AS AUTHORIZER_NAME
                CD.FIRST_NM || ' ' || CD.LAST_NM AS DESTINATION_CONTACT,
                PSB.CARRIER_CD AS CARRIER_CODE,
                --,CONVERT(VARCHAR(255),PSB.SHIPPING_BILL_NUMBER) AS WAYBILL_AIRBILL_NO
                nvl(O.ORIGIN_DELIVERY_INSTRUCTIONS, '') || ' ' || nvl(O.DEST_DELIVERY_INSTRUCTIONS, '') as DELIVERY_INSTRUCTIONS,
                from_utc_timestamp(
                  TD.SCHEDULED_SHIPMENT_DATE,
                  MTZO.MAPPED_TIME_ZONE_NM
                ) SCHEDULED_SHIPMENT_DATE,
                TD.SCHEDULED_SHIPMENT_DATE UTC_SCHEDULED_SHIPMENT_DATE,
                cast((timestampdiff(minute,TD.SCHEDULED_SHIPMENT_DATE,from_utc_timestamp(
                  TD.SCHEDULED_SHIPMENT_DATE,
                  MTZO.MAPPED_TIME_ZONE_NM
                ))/60) as decimal(4,2)) AS TZ_OFFSET_SCHEDULED_SHIPMENT_DATE, --c1.0
                TD.SCHEDULED_SHIPMENT_DATE LOFST_SCHEDULED_SHIPMENT_DATE,
                from_utc_timestamp(
                  TD.ACTUAL_SHIPMENT_DATE,
                  MTZO.MAPPED_TIME_ZONE_NM
                ) ACTUAL_SHIPMENT_DATE,
                TD.ACTUAL_SHIPMENT_DATE UTC_ACTUAL_SHIPMENT_DATE,
                cast((timestampdiff(minute,TD.ACTUAL_SHIPMENT_DATE,from_utc_timestamp(
                  TD.ACTUAL_SHIPMENT_DATE,
                  MTZO.MAPPED_TIME_ZONE_NM
                ))/60) as decimal(4,2)) AS TZ_OFFSET_ACTUAL_SHIPMENT_DATE,  ---c1.0
                TD.ACTUAL_SHIPMENT_DATE LOFST_ACTUAL_SHIPMENT_DATE,
                TD.TRANSPORT_MILESTONE_1,
                from_utc_timestamp(
                  TD.TRANSPORT_MILESTONEDATE_1,
                  MTZO.MAPPED_TIME_ZONE_NM
                ) TRANSPORT_MILESTONEDATE_1,
                TD.TRANSPORT_MILESTONEDATE_1 UTC_TRANSPORT_MILESTONEDATE_1,
                cast((timestampdiff(minute,TD.TRANSPORT_MILESTONEDATE_1,from_utc_timestamp(
                  TD.TRANSPORT_MILESTONEDATE_1,
                  MTZO.MAPPED_TIME_ZONE_NM
                ))/60) as decimal(4,2)) AS TZ_OFFSET_TRANSPORT_MILESTONEDATE_1, --c1.0
                TD.TRANSPORT_MILESTONEDATE_1 LOFST_TRANSPORT_MILESTONEDATE_1,
                TD.TRANSPORT_MILESTONE_2,
                from_utc_timestamp(
                  TD.TRANSPORT_MILESTONEDATE_2,
                  MTZO.MAPPED_TIME_ZONE_NM
                ) TRANSPORT_MILESTONEDATE_2,
                TD.TRANSPORT_MILESTONEDATE_2 UTC_TRANSPORT_MILESTONEDATE_2,
                cast((timestampdiff(minute,TD.TRANSPORT_MILESTONEDATE_2,from_utc_timestamp(
                  TD.TRANSPORT_MILESTONEDATE_2,
                  MTZO.MAPPED_TIME_ZONE_NM
                ))/60) as decimal(4,2)) AS TZ_OFFSET_TRANSPORT_MILESTONEDATE_2, --c1.0
                TD.TRANSPORT_MILESTONEDATE_2 LOFST_TRANSPORT_MILESTONEDATE_2,
                from_utc_timestamp(
                  TD.SCHEDULED_DELIVERY_DATE,
                  MTZD.MAPPED_TIME_ZONE_NM
                ) SCHEDULED_DELIVERY_DATE,
                TD.SCHEDULED_DELIVERY_DATE UTC_SCHEDULED_DELIVERY_DATE,
                cast((timestampdiff(minute,TD.SCHEDULED_DELIVERY_DATE,from_utc_timestamp(
                  TD.SCHEDULED_DELIVERY_DATE,
                  MTZD.MAPPED_TIME_ZONE_NM
                ))/60) as decimal(4,2)) AS TZ_OFFSET_SCHEDULED_DELIVERY_DATE,    --c1.0
                TD.SCHEDULED_DELIVERY_DATE LOFST_SCHEDULED_DELIVERY_DATE,
                from_utc_timestamp(
                  TD.ACTUAL_DELIVERY_DATE,
                  MTZD.MAPPED_TIME_ZONE_NM
                ) ACTUAL_DELIVERY_DATE,
                TD.ACTUAL_DELIVERY_DATE UTC_ACTUAL_DELIVERY_DATE,
                cast((timestampdiff(minute,TD.ACTUAL_DELIVERY_DATE,from_utc_timestamp(
                  TD.ACTUAL_DELIVERY_DATE,
                  MTZD.MAPPED_TIME_ZONE_NM
                ))/60) as decimal(4,2)) AS TZ_OFFSET_ACTUAL_DELIVERY_DATE, --c1.0
                TD.ACTUAL_DELIVERY_DATE LOFST_ACTUAL_DELIVERY_DATE,
                TD.TRANSPORT_MILESTONE_3,
                from_utc_timestamp(
                  TD.ACTUAL_DELIVERY_DATE,
                  MTZD.MAPPED_TIME_ZONE_NM
                ) TRANSPORT_MILESTONEDATE_3,
                TD.ACTUAL_DELIVERY_DATE UTC_TRANSPORT_MILESTONEDATE_3,
                cast((timestampdiff(minute,TD.ACTUAL_DELIVERY_DATE,from_utc_timestamp(
                  TD.ACTUAL_DELIVERY_DATE,
                  MTZD.MAPPED_TIME_ZONE_NM
                ))/60) as decimal(4,2)) AS TZ_OFFSET_TRANSPORT_MILESTONEDATE_3, --c1.0
                TD.ACTUAL_DELIVERY_DATE LOFST_TRANSPORT_MILESTONEDATE_3,
                CASE WHEN OD.ORDER_ID IS NOT NULL THEN 
                from_utc_timestamp(
                  nvl(
                    OD.ORIGINAL_SCHEDULED_DELIVERY_DATE,
                    O.QUOTED_DELIV_DTM
                  ),
                  MTZD.MAPPED_TIME_ZONE_NM
                ) ELSE NULL END ORIGINAL_SCHEDULED_DELIVERY_DATE,
                CASE WHEN OD.ORDER_ID IS NOT NULL THEN
                nvl(
                  OD.ORIGINAL_SCHEDULED_DELIVERY_DATE,
                  O.QUOTED_DELIV_DTM
                ) ELSE NULL END UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE,
                cast((timestampdiff(minute,CASE WHEN OD.ORDER_ID IS NOT NULL THEN
                nvl(
                  OD.ORIGINAL_SCHEDULED_DELIVERY_DATE,
                  O.QUOTED_DELIV_DTM
                ) ELSE NULL END,CASE WHEN OD.ORDER_ID IS NOT NULL THEN 
                from_utc_timestamp(
                  nvl(
                    OD.ORIGINAL_SCHEDULED_DELIVERY_DATE,
                    O.QUOTED_DELIV_DTM
                  ),
                  MTZD.MAPPED_TIME_ZONE_NM
                ) ELSE NULL END)/60) as decimal(4,2)) AS TZ_OFFSET_ORIGINAL_SCHEDULED_DELIVERY_DATE, --c1.0
                CASE WHEN OD.ORDER_ID IS NOT NULL THEN
                nvl(
                  OD.ORIGINAL_SCHEDULED_DELIVERY_DATE,
                  O.QUOTED_DELIV_DTM
                ) ELSE NULL END LOFST_ORIGINAL_SCHEDULED_DELIVERY_DATE,
                O.CREATION_DATE_KEY,
                O.CREATION_MONTH_KEY,
                O.is_deleted
              FROM
                {splus_nj_enterprise_orders} O
                INNER JOIN {splus_nj_enterprise_order_type} OT ON(O.ORDER_TYPE_CD = OT.ORDER_TYPE_CD)
                INNER JOIN {splus_nj_enterprise_account} ACC ON (O.ACCOUNT_ID = ACC.ACCOUNT_ID)
                LEFT JOIN delta_nj_enterprise_account_vw CO ON (O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
                LEFT JOIN delta_nj_enterprise_account_vw CD ON (O.DEST_CONTACT_ID = CD.CONTACT_ID)
                LEFT JOIN {map_time_zone} MTZO ON (
                  nvl(O.ORIGIN_TIME_ZONE_NM, CO.TIME_ZONE_NM) = MTZO.TIME_ZONE_NM
                )
                LEFT JOIN {map_time_zone} MTZD ON (O.DEST_TIME_ZONE_NM = MTZD.TIME_ZONE_NM)
                LEFT JOIN {splus_nj_enterprise_order_state} OS ON (O.ORDER_STATE_CD = OS.ORDER_STATE_CD)
                LEFT JOIN {splus_nj_enterprise_inventory_order} IO ON (O.ORDER_ID = IO.ORDER_ID)
                LEFT JOIN {splus_nj_enterprise_account_authorizer} AA ON O.ACCOUNT_USER_ID = AA.ACCOUNT_AUTHORIZER_ID
                LEFT JOIN {splus_nj_enterprise_package_shipping_bill} PSB ON O.ORDER_ID = PSB.ORDER_ID
                LEFT JOIN TRANS_DATES TD ON TD.ORDER_ID = O.ORDER_ID
                LEFT JOIN ORIG_DELIVERY_CTE OD ON OD.ORDER_ID = O.ORDER_ID

                WHERE  O.{part_key} O.dl_update_timestamp >= '{hwm}'

            ) FT --LEFT JOIN fastlane.dim_customer C ON FT.CUSTOMER_ACCOUNT_SDUK=C.CUSTOMER_ACCOUNT_SDUK AND FT.SOURCE_SYSTEM_KEY=C.SOURCE_SYSTEM_KEY
            --LEFT JOIN fastlane.dim_warehouse W ON FT.WAREHOUSE_SDUK=W.WAREHOUSE_SDUK AND FT.SOURCE_SYSTEM_KEY=W.SOURCE_SYSTEM_KEY
            --LEFT JOIN fastlane.dim_service S ON FT.SERVICE_SDUK=S.SERVICE_SDUK AND FT.SOURCE_SYSTEM_KEY=S.SOURCE_SYSTEM_KEY
            --LEFT JOIN fastlane.dim_geo_location OL ON FT.ORIGIN_LOCATION_SDUK=OL.GEO_LOCATION_SDUK AND FT.SOURCE_SYSTEM_KEY=OL.SOURCE_SYSTEM_KEY
            --LEFT JOIN fastlane.dim_geo_location DL ON FT.DESTINATION_LOCATION_SDUK=DL.GEO_LOCATION_SDUK AND FT.SOURCE_SYSTEM_KEY=DL.SOURCE_SYSTEM_KEY
            LEFT JOIN CARRIER_LOS_SDUK CL ON FT.TRANSPORTATION_SDUK = CL.TRANSPORTATION_SDUK
            LEFT JOIN SHIPPED_DATE SD ON FT.TRANSPORTATION_SDUK = SD.TRANSPORTATION_SDUK --LEFT JOIN TRANS_DATES TD ON FT.TRANSPORTATION_SDUK = TD.TRANSPORTATION_SDUK
          WHERE
            FT.RANK = 1 AND {cond}
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,cond=cond))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_transportation_letancyCheck'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_transportation' ####Notebook name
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
        part_df =spark.sql(get_query_part(hwm,days_back))
        check = part_df.first()
        if check == None:
            logger.info(f'Processed Skipped as no data to process.')
            return
        unique_partitions = partition_key_string(part_df,'["CREATION_MONTH_KEY"]')
        part_key = unique_partitions.replace('t.','')
        logger.info(f'part_key: {part_key}')
        ##################################################################################################
        

        logger.info('Getting source query')
        
        cond = '1=1' if Account_id == '' else '''FT.CUSTOMER_ACCOUNT_SDUK IN (select CUSTOMER_ACCOUNT_SDUK from {dim_customer} ACC where nvl(ACC.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') in {Account_id})'''.format(**source_tables,Account_id = Account_id)
        source_query = get_query(hwm,days_back,part_key,cond)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        
        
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
        
        ## SCD1 primary keys
        primary_keys = ['SOURCE_SYSTEM_KEY','TRANSPORTATION_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1002 and '
        partition_keys_value_string = unique_partitions
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        # mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                
        ## Setting HWM
        logger.info('setting hwm')
        # res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)
       
        ## Audit success
        audit_result['status'] = 'success'
        logger.info('Process finished successfully.')
        #optimize
        # optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')
        # optimize_clustered_table(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')    #UPSIT1.1


    except Exception as e:
        ## Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        # audit(audit_result)

# COMMAND ----------

main()

# COMMAND ----------


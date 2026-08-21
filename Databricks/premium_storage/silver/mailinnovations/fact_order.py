# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0  cw000004231@ups.com  -  Bharathi   - created fact_order notebook for mailinnovations silver load
# MAGIC <br> T1.0 Timezone-- Sourav
# MAGIC <br> T2.0 Timezone changes as per new static tables -- Kiran
# MAGIC <br> T3.0 Timezone addition of origin and dest timezone -- Kiran
# MAGIC <br> T3.1 Timezone Null Zip code reprocess -- Sourav
# MAGIC <br> T3.2 Fix for the null postal codes - Priyanka
# MAGIC <br>T3.3 :is_semi_orchestrated for CTP (click to porch) cw000006256 - SAnjay Singh

# COMMAND ----------

# DBTITLE 1,Importing common variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common functions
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

dbutils.widgets.text("silver_fact_order_override_hwm", "","")
dbutils.widgets.get("silver_fact_order_override_hwm")
override_hwm = getArgument("silver_fact_order_override_hwm").strip()
logger.debug("silver_fact_order_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)

# COMMAND ----------

def get_query(hwm, days_back, part_key):
    logger.debug("hwm: " + str(hwm))
    query = """
        with SD_CTE as 
        (
            SELECT
                DISTINCT SD.SOURCE_SYSTEM_KEY AS SOURCE_SYSTEM_KEY,
                CAST(SD.SHIPMENT_NUMBER as string) AS UPS_ORDER_NUMBER,
                CAST(NULL as string) AS UPS_PREMIER_CATEGORY,
                CAST(CONCAT(SD.carrier_Code, ' | ', nvl(SD.service_Code, '')) as string) AS CARRIER_LOS_SDUK,
                CAST(SD.SERVICE_CODE as string) AS service_SERVICE_CODE,
                CAST(SD.SHIPMENT_NUMBER as string) AS ORDER_SDUK,
                CAST(OD.CUSTOMER_ACCOUNT_NUMBER as string) AS CLIENT_SDUK,
                CAST(NULL as string) AS SHIPMENT_COUNT,
                CAST(OD.CUSTOMER_ACCOUNT_NUMBER as string) AS CUSTOMER_PO_NUMBER,
                CAST(NULL as string) AS DC_FSL_FLAG,
                CAST(NULL as string) AS SOURCE_ORDER_TYPE,
                CAST(NULL as string) AS SOURCE_ORDER_SUB_TYPE,
                CAST(NULL as string) AS ORIGIN_TIME_ZONE,
                CAST(NULL as string) AS DESTINATION_TIME_ZONE,
                CAST(NULL as string) AS SOURCE_ORDER_STATUS,
                CAST(NULL as string) AS SOURCE_ORDER_SUB_STATUS,
                CAST(NULL as string) AS ORDER_CANCELLED_FLAG,
                CAST(NVL(OD.ORDER_PLACED_DATE,OD.ORDER_RECEIVED_DATE) as timestamp) AS ORDER_PLACED_DATE,
                CAST(NVL(OD.ORDER_PLACED_DATE,OD.ORDER_RECEIVED_DATE) as timestamp) AS UTC_ORDER_PLACED_DATE,
                CAST(NVL(OD.ORDER_PLACED_DATE,OD.ORDER_RECEIVED_DATE) as timestamp) AS LOFST_ORDER_PLACED_DATE,
                CAST(null as timestamp) AS ORDER_SHIPPED_DATE,
                CAST(null as timestamp) AS UTC_ORDER_SHIPPED_DATE,
                CAST(null as timestamp) AS LOFST_ORDER_SHIPPED_DATE,
                CAST(null as timestamp) AS ORDER_CANCELLED_DATE,
                CAST(null as timestamp) AS UTC_ORDER_CANCELLED_DATE,
                CAST(null as timestamp) AS LOFST_ORDER_CANCELLED_DATE,
                CAST(NULL as string) AS HAZMAT_ORDER_COUNT,
                CAST(NULL as string) AS SCRAP_ORDER_COUNT,
                CAST(NULL as string) AS MEDICAL_ORDER_COUNT,
                CAST(NULL as string) AS STO_ORDER_COUNT,
                CAST(NULL as string) AS ORDER_COUNT,
                CAST(NULL as string) AS WAREHOUSE_SDUK,
                CAST(NULL as string) AS SERVICE_SDUK,
                CAST(NULL as string) AS ORIGIN_LOCATION_SDUK,
                CAST(NULL as string) AS DESTINATION_LOCATION_SDUK,
                CAST(null as timestamp) AS ORDER_REC_CREATED_DATE,
                CAST(null as timestamp) AS UTC_REC_CREATED_DATE,
                CAST(null as timestamp) AS LOFST_REC_CREATED_DATE,
                CAST(null as timestamp) AS ORDER_LATEST_ACTIVITY_DATE,
                CAST(null as timestamp) AS UTC_ORDER_LATEST_ACTIVITY_DATE,
                CAST(null as timestamp) AS LOFST_ORDER_LATEST_ACTIVITY_DATE,
                CAST(2 as int) AS IS_INBOUND,
                CASE
                    WHEN OD.ORDER_PLACED_DATE IS NOT NULL THEN 0
                    ELSE NULL
                END AS IS_MANAGED,
                NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM-dd')) AS STRING),'1900-01-01') AS CREATION_DATE_KEY,
                NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM')) AS STRING),'1900-01') AS CREATION_MONTH_KEY,
                --Added for TZ project--
                OD.Scan_Event_State AS Scan_Event_State,
                OD.Scan_Event_City AS Scan_Event_City, -- T2.0 
                OD.Scan_Event_ZIP AS Scan_Event_ZIP ,
                --T3.1 STARTS ---
                OD.Scan_Event_Country AS Scan_Event_Country,
                CAST(NVL(OD.TZ_ORDER_PLACED_COUNTRY_CD,OD.TZ_ORDER_RECEIVED_COUNTRY_CD) as string) AS TZ_ORDER_PLACED_COUNTRY_CD, 
                CAST(NVL(OD.TZ_ORDER_PLACED_POSTAL_CD,OD.TZ_ORDER_RECEIVED_POSTAL_CD) as string) AS TZ_ORDER_PLACED_POSTAL_CD
            FROM {mailinnovations_shipment_details} SD
            INNER JOIN {mailinnovations_order_details} OD ON OD.ORDER_DETAILS_SDUK = SD.ORDER_DETAILS_SDUK
            INNER JOIN {dim_customer} C ON C.CUSTOMER_ACCOUNT_SDUK = OD.CUSTOMER_ACCOUNT_NUMBER
            AND 
            (
                SD.DL_UPDATE_TIMESTAMP >= '{hwm}'
                OR 
                C.DL_UPDATE_TIMESTAMP >= '{hwm}'
                OR 
                OD.DL_UPDATE_TIMESTAMP >= '{hwm}'
            )
        ),
        transaction_cte as 
        (
            SELECT
                S.SOURCE_SYSTEM_KEY,
                S.UPS_ORDER_NUMBER,
                S.service_SERVICE_CODE,
                S.ORDER_SDUK,
                S.CLIENT_SDUK,
                S.SHIPMENT_COUNT,
                S.CUSTOMER_PO_NUMBER,
                S.DC_FSL_FLAG,
                S.SOURCE_ORDER_TYPE,
                S.SOURCE_ORDER_SUB_TYPE,
                S.ORIGIN_TIME_ZONE,
                S.DESTINATION_TIME_ZONE,
                CASE
                    WHEN SA.ACTIVITY_SUBTYPE_DESCRIPTION = "Cancelled" THEN "Cancelled"
                    ELSE NULL
                END AS SOURCE_ORDER_STATUS,
                S.SOURCE_ORDER_SUB_STATUS,
                CASE
                    WHEN SA.ACTIVITY_SUBTYPE_DESCRIPTION = "Cancelled" THEN "Y"
                    ELSE "N"
                END AS ORDER_CANCELLED_FLAG,
                S.LOFST_ORDER_PLACED_DATE,
                CASE
                    WHEN SA.ACTIVITY_SUBTYPE = "MQ" THEN SA.LOCAL_DATE_TIME
                    ELSE NULL
                END AS ORDER_SHIPPED_DATE,
                CASE
                    WHEN SA.ACTIVITY_SUBTYPE = "MQ" THEN SA.LOCAL_DATE_TIME
                    ELSE NULL
                END AS LOFST_ORDER_SHIPPED_DATE,
                CASE
                    WHEN SA.ACTIVITY_SUBTYPE_DESCRIPTION = "Cancelled" THEN SA.LOCAL_DATE_TIME
                    ELSE NULL
                END AS ORDER_CANCELLED_DATE,
                S.LOFST_ORDER_CANCELLED_DATE,
                S.HAZMAT_ORDER_COUNT,
                S.SCRAP_ORDER_COUNT,
                S.MEDICAL_ORDER_COUNT,
                S.STO_ORDER_COUNT,
                S.ORDER_COUNT,
                S.WAREHOUSE_SDUK,
                S.SERVICE_SDUK,
                CAST(S.UPS_PREMIER_CATEGORY as string) AS UPS_PREMIER_CATEGORY,
                S.ORDER_REC_CREATED_DATE,
                --S.UTC_REC_CREATED_DATE,  --Taken out for TZ project
                S.LOFST_REC_CREATED_DATE,
                S.ORDER_LATEST_ACTIVITY_DATE,
                --S.UTC_ORDER_LATEST_ACTIVITY_DATE, --Taken out for TZ project
                S.LOFST_ORDER_LATEST_ACTIVITY_DATE,
                S.IS_INBOUND,
                S.ORDER_PLACED_DATE AS ORDER_PLACED_DATE,
                CONCAT_WS(
                    ' | ',
                    nvl(sc1.SHIPMENT_NUMBER, ''),
                    nvl(SC1.name, ''),
                    nvl(SC1.type, ''),
                    nvl(NVL(SC1.POSTAL_CODE,S.Scan_Event_ZIP), '')  --T3.2
                ) as ORIGIN_LOCATION_SDUK,
                CONCAT_WS(
                    ' | ',
                    nvl(SC2.SHIPMENT_NUMBER, ''),
                    nvl(SC2.name, ''),
                    nvl(SC2.type, ''),
                    nvl(SC2.POSTAL_CODE, '')
                ) as DESTINATION_LOCATION_SDUK,
                CAST(NULL as string) AS ROW_NUM,
                'MAILINNOVATIONS' AS SOURCE_SYSTEM_NAME,
                CAST(CARRIER_LOS_SDUK as string) AS CARRIER_LOS_SDUK,
                CAST(NULL as string) AS CUSTOMER_ORDER_NUMBER,
                CAST(NULL as string) AS UPS_PO_NUMBER,
                CAST(NULL as string) AS ORDER_PLACED_DATE_KEY,
                CAST(NULL as string) AS ORDER_PLACED_TIME_KEY,
                CAST(NULL as string) AS ORDER_CANCELLED_DATE_KEY,
                CAST(NULL as string) AS ORDER_CANCELLED_TIME_KEY,
                nvl(C.CUSTOMER_ACCOUNT_SDUK, 'Not Available') AS CUSTOMER_ACCOUNT_SDUK,
                S.IS_MANAGED,
                CAST(NULL as string) AS MODIFY_TSTAMP,
                CAST(NULL as string) AS UTC_DML_DATE,
                --CAST(NULL as string) AS UTC_MODIFY_TSTAMP, --Taken out for TZ project
                CAST(NULL as string) AS ITEM_SDUK,
                CAST(NULL as string) AS IS_ASN,
                CAST(NULL as string) AS TIME_ZONE,
                CAST(NULL as string) AS FREIGHT_CARRIER_CODE,
                CAST(NULL as string) AS WAYBILL_AIRBILL_NUM,
                CAST(NULL as string) AS DONOT_SHIP_BEFORE_DATE,
                CAST(120 as INT) AS TRANSACTION_TYPE_ID,
                CAST(NULL as string) AS CLIENT_KEY,
                CAST(NULL as string) AS WAREHOUSE_KEY,
                CAST(NULL as string) AS SERVICE_KEY,
                CAST(NULL as string) AS ORIGIN_LOCATION_KEY,
                CAST(NULL as string) AS DESTINATION_LOCATION_KEY,
                nvl(C.CUSTOMER_ACCOUNT_SDUK, 'Not Available') AS cust_CUSTOMER_ACCOUNT_SDUK,
                nvl(C.INT_CUSTOMER_ACCOUNT_NUMBER, 'Not Available') AS cust_INT_CUSTOMER_ACCOUNT_NUMBER,
                nvl(C.INT_CUSTOMER_NUMBER, 'Not Available') AS cust_INT_CUSTOMER_NUMBER,
                nvl(CAST(C.DIVISION as string), 'Not Available') AS cust_DIVISION,
                nvl(C.EXT_CUSTOMER_ACCOUNT_NUMBER, 'Not Available') AS cust_EXT_CUSTOMER_ACCOUNT_NUMBER,
                nvl(C.CUSTOMER_ACCOUNT_NAME, 'Not Available') AS cust_CUSTOMER_ACCOUNT_NAME,
                nvl(C.CUSTOMER_NAME, 'Not Available') AS cust_CUSTOMER_NAME,
                nvl(C.ACCOUNT_TYPE, 'Not Available') AS cust_ACCOUNT_TYPE,
                nvl(C.ADDRESS_LINE_1, 'Not Available') AS cust_ADDRESS_LINE_1,
                nvl(C.ADDRESS_LINE_2, 'Not Available') AS cust_ADDRESS_LINE_2,
                nvl(C.CITY, 'Not Available') AS cust_CITY,
                CAST(C.PROVINCE as string) AS cust_PROVINCE,
                CAST(C.POSTAL_CODE as string) AS cust_POSTAL_CODE,
                nvl(C.COUNTRY, 'Not Available') AS cust_COUNTRY,
                nvl(C.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') AS cust_GLD_ACCOUNT_MAPPED_KEY,
                CAST(nvl(C.ENABLE_CARRIER_UPDATE_FLAG, 0) as int) AS cust_ENABLE_CARRIER_UPDATE_FLAG,
                CAST(C.DP_SERVICELINE_KEY as string) AS cust_DP_SERVICELINE_KEY,
                CAST(C.DP_ORGENTITY_KEY as string) AS cust_DP_ORGENTITY_KEY,
                CAST(C.MAPPED_WAREHOUSE_CODE as string) AS cust_MAPPED_WAREHOUSE_CODE,
                CAST(C.CARRIER_HUB_FLAG as string) AS cust_CARRIER_HUB_FLAG,
                CAST(NULL as string) AS service_SERVICE_SDUK,
                CAST(NULL as string) AS service_SERVICE_NAME,
                CAST(NULL as string) AS service_E2K_SERVICE_CODE,
                CAST(NULL as string) AS service_E2K_CHARGE_CODE,
                CAST(NULL as string) AS service_TRANSPORTATION_NOT_REQUIRED,
                CAST(NULL as string) AS local_ID,
                CAST(NULL as string) AS local_SOURCE_SYSTEM_KEY,
                CAST(NULL as string) AS local_SERVICE_NAME,
                CAST(NULL as string) AS local_CARRIERNAME,
                CAST(NULL as string) AS local_SERVICELEVELNAME,
                CAST(NULL as string) AS OrderStatusName,
                CAST(NULL as string) AS ORDER_SHIPPED_DATE_KEY,
                CAST(NULL as string) AS ORDER_SHIPPED_TIME_KEY,
                S.CREATION_DATE_KEY,
                S.CREATION_MONTH_KEY,
                case
                    when GLAT.ACCOUNT_ID is not null then 1
                    else 0
                end onboarded_customer_flag,
                CAST(0 as int) AS is_deleted,
                --Added for TZ project--
                S.Scan_Event_ZIP AS Scan_Event_ZIP,
                S.Scan_Event_City AS Scan_Event_City,  -- T2.0
                S.Scan_Event_State AS Scan_Event_State,
                S.Scan_Event_Country AS Scan_Event_Country, -- #T3.1
                S.TZ_ORDER_PLACED_COUNTRY_CD,  -- #T3.1
                S.TZ_ORDER_PLACED_POSTAL_CD, --- #T3.1
                CASE
                    WHEN SA.ACTIVITY_SUBTYPE = "MQ" THEN SA.COUNTRY
                    ELSE NULL
                END AS TZ_ORDER_SHIPPED_COUNTRY_CD,  -- #T3.1 
                CASE
                    WHEN SA.ACTIVITY_SUBTYPE = "MQ" THEN SA.POSTAL_CODE
                    ELSE NULL
                END AS TZ_ORDER_SHIPPED_POSTAL_CD,  -- #T3.1 
                CASE
                    WHEN SA.ACTIVITY_SUBTYPE_DESCRIPTION = "Cancelled" THEN SA.COUNTRY 
                    ELSE NULL
                END AS TZ_ORDER_CANCELLED_COUNTRY_CD, -- #T3.1
                CASE
                    WHEN SA.ACTIVITY_SUBTYPE_DESCRIPTION = "Cancelled" THEN SA.POSTAL_CODE 
                    ELSE NULL
                END AS TZ_ORDER_CANCELLED_POSTAL_CD -- #T3.1
            FROM SD_CTE S
            LEFT JOIN {dim_customer} C ON S.CLIENT_SDUK = C.CUSTOMER_ACCOUNT_SDUK AND S.SOURCE_SYSTEM_KEY = C.SOURCE_SYSTEM_KEY
            LEFT JOIN {account_type_digital} GLAT ON C.GLD_ACCOUNT_MAPPED_KEY = GLAT.ACCOUNT_ID
            LEFT JOIN 
            (
                SELECT
                    SHIPMENT_NUMBER,
                    NAME,
                    TYPE,
                    POSTAL_CODE,
                    SHIPMENT_CONTACTS_SDUK
                FROM {mailinnovations_shipment_contacts}
                WHERE TYPE = 'Shipper'
            ) SC1 ON SC1.SHIPMENT_NUMBER = S.UPS_ORDER_NUMBER
            LEFT JOIN 
            (
                SELECT
                    SHIPMENT_NUMBER,
                    NAME,
                    TYPE,
                    POSTAL_CODE,
                    SHIPMENT_CONTACTS_SDUK
                FROM {mailinnovations_shipment_contacts}
                WHERE TYPE = 'Consignee'
            ) SC2 ON SC2.SHIPMENT_NUMBER = S.UPS_ORDER_NUMBER
            LEFT JOIN {mailinnovations_shipment_activities} SA ON SA.SHIPMENT_NUMBER = S.UPS_ORDER_NUMBER
        ),
        final_cte as 
        (
            select
                tr.SOURCE_SYSTEM_KEY,
tr.UPS_ORDER_NUMBER,
tr.service_SERVICE_CODE,
tr.ORDER_SDUK,
tr.CLIENT_SDUK,
tr.SHIPMENT_COUNT,
tr.CUSTOMER_PO_NUMBER,
tr.DC_FSL_FLAG,
tr.SOURCE_ORDER_TYPE,
tr.SOURCE_ORDER_SUB_TYPE,
tr.ORIGIN_TIME_ZONE,
tr.DESTINATION_TIME_ZONE,
tr.SOURCE_ORDER_STATUS,
tr.SOURCE_ORDER_SUB_STATUS,
tr.ORDER_CANCELLED_FLAG,
tr.LOFST_ORDER_PLACED_DATE,
tr.ORDER_SHIPPED_DATE,
tr.LOFST_ORDER_SHIPPED_DATE,
tr.ORDER_CANCELLED_DATE,
tr.LOFST_ORDER_CANCELLED_DATE,
tr.HAZMAT_ORDER_COUNT,
tr.SCRAP_ORDER_COUNT,
tr.MEDICAL_ORDER_COUNT,
tr.STO_ORDER_COUNT,
tr.ORDER_COUNT,
tr.WAREHOUSE_SDUK,
tr.SERVICE_SDUK,
tr.UPS_PREMIER_CATEGORY,
tr.ORDER_REC_CREATED_DATE,
--tr.UTC_REC_CREATED_DATE,
tr.LOFST_REC_CREATED_DATE,
tr.ORDER_LATEST_ACTIVITY_DATE,
tr.LOFST_ORDER_LATEST_ACTIVITY_DATE,
tr.IS_INBOUND,
tr.ORDER_PLACED_DATE,
tr.ORIGIN_LOCATION_SDUK,
tr.DESTINATION_LOCATION_SDUK,
tr.ROW_NUM,
tr.SOURCE_SYSTEM_NAME,
tr.CARRIER_LOS_SDUK,
tr.CUSTOMER_ORDER_NUMBER,
tr.UPS_PO_NUMBER,
tr.ORDER_PLACED_DATE_KEY,
tr.ORDER_PLACED_TIME_KEY,
tr.ORDER_CANCELLED_DATE_KEY,
tr.ORDER_CANCELLED_TIME_KEY,
tr.CUSTOMER_ACCOUNT_SDUK,
tr.IS_MANAGED,
tr.MODIFY_TSTAMP,
tr.UTC_DML_DATE,
tr.ITEM_SDUK,
tr.IS_ASN,
tr.TIME_ZONE,
tr.FREIGHT_CARRIER_CODE,
tr.WAYBILL_AIRBILL_NUM,
tr.DONOT_SHIP_BEFORE_DATE,
tr.TRANSACTION_TYPE_ID,
tr.CLIENT_KEY,
tr.WAREHOUSE_KEY,
tr.SERVICE_KEY,
tr.ORIGIN_LOCATION_KEY,
tr.DESTINATION_LOCATION_KEY,
tr.cust_CUSTOMER_ACCOUNT_SDUK,
tr.cust_INT_CUSTOMER_ACCOUNT_NUMBER,
tr.cust_INT_CUSTOMER_NUMBER,
tr.cust_DIVISION,
tr.cust_EXT_CUSTOMER_ACCOUNT_NUMBER,
tr.cust_CUSTOMER_ACCOUNT_NAME,
tr.cust_CUSTOMER_NAME,
tr.cust_ACCOUNT_TYPE,
tr.cust_ADDRESS_LINE_1,
tr.cust_ADDRESS_LINE_2,
tr.cust_CITY,
tr.cust_PROVINCE,
tr.cust_POSTAL_CODE,
tr.cust_COUNTRY,
tr.cust_GLD_ACCOUNT_MAPPED_KEY,
tr.cust_ENABLE_CARRIER_UPDATE_FLAG,
tr.cust_DP_SERVICELINE_KEY,
tr.cust_DP_ORGENTITY_KEY,
tr.cust_MAPPED_WAREHOUSE_CODE,
tr.cust_CARRIER_HUB_FLAG,
tr.service_SERVICE_SDUK,
tr.service_SERVICE_NAME,
tr.service_E2K_SERVICE_CODE,
tr.service_E2K_CHARGE_CODE,
tr.service_TRANSPORTATION_NOT_REQUIRED,
tr.local_ID,
tr.local_SOURCE_SYSTEM_KEY,
tr.local_SERVICE_NAME,
tr.local_CARRIERNAME,
tr.local_SERVICELEVELNAME,
tr.OrderStatusName,
tr.ORDER_SHIPPED_DATE_KEY,
tr.ORDER_SHIPPED_TIME_KEY,
tr.CREATION_DATE_KEY,
tr.CREATION_MONTH_KEY,
tr.onboarded_customer_flag,
tr.is_deleted,

                ROW_NUMBER() OVER (PARTITION BY tr.ORDER_SDUK ORDER BY tr.UPS_ORDER_NUMBER DESC) AS RANK,
                tr.UPS_ORDER_NUMBER as REFERENCE_ORDER_NUMBER,
                ----- all columns from warehouse----
                nvl(NULL, 'Not Available') as warehosue_WAREHOUSE_CODE,
                nvl(NULL, 'Not Available') as warehosue_BUILDING_CODE,
                nvl(NULL, 'Not Available') as warehosue_ADDRESS_LINE_1,
                nvl(NULL, 'Not Available') as warehosue_ADDRESS_LINE_2,
                nvl(NULL, 'Not Available') as warehosue_CITY,
                nvl(NULL, 'Not Available') as warehosue_PROVINCE,
                nvl(NULL, 'Not Available') as warehosue_POSTAL_CODE,
                nvl(NULL, 'Not Available') as warehosue_COUNTRY,
                nvl(NULL, 'Not Available') as warehosue_WAREHOUSE_TIME_ZONE,
                nvl(NULL, 'Not Available') as warehosue_WAREHOUSE_SDUK,
                nvl(NULL, 'Not Available') as warehosue_GLD_WAREHOUSE_MAPPED_KEY,
                ----- all columns from source geo location----
                nvl(OL.GEO_LOCATION_SDUK, 'Not Available') AS origin_GEO_LOCATION_SDUK,
                CAST(nvl(OL.LOCATION_ID, 0) as int) AS origin_LOCATION_ID,
                CAST(OL.LOCATION_CODE as string) AS origin_LOCATION_CODE,
                nvl(ci.CustomerName, 'Not Available') AS origin_LOCATION_NAME,
                nvl(OL.ADDRESS_LINE_1, 'Not Available') AS origin_ADDRESS_LINE_1,
                CAST(OL.ADDRESS_LINE_2 as string) AS origin_ADDRESS_LINE_2,
                nvl(OL.CITY, 'Not Available') AS origin_CITY,
                CAST(OL.PROVINCE as string) AS origin_PROVINCE,
                CAST(OL.POSTAL_CODE as string) AS origin_POSTAL_CODE,
                nvl(OL.COUNTRY, 'Not Available') AS origin_COUNTRY,
                nvl(OL.LOCATION_TYPE, 'Not Available') AS origin_LOCATION_TYPE,
                nvl(OL.LOCATION_TIME_ZONE, 'Not Available') AS origin_LOCATION_TIME_ZONE, 
                ----- all columns from destination geo location----
                nvl(DL.GEO_LOCATION_SDUK, 'Not Available') AS DESTINATION_GEO_LOCATION_SDUK,
                nvl(DL.LOCATION_ID, 0) AS DESTINATION_LOCATION_ID,
                CAST(DL.LOCATION_CODE as string) AS DESTINATION_LOCATION_CODE,
                nvl(DL.LOCATION_NAME, 'Not Available') AS DESTINATION_LOCATION_NAME,
                nvl(DL.ADDRESS_LINE_1, 'Not Available') AS DESTINATION_ADDRESS_LINE_1,
                CAST(DL.ADDRESS_LINE_2 as string) AS DESTINATION_ADDRESS_LINE_2,
                nvl(DL.CITY, 'Not Available') AS DESTINATION_CITY,
                CAST(DL.PROVINCE as string) AS DESTINATION_PROVINCE,
                CAST(DL.POSTAL_CODE as string) AS DESTINATION_POSTAL_CODE,
                nvl(DL.COUNTRY, 'Not Available') AS DESTINATION_COUNTRY,
                nvl(DL.LOCATION_TYPE, 'Not Available') AS DESTINATION_LOCATION_TYPE,
                nvl(DL.LOCATION_TIME_ZONE, 'Not Available') AS DESTINATION_LOCATION_TIME_ZONE,
                ----- all columns from carrier los ----
                nvl(los.CARRIER_LOS_SDUK, 'Not Available') AS CARRIER_CARRIER_LOS_SDUK,
                nvl(los.CARRIER_CODE, 'Not Available') AS CARRIER_CARRIER_CODE,
                nvl(los.CARRIER_NAME, 'Not Available') AS CARRIER_CARRIER_NAME,
                nvl(los.CARRIER_TYPE, 'Not Available') AS CARRIER_CARRIER_TYPE,
                nvl(los.LEVEL_OF_SERVICE_CODE, 'Not Available') AS CARRIER_LEVEL_OF_SERVICE_CODE,
                nvl(los.LEVEL_OF_SERVICE_DESC, 'Not Available') AS CARRIER_LEVEL_OF_SERVICE_DESC,
                CAST(los.WAREHOUSE_CODE as string) AS CARRIER_WAREHOUSE_CODE,
                CAST(los.CARRIER_NUMERIC_ID as string) AS CARRIER_CARRIER_NUMERIC_ID,
                CAST(los.EXT_CARRIER_CODE as string) AS CARRIER_EXT_CARRIER_CODE,
                CAST(los.CARRIER_GROUP as string) AS CARRIER_CARRIER_GROUP,
                CAST(nvl(los.GLD_CARRIER_MAPPED_KEY, '- 1') as string) AS CARRIER_GLD_CARRIER_MAPPED_KEY,
                CASE
                    WHEN DL.COUNTRY <> OL.COUNTRY THEN 1
                    ELSE 0
                END AS IS_INTERNATIONAL,
                tr.TRANSACTION_TYPE_ID,

                -- Added for TZ project --

                TRY_CAST (CONCAT(CAST(tr.ORDER_PLACED_DATE as string),' '
                          ,CASE WHEN ST_opd.STATE_TZ IS NOT NULL
                                THEN
                                    NVL2(dst_TTD_OPD.DST_START_DT,NVL(ST_opd.DST_OFFSET_STR,'+00:00'),NVL(ST_opd.NORMAL_OFFSET_STR,'+00:00'))
                                ELSE
                                    CASE WHEN CT_opd.CITY_NM IS NOT NULL
                                            THEN
                                              NVL2(dst_TTD_OPD.DST_START_DT,NVL(CT_opd.DST_OFFSET_STR,'+00:00'),NVL(CT_opd.NORMAL_OFFSET_STR,'+00:00'))
                                            ELSE
                                                CASE WHEN ZT_opd.postal_cd_tz IS NOT NULL
                                                        THEN
                                                            NVL2(dst_TTD_OPD.DST_START_DT,NVL(ZT_opd.DST_OFFSET_STR,'+00:00'),NVL(ZT_opd.NORMAL_OFFSET_STR,'+00:00')) 
                                                            ELSE
                                                        CASE WHEN ZT_opd_ci.postal_cd_tz IS NOT NULL  
                                                        then
                                                            NVL2(dst_TTD_OPD.DST_START_DT,NVL(ZT_opd_ci.DST_OFFSET_STR,'+00:00'),NVL(ZT_opd_ci.NORMAL_OFFSET_STR,'+00:00'))
                                                            ELSE 
                                                                NULL 
                                                               END 
                                                END
                                        END
                              END )as timestamp) AS UTC_ORDER_PLACED_DATE, -- T2.0 Timezone

                TRY_CAST (
                    CASE WHEN tr.ORDER_PLACED_DATE IS NOT NULL
                     THEN
                      CASE WHEN ST_opd.STATE_CD IS NOT NULL
                            THEN
                                NVL2(dst_TTD_OPD.DST_START_DT,NVL(ST_opd.DST_OFFSET,0),NVL(ST_opd.NORMAL_OFFSET,0))
                            ELSE
                                CASE WHEN CT_opd.CITY_NM IS NOT NULL
                                        THEN
                                          NVL2(dst_TTD_OPD.DST_START_DT,NVL(CT_opd.DST_OFFSET,0),NVL(CT_opd.NORMAL_OFFSET,0))
                                        ELSE
                                            CASE WHEN ZT_opd.postal_cd_tz IS NOT NULL
                                                    THEN
                                                        NVL2(dst_TTD_OPD.DST_START_DT,NVL(ZT_opd.DST_OFFSET,0),NVL(ZT_opd.NORMAL_OFFSET,0))
                                                    ELSE
                                                        CASE WHEN ZT_opd_ci.postal_cd_tz IS NOT NULL  
                                                        THEN
                                                            NVL2(dst_TTD_OPD.DST_START_DT,NVL(ZT_opd_ci.DST_OFFSET,0),NVL(ZT_opd_ci.NORMAL_OFFSET,0))
                                                            ELSE 
                                                                NULL 
                                                               END 
                                            END
                                    END
                        END
                        ELSE NULL END
                      as decimal(4,2)) AS TZ_OFFSET_ORDER_PLACED_DATE, --  T2.0 Timezone
                
                TRY_CAST (CONCAT(CAST(tr.ORDER_CANCELLED_DATE as string),' '
                          ,CASE WHEN ST_ocd.STATE_TZ IS NOT NULL
                                THEN
                                    NVL2(dst_TTD_OCD.DST_START_DT,NVL(ST_ocd.DST_OFFSET_STR,'+00:00'),NVL(ST_ocd.NORMAL_OFFSET_STR,'+00:00'))
                                ELSE
                                    CASE WHEN CT_ocd.CITY_NM IS NOT NULL
                                            THEN
                                              NVL2(dst_TTD_OCD.DST_START_DT,NVL(CT_ocd.DST_OFFSET_STR,'+00:00'),NVL(CT_ocd.NORMAL_OFFSET_STR,'+00:00'))
                                            ELSE
                                                CASE WHEN ZT_ocd.postal_cd_tz IS NOT NULL
                                                        THEN
                                                            NVL2(dst_TTD_OCD.DST_START_DT,NVL(ZT_ocd.DST_OFFSET_STR,'+00:00'),NVL(ZT_ocd.NORMAL_OFFSET_STR,'+00:00'))
                                                        ELSE
                                                            CASE WHEN ZT_opd_ci.postal_cd_tz IS NOT NULL  
                                                        then
                                                            NVL2(dst_TTD_OCD.DST_START_DT,NVL(ZT_opd_ci.DST_OFFSET_STR,'+00:00'),NVL(ZT_opd_ci.NORMAL_OFFSET_STR,'+00:00'))
                                                            ELSE 
                                                                NULL 
                                                               END 
                                                END
                                        END
                              END )as timestamp) AS UTC_ORDER_CANCELLED_DATE, --  T2.0 Timezone
                
                TRY_CAST (
                    CASE WHEN tr.ORDER_CANCELLED_DATE IS NOT NULL
                     THEN
                      CASE WHEN ST_ocd.STATE_CD IS NOT NULL
                            THEN
                                NVL2(dst_TTD_OCD.DST_START_DT,NVL(ST_ocd.DST_OFFSET,0),NVL(ST_ocd.NORMAL_OFFSET,0))
                            ELSE
                                CASE WHEN CT_ocd.CITY_NM IS NOT NULL
                                        THEN
                                          NVL2(dst_TTD_OCD.DST_START_DT,NVL(CT_ocd.DST_OFFSET,0),NVL(CT_ocd.NORMAL_OFFSET,0))
                                        ELSE
                                            CASE WHEN ZT_ocd.postal_cd_tz IS NOT NULL
                                                    THEN
                                                        NVL2(dst_TTD_OCD.DST_START_DT,NVL(ZT_ocd.DST_OFFSET,0),NVL(ZT_ocd.NORMAL_OFFSET,0))
                                                    ELSE
                                                        CASE WHEN ZT_opd_ci.postal_cd_tz IS NOT NULL  
                                                        THEN
                                                            NVL2(dst_TTD_OCD.DST_START_DT,NVL(ZT_opd_ci.DST_OFFSET,0),NVL(ZT_opd_ci.NORMAL_OFFSET,0))
                                                            ELSE 
                                                                NULL 
                                                               END 
                                            END
                                    END
                        END
                        ELSE NULL END
                      as decimal(4,2)) AS TZ_OFFSET_ORDER_CANCELLED_DATE,  --  T2.0 Timezone
                
                TRY_CAST (CONCAT(CAST(tr.ORDER_SHIPPED_DATE as string),' '
                          ,CASE WHEN ST_osd.STATE_TZ IS NOT NULL
                                THEN
                                    NVL2(dst_TTD_OSD.DST_START_DT,NVL(ST_osd.DST_OFFSET_STR,'+00:00'),NVL(ST_osd.NORMAL_OFFSET_STR,'+00:00'))
                                ELSE
                                    CASE WHEN CT_osd.CITY_NM IS NOT NULL
                                            THEN
                                              NVL2(dst_TTD_OSD.DST_START_DT,NVL(CT_osd.DST_OFFSET_STR,'+00:00'),NVL(CT_osd.NORMAL_OFFSET_STR,'+00:00'))
                                            ELSE
                                                CASE WHEN ZT_osd.postal_cd_tz IS NOT NULL
                                                        THEN
                                                            NVL2(dst_TTD_OSD.DST_START_DT,NVL(ZT_osd.DST_OFFSET_STR,'+00:00'),NVL(ZT_osd.NORMAL_OFFSET_STR,'+00:00'))
                                                        ELSE
                                                            CASE WHEN ZT_opd_ci.postal_cd_tz IS NOT NULL  
                                                        then
                                                            NVL2(dst_TTD_OSD.DST_START_DT,NVL(ZT_opd_ci.DST_OFFSET_STR,'+00:00'),NVL(ZT_opd_ci.NORMAL_OFFSET_STR,'+00:00'))
                                                            ELSE 
                                                                NULL 
                                                               END 
                                                END
                                        END
                              END )as timestamp) AS UTC_ORDER_SHIPPED_DATE,  -- T2.0 Timezone
                
                TRY_CAST (
                    CASE WHEN tr.ORDER_SHIPPED_DATE IS NOT NULL
                     THEN
                      CASE WHEN ST_osd.STATE_CD IS NOT NULL
                            THEN
                                NVL2(dst_TTD_OSD.DST_START_DT,NVL(ST_osd.DST_OFFSET,0),NVL(ST_osd.NORMAL_OFFSET,0))
                            ELSE
                                CASE WHEN CT_osd.CITY_NM IS NOT NULL
                                        THEN
                                          NVL2(dst_TTD_OSD.DST_START_DT,NVL(CT_osd.DST_OFFSET,0),NVL(CT_osd.NORMAL_OFFSET,0))
                                        ELSE
                                            CASE WHEN ZT_osd.postal_cd_tz IS NOT NULL
                                                    THEN
                                                        NVL2(dst_TTD_OSD.DST_START_DT,NVL(ZT_osd.DST_OFFSET,0),NVL(ZT_osd.NORMAL_OFFSET,0))
                                                    ELSE
                                                        CASE WHEN ZT_opd_ci.postal_cd_tz IS NOT NULL  
                                                        THEN
                                                            NVL2(dst_TTD_OSD.DST_START_DT,NVL(ZT_opd_ci.DST_OFFSET,0),NVL(ZT_opd_ci.NORMAL_OFFSET,0))
                                                            ELSE 
                                                                NULL 
                                                               END 
                                            END
                                    END
                        END
                        ELSE NULL END
                      as decimal(4,2)) AS TZ_OFFSET_ORDER_SHIPPED_DATE, -- T2.0 Timezone
                CAST(null as timestamp) AS UTC_REC_CREATED_DATE,  -- T2.0 Timezone
                CAST(null as timestamp) AS TZ_OFFSET_ORDER_REC_CREATED_DATE,  -- T2.0 Timezone
                CAST(null as timestamp) AS UTC_ORDER_LATEST_ACTIVITY_DATE,  -- T2.0 Timezone
                CAST(null as timestamp) AS TZ_OFFSET_ORDER_LATEST_ACTIVITY_DATE,  -- T2.0 Timezone
                CAST(null as timestamp) AS UTC_MODIFY_TSTAMP,  -- T2.0 Timezone
                CAST(null as timestamp) AS TZ_OFFSET_MODIFY_TSTAMP  -- T2.0 Timezone
                --T3.0 start
                ,TRY_CAST (
                      CASE WHEN ST_ORG.STATE_CD IS NOT NULL
                            THEN
                                NVL2(dst_TTD_ORG.DST_START_DT,NVL(ST_ORG.DST_OFFSET,0),NVL(ST_ORG.NORMAL_OFFSET,0))
                            ELSE
                                CASE WHEN CT_ORG.CITY_NM IS NOT NULL
                                        THEN
                                          NVL2(dst_TTD_ORG.DST_START_DT,NVL(CT_ORG.DST_OFFSET,0),NVL(CT_ORG.NORMAL_OFFSET,0))
                                        ELSE
                                            CASE WHEN ZT_ORG.postal_cd_tz IS NOT NULL
                                                    THEN
                                                        NVL2(dst_TTD_ORG.DST_START_DT,NVL(ZT_ORG.DST_OFFSET,0),NVL(ZT_ORG.NORMAL_OFFSET,0))
                                                    ELSE
                                                        NULL
                                            END
                                    END
                        END
                      as decimal(4,2)) AS TZ_OFFSET_ORIGIN 
                ,TRY_CAST (
                      CASE WHEN ST_DEST.STATE_CD IS NOT NULL
                            THEN
                                NVL2(dst_TTD_DEST.DST_START_DT,NVL(ST_DEST.DST_OFFSET,0),NVL(ST_DEST.NORMAL_OFFSET,0))
                            ELSE
                                CASE WHEN CT_DEST.CITY_NM IS NOT NULL
                                        THEN
                                          NVL2(dst_TTD_DEST.DST_START_DT,NVL(CT_DEST.DST_OFFSET,0),NVL(CT_DEST.NORMAL_OFFSET,0))
                                        ELSE
                                            CASE WHEN ZT_DEST.postal_cd_tz IS NOT NULL
                                                    THEN
                                                        NVL2(dst_TTD_DEST.DST_START_DT,NVL(ZT_DEST.DST_OFFSET,0),NVL(ZT_DEST.NORMAL_OFFSET,0))
                                                    ELSE
                                                        NULL
                                            END
                                    END
                        END
                      as decimal(4,2)) AS TZ_OFFSET_DESTINATION   
                --T3.0 End                
                 ,tr.TZ_ORDER_PLACED_COUNTRY_CD  -- #T3.1
                 ,tr.TZ_ORDER_PLACED_POSTAL_CD --- #T3.1
                 ,tr.TZ_ORDER_SHIPPED_COUNTRY_CD  -- #T3.1 
                 ,tr.TZ_ORDER_SHIPPED_POSTAL_CD  -- #T3.1 
                 ,tr.TZ_ORDER_CANCELLED_COUNTRY_CD -- #T3.1
                 ,tr.TZ_ORDER_CANCELLED_POSTAL_CD -- #T3.1
            from transaction_cte tr
            LEFT JOIN {dim_geo_location} OL ON OL.GEO_LOCATION_SDUK = tr.origin_location_sduk AND OL.SOURCE_SYSTEM_KEY = tr.SOURCE_SYSTEM_KEY
            LEFT JOIN {dim_geo_location} DL ON DL.GEO_LOCATION_SDUK = tr.destination_location_sduk AND DL.SOURCE_SYSTEM_KEY = tr.SOURCE_SYSTEM_KEY
            LEFT JOIN {dim_carrier_los} los ON tr.CARRIER_LOS_SDUK = los.CARRIER_LOS_SDUK AND tr.SOURCE_SYSTEM_KEY = los.SOURCE_SYSTEM_KEY
            LEFT JOIN {mailinnovations_customer_info} ci ON tr.cust_EXT_CUSTOMER_ACCOUNT_NUMBER = ci.CustomerID
            -- Added for TZ project --        
            LEFT JOIN {state_timezone} st_opd  -- T2.0 Timezone
                  ON st_opd.Country_CD = CASE WHEN NVL(tr.TZ_ORDER_PLACED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_PLACED_COUNTRY_CD END  -- T2.0
                  AND st_opd.STATE_CD = upper(tr.Scan_Event_State)  -- T2.0 Timezone 
            LEFT JOIN {city_timezone} ct_opd  -- T2.0 Timezone
                  ON ct_opd.CITY_NM = upper(tr.Scan_Event_City)  -- T2.0 Timezone
                  AND ct_opd.STATE_CD = upper(tr.Scan_Event_State)  -- T2.0 Timezone
                  AND ct_opd.COUNTRY_CD = CASE WHEN NVL(tr.TZ_ORDER_PLACED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_PLACED_COUNTRY_CD END -- T2.0
            LEFT JOIN {postal_code_timezone} zt_opd  -- T2.0 Timezone
                  ON zt_opd.POSTAL_CD = tr.TZ_ORDER_PLACED_POSTAL_CD  -- T2.0 Timezone
                  AND zt_opd.COUNTRY_CD = CASE WHEN NVL(tr.TZ_ORDER_PLACED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_PLACED_COUNTRY_CD END --T2.0 
            LEFT JOIN {postal_code_timezone} zt_opd_ci 
                  ON zt_opd_ci.POSTAL_CD=ci.PUZip 
                   AND zt_opd_ci.COUNTRY_CD = CASE WHEN NVL(tr.Scan_Event_Country,'') = '' THEN 'US' ELSE tr.Scan_Event_Country END      
            LEFT JOIN {day_light_saving_dates} dst_TTD_OPD  -- T2.0 Timezone
                  ON dst_TTD_OPD.COUNTRY_CD = CASE WHEN NVL(tr.TZ_ORDER_PLACED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_PLACED_COUNTRY_CD END  -- T2.0
                  AND dst_TTD_OPD.YEAR = YEAR(tr.ORDER_PLACED_DATE)  -- T2.0 Timezone
                  AND tr.ORDER_PLACED_DATE BETWEEN dst_TTD_OPD.DST_START_DT AND dst_TTD_OPD.DST_END_DT  -- T2.0 Timezone 

------------------------------------ ORDER CANCELLED DATE ---------------------------
            LEFT JOIN {state_timezone} st_ocd  -- T2.0 Timezone
                  ON st_ocd.Country_CD = CASE WHEN NVL(tr.TZ_ORDER_CANCELLED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_CANCELLED_COUNTRY_CD END  -- T2.0
                  AND st_ocd.STATE_CD = upper(tr.Scan_Event_State)  -- T2.0 Timezone 
            LEFT JOIN {city_timezone} ct_ocd  -- T2.0 Timezone
                  ON ct_ocd.CITY_NM = upper(tr.Scan_Event_City)  -- T2.0 Timezone
                  AND ct_ocd.STATE_CD = upper(tr.Scan_Event_State)  -- T2.0 Timezone
                  AND ct_ocd.COUNTRY_CD = CASE WHEN NVL(tr.TZ_ORDER_CANCELLED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_CANCELLED_COUNTRY_CD END -- T2.0
            LEFT JOIN {postal_code_timezone} zt_ocd  -- T2.0 Timezone
                  ON zt_ocd.POSTAL_CD = tr.TZ_ORDER_CANCELLED_POSTAL_CD  -- T2.0 Timezone
                  AND zt_ocd.COUNTRY_CD = CASE WHEN NVL(tr.TZ_ORDER_CANCELLED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_CANCELLED_COUNTRY_CD END --T2.0       
            LEFT JOIN {day_light_saving_dates} dst_TTD_OCD  -- T2.0 Timezone
                  ON dst_TTD_OCD.COUNTRY_CD = CASE WHEN NVL(tr.TZ_ORDER_CANCELLED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_CANCELLED_COUNTRY_CD END  -- T2.0
                  AND dst_TTD_OCD.YEAR = YEAR(tr.ORDER_CANCELLED_DATE)  -- T2.0 Timezone
                  AND tr.ORDER_CANCELLED_DATE BETWEEN dst_TTD_OCD.DST_START_DT AND dst_TTD_OCD.DST_END_DT  -- T2.0 Timezone 

------------------------------ ORDER SHIPPED DATE ------------------------------------------    
            LEFT JOIN {state_timezone} st_osd  -- T2.0 Timezone
                  ON st_osd.Country_CD = CASE WHEN NVL(tr.TZ_ORDER_SHIPPED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_SHIPPED_COUNTRY_CD END  -- T2.0
                  AND st_osd.STATE_CD = upper(tr.Scan_Event_State)  -- T2.0 Timezone 
            LEFT JOIN {city_timezone} ct_osd  -- T2.0 Timezone
                  ON ct_osd.CITY_NM = upper(tr.Scan_Event_City)  -- T2.0 Timezone
                  AND ct_osd.STATE_CD = upper(tr.Scan_Event_State)  -- T2.0 Timezone
                  AND ct_osd.COUNTRY_CD = CASE WHEN NVL(tr.TZ_ORDER_SHIPPED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_SHIPPED_COUNTRY_CD END -- T2.0
            LEFT JOIN {postal_code_timezone} zt_osd  -- T2.0 Timezone
                  ON zt_osd.POSTAL_CD = tr.TZ_ORDER_SHIPPED_POSTAL_CD  -- T2.0 Timezone
                  AND zt_osd.COUNTRY_CD = CASE WHEN NVL(tr.TZ_ORDER_SHIPPED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_SHIPPED_COUNTRY_CD END --T2.0         
            LEFT JOIN {day_light_saving_dates} dst_TTD_OSD  -- T2.0 Timezone
                  ON dst_TTD_OSD.COUNTRY_CD = CASE WHEN NVL(tr.TZ_ORDER_SHIPPED_COUNTRY_CD,'') = '' THEN 'US' ELSE tr.TZ_ORDER_SHIPPED_COUNTRY_CD END  -- T2.0
                  AND dst_TTD_OSD.YEAR = YEAR(tr.ORDER_SHIPPED_DATE)  -- T2.0 Timezone
                  AND tr.ORDER_SHIPPED_DATE BETWEEN dst_TTD_OSD.DST_START_DT AND dst_TTD_OSD.DST_END_DT  -- T2.0 Timezone
            --T3.0 start Addition of origin and dest timezone
            LEFT JOIN {state_timezone} st_org 
                  ON st_org.Country_CD = CASE WHEN NVL(tr.Scan_Event_Country,'') = '' THEN 'US' ELSE tr.Scan_Event_Country END
                  AND st_org.STATE_CD = upper(ol.PROVINCE)
            LEFT JOIN {city_timezone} ct_org
                  ON ct_org.CITY_NM = upper(ol.CITY)  
                  AND ct_org.STATE_CD = upper(ol.PROVINCE) 
                  AND ct_org.COUNTRY_CD = CASE WHEN NVL(tr.Scan_Event_Country,'') = '' THEN 'US' ELSE tr.Scan_Event_Country END
            LEFT JOIN {postal_code_timezone} zt_org
                  ON zt_org.POSTAL_CD = ol.POSTAL_CODE
                  AND zt_org.COUNTRY_CD = CASE WHEN NVL(tr.Scan_Event_Country,'') = '' THEN 'US' ELSE tr.Scan_Event_Country END 
            LEFT JOIN {day_light_saving_dates} dst_TTD_org
                  ON dst_TTD_org.COUNTRY_CD = CASE WHEN NVL(tr.Scan_Event_Country,'') = '' THEN 'US' ELSE tr.Scan_Event_Country END
                  AND dst_TTD_org.YEAR = YEAR(tr.ORDER_PLACED_DATE)
                  AND tr.ORDER_PLACED_DATE BETWEEN dst_TTD_org.DST_START_DT AND dst_TTD_org.DST_END_DT

            LEFT JOIN {state_timezone} st_dest 
                  ON st_dest.Country_CD = CASE WHEN NVL(tr.Scan_Event_Country,'') = '' THEN 'US' ELSE tr.Scan_Event_Country END
                  AND st_dest.STATE_CD = upper(dl.PROVINCE)
            LEFT JOIN {city_timezone} ct_dest
                  ON ct_dest.CITY_NM = upper(dl.CITY)  
                  AND ct_dest.STATE_CD = upper(dl.PROVINCE) 
                  AND ct_dest.COUNTRY_CD = CASE WHEN NVL(tr.Scan_Event_Country,'') = '' THEN 'US' ELSE tr.Scan_Event_Country END  
            LEFT JOIN {postal_code_timezone} zt_dest
                  ON zt_dest.POSTAL_CD = dl.POSTAL_CODE
                  AND zt_dest.COUNTRY_CD = CASE WHEN NVL(tr.Scan_Event_Country,'') = '' THEN 'US' ELSE tr.Scan_Event_Country END
            LEFT JOIN {day_light_saving_dates} dst_TTD_dest
                  ON dst_TTD_dest.COUNTRY_CD = CASE WHEN NVL(tr.Scan_Event_Country,'') = '' THEN 'US' ELSE tr.Scan_Event_Country END
                  AND dst_TTD_dest.YEAR = YEAR(tr.ORDER_PLACED_DATE)
                  AND tr.ORDER_PLACED_DATE BETWEEN dst_TTD_dest.DST_START_DT AND dst_TTD_dest.DST_END_DT
            --T3.0 end Addition of origin and dest timezone                 
        )
            select
                fc.*,
                tm.TransactionTypeName as ttm_TransactionTypeName,
                tm.MilestoneId as ttm_MilestoneId,
                tm.MilestoneName as ttm_MilestoneName,
                tm.MilestoneOrder as ttm_MilestoneOrder,
                tm.Is_Managed as ttm_Is_Managed,
                tm.Is_Inbound as ttm_Is_Inbound,
                tm.Is_International as ttm_Is_International,
                tm.SOURCE_SYSTEM_KEY as ttm_SOURCE_SYSTEM_KEY,
                tm.IS_FTZ as ttm_IS_FTZ
            from final_cte as fc
            left join {map_transactiontype_milestone} tm on tm.is_inbound = fc.is_inbound
                and tm.is_managed = fc.is_managed
                and tm.source_system_key = fc.source_system_key
                and tm.is_international = fc.is_international
                and tm.is_semi_orchestrated = 0   --T3.3
            where fc.source_system_key is not null
            and fc.RANK = 1
            and fc.ORDER_SDUK is not null
        """.format(**source_tables, hwm=hwm, days_back=days_back)
    logger.info("query : " + query)
    return query

# COMMAND ----------

def get_updated_tz_info(hwm):
  query = (""" 
    SELECT 
    t.SOURCE_SYSTEM_KEY,
    t.ORDER_SDUK,

    try_cast(CONCAT(CAST(t.ORDER_PLACED_DATE AS STRING), ' ',
        NVL2(dst_TTD_OPD.DST_START_DT,NVL(pct_opd.DST_OFFSET_STR,'+00:00'),NVL(pct_opd.NORMAL_OFFSET_STR,'+00:00'))) AS TIMESTAMP) AS UTC_ORDER_PLACED_DATE,
      try_cast(NVL2(dst_TTD_OPD.DST_START_DT,NVL(pct_opd.DST_OFFSET,0),NVL(pct_opd.NORMAL_OFFSET,0)) as decimal(4,2)) 
        TZ_OFFSET_ORDER_PLACED_DATE,

        try_cast(CONCAT(CAST(t.ORDER_SHIPPED_DATE AS STRING), ' ',
        NVL2(dst_TTD_OSD.DST_START_DT,NVL(pct_actdt.DST_OFFSET_STR,'+00:00'),NVL(pct_actdt.NORMAL_OFFSET_STR,'+00:00'))) AS TIMESTAMP) AS UTC_ORDER_SHIPPED_DATE,
      try_cast(NVL2(dst_TTD_OSD.DST_START_DT,NVL(pct_actdt.DST_OFFSET,0),NVL(pct_actdt.NORMAL_OFFSET,0)) as decimal(4,2)) 
        TZ_OFFSET_UTC_ORDER_SHIPPED_DATE,

        try_cast(CONCAT(CAST(t.ORDER_CANCELLED_DATE AS STRING), ' ',
        NVL2(dst_TTD_OCD.DST_START_DT,NVL(pct_epkdt.DST_OFFSET_STR,'+00:00'),NVL(pct_epkdt.NORMAL_OFFSET_STR,'+00:00'))) AS TIMESTAMP) AS UTC_ORDER_CANCELLED_DATE,
      try_cast(NVL2(dst_TTD_OCD.DST_START_DT,NVL(pct_epkdt.DST_OFFSET,0),NVL(pct_epkdt.NORMAL_OFFSET,0)) as decimal(4,2)) 
        TZ_OFFSET_ORDER_CANCELLED_DATE

      FROM {fact_order} t 
      JOIN {postal_code_timezone} pct_opd 
        ON pct_opd.POSTAL_CD = t.TZ_ORDER_PLACED_POSTAL_CD AND pct_opd.COUNTRY_CD = CASE WHEN NVL(t.TZ_ORDER_PLACED_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_ORDER_PLACED_COUNTRY_CD END 
        JOIN {postal_code_timezone} pct_actdt 
         ON pct_actdt.POSTAL_CD = t.TZ_ORDER_SHIPPED_POSTAL_CD AND pct_actdt.COUNTRY_CD = CASE WHEN NVL(t.TZ_ORDER_SHIPPED_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_ORDER_SHIPPED_COUNTRY_CD END
        JOIN {postal_code_timezone} pct_epkdt 
        ON pct_epkdt.POSTAL_CD = t.TZ_ORDER_CANCELLED_POSTAL_CD AND pct_epkdt.COUNTRY_CD = CASE WHEN NVL(t.TZ_ORDER_CANCELLED_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_ORDER_CANCELLED_COUNTRY_CD END 
      LEFT JOIN {day_light_saving_dates} dst_TTD_OCD  
                  ON dst_TTD_OCD.COUNTRY_CD = CASE WHEN NVL(t.TZ_ORDER_PLACED_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_ORDER_PLACED_COUNTRY_CD END   
                  AND dst_TTD_OCD.YEAR = YEAR(t.ORDER_CANCELLED_DATE)  
                  AND t.ORDER_CANCELLED_DATE BETWEEN dst_TTD_OCD.DST_START_DT AND dst_TTD_OCD.DST_END_DT  
            LEFT JOIN {day_light_saving_dates} dst_TTD_OPD  
                  ON dst_TTD_OPD.COUNTRY_CD = CASE WHEN NVL(t.TZ_ORDER_SHIPPED_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_ORDER_SHIPPED_COUNTRY_CD END 
                  AND dst_TTD_OPD.YEAR = YEAR(t.ORDER_PLACED_DATE)  
                  AND t.ORDER_PLACED_DATE BETWEEN dst_TTD_OPD.DST_START_DT AND dst_TTD_OPD.DST_END_DT  
            LEFT JOIN {day_light_saving_dates} dst_TTD_OSD  
                  ON dst_TTD_OSD.COUNTRY_CD = CASE WHEN NVL(t.TZ_ORDER_CANCELLED_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_ORDER_CANCELLED_COUNTRY_CD END
                  AND dst_TTD_OSD.YEAR = YEAR(t.ORDER_SHIPPED_DATE)  
                  AND t.ORDER_SHIPPED_DATE BETWEEN dst_TTD_OSD.DST_START_DT AND dst_TTD_OSD.DST_END_DT  
        WHERE 
        t.SOURCE_SYSTEM_KEY = 1030 AND 
        (t.ORDER_PLACED_DATE IS NOT NULL OR T.ORDER_SHIPPED_DATE IS NOT NULL OR t.ORDER_CANCELLED_DATE IS NOT NULL) AND 
        pct_opd.dl_insert_timestamp >= '{hwm}' and pct_opd.created_by = 'Google_API'
  """.format(**source_tables,hwm=hwm))
  logger.debug("query : " + query)
  return(query)

# COMMAND ----------

def perform_tz_reprocessing(target_table,primary_keys,partition_keys_value_string,pid,hwm,start_time,tz_query):
    # pct_source = 'MGATE_TZ'
    # pct_table_name = 'fact_transportation_exception'
    
    # logger.info('Performing TZ Re-processing...')

    # # Get HWM for Postal Code Lookup
    # logger.info('Getting HWM for Postal code lookup from SQL Server')
    # hwm_pct = get_hwm(pct_source, pct_table_name)
    # logger.info(f'hwm_pct: {hwm_pct}')

    hwm_pct = hwm

    # Check if any new postal code has been added to the lookup table
    logger.info('Checking for any new postal codes added to the lookup table')
    new_postal_cd_count_df = spark.sql(f"""select count(1) from sc360_uat.sc360_metadata.postal_code_timezone WHERE dl_insert_timestamp > '{hwm_pct}' and created_by = 'Google_API'""")
    # check_zip = new_postal_cd_count_df.first()
    new_postal_cd_count = new_postal_cd_count_df.head()[0]

    if new_postal_cd_count == 0:
        logger.info('No new postal codes added in the lookup')
    else:
        # Get Updated TZ Info for records to re-process
        logger.info('Getting source query')
        tz_sql = tz_query.format(hwm=hwm_pct)
        logger.info(tz_sql)
        tz_updates_df = spark.sql(tz_sql)

        num_of_records = tz_updates_df.count()
        logger.info(f'Count of records to re-process = {num_of_records}')
        # tz_updates_df.createOrReplaceTempView("tz_updates")  # this view is just for testing purpose
        if num_of_records == 0:
            logger.info('No new postal codes added in the lookup')
        else:
            # SCD1 dl_hash for tz_updates_df
            logger.debug('Generating hash')
            columns = tz_updates_df.schema.fieldNames()
            logger.debug('columns: {columns}'.format(columns=columns))
            hash_exclude_col = []
            logger.debug('hash_exclude_col: {hash_exclude_col}'.format(hash_exclude_col=hash_exclude_col))
            hash_col = subtract_list(columns, hash_exclude_col)
            logger.debug('hash_col: {hash_col}'.format(hash_col=hash_col))
            logger.debug('Adding hash')
            tz_updates_df = tz_updates_df.withColumn('dl_hash', sha1_concat(hash_col))

            # Adding Audit columns to tz_updates_df
            logger.debug('Adding audit columns')
            tz_updates_df = add_audit_columns(tz_updates_df, pid, datetime.now(), datetime.now())

            # Perform Merge for records to re-process to update TZ Info
            logger.info(f'Merging to delta table for TZ re-processing: {target_table}')
            mergeToPartitionedDelta(tz_updates_df, target_table, primary_keys, partition_keys_value_string)
            logger.info(f'Merging to delta table finished for TZ re-processing: {target_table}')
        # ## Setting HWM
        # logger.info('setting hwm')
        # res=set_hwm(pct_source,pct_table_name,start_time,pid)

    logger.info('TZ Re-processing completed.')



# COMMAND ----------

def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema = silver_db
    table_name = 'fact_order'
    target_table = f'{schema}.{table_name}'
    source = 'MAILINNOVATIONS' 
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'mailinnovationsfact_order' ####Notebook name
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
        part_key = ''
        ##################################################################################################
        

        logger.info('Getting source query')
        source_query = get_query(hwm,days_back,part_key)
               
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
        primary_keys = ['SOURCE_SYSTEM_KEY','ORDER_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1030 and '
        partition_keys_value_string = ''
        partition_keys_value_string = source_system_key_part + partition_keys_value_string
        logger.info(f'partition_key_string: {partition_keys_value_string}')
        ##################################################################################################

        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                
       
        ############################ SCD1 processing #####################################################
        logger.info(f'Merging to delta table : {target_table}')

        mergeToPartitionedDelta(src_df,target_table,primary_keys,partition_keys_value_string)
        
        logger.info(f'Merging to delta table finished: {target_table}')
        ##################################################################################################
                

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)

         ############################ NULL TIMEZONE processing #####################################################
        tz_query = get_updated_tz_info(hwm)
        perform_tz_reprocessing(target_table,primary_keys,source_system_key_part,pid,hwm,start_time,tz_query)
        ###########################################################################################################
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')

        #optimize
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1030')        
    
        
        
    except Exception as e:
        ## Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        audit(audit_result)

# COMMAND ----------

main()
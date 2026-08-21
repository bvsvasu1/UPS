# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>      
# MAGIC C1.0 (CW000003111@ups.com) Nihanth  - created fact_transportation notebook for mailinnovations silver load<br/>
# MAGIC <br> Sourav - V1.0 Null Zip code reprocessing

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


# COMMAND ----------

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select SA.CREATION_MONTH_KEY FROM {mailinnovations_shipment_activities} SA WHERE SA.DL_UPDATE_TIMESTAMP >= '{hwm}'
               UNION 
               select SD.CREATION_MONTH_KEY FROM {mailinnovations_shipment_details} SD WHERE SD.DL_UPDATE_TIMESTAMP >= '{hwm}'
               UNION 
               select NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM')) AS STRING),'1900-01') AS CREATION_MONTH_KEY FROM {mailinnovations_order_details} OD WHERE OD.DL_UPDATE_TIMESTAMP >= '{hwm}'
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm, days_back, part_key):
    logger.debug("hwm: " + str(hwm))
    query = """
    WITH CTE_ODS as 
        (
            SELECT
                DISTINCT SD.SOURCE_SYSTEM_KEY AS SOURCE_SYSTEM_KEY,
                CAST(SD.SHIPMENT_NUMBER AS STRING) AS UPS_ORDER_NUMBER,
                CAST(SD.SHIPMENT_NUMBER AS STRING) AS LOAD_ID,
                CAST(SD.SHIPMENT_NUMBER AS STRING) AS SHIPMENT_ORDER_NUMBER,
                CAST(NVL(OD.ORDER_PLACED_DATE,OD.ORDER_RECEIVED_DATE) as timestamp) AS ORDER_PLACED_DATE,
                CASE
                    WHEN SD.SCHEDULED_DELIVERY_DATE_TIME IS NULL then SD.EARLIEST_DELIVERY_DATE_TIME
                    else SD.SCHEDULED_DELIVERY_DATE_TIME
                END AS SCHEDULED_DELIVERY_DATE,
                CAST(SD.ACTUAL_SHIPMENT_DATE AS TIMESTAMP) AS ACTUAL_SHIPMENT_DATE,
                CAST(SD.ACTUAL_DELIVERY_DATE AS TIMESTAMP) AS ACTUAL_DELIVERY_DATE,
                CAST(SD.LOAD_EARLIEST_PICKUP_DATE AS TIMESTAMP) AS LOAD_EARLIEST_PICKUP_DATE,
                CAST(SD.PICKUP_DATE_TIME AS TIMESTAMP) AS LOAD_LATEST_PICKUP_DATE,
                CAST(SD.LATEST_DELIVERY_DATE_TIME AS TIMESTAMP) AS LOAD_LATEST_DELIVERY_DATE,
                CAST(SD.SHIPMENT_NUMBER AS STRING) AS TRANSPORTATION_SDUK,
                CAST(OD.CUSTOMER_ACCOUNT_NUMBER AS STRING) AS CLIENT_SDUK,
                SD.CARRIER_CODE AS CARRIER_CODE,
                SD.TRANSPORTATION_MODE AS CARRIER_MODE,
                --SD.TRANSPORTATION_MODE AS LEVEL_OF_SERVICE_CODE, 
                SD.CARRIER_SERVICE_CODE AS LEVEL_OF_SERVICE_CODE,
                CASE
                    WHEN SC1.TYPE = 'Shipper' THEN CAST(
                        CONCAT_WS(
                    ' | ',
                    nvl(sc1.SHIPMENT_NUMBER, ''),
                    nvl(SC1.name, ''),
                    nvl(SC1.type, ''),
                    nvl(SC1.POSTAL_CODE, '')
                        ) AS STRING
                    )
                END AS ORIGIN_LOCATION_SDUK,
                CASE
                    WHEN SC2.TYPE = 'Consignee' THEN CAST(
                        CONCAT_WS(
                    ' | ',
                    nvl(SC2.SHIPMENT_NUMBER, ''),
                    nvl(SC2.name, ''),
                    nvl(SC2.type, ''),
                    nvl(SC2.POSTAL_CODE, '')
                        ) AS STRING
                    )
                END AS DESTINATION_LOCATION_SDUK,
                NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM-dd')) AS STRING),'1900-01-01') AS CREATION_DATE_KEY,
                NVL(CAST(NVL(OD.ORDER_PLACED_DATE_KEY,date_format(OD.ORDER_RECEIVED_DATE,'yyyy-MM')) AS STRING),'1900-01') AS CREATION_MONTH_KEY,

                -- Added for TZ project --

                TRY_CAST (CONCAT(NVL(OD.ORDER_PLACED_DATE,OD.ORDER_RECEIVED_DATE) ,' '
                        ,CASE WHEN ST.STATE_CD IS NOT NULL
                                THEN
                                    NVL2(dst_TTD.DST_START_DT,NVL(ST.DST_OFFSET_STR,'+00:00'),NVL(ST.NORMAL_OFFSET_STR,'+00:00'))
                                ELSE
                                    CASE WHEN ct_LTDShipTo.CITY_NM IS NOT NULL
                                            THEN
                                              NVL2(dst_TTD.DST_START_DT,NVL(ct_LTDShipTo.DST_OFFSET_STR,'+00:00'),NVL(ct_LTDShipTo.NORMAL_OFFSET_STR,'+00:00'))
                                            ELSE
                                                CASE WHEN ZT.postal_cd_tz IS NOT NULL
                                                        THEN
                                                            NVL2(dst_TTD.DST_START_DT,NVL(ZT.DST_OFFSET_STR,'+00:00'),NVL(ZT.NORMAL_OFFSET_STR,'+00:00'))
                                                        ELSE
                                                            NULL
                                                END
                                        END
                            END) as timestamp) AS UTC_ORDER_PLACED_DATE,
                TRY_CAST (CASE WHEN NVL(OD.ORDER_PLACED_DATE,OD.ORDER_RECEIVED_DATE) IS NOT NULL
                     THEN          
                        CASE WHEN ST.STATE_CD IS NOT NULL
                            THEN
                                NVL2(dst_TTD.DST_START_DT,NVL(ST.DST_OFFSET,0),NVL(ST.NORMAL_OFFSET,0))
                            ELSE
                                CASE WHEN ct_LTDShipTo.CITY_NM IS NOT NULL
                                        THEN
                                          NVL2(dst_TTD.DST_START_DT,NVL(ct_LTDShipTo.DST_OFFSET,0),NVL(ct_LTDShipTo.NORMAL_OFFSET,0))
                                        ELSE
                                            CASE WHEN ZT.postal_cd_tz IS NOT NULL
                                                    THEN
                                                        NVL2(dst_TTD.DST_START_DT,NVL(ZT.DST_OFFSET,0),NVL(ZT.NORMAL_OFFSET,0))
                                                    ELSE
                                                        NULL
                                            END
                                    END
                        END
                     ELSE
                         NULL 
                END as decimal(4,2)) TZ_OFFSET_ORDER_PLACED_DATE,
                TRY_CAST (CONCAT(SD.ACTUAL_DELIVERY_DATE,' '
                        ,CASE WHEN st1.STATE_CD IS NOT NULL
                                THEN
                                    NVL2(dst_TTD3.DST_START_DT,NVL(st1.DST_OFFSET_STR,'+00:00'),NVL(st1.NORMAL_OFFSET_STR,'+00:00'))
                                ELSE
                                    CASE WHEN ct_LTDShipTo.CITY_NM IS NOT NULL
                                            THEN
                                              NVL2(dst_TTD3.DST_START_DT,NVL(ct_LTDShipTo.DST_OFFSET_STR,'+00:00'),NVL(ct_LTDShipTo.NORMAL_OFFSET_STR,'+00:00'))
                                            ELSE
                                                CASE WHEN ZT.postal_cd_tz IS NOT NULL
                                                        THEN
                                                            NVL2(dst_TTD3.DST_START_DT,NVL(zt1.DST_OFFSET_STR,'+00:00'),NVL(zt1.NORMAL_OFFSET_STR,'+00:00'))
                                                        ELSE
                                                            NULL
                                                END
                                        END
                            END) as timestamp) AS UTC_ACTUAL_DELIVERY_DATE,
                TRY_CAST (CASE WHEN SD.ACTUAL_DELIVERY_DATE IS NOT NULL or SD.ACTUAL_DELIVERY_DATE <> ''
                     THEN          
                        CASE WHEN st1.STATE_CD IS NOT NULL
                            THEN
                                NVL2(dst_TTD3.DST_START_DT,NVL(st1.DST_OFFSET,0),NVL(st1.NORMAL_OFFSET,0))
                            ELSE
                                CASE WHEN ct_LTDShipTo.CITY_NM IS NOT NULL
                                        THEN
                                          NVL2(dst_TTD3.DST_START_DT,NVL(ct_LTDShipTo.DST_OFFSET,0),NVL(ct_LTDShipTo.NORMAL_OFFSET,0))
                                        ELSE
                                            CASE WHEN ZT.postal_cd_tz IS NOT NULL
                                                    THEN
                                                        NVL2(dst_TTD3.DST_START_DT,NVL(zt1.DST_OFFSET,0),NVL(zt1.NORMAL_OFFSET,0))
                                                    ELSE
                                                        NULL
                                            END
                                    END
                        END
                     ELSE
                          NULL  
                END as decimal(4,2)) TZ_OFFSET_ACTUAL_DELIVERY_DATE, 
                TRY_CAST (CONCAT(SD.LOAD_EARLIEST_PICKUP_DATE,' '
                        ,CASE WHEN st1.STATE_CD IS NOT NULL
                                THEN
                                    NVL2(dst_TTD4.DST_START_DT,NVL(st1.DST_OFFSET_STR,'+00:00'),NVL(st1.NORMAL_OFFSET_STR,'+00:00'))
                                ELSE
                                    CASE WHEN ct_LTDShipTo.CITY_NM IS NOT NULL
                                            THEN
                                              NVL2(dst_TTD4.DST_START_DT,NVL(ct_LTDShipTo.DST_OFFSET_STR,'+00:00'),NVL(ct_LTDShipTo.NORMAL_OFFSET_STR,'+00:00'))
                                            ELSE
                                                CASE WHEN ZT.postal_cd_tz IS NOT NULL
                                                        THEN
                                                            NVL2(dst_TTD4.DST_START_DT,NVL(zt1.DST_OFFSET_STR,'+00:00'),NVL(zt1.NORMAL_OFFSET_STR,'+00:00'))
                                                        ELSE
                                                            NULL
                                                END
                                        END
                            END) as timestamp) AS UTC_LOAD_EARLIEST_PICKUP_DATE,
                TRY_CAST (CASE WHEN SD.LOAD_EARLIEST_PICKUP_DATE IS NOT NULL or SD.LOAD_EARLIEST_PICKUP_DATE <>''
                     THEN          
                        CASE WHEN st1.STATE_CD IS NOT NULL
                            THEN
                                NVL2(dst_TTD4.DST_START_DT,NVL(st1.DST_OFFSET,0),NVL(st1.NORMAL_OFFSET,0))
                            ELSE
                                CASE WHEN ct_LTDShipTo.CITY_NM IS NOT NULL
                                        THEN
                                          NVL2(dst_TTD4.DST_START_DT,NVL(ct_LTDShipTo.DST_OFFSET,0),NVL(ct_LTDShipTo.NORMAL_OFFSET,0))
                                        ELSE
                                            CASE WHEN zt1.postal_cd_tz IS NOT NULL
                                                    THEN
                                                        NVL2(dst_TTD4.DST_START_DT,NVL(zt1.DST_OFFSET,0),NVL(zt1.NORMAL_OFFSET,0))
                                                    ELSE
                                                        NULL
                                            END
                                    END
                        END
                     ELSE
                        NULL  
                END as decimal(4,2)) TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE,
                -- V1.0 starts
                CAST(NVL(OD.TZ_ORDER_PLACED_COUNTRY_CD,OD.TZ_ORDER_RECEIVED_COUNTRY_CD) as string) AS TZ_ORDER_PLACED_COUNTRY_CD, 
                CAST(NVL(OD.TZ_ORDER_PLACED_POSTAL_CD,OD.TZ_ORDER_RECEIVED_POSTAL_CD) as string) AS TZ_ORDER_PLACED_POSTAL_CD, 
                SD.TZ_ACTUAL_DELIVERY_COUNTRY_CD,
                SD.TZ_ACTUAL_DELIVERY_POSTAL_CD,
                SD.TZ_EARLIEST_PICKUP_COUNTRY_CD,
                SD.TZ_EARLIEST_PICKUP_POSTAL_CD
                --V1.0 end
                FROM {mailinnovations_shipment_details} AS SD
            LEFT JOIN {mailinnovations_order_details} AS OD ON OD.ORDER_DETAILS_SDUK = SD.ORDER_DETAILS_SDUK
            LEFT JOIN 
            (
                SELECT
                    SHIPMENT_NUMBER,
                    NAME,
                    TYPE,
                    POSTAL_CODE
                FROM {mailinnovations_shipment_contacts}
                WHERE TYPE = 'Shipper'
            ) SC1 ON SC1.SHIPMENT_NUMBER = SD.SHIPMENT_NUMBER
            LEFT JOIN 
            (
                SELECT
                    SHIPMENT_NUMBER,
                    NAME,
                    TYPE,
                    POSTAL_CODE
                FROM {mailinnovations_shipment_contacts}
                WHERE TYPE = 'Consignee'
            ) SC2 ON SC2.SHIPMENT_NUMBER = SD.SHIPMENT_NUMBER
            -- Added for TZ project --  
            
             
            LEFT JOIN  {state_timezone}  ST  
            ON ST.Country_CD = CASE WHEN NVL(OD.Scan_Event_Country,'') = '' THEN 'US' ELSE OD.Scan_Event_Country END
            AND ST.State_CD = upper(OD.Scan_Event_State)

            
            LEFT JOIN {postal_code_timezone} ZT                
                ON zt.POSTAL_CD = OD.Scan_Event_ZIP              
                AND zt.COUNTRY_CD = CASE WHEN NVL(OD.Scan_Event_Country,'') = '' THEN 'US' ELSE OD.Scan_Event_Country END

            
            LEFT JOIN  {state_timezone}  st1  
                ON ST1.Country_CD = CASE WHEN NVL(SD.Scan_Event_Country,'') = '' THEN 'US' ELSE SD.Scan_Event_Country END
                AND ST1.State_CD = upper(SD.Scan_Event_State)

            
            LEFT JOIN {postal_code_timezone} zt1                
                ON zt1.POSTAL_CD = SD.Scan_Event_ZIP
                AND zt1.COUNTRY_CD = CASE WHEN NVL(SD.Scan_Event_Country,'') = '' THEN 'US' ELSE SD.Scan_Event_Country END

            LEFT JOIN {city_timezone} ct_LTDShipTo
            ON ct_LTDShipTo.CITY_NM = upper(SD.Scan_Event_City)
              AND ct_LTDShipTo.STATE_CD = upper(SD.Scan_Event_State)
              AND ct_LTDShipTo.COUNTRY_CD = CASE WHEN NVL(SD.Scan_Event_Country,'') = '' THEN 'US' ELSE SD.Scan_Event_Country END
              
            LEFT JOIN {day_light_saving_dates} dst_TTD
                ON dst_TTD.COUNTRY_CD = CASE WHEN NVL(OD.Scan_Event_Country,'') = '' THEN 'US' ELSE OD.Scan_Event_Country END
                AND dst_TTD.YEAR = YEAR(OD.ORDER_PLACED_DATE)
                AND OD.ORDER_PLACED_DATE BETWEEN dst_TTD.DST_START_DT AND dst_TTD.DST_END_DT

            LEFT JOIN {day_light_saving_dates} dst_TTD3
                ON dst_TTD3.COUNTRY_CD = CASE WHEN NVL(SD.Scan_Event_Country,'') = '' THEN 'US' ELSE SD.Scan_Event_Country END
                AND dst_TTD3.YEAR = YEAR(SD.ACTUAL_DELIVERY_DATE)
                AND SD.ACTUAL_DELIVERY_DATE BETWEEN dst_TTD3.DST_START_DT AND dst_TTD3.DST_END_DT 

            LEFT JOIN {day_light_saving_dates} dst_TTD4
                ON dst_TTD4.COUNTRY_CD = CASE WHEN NVL(SD.Scan_Event_Country,'') = '' THEN 'US' ELSE SD.Scan_Event_Country END
                AND dst_TTD4.YEAR = YEAR(SD.LOAD_EARLIEST_PICKUP_DATE)
                AND SD.LOAD_EARLIEST_PICKUP_DATE BETWEEN dst_TTD4.DST_START_DT AND dst_TTD4.DST_END_DT 

            WHERE OD.CUSTOMER_ACCOUNT_NUMBER IS NOT NULL
            AND SD.SHIPMENT_NUMBER IS NOT NULL
            AND SD.DL_UPDATE_TIMESTAMP >= '{hwm}'
        )
            select
                t1.SOURCE_SYSTEM_KEY AS SOURCE_SYSTEM_KEY,
                t1.UPS_ORDER_NUMBER AS UPS_ORDER_NUMBER,
                OL.LOCATION_NAME AS ORIGIN_COMPANY,
                t1.TRANSPORTATION_SDUK AS TRANSPORTATION_SDUK,
                t1.CLIENT_SDUK AS CLIENT_SDUK,
                t1.ORIGIN_LOCATION_SDUK AS ORIGIN_LOCATION_SDUK,
                t1.DESTINATION_LOCATION_SDUK AS DESTINATION_LOCATION_SDUK,
                DL.LOCATION_NAME AS DESTINATION_CONTACT,
                t1.CARRIER_CODE AS CARRIER_CODE,
                t1.ORDER_PLACED_DATE AS ORDER_PLACED_DATE,
                t1.ACTUAL_SHIPMENT_DATE AS ACTUAL_SHIPMENT_DATE,
                t1.LOAD_EARLIEST_PICKUP_DATE AS LOAD_EARLIEST_PICKUP_DATE,
                t1.LOAD_LATEST_PICKUP_DATE AS LOAD_LATEST_PICKUP_DATE,
                t1.LOAD_LATEST_DELIVERY_DATE AS LOAD_LATEST_DELIVERY_DATE,
                try_cast(t1.SCHEDULED_DELIVERY_DATE AS timestamp) AS SCHEDULED_DELIVERY_DATE,
                try_cast(t1.SCHEDULED_DELIVERY_DATE AS timestamp) AS ORIGINAL_SCHEDULED_DELIVERY_DATE,
                CAST('TRANS_ONLY' as string) AS TRANS_ONLY_FLAG,
                t1.ACTUAL_DELIVERY_DATE AS ACTUAL_DELIVERY_DATE,
                t1.LEVEL_OF_SERVICE_CODE AS LEVEL_OF_SERVICE_CODE,
                t1.LOAD_ID AS LOAD_ID,
                t1.CARRIER_MODE AS CARRIER_MODE,
                t1.SHIPMENT_ORDER_NUMBER AS SHIPMENT_ORDER_NUMBER,
                try_cast(t1.CREATION_DATE_KEY AS DATE) AS CREATION_DATE_KEY,
                t1.CREATION_MONTH_KEY AS CREATION_MONTH_KEY,
                CAST(0 as int) as is_deleted,
                CAST(NULL as string) AS SOURCE_ORDER_TYPE,
                CAST(NULL as string) AS SOURCE_ORDER_SUB_TYPE,
                CAST(NULL as string) AS DESTINATION_COMPANY,
                CAST(NULL as string) AS ORIGIN_TIME_ZONE,
                CAST(NULL as string) AS DESTINATION_TIME_ZONE,
                CAST(NULL as string) AS SOURCE_ORDER_STATE,
                CAST(NULL as string) AS SOURCE_ORDER_STATUS,
                CAST(NULL as string) AS ORDER_CANCELLED_FLAG,
                CAST(NULL as timestamp) AS ORDER_REC_CREATED_DATE,
                CAST(NULL as timestamp) AS UTC_ORDER_REC_CREATED_DATE, 
                CAST(NULL as timestamp) AS LOFST_REC_CREATED_DATE,
                --CAST(NULL as string) AS UTC_ORDER_PLACED_DATE, --Taken out for TZ project
                CAST(NULL as string) AS UTC_ORDER_PLACED_MONTH_PART_KEY,
                CAST(NULL as timestamp) AS LOFST_ORDER_PLACED_DATE,
                CAST(NULL as timestamp) AS ORDER_CANCELLED_DATE,
                CAST(NULL as timestamp) AS UTC_ORDER_CANCELLED_DATE,
                CAST(NULL as timestamp) AS LOFST_ORDER_CANCELLED_DATE,
                CAST(NULL as string) AS ORDER_REC_CREATED_DATE_KEY,
                CAST(NULL as integer) AS ORDER_REC_CREATED_TIME_KEY,
                CAST(NULL as string) AS ORDER_PLACED_DATE_KEY,
                CAST(NULL as integer) AS ORDER_PLACED_TIME_KEY,
                CAST(NULL as string) AS ORDER_CANCELLED_DATE_KEY,
                CAST(NULL as integer) AS ORDER_CANCELLED_TIME_KEY,
                CAST(NULL as integer) AS ORDER_COUNT,
                CAST(NULL as string) AS WAREHOUSE_SDUK,
                CAST(NULL as string) AS SERVICE_SDUK,
                CAST(NULL as string) AS PICKUP_CARRIER_LOS_SDUK,
                CAST(NULL as string) AS DROPOFF_CARRIER_LOS_SDUK,
                CAST(NULL as timestamp) AS ORDER_SHIPPED_DATE,
                CAST(NULL as timestamp) AS UTC_ORDER_SHIPPED_DATE,
                CAST(NULL as timestamp) AS LOFST_ORDER_SHIPPED_DATE,
                CAST(NULL as string) AS AUTHORIZER_NAME,
                CAST(NULL as string) AS COLD_CHAIN_INDICATOR,
                CAST(NULL as string) AS DELIVERY_INSTRUCTIONS,
                CAST(NULL as string) AS PROOF_OF_DELIVERY_NAME,
                CAST(NULL as timestamp) AS SCHEDULED_SHIPMENT_DATE,
                CAST(NULL as timestamp) AS UTC_SCHEDULED_SHIPMENT_DATE,
                CAST(NULL as timestamp) AS LOFST_SCHEDULED_SHIPMENT_DATE,
                CAST(NULL as string) AS SCHEDULED_SHIPMENT_DATE_KEY,
                CAST(NULL as integer) AS SCHEDULED_SHIPMENT_TIME_KEY,
                --CAST(NULL as string) AS UTC_ACTUAL_DELIVERY_DATE, --Taken out for TZ project
                CAST(NULL as timestamp) AS LOFST_ACTUAL_DELIVERY_DATE,
                CAST(NULL as string) AS TRANSPORT_MILESTONE_3,
                CAST(NULL as timestamp) AS TRANSPORT_MILESTONEDATE_3,
                CAST(NULL as timestamp) AS UTC_TRANSPORT_MILESTONEDATE_3,
                CAST(NULL as timestamp) AS LOFST_TRANSPORT_MILESTONEDATE_3,
                --CAST(NULL as string) AS UTC_ORIGINAL_SCHEDULED_DELIVERY_DATE, --Taken out for TZ project
                CAST(NULL as timestamp) AS LOFST_ORIGINAL_SCHEDULED_DELIVERY_DATE,
                CAST(NULL as string) AS UPS_WMS_SOURCE_SYSTEM_KEY,
                CAST(NULL as string) AS UPS_WMS_ORDER_NUMBER,
                CAST(NULL as string) AS SHIPMENT_NOTES,
                CAST(NULL as string) AS GFF_SHIPMENT_NUMBER,
                CAST(NULL as string) AS GFF_SHIPMENT_INSTANCE_NUMBER,
                CAST(NULL as string) AS EQUIPMENT_TYPE,
                --CAST(NULL as string) AS UTC_ACTUAL_SHIPMENT_DATE, --Taken out for TZ project
                CAST(NULL as timestamp) AS LOFST_ACTUAL_SHIPMENT_DATE,
                CAST(NULL as string) AS ACTUAL_SHIPMENT_DATE_KEY,
                CAST(NULL as integer) AS ACTUAL_SHIPMENT_TIME_KEY,
                CAST(NULL as string) AS TRANSPORT_MILESTONE_1,
                CAST(NULL as timestamp) AS TRANSPORT_MILESTONEDATE_1,
                CAST(NULL as timestamp) AS UTC_TRANSPORT_MILESTONEDATE_1,
                CAST(NULL as timestamp) AS LOFST_TRANSPORT_MILESTONEDATE_1,
                CAST(NULL as string) AS TRANSPORT_MILESTONE_2,
                CAST(NULL as timestamp) AS TRANSPORT_MILESTONEDATE_2,
                CAST(NULL as timestamp) AS UTC_TRANSPORT_MILESTONEDATE_2,
                CAST(NULL as timestamp) AS LOFST_TRANSPORT_MILESTONEDATE_2,
                --CAST(NULL as string) AS UTC_SCHEDULED_DELIVERY_DATE, --Taken out for TZ project
                CAST(NULL as timestamp) AS LOFST_SCHEDULED_DELIVERY_DATE, 
                -- Added for TZ project --                      
                try_cast(t1.UTC_ORDER_PLACED_DATE as timestamp) AS UTC_ORDER_PLACED_DATE,
                try_cast(t1.TZ_OFFSET_ORDER_PLACED_DATE as decimal(4,2)) AS TZ_OFFSET_ORDER_PLACED_DATE, 
                try_cast(t1.UTC_ACTUAL_DELIVERY_DATE as timestamp) AS UTC_ACTUAL_DELIVERY_DATE,
                try_cast(t1.TZ_OFFSET_ACTUAL_DELIVERY_DATE as decimal(4,2)) AS TZ_OFFSET_ACTUAL_DELIVERY_DATE, 
                try_cast(t1.UTC_LOAD_EARLIEST_PICKUP_DATE as timestamp) AS UTC_LOAD_EARLIEST_PICKUP_DATE,
                try_cast(t1.TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE as decimal(4,2)) AS TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE,
                t1.TZ_ORDER_PLACED_COUNTRY_CD AS TZ_SHIP_FROM_COUNTRY_CD,   -- V1.0
                t1.TZ_ORDER_PLACED_POSTAL_CD AS TZ_SHIP_FROM_POSTAL_CD, -- V1.0
                t1.TZ_ACTUAL_DELIVERY_COUNTRY_CD AS TZ_SHIP_TO_COUNTRY_CD, -- V1.0
                t1.TZ_ACTUAL_DELIVERY_POSTAL_CD AS TZ_SHIP_TO_POSTAL_CD, -- V1.0
                t1.TZ_EARLIEST_PICKUP_COUNTRY_CD, -- V1.0
                t1.TZ_EARLIEST_PICKUP_POSTAL_CD -- V1.0
            from CTE_ODS as t1
            LEFT JOIN {dim_geo_location} OL ON OL.GEO_LOCATION_SDUK = t1.ORIGIN_LOCATION_SDUK AND ol.source_system_key = 1030
            LEFT JOIN {dim_geo_location} DL ON DL.GEO_LOCATION_SDUK = t1.DESTINATION_LOCATION_SDUK AND dl.source_system_key = 1030
            """.format(**source_tables, hwm=hwm)
    logger.info("query : " + query)
    return query

# COMMAND ----------

def get_updated_tz_info(hwm):
  query = (""" 
    SELECT 
    t.SOURCE_SYSTEM_KEY,
    t.TRANSPORTATION_SDUK,

    try_cast(CONCAT(CAST(t.ORDER_PLACED_DATE AS STRING), ' ',
        NVL2(dst_TTD.DST_START_DT,NVL(pct_opd.DST_OFFSET_STR,'+00:00'),NVL(pct_opd.NORMAL_OFFSET_STR,'+00:00'))) AS TIMESTAMP) AS UTC_ORDER_PLACED_DATE,
      try_cast(NVL2(dst_TTD.DST_START_DT,NVL(pct_opd.DST_OFFSET,0),NVL(pct_opd.NORMAL_OFFSET,0)) as decimal(4,2)) 
        TZ_OFFSET_ORDER_PLACED_DATE,

        try_cast(CONCAT(CAST(t.ACTUAL_DELIVERY_DATE AS STRING), ' ',
        NVL2(dst_TTD3.DST_START_DT,NVL(pct_actdt.DST_OFFSET_STR,'+00:00'),NVL(pct_actdt.NORMAL_OFFSET_STR,'+00:00'))) AS TIMESTAMP) AS UTC_ACTUAL_DELIVERY_DATE,
      try_cast(NVL2(dst_TTD3.DST_START_DT,NVL(pct_actdt.DST_OFFSET,0),NVL(pct_actdt.NORMAL_OFFSET,0)) as decimal(4,2)) 
        TZ_OFFSET_ACTUAL_DELIVERY_DATE,

        try_cast(CONCAT(CAST(t.LOAD_EARLIEST_PICKUP_DATE AS STRING), ' ',
        NVL2(dst_TTD4.DST_START_DT,NVL(pct_epkdt.DST_OFFSET_STR,'+00:00'),NVL(pct_epkdt.NORMAL_OFFSET_STR,'+00:00'))) AS TIMESTAMP) AS UTC_LOAD_EARLIEST_PICKUP_DATE,
      try_cast(NVL2(dst_TTD4.DST_START_DT,NVL(pct_epkdt.DST_OFFSET,0),NVL(pct_epkdt.NORMAL_OFFSET,0)) as decimal(4,2))
        TZ_OFFSET_LOAD_EARLIEST_PICKUP_DATE

      FROM {fact_transportation} t 
      JOIN {postal_code_timezone} pct_opd 
        ON pct_opd.POSTAL_CD = t.TZ_SHIP_FROM_POSTAL_CD 
        AND pct_opd.COUNTRY_CD = CASE WHEN NVL(t.TZ_SHIP_FROM_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_SHIP_FROM_COUNTRY_CD END 
        JOIN {postal_code_timezone} pct_actdt 
         ON pct_actdt.POSTAL_CD = t.TZ_SHIP_TO_POSTAL_CD 
         AND pct_actdt.COUNTRY_CD = CASE WHEN NVL(t.TZ_SHIP_TO_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_SHIP_TO_COUNTRY_CD END 
        JOIN {postal_code_timezone} pct_epkdt 
        ON pct_epkdt.POSTAL_CD = t.TZ_EARLIEST_PICKUP_POSTAL_CD 
        AND pct_epkdt.COUNTRY_CD = CASE WHEN NVL(t.TZ_EARLIEST_PICKUP_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_EARLIEST_PICKUP_COUNTRY_CD END 
      LEFT JOIN {day_light_saving_dates} dst_TTD
                ON dst_TTD.COUNTRY_CD = CASE WHEN NVL(t.TZ_SHIP_FROM_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_SHIP_FROM_COUNTRY_CD END
                AND dst_TTD.YEAR = YEAR(t.ORDER_PLACED_DATE)
                AND t.ORDER_PLACED_DATE BETWEEN dst_TTD.DST_START_DT AND dst_TTD.DST_END_DT

            LEFT JOIN {day_light_saving_dates} dst_TTD3
                ON dst_TTD3.COUNTRY_CD = CASE WHEN NVL(t.TZ_SHIP_TO_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_SHIP_TO_COUNTRY_CD END
                AND dst_TTD3.YEAR = YEAR(t.ACTUAL_DELIVERY_DATE)
                AND t.ACTUAL_DELIVERY_DATE BETWEEN dst_TTD3.DST_START_DT AND dst_TTD3.DST_END_DT 

            LEFT JOIN {day_light_saving_dates} dst_TTD4
                ON dst_TTD4.COUNTRY_CD = CASE WHEN NVL(t.TZ_EARLIEST_PICKUP_COUNTRY_CD,'') = '' THEN 'US' ELSE t.TZ_EARLIEST_PICKUP_COUNTRY_CD END
                AND dst_TTD4.YEAR = YEAR(t.LOAD_EARLIEST_PICKUP_DATE)
                AND t.LOAD_EARLIEST_PICKUP_DATE BETWEEN dst_TTD4.DST_START_DT AND dst_TTD4.DST_END_DT 
        WHERE 
        t.SOURCE_SYSTEM_KEY = 1030 AND 
        (t.ORDER_PLACED_DATE IS NOT NULL OR t.ACTUAL_DELIVERY_DATE IS NOT NULL OR t.LOAD_EARLIEST_PICKUP_DATE IS NOT NULL) AND 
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
    new_postal_cd_count_df = spark.sql("""select count(1) from {postal_code_timezone} WHERE dl_insert_timestamp > '{hwm_pct}' and created_by = 'Google_API'""".format(**source_tables,hwm_pct=hwm_pct))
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

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema = silver_db
    table_name = 'fact_transportation'
    target_table = f'{schema}.{table_name}'
    source = 'MAILINNOVATIONS'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'mailinnovations_fact_transportation' ####Notebook name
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
        
        # SCD1 primary keys
        primary_keys = ['SOURCE_SYSTEM_KEY','TRANSPORTATION_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1030 and '
        partition_keys_value_string = '' #New partition created for smallpack with blank value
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
                
        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)

        ############################ NULL TIMEZONE processing #####################################################
        tz_query = get_updated_tz_info(hwm)
        perform_tz_reprocessing(target_table,primary_keys,source_system_key_part,pid,hwm,start_time,tz_query)
        ###########################################################################################################
       
        ### Audit success
        audit_result['status'] = 'success'
        logger.info('Process finished successfully.')
        
        #optimize
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1030')
        


    except Exception as e:
        ### Audit failure
        audit_result['status'] = 'failed'
        audit_result['ERROR_MESSAGE'] = str(e)
        raise
    finally:
        audit_result['end_time'] = datetime.now(tz=timezone(time_zone)).strftime("%Y-%m-%d %H:%M:%S")
        logger.info("audit_result: {audit_result}".format(audit_result=audit_result))
        #audit(audit_result)

# COMMAND ----------

main()

# COMMAND ----------


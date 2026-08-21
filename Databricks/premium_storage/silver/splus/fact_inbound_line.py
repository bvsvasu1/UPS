# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC <b>v0.1  Prashant Gupta gd000012780</b>  
# MAGIC <b>v0.2  Ankan Mukherjee CW000001750 -- Changed logic to filter out RECEIVE transactions</b>  
# MAGIC <b>c1.0 Venkata Ramayanam -- Changed logic to populate the correct data for the inbound reference fields</b>  
# MAGIC <b>PS-0.3 Nikhil Dhand --- Added account id filter</b>
# MAGIC </br>c1.1 added offset value cw000001913
# MAGIC </br>c1.2 Updated the localization logic for the columns INBND_LINE_CREATION_DATE,IL_FIRST_RCVD_DATE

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

dbutils.widgets.text("silver_fact_inbound_line_override_hwm", "","")
dbutils.widgets.get("silver_fact_inbound_line_override_hwm")
override_hwm = getArgument("silver_fact_inbound_line_override_hwm").strip()
logger.debug("silver_fact_inbound_line_override_hwm: " + override_hwm)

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

# DBTITLE 1,Identify Partitions
def get_query_part(hwm,days_back):
    logger.debug("hwm: " + str(hwm))
    query =("""select distinct
                  C.CREATION_MONTH_KEY
                FROM
                  {splus_po_rcv_shipment_lines} C
                WHERE
                  C.dl_update_timestamp >= '{hwm}'
              union
              select distinct
                  rl.CREATION_MONTH_KEY
                FROM
                  {splus_po_rcv_shipment_lines} rl
                  JOIN {splus_po_rcv_transactions} rt ON rl.SHIPMENT_HEADER_ID = rt.SHIPMENT_HEADER_ID
                          AND rl.SHIPMENT_LINE_ID = rt.SHIPMENT_LINE_ID
                WHERE
                  rl.dl_update_timestamp >= '{hwm}'
              union
              select distinct
                  C.CREATION_MONTH_KEY
                FROM
                  {splus_spldat_spl_internal_asn_intrans} C
                WHERE
                  C.dl_update_timestamp >= '{hwm}'
 """.format(**source_tables,hwm=hwm,days_back=days_back))
    logger.debug("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,cond):
    logger.debug("hwm: " + str(hwm))
    query =("""
--ASN
WITH INBOUND_LINE
AS (
	SELECT 1002 SOURCE_SYSTEM_KEY
		,RH.SHIPMENT_HEADER_ID SOURCE_INBOUND_HEADER_NUMBER
		,RL.SHIPMENT_LINE_ID SOURCE_INBOUND_LINE_NUMBER
        ,COALESCE(CAST(RH.SHIPMENT_NUM AS STRING), CAST(L.INT_ASN_NBR AS STRING)) AS ASN_HEADER_NUMBER
		,RL.LINE_NUM ASN_LINE_NUMBER
		,RL.PO_HEADER_ID PO_HEADER_NUMBER
		,RL.PO_LINE_ID PO_LINE_NUMBER
		,RH.RECEIPT_NUM RCPT_HEADER_NUMBER
		,CAST(NULL AS STRING) RCPT_LINE_NUMBER
		,RH.ASN_TYPE SOURCE_INBOUND_HEADER_TYPE
		,ASN_STATUS SOURCE_INBOUND_HEADER_STATUS
		,SHIPMENT_LINE_STATUS_CODE SOURCE_INBOUND_LINE_STATUS
		,RH.FREIGHT_CARRIER_CODE INBND_CARRIER_NAME
		,from_utc_timestamp(RH.CREATION_DATE, MTZ.MAPPED_TIME_ZONE_NM) INBND_HDR_CREATION_DATE
		,RH.CREATION_DATE UTC_INBND_HDR_CREATION_DATE
		,RH.CREATION_DATE LOFST_INBND_HDR_CREATION_DATE
		,cast((timestampdiff(minute,RH.CREATION_DATE,from_utc_timestamp(RH.CREATION_DATE, MTZ.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_INBND_HDR_CREATION_DATE --c1.1
		,from_utc_timestamp(RL.CREATION_DATE, CASE WHEN MTZ.MAPPED_TIME_ZONE_NM is null THEN 'UTC' ELSE MTZ.MAPPED_TIME_ZONE_NM END) INBND_LINE_CREATION_DATE --c1.2
		,RL.CREATION_DATE UTC_INBND_LINE_CREATION_DATE
		,RL.CREATION_DATE LOFST_INBND_LINE_CREATION_DATE
		,cast((timestampdiff(minute,RL.CREATION_DATE,from_utc_timestamp(RL.CREATION_DATE, CASE WHEN MTZ.MAPPED_TIME_ZONE_NM is null THEN 'UTC' ELSE MTZ.MAPPED_TIME_ZONE_NM END))/60) as decimal(4,2)) AS TZ_OFFSET_INBND_LINE_CREATION_DATE	--c1.1  --c1.2
		,from_utc_timestamp(RH.SHIPPED_DATE, MTZ.MAPPED_TIME_ZONE_NM) INBND_HDR_SHIPPED_DATE
		,RH.SHIPPED_DATE UTC_INBND_HDR_SHIPPED_DATE
		,RH.SHIPPED_DATE LOFST_INBND_HDR_SHIPPED_DATE
		,cast((timestampdiff(minute,RH.SHIPPED_DATE,from_utc_timestamp(RH.SHIPPED_DATE, MTZ.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_INBND_HDR_SHIPPED_DATE	--c1.1
		,RL.QUANTITY_SHIPPED INBND_LINE_SHIPPED_QTY
		,RL.QUANTITY_RECEIVED INBND_LINE_RECEIVED_QTY
		,CASE
                  WHEN RH.SHIPMENT_NUM IS NULL AND L.ASN_LINE_ID IS NOT NULL AND L.INT_ASN_NBR IS NOT NULL THEN concat_ws(' || ', L.ASN_LINE_ID, L.INT_ASN_NBR)
                  WHEN RH.SHIPMENT_NUM IS NULL AND L.ASN_LINE_ID IS NULL AND L.INT_ASN_NBR IS NULL THEN RL.SHIPMENT_LINE_ID
                  ELSE RL.SHIPMENT_LINE_ID
                 END INBOUND_LINE_SDUK
		,ITM.SEGMENT2 CLIENT_SDUK
		,CAST(IFNULL(CASE 
					WHEN RH.SHIPMENT_NUM IS NOT NULL
						THEN CAST(CASE 
									WHEN CHARINDEX('-', RL.TO_SUBINVENTORY) = 0
										THEN RL.TO_SUBINVENTORY
									ELSE LEFT(RL.TO_SUBINVENTORY, CHARINDEX('-', RL.TO_SUBINVENTORY) - 1)
									END AS STRING)
					ELSE CASE 
							WHEN CHARINDEX('-', MT.SUBINVENTORY_CODE) = 0
								THEN MT.SUBINVENTORY_CODE
							ELSE LEFT(MT.SUBINVENTORY_CODE, CHARINDEX('-', MT.SUBINVENTORY_CODE) - 1)
							END
					END, CASE 
					WHEN CHARINDEX('-', L.SHIPPED_TO_WHSE) = 0
						THEN L.SHIPPED_TO_WHSE
					ELSE LEFT(L.SHIPPED_TO_WHSE, CHARINDEX('-', L.SHIPPED_TO_WHSE) - 1)
					END) AS STRING) AS WAREHOUSE_SDUK
		,RL.ITEM_ID ITEM_SDUK		
        ,NVL(MUT.ATTRIBUTE1,  MTL.ATTRIBUTE1) AS SOURCE_INBOUND_LINE_REFERENCE_1        --c1.0
		,NVL(MUT.ATTRIBUTE2,  MTL.ATTRIBUTE2) AS SOURCE_INBOUND_LINE_REFERENCE_2        --c1.0
		,NVL(MUT.ATTRIBUTE3,  MTL.ATTRIBUTE3) AS SOURCE_INBOUND_LINE_REFERENCE_3        --c1.0
		,NVL(MUT.ATTRIBUTE4,  MTL.ATTRIBUTE4) AS SOURCE_INBOUND_LINE_REFERENCE_4        --c1.0
		,NVL(MUT.ATTRIBUTE5,  MTL.ATTRIBUTE5) AS SOURCE_INBOUND_LINE_REFERENCE_5        --c1.0
        ,NVL(MUT.ATTRIBUTE10, MTL.ATTRIBUTE10) AS SOURCE_INBOUND_LINE_REFERENCE_10      --c1.0
		,NVL(MUT.ATTRIBUTE11, MTL.ATTRIBUTE11) AS SOURCE_INBOUND_LINE_REFERENCE_11      --c1.0
		,NVL(MUT.ATTRIBUTE6,  MTL.ATTRIBUTE6) AS  SOURCE_INBOUND_LINE_REFERENCE_6       --c1.0
		,NVL(MUT.ATTRIBUTE7,  MTL.ATTRIBUTE7) AS  SOURCE_INBOUND_LINE_REFERENCE_7       --c1.0
		,NVL(MUT.ATTRIBUTE8,  MTL.ATTRIBUTE8) AS SOURCE_INBOUND_LINE_REFERENCE_8        --c1.0
		,NVL(MUT.ATTRIBUTE9,  MTL.ATTRIBUTE9) AS SOURCE_INBOUND_LINE_REFERENCE_9        --c1.0		
		,NVL(MUT.ATTRIBUTE12, MTL.ATTRIBUTE12) AS  SOURCE_INBOUND_LINE_REFERENCE_12     --c1.0
		,NVL(MUT.ATTRIBUTE13, MTL.ATTRIBUTE13) AS  SOURCE_INBOUND_LINE_REFERENCE_13     --c1.0
		,NVL(MUT.ATTRIBUTE14, MTL.ATTRIBUTE14) AS  SOURCE_INBOUND_LINE_REFERENCE_14     --c1.0
		,NVL(MUT.ATTRIBUTE15, MTL.C_ATTRIBUTE15) AS  SOURCE_INBOUND_LINE_REFERENCE_15   --c1.0        
        ,MIN(CASE 
				WHEN RT.TRANSACTION_TYPE = 'RECEIVE'
					THEN from_utc_timestamp(RT.TRANSACTION_DATE, CASE 
					WHEN MTZ.MAPPED_TIME_ZONE_NM is null
						THEN 'UTC'
					ELSE MTZ.MAPPED_TIME_ZONE_NM END)
				ELSE NULL
				END) OVER (
        PARTITION BY RL.SHIPMENT_LINE_ID
        ORDER BY
          RL.dl_update_timestamp desc
      	) IL_FIRST_RCVD_DATE --c1.2
		,MIN(CASE 
				WHEN RT.TRANSACTION_TYPE = 'RECEIVE'
					THEN RT.TRANSACTION_DATE
				ELSE NULL
				END) OVER (
        PARTITION BY RL.SHIPMENT_LINE_ID
        ORDER BY
          RL.dl_update_timestamp desc
      ) UTC_IL_FIRST_RCVD_DATE
		,MIN(CASE 
				WHEN RT.TRANSACTION_TYPE = 'RECEIVE'
					THEN RT.TRANSACTION_DATE
				ELSE NULL
				END) OVER (
        PARTITION BY RL.SHIPMENT_LINE_ID
        ORDER BY
          RL.dl_update_timestamp desc
      ) LOFST_IL_FIRST_RCVD_DATE
	  ,cast((timestampdiff(minute,MIN(CASE 
				WHEN RT.TRANSACTION_TYPE = 'RECEIVE'
					THEN RT.TRANSACTION_DATE
				ELSE NULL
				END) OVER (
        PARTITION BY RL.SHIPMENT_LINE_ID
        ORDER BY
          RL.dl_update_timestamp desc
        ),MIN(CASE 
				WHEN RT.TRANSACTION_TYPE = 'RECEIVE'
					THEN from_utc_timestamp(RT.TRANSACTION_DATE, CASE 
					WHEN MTZ.MAPPED_TIME_ZONE_NM is null
						THEN 'UTC'
					ELSE MTZ.MAPPED_TIME_ZONE_NM END)
				ELSE NULL
				END) OVER (
        PARTITION BY RL.SHIPMENT_LINE_ID
        ORDER BY
          RL.dl_update_timestamp desc
       ))/60) as decimal(4,2)) AS TZ_OFFSET_IL_FIRST_RCVD_DATE	--c1.1 --c1.2
		,MAX(CASE 
				WHEN RT.TRANSACTION_TYPE = 'DELIVER'
					THEN from_utc_timestamp(RT.TRANSACTION_DATE, MTZ.MAPPED_TIME_ZONE_NM)
				ELSE NULL
				END) OVER (
        PARTITION BY RL.SHIPMENT_LINE_ID
        ORDER BY
          RL.dl_update_timestamp desc
      ) IL_LAST_PUTAWAY_DATE
		,MAX(CASE 
				WHEN RT.TRANSACTION_TYPE = 'DELIVER'
					THEN RT.TRANSACTION_DATE
				ELSE NULL
				END) OVER (
        PARTITION BY RL.SHIPMENT_LINE_ID
        ORDER BY
          RL.dl_update_timestamp desc
      ) UTC_IL_LAST_PUTAWAY_DATE
		,MAX(CASE 
				WHEN RT.TRANSACTION_TYPE = 'DELIVER'
					THEN RT.TRANSACTION_DATE
				ELSE NULL
				END) OVER (
        PARTITION BY RL.SHIPMENT_LINE_ID
        ORDER BY
          RL.dl_update_timestamp desc
      ) LOFST_IL_LAST_PUTAWAY_DATE
	  ,cast((timestampdiff(minute,MAX(CASE 
				WHEN RT.TRANSACTION_TYPE = 'DELIVER'
					THEN RT.TRANSACTION_DATE
				ELSE NULL
				END) OVER (
        PARTITION BY RL.SHIPMENT_LINE_ID
        ORDER BY
          RL.dl_update_timestamp desc
      ),MAX(CASE 
				WHEN RT.TRANSACTION_TYPE = 'DELIVER'
					THEN from_utc_timestamp(RT.TRANSACTION_DATE, MTZ.MAPPED_TIME_ZONE_NM)
				ELSE NULL
				END) OVER (
        PARTITION BY RL.SHIPMENT_LINE_ID
        ORDER BY
          RL.dl_update_timestamp desc
      ))/60) as decimal(4,2)) AS TZ_OFFSET_IL_LAST_PUTAWAY_DATE	--c1.1
		,RL.CREATION_DATE_KEY
        ,RL.CREATION_MONTH_KEY
        ,ROW_NUMBER() OVER (
        PARTITION BY CASE
                  WHEN RH.SHIPMENT_NUM IS NULL AND L.ASN_LINE_ID IS NOT NULL AND L.INT_ASN_NBR IS NOT NULL THEN concat_ws(' || ', L.ASN_LINE_ID, L.INT_ASN_NBR)
                  WHEN RH.SHIPMENT_NUM IS NULL AND L.ASN_LINE_ID IS NULL AND L.INT_ASN_NBR IS NULL THEN RL.SHIPMENT_LINE_ID
                  ELSE RL.SHIPMENT_LINE_ID
                 END
        ORDER BY
        CASE WHEN UPPER(RT.TRANSACTION_TYPE) ='DELIVER' THEN 1 ELSE 0 END DESC, --v0.2
          RL.dl_update_timestamp desc
      ) ROW_NUM
      ,greatest(RH.is_deleted,RL.is_deleted) as is_deleted
      ,RL.dl_update_timestamp
      ,CASE WHEN UPPER(RT.TRANSACTION_TYPE) ='DELIVER' THEN 1 ELSE 0 END TRANS_FLAG --v0.2
	FROM {splus_po_rcv_shipment_headers} RH
	INNER JOIN {splus_po_rcv_shipment_lines} RL ON (RH.SHIPMENT_HEADER_ID = RL.SHIPMENT_HEADER_ID)
	--LEFT JOIN {splus_splrep_po_headers_all} SPH ON RL.PO_HEADER_ID = SPH.PO_HEADER_ID
	LEFT JOIN {splus_spldat_spl_internal_asn_intrans} L ON L.RECEIPT_NBR = RH.RECEIPT_NUM
		AND COALESce(L.LAST_UPDATE_DATE, L.CREATION_DATE) > CURRENT_DATE - 360
		AND UPPER(L.ASN_STATUS_CODE) IN ('FULLY RECEIVED') -- CHANGE LOG
	LEFT JOIN {splus_apps_hr_locations} WHSE ON (
			IFNULL(RL.TO_SUBINVENTORY, CASE 
					WHEN CHARINDEX('-', L.SHIPPED_TO_WHSE) = 0
						THEN L.SHIPPED_TO_WHSE
					ELSE LEFT(L.SHIPPED_TO_WHSE, CHARINDEX('-', L.SHIPPED_TO_WHSE) - 1)
					END) = WHSE.LOCATION_CODE
			) -- changes done to replace false location code
	LEFT OUTER JOIN {splus_nj_enterprise_warehouse} W ON (
			WHSE.LOCATION_CODE = W.WAREHOUSE_CD
			AND W.ACCOUNT_ID IS NULL
			AND W.CONTACT_ID IS NOT NULL
			)
	LEFT OUTER JOIN {splus_nj_enterprise_contact} C ON (W.CONTACT_ID = C.CONTACT_ID)
	LEFT JOIN {map_time_zone} MTZ ON (C.TIME_ZONE_NM = MTZ.TIME_ZONE_NM)
	LEFT OUTER JOIN {splus_inv_mtl_system_items_b} ITM ON RL.ITEM_ID = ITM.INVENTORY_ITEM_ID
		AND ITM.ORGANIZATION_ID = 543
	LEFT JOIN (
		SELECT MAX(TRANSACTION_ID) AS TRANSACTION_ID
			,SHIPMENT_LINE_ID
			,TRANSACTION_TYPE
            ,TRANSACTION_DATE
		FROM {splus_po_rcv_transactions}
		GROUP BY SHIPMENT_LINE_ID
			,TRANSACTION_TYPE
            ,TRANSACTION_DATE
		) RT ON RL.SHIPMENT_LINE_ID = RT.SHIPMENT_LINE_ID
	LEFT JOIN {splus_inv_mtl_material_transactions} MT ON RT.TRANSACTION_ID = MT.RCV_TRANSACTION_ID
    LEFT JOIN {splus_inv_mtl_unit_transactions} MUT  ON MT.TRANSACTION_ID = MUT.TRANSACTION_ID            --c1.0
	LEFT JOIN {splus_inv_mtl_transaction_lot_numbers} MTL  ON MT.TRANSACTION_ID = MTL.TRANSACTION_ID      --c1.0
	--WHERE RT.TRANSACTION_TYPE = 'DELIVER'
    WHERE RT.TRANSACTION_TYPE in ('DELIVER','RECEIVE')
		AND RL.{part_key} RL.dl_update_timestamp > '{hwm}'
	
	UNION ALL
	
	--INT ASN
	SELECT 1002 AS SOURCE_SYSTEM_KEY
		,L.ORACLE_ORDER_NBR AS SOURCE_INBOUND_HEADER_NUMBER
		,L.ASN_LINE_ID AS SOURCE_INBOUND_LINE_NUMBER
		,L.INT_ASN_NBR AS ASN_HEADER_NUMBER
		,L.PICKING_LINE_ID AS ASN_LINE_NUMBER
		,CAST(NULL AS STRING) AS PO_HEADER_NUMBER
		,CAST(NULL AS STRING) AS PO_LINE_NUMBER
		,L.RECEIPT_NBR AS RCPT_HEADER_NUMBER
		,CAST(NULL AS STRING) AS RCPT_LINE_NUMBER
		,CAST(NULL AS STRING) AS SOURCE_INBOUND_HEADER_TYPE
		,CAST(NULL AS STRING) AS SOURCE_INBOUND_HEADER_STATUS
		,L.ASN_STATUS_CODE AS SOURCE_INBOUND_LINE_STATUS
		,L.CARRIER AS INBND_CARRIER_NAME
		,L.CREATION_DATE AS INBND_HDR_CREATION_DATE
		,from_utc_timestamp(from_utc_timestamp(L.CREATION_DATE, 'US/Eastern'), 'UTC') UTC_INBND_HDR_CREATION_DATE
		,from_utc_timestamp(L.CREATION_DATE, 'US/Eastern') LOFST_INBND_HDR_CREATION_DATE
		,cast((timestampdiff(minute,L.CREATION_DATE,from_utc_timestamp(from_utc_timestamp(L.CREATION_DATE, 'US/Eastern'), 'UTC'))/60) as decimal(4,2)) AS TZ_OFFSET_INBND_HDR_CREATION_DATE	--c1.1
		,L.CREATION_DATE AS INBND_LINE_CREATION_DATE
		,from_utc_timestamp(from_utc_timestamp(L.CREATION_DATE, 'US/Eastern'), 'UTC') UTC_INBND_LINE_CREATION_DATE
		,from_utc_timestamp(L.CREATION_DATE, 'US/Eastern') LOFST_INBND_LINE_CREATION_DATE
		,cast((timestampdiff(minute,L.CREATION_DATE,from_utc_timestamp(from_utc_timestamp(L.CREATION_DATE, 'US/Eastern'), 'UTC'))/60) as decimal(4,2)) AS TZ_OFFSET_INBND_LINE_CREATION_DATE	--c1.1
		,L.SHIPPED_DATE AS INBND_HDR_SHIPPED_DATE
		,from_utc_timestamp(from_utc_timestamp(L.SHIPPED_DATE, 'US/Eastern'), 'UTC') UTC_INBND_HDR_SHIPPED_DATE
		,from_utc_timestamp(L.SHIPPED_DATE, 'US/Eastern') LOFST_INBND_HDR_SHIPPED_DATE
		,cast((timestampdiff(minute,L.SHIPPED_DATE,from_utc_timestamp(from_utc_timestamp(L.SHIPPED_DATE, 'US/Eastern'), 'UTC'))/60) as decimal(4,2)) AS TZ_OFFSET_INBND_HDR_SHIPPED_DATE	--c1.1
		,SHIPPED_QTY INBND_LINE_SHIPPED_QTY
		,RECEIVED_QTY INBND_LINE_RECEIVED_QTY
		,concat_ws(' || ', L.ASN_LINE_ID, L.INT_ASN_NBR) INBOUND_LINE_SDUK
		,L.ACCT_NBR CLIENT_SDUK
		,CASE 
			WHEN CHARINDEX('-', L.SHIPPED_TO_WHSE) = 0
				THEN L.SHIPPED_TO_WHSE
			ELSE LEFT(L.SHIPPED_TO_WHSE, CHARINDEX('-', L.SHIPPED_TO_WHSE) - 1)
			END AS WAREHOUSE_SDUK
		,L.INVENTORY_ITEM_ID ITEM_SDUK
		,L.PART_REF1 SOURCE_INBOUND_LINE_REFERENCE_1
		,L.PART_REF2 SOURCE_INBOUND_LINE_REFERENCE_2
		,L.PART_REF3 SOURCE_INBOUND_LINE_REFERENCE_3
		,L.PART_REF4 SOURCE_INBOUND_LINE_REFERENCE_4
		,L.PART_REF5 SOURCE_INBOUND_LINE_REFERENCE_5
		,L.PART_REF10 SOURCE_INBOUND_LINE_REFERENCE_10    --c1.0
		,L.PART_REF11 SOURCE_INBOUND_LINE_REFERENCE_11    --c1.0
		,L.PART_REF6 SOURCE_INBOUND_LINE_REFERENCE_6      --c1.0
		,L.PART_REF7 SOURCE_INBOUND_LINE_REFERENCE_7      --c1.0
		,L.PART_REF8 SOURCE_INBOUND_LINE_REFERENCE_8      --c1.0
		,L.PART_REF9 SOURCE_INBOUND_LINE_REFERENCE_9      --c1.0
		,L.PART_REF12 SOURCE_INBOUND_LINE_REFERENCE_12
		,L.PART_REF13 SOURCE_INBOUND_LINE_REFERENCE_13
		,L.PART_REF14 SOURCE_INBOUND_LINE_REFERENCE_14
		,L.PART_REF15 SOURCE_INBOUND_LINE_REFERENCE_15
        ,null as IL_FIRST_RCVD_DATE
        ,null as UTC_IL_FIRST_RCVD_DATE
        ,null as LOFST_IL_FIRST_RCVD_DATE
		,null as TZ_OFFSET_IL_FIRST_RCVD_DATE	--c1.1
        ,null as IL_LAST_PUTAWAY_DATE
        ,null as UTC_IL_LAST_PUTAWAY_DATE
        ,null as LOFST_IL_LAST_PUTAWAY_DATE
		,null as TZ_OFFSET_IL_LAST_PUTAWAY_DATE    --c1.1
		,L.CREATION_DATE_KEY
        ,L.CREATION_MONTH_KEY
        ,row_number() over(partition by L.ASN_LINE_ID order by coalesce(L.SHIPPED_DATE,L.CREATION_DATE) desc) ROW_NUM
        ,L.is_deleted as is_deleted
        ,L.dl_update_timestamp
        ,1  AS TRANS_FLAG --v0.2
	FROM {splus_spldat_spl_internal_asn_intrans} L
	WHERE 
    --L.ASN_STATUS_CODE IN (
	--		'EXPECTED'
	--		,'INTRANSIT'
	--		)
	--	AND 
        L.{part_key} L.dl_update_timestamp > '{hwm}'
        qualify !ARRAY_contains(collect_set(UPPER(ASN_STATUS_CODE)) over(partition by int_asn_nbr order by int_asn_nbr ),'FULLY RECEIVED')
	)
 --   ,INBOUND_LINE as (
 --   SELECT ROW_NUMBER() OVER(PARTITION BY INBOUND_LINE_SDUK ORDER BY PRIORITY ASC) RN,* FROM INBOUND_LINE_stg QUALIFY RN = 1
 --   )
	
SELECT DISTINCT IL.SOURCE_SYSTEM_KEY
	,IL.SOURCE_INBOUND_HEADER_NUMBER
	,IL.SOURCE_INBOUND_LINE_NUMBER
	,IL.ASN_HEADER_NUMBER
	,IL.ASN_LINE_NUMBER
	,IL.PO_HEADER_NUMBER
	,IL.PO_LINE_NUMBER
	,IL.RCPT_HEADER_NUMBER
	,IL.RCPT_LINE_NUMBER
	,IL.SOURCE_INBOUND_HEADER_TYPE
	,IL.SOURCE_INBOUND_HEADER_STATUS
	,IL.SOURCE_INBOUND_LINE_STATUS
	,IL.INBND_CARRIER_NAME
	,IL.INBND_HDR_CREATION_DATE
	,IL.UTC_INBND_HDR_CREATION_DATE
	,IL.LOFST_INBND_HDR_CREATION_DATE
	,IL.TZ_OFFSET_INBND_HDR_CREATION_DATE	--c1.1
	,IL.INBND_LINE_CREATION_DATE
	,IL.UTC_INBND_LINE_CREATION_DATE
	,IL.LOFST_INBND_LINE_CREATION_DATE
	,IL.TZ_OFFSET_INBND_LINE_CREATION_DATE	--c1.1
	,IL.INBND_HDR_SHIPPED_DATE
	,IL.UTC_INBND_HDR_SHIPPED_DATE
	,IL.LOFST_INBND_HDR_SHIPPED_DATE
	,IL.TZ_OFFSET_INBND_HDR_SHIPPED_DATE	--c1.1
	,IL.INBND_LINE_SHIPPED_QTY
	,IL.INBND_LINE_RECEIVED_QTY
	,IL.INBOUND_LINE_SDUK
	,IL.CLIENT_SDUK
	,IL.WAREHOUSE_SDUK
	,IL.ITEM_SDUK
	,IL.SOURCE_INBOUND_LINE_REFERENCE_1
	,IL.SOURCE_INBOUND_LINE_REFERENCE_2
	,IL.SOURCE_INBOUND_LINE_REFERENCE_3
	,IL.SOURCE_INBOUND_LINE_REFERENCE_4
	,IL.SOURCE_INBOUND_LINE_REFERENCE_5
	,IL.SOURCE_INBOUND_LINE_REFERENCE_10
	,IL.SOURCE_INBOUND_LINE_REFERENCE_11
	,IL.SOURCE_INBOUND_LINE_REFERENCE_6
	,IL.SOURCE_INBOUND_LINE_REFERENCE_7
	,IL.SOURCE_INBOUND_LINE_REFERENCE_8
	,IL.SOURCE_INBOUND_LINE_REFERENCE_9
	,IL.SOURCE_INBOUND_LINE_REFERENCE_12
	,IL.SOURCE_INBOUND_LINE_REFERENCE_13
	,IL.SOURCE_INBOUND_LINE_REFERENCE_14
	,IL.SOURCE_INBOUND_LINE_REFERENCE_15
	,IL.IL_FIRST_RCVD_DATE
	,IL.UTC_IL_FIRST_RCVD_DATE
	,IL.LOFST_IL_FIRST_RCVD_DATE
	,IL.TZ_OFFSET_IL_FIRST_RCVD_DATE	--c1.1
	,IL.IL_LAST_PUTAWAY_DATE
	,IL.UTC_IL_LAST_PUTAWAY_DATE
	,IL.LOFST_IL_LAST_PUTAWAY_DATE
	,IL.TZ_OFFSET_IL_LAST_PUTAWAY_DATE	--c1.1
	,NVL(IL.CLIENT_SDUK, - 1) CLIENT_KEY
	,NVL(IL.ITEM_SDUK, - 1) ITEM_KEY
	,NVL(IL.WAREHOUSE_SDUK, - 1) WAREHOUSE_KEY
	,IL.CREATION_DATE_KEY
    ,IL.CREATION_MONTH_KEY
    ,IL.is_deleted
FROM inbound_line IL
WHERE IL.TRANS_FLAG = 1 AND IL.INBOUND_LINE_SDUK IS NOT NULL AND IL.ROW_NUM = 1 AND {cond} -- v0.2 PS-0.3

        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,cond=cond))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_inbound_line'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_inbound_line'  ####Notebook name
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
        
        cond = '1=1' if Account_id == '' else '''IL.CLIENT_SDUK in (select CUSTOMER_ACCOUNT_SDUK from {dim_customer} ACC where nvl(ACC.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') in {Account_id})'''.format(**source_tables,Account_id = Account_id) #PS-0.3
        source_query = get_query(hwm,days_back,part_key,cond) #PS-0.3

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
        primary_keys = ['SOURCE_SYSTEM_KEY','INBOUND_LINE_SDUK']
        logger.debug('primary_keys: {primary_keys}'.format(primary_keys=primary_keys))
                
        ## Partition information
        source_system_key_part = 't.SOURCE_SYSTEM_KEY = 1002 and '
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
       
        ## Audit success
        audit_result['status'] = 'success'
                      
        logger.info('Process finished successfully.')
        #optimize
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002')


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
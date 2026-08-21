# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC v0.1  Nikhil Dhand
# MAGIC <br>v0.2 UPSGLD-27804 : Made changes to populate max 20 LPN's
# MAGIC <br>c0.1 UPSGLD-33339 : Changes for LPN not available 
# MAGIC <br>PS-0.3 Nikhil Dhand Added account id filter</br>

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

# DBTITLE 1,CREATE INBOUND VIEW
def create_inbound_view(hwm,days_back,part_key):
    
    query="""CREATE OR REPLACE TEMP VIEW INBOUND
    as
    --- c0.1 ----
    with cte_inb as
    (
    select rl.shipment_header_id from {splus_po_rcv_shipment_lines} RL where RL.dl_update_timestamp >= '{hwm}'
    group by rl.shipment_header_id
    )
    ,cte_inb_line as
    (select rl.shipment_header_id,rl.to_subinventory,rl.item_id,rl.po_header_id,rl.shipment_line_id,rl.is_deleted from {splus_po_rcv_shipment_lines} RL 
    inner join cte_inb c on rl.shipment_header_id = c.shipment_header_id
    group by  rl.shipment_header_id,rl.to_subinventory,rl.item_id,rl.po_header_id,rl.shipment_line_id,rl.is_deleted
    )
    --- c0.1 ----
    (SELECT * FROM (
     SELECT SOURCE_SYSTEM_KEY
	,UPS_ORDER_NUMBER
	,RECEIPT_NUMBER
	,UPS_ORDER_LINE_NUMBER
	,UPS_ORDER_LINE_DETAIL_NUMBER
	,ORDER_LINE_SDUK
	,ORDER_LINE_DETAILS_SDUK
	,CLIENT_SDUK
	,WAREHOUSE_SDUK
	,ITEM_SDUK
	,VENDOR_SERIAL_NUMBER
	,VENDOR_LOT_NUMBER
	,LPN
	,DISPOSITION_VALUE
	,1 AS IS_INBOUND
	,is_deleted
    ,ROW_NUMBER() OVER (
        PARTITION BY ORDER_LINE_DETAILS_SDUK ORDER BY
          dl_update_timestamp desc
      ) ROW_NUM
    ,dl_update_timestamp
FROM (
	SELECT DISTINCT 1002 AS SOURCE_SYSTEM_KEY
		,CAST(COALESCE(CAST(RH.SHIPMENT_NUM AS VARCHAR(128)), CAST(L.INT_ASN_NBR AS VARCHAR(128))) AS VARCHAR(128)) AS UPS_ORDER_NUMBER -- Modified as part of sprint 51 replace RECEIPT_NUM with SHIPMENT_NUM
		,CAST(RH.RECEIPT_NUM AS VARCHAR(128)) AS RECEIPT_NUMBER -- Added as part of sprint 51
		,RL.SHIPMENT_LINE_ID AS UPS_ORDER_LINE_NUMBER
		,NULL AS UPS_ORDER_LINE_DETAIL_NUMBER
		,CAST(RL.SHIPMENT_LINE_ID AS VARCHAR(255)) AS ORDER_LINE_SDUK
		,CASE
                  WHEN RH.SHIPMENT_NUM IS NULL AND L.ASN_LINE_ID IS NOT NULL AND L.INT_ASN_NBR IS NOT NULL THEN concat_ws(' || ', L.ASN_LINE_ID, L.INT_ASN_NBR)
         WHEN RH.SHIPMENT_NUM IS NULL AND L.ASN_LINE_ID IS NULL AND L.INT_ASN_NBR IS NULL THEN
         CAST(CAST(RT.TRANSACTION_ID AS VARCHAR(255)) || ' || ' || CAST(IFNULL(CASE 
						WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
							THEN MSN.VENDOR_SERIAL_NUMBER
						WHEN ITM.LOT_CONTROL_CODE = 2
							THEN NULL
						END, '0') AS VARCHAR(255)) || ' || ' || CAST(IFNULL(CASE 
						WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
							THEN MSN.VENDOR_LOT_NUMBER
						WHEN ITM.LOT_CONTROL_CODE = 2
							THEN MLN.SUPPLIER_LOT_NUMBER
						END, '0') AS VARCHAR(255)) || ' || ' || CAST(IFNULL(CASE 
						WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
							THEN MUT.C_ATTRIBUTE1
						WHEN ITM.LOT_CONTROL_CODE = 2
							THEN MTL.C_ATTRIBUTE1
						END, '0') AS VARCHAR(255)) || ' || ' || CAST(IFNULL(CASE 
						WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
							THEN MUT.SERIAL_NUMBER
						WHEN ITM.LOT_CONTROL_CODE = 2
							THEN MTL.LOT_NUMBER
						END, '0') AS VARCHAR(255)) AS VARCHAR(255))
          ELSE CAST(CAST(RT.TRANSACTION_ID AS VARCHAR(255)) || ' || ' || CAST(IFNULL(CASE 
						WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
							THEN MSN.VENDOR_SERIAL_NUMBER
						WHEN ITM.LOT_CONTROL_CODE = 2
							THEN NULL
						END, '0') AS VARCHAR(255)) || ' || ' || CAST(IFNULL(CASE 
						WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
							THEN MSN.VENDOR_LOT_NUMBER
						WHEN ITM.LOT_CONTROL_CODE = 2
							THEN MLN.SUPPLIER_LOT_NUMBER
						END, '0') AS VARCHAR(255)) || ' || ' || CAST(IFNULL(CASE 
						WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
							THEN MUT.C_ATTRIBUTE1
						WHEN ITM.LOT_CONTROL_CODE = 2
							THEN MTL.C_ATTRIBUTE1
						END, '0') AS VARCHAR(255)) || ' || ' || CAST(IFNULL(CASE 
						WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
							THEN MUT.SERIAL_NUMBER
						WHEN ITM.LOT_CONTROL_CODE = 2
							THEN MTL.LOT_NUMBER
						END, '0') AS VARCHAR(255)) AS VARCHAR(255)) END AS ORDER_LINE_DETAILS_SDUK
		,1 AS SDUK_Flag
		,CAST(ITM.SEGMENT2 AS VARCHAR(255)) AS CLIENT_SDUK
		,CAST(IFNULL(CASE 
					WHEN RH.SHIPMENT_NUM IS NOT NULL
						THEN CAST(CASE 
									WHEN CHARINDEX('-', RL.TO_SUBINVENTORY) = 0
										THEN RL.TO_SUBINVENTORY
									ELSE LEFT(RL.TO_SUBINVENTORY, CHARINDEX('-', RL.TO_SUBINVENTORY) - 1)
									END AS VARCHAR(255))
					ELSE CASE 
							WHEN CHARINDEX('-', MT.SUBINVENTORY_CODE) = 0
								THEN MT.SUBINVENTORY_CODE
							ELSE LEFT(MT.SUBINVENTORY_CODE, CHARINDEX('-', MT.SUBINVENTORY_CODE) - 1)
							END
					END, CASE 
					WHEN CHARINDEX('-', L.SHIPPED_TO_WHSE) = 0
						THEN L.SHIPPED_TO_WHSE
					ELSE LEFT(L.SHIPPED_TO_WHSE, CHARINDEX('-', L.SHIPPED_TO_WHSE) - 1)
					END) AS VARCHAR(255)) AS WAREHOUSE_SDUK
		,CAST(RL.ITEM_ID AS VARCHAR(255)) AS ITEM_SDUK
		,CAST(CASE 
				WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
					THEN MSN.VENDOR_SERIAL_NUMBER
				WHEN ITM.LOT_CONTROL_CODE = 2
					THEN NULL
				END AS VARCHAR(200)) AS VENDOR_SERIAL_NUMBER
		,CAST(CASE 
				WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
					THEN MSN.VENDOR_LOT_NUMBER
				WHEN ITM.LOT_CONTROL_CODE = 2
					THEN MLN.SUPPLIER_LOT_NUMBER
				END AS VARCHAR(200)) AS VENDOR_LOT_NUMBER
		,CAST(CASE 
				WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
					THEN MUT.SERIAL_NUMBER
				WHEN ITM.LOT_CONTROL_CODE = 2
					THEN MTL.LOT_NUMBER
				END AS VARCHAR(200)) AS LPN
		,CAST(CASE 
				WHEN ITM.SERIAL_NUMBER_CONTROL_CODE = 5
					THEN MUT.C_ATTRIBUTE1
				WHEN ITM.LOT_CONTROL_CODE = 2
					THEN MTL.C_ATTRIBUTE1
				END AS VARCHAR(128)) AS DISPOSITION_VALUE ---designator  -- As per INT ASN changelog
		,greatest(RH.is_deleted, RL.is_deleted) AS is_deleted
        ,RT.dl_update_timestamp AS dl_update_timestamp
	FROM {splus_po_rcv_shipment_headers} RH
	INNER JOIN cte_inb_line RL ON (RH.SHIPMENT_HEADER_ID = RL.SHIPMENT_HEADER_ID) --c0.1
	LEFT OUTER JOIN {splus_inv_mtl_system_items_b} ITM ON RL.ITEM_ID = ITM.INVENTORY_ITEM_ID
		AND ITM.ORGANIZATION_ID = 543
	LEFT JOIN (
   SELECT TRANSACTION_ID, SHIPMENT_LINE_ID, TRANSACTION_TYPE, dl_update_timestamp
   FROM {splus_po_rcv_transactions} qualify row_number() over(partition by TRANSACTION_TYPE,SHIPMENT_LINE_ID order by TRANSACTION_ID desc) <= 20 -- v0.2
   ) RT ON RL.SHIPMENT_LINE_ID = RT.SHIPMENT_LINE_ID
	LEFT JOIN {splus_inv_mtl_material_transactions} MT ON RT.TRANSACTION_ID = MT.RCV_TRANSACTION_ID
	LEFT JOIN {splus_inv_mtl_transaction_lot_numbers} MTL ON MT.TRANSACTION_ID = MTL.TRANSACTION_ID
	LEFT JOIN {splus_inv_mtl_unit_transactions} MUT ON MT.TRANSACTION_ID = MUT.TRANSACTION_ID
	LEFT JOIN {splus_inv_mtl_serial_numbers} MSN ON MUT.SERIAL_NUMBER = MSN.SERIAL_NUMBER
		AND MT.INVENTORY_ITEM_ID = MSN.INVENTORY_ITEM_ID
		AND MSN.CURRENT_ORGANIZATION_ID = 543
	LEFT JOIN {splus_inv_mtl_lot_numbers} MLN ON MTL.LOT_NUMBER = MLN.LOT_NUMBER --tobe join
		AND MT.INVENTORY_ITEM_ID = MLN.INVENTORY_ITEM_ID
		AND MLN.ORGANIZATION_ID = 543
	LEFT JOIN {splus_spldat_spl_internal_asn_intrans} L ON RH.RECEIPT_NUM = L.RECEIPT_NBR
		AND UPPER(L.ASN_STATUS_CODE) = 'FULLY RECEIVED'
		AND CAST(L.CREATION_DATE AS DATE) >= CAST(CURRENT_DATE - 365 AS DATE)
	WHERE RT.TRANSACTION_TYPE = 'DELIVER'
	
	UNION
	
	SELECT DISTINCT 1002 AS SOURCE_SYSTEM_KEY
		,CAST(L.INT_ASN_NBR AS VARCHAR(128)) AS UPS_ORDER_NUMBER -- Modified as part of sprint 51 replace RECEIPT_NUM with SHIPMENT_NUM
		,CAST(L.RECEIPT_NBR AS VARCHAR(128)) AS RECEIPT_NUMBER -- Added as part of sprint 51 replace RECEIPT_NUM with SHIPMENT_NUM
		,L.ASN_LINE_ID AS UPS_ORDER_LINE_NUMBER
		,NULL AS UPS_ORDER_LINE_DETAIL_NUMBER
		,CAST(L.ASN_LINE_ID AS VARCHAR(255)) ORDER_LINE_SDUK
		,concat_ws(' || ', L.ASN_LINE_ID, L.INT_ASN_NBR) AS ORDER_LINE_DETAILS_SDUK
--        CAST(CONCAT (
--				CAST(L.ASN_LINE_ID AS VARCHAR(128))
--				,' || '
--				,CAST(IFNULL(L.VENDOR_SERIAL_NBR, '0') AS VARCHAR(128))
--				,' || '
--				,CAST(IFNULL(L.VENDOR_LOT_NBR, '0') AS VARCHAR(128))
--				,' || '
--				,CAST(COALESCE(MSN.ATTRIBUTE1, MTL.ATTRIBUTE1, '0') AS VARCHAR(128))
--				,' || '
--				,CAST(IFNULL(L.LPN_NBR, '0') AS VARCHAR(128))
--				) AS VARCHAR(128)) AS ORDER_LINE_DETAILS_SDUK
		,2 AS SDUK_Flag
		,CAST(L.ACCT_NBR AS VARCHAR(255)) CLIENT_SDUK
		,CAST(CASE 
				WHEN CHARINDEX('-', L.SHIPPED_TO_WHSE) = 0
					THEN L.SHIPPED_TO_WHSE
				ELSE LEFT(L.SHIPPED_TO_WHSE, CHARINDEX('-', L.SHIPPED_TO_WHSE) - 1)
				END AS VARCHAR(255)) AS WAREHOUSE_SDUK --tobe code need to check for ASN record for which rcpt is null
		,L.INVENTORY_ITEM_ID AS ITEM_SDUK
		,CAST(L.VENDOR_SERIAL_NBR AS VARCHAR(200)) AS VENDOR_SERIAL_NUMBER
		,CAST(L.VENDOR_LOT_NBR AS VARCHAR(200)) AS VENDOR_LOT_NUMBER
		,CAST(L.LPN_NBR AS VARCHAR(200)) AS LPN
		,CAST(IFNULL(MSN.ATTRIBUTE1, MTL.ATTRIBUTE1) AS VARCHAR(128)) AS DISPOSITION_VALUE ---designator
		,nvl(L.is_deleted, 0) AS is_deleted
        ,L.dl_update_timestamp AS dl_update_timestamp
	FROM {splus_spldat_spl_internal_asn_intrans} L
	LEFT JOIN {splus_inv_mtl_serial_numbers} MSN ON L.INVENTORY_ITEM_ID = MSN.INVENTORY_ITEM_ID
		AND L.LPN_NBR = MSN.SERIAL_NUMBER
	LEFT JOIN {splus_inv_mtl_lot_numbers} MTL ON L.INVENTORY_ITEM_ID = MTL.INVENTORY_ITEM_ID
		AND L.LPN_NBR = MTL.LOT_NUMBER
	WHERE 
    --    L.ASN_STATUS_CODE IN (
	--		'EXPECTED'
	--		,'INTRANSIT'
	--		)
	--	AND 
        L.WAREHOUSE_ID = 543
		AND CAST(L.CREATION_DATE AS DATE) >= CAST(CURRENT_DATE - 365 AS DATE)
		AND COALESCE(L.LAST_UPDATE_DATE, L.CREATION_DATE) > CURRENT_DATE - 360
		and L.dl_update_timestamp >= '{hwm}'
        qualify !ARRAY_contains(collect_set(UPPER(ASN_STATUS_CODE)) over(partition by int_asn_nbr order by int_asn_nbr ),'FULLY RECEIVED')
	) INB
    ) where ROW_NUM =1) """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key)
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Source query
def get_query(hwm,days_back,part_key,cond):
    logger.debug("hwm: " + str(hwm))
    query =("""
   WITH
   OUTBOUND AS (
  SELECT
    DISTINCT 1002 SOURCE_SYSTEM_KEY,
    O.ORDER_ID AS UPS_ORDER_NUMBER,
    NULL AS RECEIPT_NUMBER,
    IL.INVENTORY_LINE_ID AS UPS_ORDER_LINE_NUMBER,
    ILD.INVENTORY_LINE_DETAIL_ID AS UPS_ORDER_LINE_DETAIL_NUMBER,
    IL.INVENTORY_LINE_ID ORDER_LINE_SDUK,
    CONCAT_WS(
      ' || ',
      NVL(IL.INVENTORY_LINE_ID, 0),
      NVL(ILD.INVENTORY_LINE_DETAIL_ID, 0),
      NVL(ILD.VENDOR_SERIAL_NUMBER, 0),
      NVL(ILD.VENDOR_LOT_NUMBER, 0),
      NVL(ILD.LPN, 0),
      NVL(IILD.DISPOSITION_ID, 0)
    ) AS ORDER_LINE_DETAILS_SDUK,
    O.ACCOUNT_ID CLIENT_SDUK,CASE
      WHEN UPPER(CO.LOCATION_CODE_TYPE_CD) = 'WH' THEN CO.LOCATION_CODE
      ELSE NULL
    END WAREHOUSE_SDUK,
    IL.INVENTORY_ITEM_ID ITEM_SDUK,
    ILD.VENDOR_SERIAL_NUMBER VENDOR_SERIAL_NUMBER,
    ILD.VENDOR_LOT_NUMBER VENDOR_LOT_NUMBER,
    ILD.LPN LPN,
    IILD.DISPOSITION_VALUE DISPOSITION_VALUE,
    0 AS IS_INBOUND,
    nvl(O.is_deleted, 0) AS is_deleted,
    ROW_NUMBER() OVER (
        PARTITION BY CONCAT_WS(
      ' || ',
      NVL(IL.INVENTORY_LINE_ID, 0),
      NVL(ILD.INVENTORY_LINE_DETAIL_ID, 0),
      NVL(ILD.VENDOR_SERIAL_NUMBER, 0),
      NVL(ILD.VENDOR_LOT_NUMBER, 0),
      NVL(ILD.LPN, 0),
      NVL(IILD.DISPOSITION_ID, 0)
    )
        ORDER BY
          O.dl_update_timestamp desc
      ) ROW_NUM,
      O.dl_update_timestamp
  FROM
    {splus_nj_enterprise_orders} O
    INNER JOIN {splus_nj_enterprise_inventory_line} IL ON (IL.ORDER_ID = O.ORDER_ID)  --defect In 2a incrremental is on IL
    left JOIN {splus_nj_enterprise_account} ACC ON (O.ACCOUNT_ID = ACC.ACCOUNT_ID)
    LEFT JOIN {splus_nj_enterprise_contact} CO ON (O.ORIGIN_CONTACT_ID = CO.CONTACT_ID)
    LEFT JOIN {splus_nj_enterprise_contact} CD ON (O.DEST_CONTACT_ID = CD.CONTACT_ID)
    LEFT JOIN {map_time_zone} MTZO ON (
      IFNULL(O.ORIGIN_TIME_ZONE_NM, CO.TIME_ZONE_NM) = MTZO.TIME_ZONE_NM
    )
    LEFT JOIN {map_time_zone} MTZD ON (O.DEST_TIME_ZONE_NM = MTZD.TIME_ZONE_NM)
    LEFT JOIN {splus_nj_enterprise_inventory_line_reference_field} ILF ON IL.INVENTORY_LINE_ID = ILF.INVENTORY_LINE_ID
    LEFT JOIN {splus_nj_enterprise_inventory_line_detail} ILD ON IL.INVENTORY_LINE_ID = ILD.INVENTORY_LINE_ID
    LEFT JOIN {splus_nj_enterprise_inventory_line_disposition} IILD ON IL.INVENTORY_LINE_ID = IILD.INVENTORY_LINE_ID
  WHERE
    IL.dl_update_timestamp >= '{hwm}'
)
    SELECT
      FOLD.SOURCE_SYSTEM_KEY,
      FOLD.UPS_ORDER_NUMBER,
      FOLD.RECEIPT_NUMBER,
      FOLD.UPS_ORDER_LINE_NUMBER,
      FOLD.UPS_ORDER_LINE_DETAIL_NUMBER,
      FOLD.ORDER_LINE_SDUK,
      FOLD.ORDER_LINE_DETAILS_SDUK,
      FOLD.CLIENT_SDUK,
      FOLD.WAREHOUSE_SDUK,
      FOLD.ITEM_SDUK,
      FOLD.VENDOR_SERIAL_NUMBER,
      FOLD.VENDOR_LOT_NUMBER,
      FOLD.LPN_NUMBER,
      FOLD.DISPOSITION_VALUE,
      FOLD.IS_INBOUND,
      CAST(NULL AS STRING) EXPIRATION_DATE,
      FOLD.ROW_NUM,
      FOLD.is_deleted
    FROM
      (
        SELECT
          INBOUND.ROW_NUM,
          INBOUND.SOURCE_SYSTEM_KEY,
          INBOUND.UPS_ORDER_NUMBER,
          INBOUND.RECEIPT_NUMBER,
          INBOUND.UPS_ORDER_LINE_NUMBER,
          INBOUND.UPS_ORDER_LINE_DETAIL_NUMBER,
          INBOUND.ORDER_LINE_SDUK,
          INBOUND.ORDER_LINE_DETAILS_SDUK,
          INBOUND.CLIENT_SDUK,
          INBOUND.WAREHOUSE_SDUK,
          INBOUND.ITEM_SDUK,
          INBOUND.VENDOR_SERIAL_NUMBER,
          INBOUND.VENDOR_LOT_NUMBER,
          INBOUND.LPN LPN_NUMBER,
          INBOUND.DISPOSITION_VALUE,
          INBOUND.IS_INBOUND,
          INBOUND.is_deleted,
          INBOUND.dl_update_timestamp AS dl_update_timestamp
        FROM
          INBOUND INBOUND
        UNION ALL
        SELECT
          OUTBOUND.ROW_NUM,
          OUTBOUND.SOURCE_SYSTEM_KEY,
          OUTBOUND.UPS_ORDER_NUMBER,
          OUTBOUND.RECEIPT_NUMBER,
          OUTBOUND.UPS_ORDER_LINE_NUMBER,
          OUTBOUND.UPS_ORDER_LINE_DETAIL_NUMBER,
          OUTBOUND.ORDER_LINE_SDUK,
          OUTBOUND.ORDER_LINE_DETAILS_SDUK,
          OUTBOUND.CLIENT_SDUK,
          OUTBOUND.WAREHOUSE_SDUK,
          OUTBOUND.ITEM_SDUK,
          OUTBOUND.VENDOR_SERIAL_NUMBER,
          OUTBOUND.VENDOR_LOT_NUMBER,
          OUTBOUND.LPN LPN_NUMBER,
          OUTBOUND.DISPOSITION_VALUE,
          OUTBOUND.IS_INBOUND,
          OUTBOUND.is_deleted,
          OUTBOUND.dl_update_timestamp AS dl_update_timestamp
        FROM
          OUTBOUND OUTBOUND
      ) FOLD WHERE FOLD.ROW_NUM = 1 AND {cond}  --PS-0.3
                                  
        """.format(**source_tables,hwm=hwm,days_back=days_back,part_key=part_key,cond=cond))
    logger.info("query : " + query)
    return(query)

# COMMAND ----------

# DBTITLE 1,Soft Delete
def soft_delete_query(hwm):
    query="""
WITH TEMP
AS (
	SELECT DISTINCT t.ORDER_LINE_DETAILS_SDUK
		,ld.Source_System_Key Source_System_Key
	FROM {fact_order_line_details} t
	JOIN (
		SELECT 1002 Source_System_Key
			,rh.shipment_num AS ups_order_number
		FROM {splus_po_rcv_shipment_headers} RH
		INNER JOIN (
			SELECT DISTINCT RL1.SHIPMENT_LINE_ID
				,RL1.TO_SUBINVENTORY
				,RL1.ITEM_ID
				,RL1.PO_HEADER_ID
				,RL1.SHIPMENT_HEADER_ID
				,RL1.is_deleted
			FROM {splus_po_rcv_shipment_lines} RL1
			WHERE RL1.dl_update_timestamp >= '{hwm}'
			) RL ON (RH.SHIPMENT_HEADER_ID = RL.SHIPMENT_HEADER_ID)
		) ld ON (
			t.Source_System_Key = 1002
			AND ld.ups_order_number = t.ups_order_number
			)
	)
MERGE INTO {fact_order_line_details} t
USING TEMP S
	ON (
			t.Source_System_Key = 1002
			AND t.ORDER_LINE_DETAILS_SDUK = s.ORDER_LINE_DETAILS_SDUK
			)
WHEN MATCHED
	THEN
		UPDATE
		SET t.is_deleted = 1
			,t.dl_update_timestamp = current_timestamp
			,t.dl_hash = 'NULL'
      """.format(**source_tables,hwm=hwm)
    logger.debug("query :"+query)
    return (query)

# COMMAND ----------

# DBTITLE 1,Main function
def main():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_order_line_details'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'fact_order_line_details' ####Notebook name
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

        ############################ GET source partitions ###############################################
        part_key=''
        
        #########################################Soft Deletes#########################################
        spark.sql(create_inbound_view(hwm,days_back,part_key))
        #############################source query#########################################################
        logger.info('Getting source query')
        cond = '1=1' if Account_id == '' else '''FOLD.CLIENT_SDUK in (select CUSTOMER_ACCOUNT_SDUK from {dim_customer} ACC where nvl(ACC.GLD_ACCOUNT_MAPPED_KEY, 'Not Available') in {Account_id})'''.format(**source_tables,Account_id = Account_id) #PS-0.3
        source_query = get_query(hwm,days_back,part_key,cond)

        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        
        logger.info('Soft Delete Start...')
        spark.sql(soft_delete_query(hwm))
        logger.info('Soft Delete End...')
        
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
        primary_keys = ['SOURCE_SYSTEM_KEY','ORDER_LINE_DETAILS_SDUK']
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
        res=set_hwm(source,table_name,start_time,pid,7200)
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

# COMMAND ----------


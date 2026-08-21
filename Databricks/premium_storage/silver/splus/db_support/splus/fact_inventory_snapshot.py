# Databricks notebook source
"""
Author           : NIKHIL DHAND
Description      : Pyspark notebook to merge dimension data for warehouse for fastlane
v c1.0 Venkata Ramayanam: BUG 30413 - Call optimize funtion in the main method
v c1.1 Nandhini S: Is_deleted logic for Bug 36788
v c1.2 Added offset value cw000001913
V T0.1 Added is_deleted in select and group by clause Amit T (cw000006193)
"""


# COMMAND ----------

# MAGIC %md ###START

# COMMAND ----------

# DBTITLE 1,Importing common Variables
# MAGIC %run "../../includes/common_variables"

# COMMAND ----------

# DBTITLE 1,Importing common UDFs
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

"""
Global Parameters
"""

dbutils.widgets.text("silver_fact_inventory_snapshot_override_hwm", "","")
dbutils.widgets.get("silver_fact_inventory_snapshot_override_hwm")
override_hwm = getArgument("silver_fact_inventory_snapshot_override_hwm").strip()
logger.debug("silver_fact_inventory_snapshot_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","") 
dbutils.widgets.get("override_optimize") 
override_optimize = getArgument("override_optimize").strip() 
logger.debug("override_optimize: " + override_optimize) 

# COMMAND ----------

def inventory_snapshot_load():
    query="""
      WITH cte1
      AS (
          SELECT IMSI.segment1
              ,IMSI.segment2
              ,IMSN.serial_number lpn_nr
              ,IMSN.vendor_serial_number vendor_serial_num
              ,IMSN.vendor_lot_number case_lot
              ,IMSN.revision revision
              ,1 available
              ,IMSN.lot_number oracle_lot_number
              ,IMSN.current_subinventory_code subinventory_code
              ,IMSN.current_organization_id organization_id
              ,1 quantity
              ,IMSN.current_locator_id locator_id
              ,IMSN.inventory_item_id
              ,IMSN.creation_date creation_date
              ,NULL AS expiration_date
              ,IMSN.c_attribute1 AS designator
              ,IMSN.attribute1
              ,IMSN.attribute2
              ,IMSN.attribute3
              ,IMSN.attribute4
              ,IMSN.attribute5
              ,nvl(greatest(IMSN.is_deleted,IMSI.is_deleted),0) as is_deleted --c1.1
          FROM {splus_inv_mtl_serial_numbers} IMSN
          INNER JOIN {splus_inv_mtl_system_items_b} IMSI ON IMSN.inventory_item_id = IMSI.inventory_item_id
              AND IMSN.current_organization_id = IMSI.organization_id
              AND IMSN.current_status = 3
              --AND IMSN.is_deleted=0             --c1.1 --T0.1

          UNION ALL

          SELECT IMSI.segment1
              ,IMSI.segment2
              ,IMQD.lot_number lpn_nr
              ,NULL vendor_serial_num
              ,IMLN.supplier_lot_number AS case_lot
              ,IMQD.revision revision
              ,Ifnull(Sum(IMQD.transaction_quantity), 0) available
              ,IMQD.lot_number oracle_lot_number
              ,IMQD.subinventory_code subinventory_code
              ,IMQD.organization_id organization_id
              ,Ifnull(Sum(IMQD.transaction_quantity), 0) quantity
              ,IMQD.locator_id locator_id
              ,IMQD.inventory_item_id
              ,IMLN.creation_date creation_date
              ,IMLN.expiration_date
              ,IMLN.c_attribute1 AS designator
              ,IMLN.attribute1
              ,IMLN.attribute2
              ,IMLN.attribute3
              ,IMLN.attribute4
              ,IMLN.attribute5
              ,nvl(greatest(IMQD.is_deleted,IMLN.is_deleted,IMSI.is_deleted),0) as is_deleted  --c1.1
          FROM {splus_inv_mtl_onhand_quantities_detail} IMQD
          INNER JOIN {splus_inv_mtl_system_items_b} IMSI ON IMQD.inventory_item_id = IMSI.inventory_item_id
              AND IMQD.organization_id = IMSI.organization_id
          INNER JOIN {splus_inv_mtl_lot_numbers} IMLN ON IMQD.inventory_item_id = IMLN.inventory_item_id
              AND IMQD.organization_id = IMLN.organization_id
              AND IMQD.lot_number = IMLN.lot_number
              --AND IMQD.is_deleted=0    --c1.1 --T0.1
          GROUP BY IMSI.segment1
              ,IMSI.segment2
              ,IMQD.lot_number
              ,IMQD.revision
              ,IMQD.lot_number
              ,IMQD.subinventory_code
              ,IMQD.organization_id
              ,IMQD.locator_id
              ,IMQD.inventory_item_id
              ,IMLN.creation_date
              ,IMLN.expiration_date
              ,IMLN.supplier_lot_number
              ,IMLN.c_attribute1
              ,IMLN.attribute1
              ,IMLN.attribute2
              ,IMLN.attribute3
              ,IMLN.attribute4
              ,IMLN.attribute5
              ,nvl(greatest(IMQD.is_deleted,IMLN.is_deleted,IMSI.is_deleted),0)  --c1.1
          )
          ,cte2
      AS (
          SELECT md.inventory_item_id
              ,md.organization_id
              ,md.subinventory_code
              ,md.locator_id
              ,lt.lot_number lpn_nr
              ,'Lot' p_type
              ,Sum(lt.transaction_quantity) reserved
              ,lt.is_deleted --T0.1
          FROM {splus_inv_mtl_material_transactions_temp} md
          INNER JOIN {splus_inv_mtl_transaction_lots_temp} lt ON md.transaction_type_id = 63
              AND md.transaction_temp_id = lt.transaction_temp_id
          GROUP BY md.inventory_item_id
              ,md.organization_id
              ,md.subinventory_code
              ,md.locator_id
              ,lt.lot_number
              ,lt.is_deleted --T0.1

          UNION ALL

          SELECT DISTINCT md.inventory_item_id
              ,md.organization_id
              ,md.subinventory_code
              ,md.locator_id
              ,st.fm_serial_number lpn_nr
              ,'Serial' p_type
              ,1 reserved
              ,0 as is_deleted --T0.1
          FROM {splus_inv_mtl_material_transactions_temp} md
          INNER JOIN {splus_inv_mtl_serial_numbers_temp} st ON md.transaction_type_id = 63
              AND md.transaction_temp_id = st.transaction_temp_id
          )
          ,cte3
      AS (
          SELECT cte1.lpn_nr
              ,cte1.segment2
              ,cte1.segment1
              ,cte1.vendor_serial_num
              ,cte1.case_lot
              ,cte1.revision revision
              ,cte1.oracle_lot_number
              ,cte1.subinventory_code
              ,Ifnull((cte2.reserved), 0) reserved_qty
              ,cte1.quantity onhand_qty
              ,cte1.organization_id
              ,cte1.locator_id
              ,cte1.inventory_item_id
              ,cte1.creation_date
              ,cte1.expiration_date
              ,cte1.designator
              ,cte1.attribute1
              ,cte1.attribute2
              ,cte1.attribute3
              ,cte1.attribute4
              ,cte1.attribute5
              ,cte1.is_deleted    --c1.1
          FROM cte1
          LEFT JOIN cte2 ON (
                  cte1.inventory_item_id = cte2.inventory_item_id
                  AND cte1.organization_id = cte2.organization_id
                  AND cte1.subinventory_code = cte2.subinventory_code
                  AND cte1.locator_id = cte2.locator_id
                  AND cte1.lpn_nr = cte2.lpn_nr
                  and cte1.is_deleted= cte2.is_deleted --T0.1
                  )
          )
          ,cte4
      AS (
          SELECT 1002 source_system_key
              ,oh_det.lpn_nr lpn_number
              ,oh_det.vendor_serial_num AS vendor_serial_number
              ,oh_det.case_lot AS vendor_lot_number
              ,NULL disposition_code
              ,CASE 
                  WHEN msi.lot_control_code = 2
                      THEN 'LOT'
                  ELSE 'SERIAL'
                  END serial_or_lot
              ,NULL lpn_hdr_creation_date
              ,CASE 
                  WHEN oh_det.creation_date < '1900-01-01'
                      THEN NULL
                  ELSE oh_det.creation_date
                  END utc_lpn_hdr_creation_date
              ,NULL lofst_lpn_hdr_creation_date
              ,NULL received_date
              ,CASE 
                  WHEN oh_det.creation_date < '1900-01-01'
                      THEN NULL
                  ELSE oh_det.creation_date
                  END utc_received_date
              ,NULL lofst_received_date
              ,NULL expiration_date
              ,CASE 
                  WHEN oh_det.expiration_date < '1900-01-01'
                      THEN NULL
                  ELSE oh_det.expiration_date
                  END utc_expiration_date
              ,NULL lofst_expiration_date
              ,NULL received_quantity
              ,oh_det.onhand_qty on_hand_quantity
              ,NULL on_hold_quantity
              ,oh_det.reserved_qty allocated_quantity
              ,case when oh_det.onhand_qty>=oh_det.reserved_qty
                    then(oh_det.onhand_qty-oh_det.reserved_qty) 
                    else 0
                END as available_quantity --T0.1
                
              ,NULL unallocatable_quantity
              ,NULL prn_quantity
              ,NULL quarantine_quantity
              ,NULL potential_variance_quantity
              ,CASE 
                  WHEN Upper(mil.attribute2) = 'GOOD'
                      THEN (oh_det.onhand_qty - oh_det.reserved_qty)
                  ELSE 0
                  END good_quantity
              ,CASE 
                  WHEN Upper(mil.attribute2) = 'NEW'
                      THEN (oh_det.onhand_qty - oh_det.reserved_qty)
                  ELSE 0
                  END new_quantity
              ,oh_det.lpn_nr || ' || ' || oh_det.subinventory_code inventory_sduk
              ,msi.segment2 client_sduk
              ,msi.segment2 CLIENT_KEY
              ,oh_det.subinventory_code warehouse_sduk
              ,oh_det.inventory_item_id item_sduk
              ,oh_det.inventory_item_id ITEM_KEY
              ,'Y' available_flag
              ,oh_det.designator designator
              ,oh_det.attribute1 inv_ref_1
              ,oh_det.attribute2 inv_ref_2
              ,oh_det.attribute3 inv_ref_3
              ,oh_det.attribute4 inv_ref_4
              ,oh_det.attribute5 inv_ref_5
              ,oh_det.is_deleted                --c1.1
          FROM cte3 oh_det
          INNER JOIN {splus_inv_mtl_system_items_b} msi ON oh_det.segment1 = msi.segment1
              AND oh_det.segment2 = msi.segment2
              AND oh_det.inventory_item_id = msi.inventory_item_id
              AND oh_det.organization_id = msi.organization_id
          INNER JOIN {splus_inv_mtl_item_locations} mil ON oh_det.organization_id = mil.organization_id
              AND oh_det.locator_id = mil.inventory_location_id
          )
          ,cte5
      AS (
          SELECT SOURCE_SYSTEM_KEY
              ,LPN_NUMBER
              ,VENDOR_SERIAL_NUMBER
              ,VENDOR_LOT_NUMBER
              ,DISPOSITION_CODE
              ,SERIAL_OR_LOT
              ,LPN_HDR_CREATION_DATE
              ,UTC_LPN_HDR_CREATION_DATE
              ,LOFST_LPN_HDR_CREATION_DATE
              ,RECEIVED_DATE
              ,UTC_RECEIVED_DATE
              ,LOFST_RECEIVED_DATE
              ,EXPIRATION_DATE
              ,UTC_EXPIRATION_DATE
              ,LOFST_EXPIRATION_DATE
              ,RECEIVED_QUANTITY
              ,ON_HAND_QUANTITY
              ,ON_HOLD_QUANTITY
              ,ALLOCATED_QUANTITY
              ,AVAILABLE_QUANTITY
              ,UNALLOCATABLE_QUANTITY
              ,PRN_QUANTITY
              ,QUARANTINE_QUANTITY
              ,POTENTIAL_VARIANCE_QUANTITY
              ,GOOD_QUANTITY
              ,NEW_QUANTITY
              ,INVENTORY_SDUK
              ,CLIENT_SDUK
              ,WAREHOUSE_SDUK
              ,ITEM_SDUK
              ,CLIENT_KEY
              ,ITEM_KEY
              ,AVAILABLE_FLAG
              ,DESIGNATOR
              ,INV_REF_1
              ,INV_REF_2
              ,INV_REF_3
              ,INV_REF_4
              ,INV_REF_5
              ,is_deleted               --c1.1
          FROM cte4
          )
      SELECT FI.SOURCE_SYSTEM_KEY
          ,FI.LPN_NUMBER
          ,FI.DISPOSITION_CODE
          ,FI.SERIAL_OR_LOT
          ,from_utc_timestamp(FI.UTC_LPN_HDR_CREATION_DATE, MTZ.MAPPED_TIME_ZONE_NM) LPN_HDR_CREATION_DATE
          ,FI.UTC_LPN_HDR_CREATION_DATE
          ,FI.UTC_LPN_HDR_CREATION_DATE LOFST_LPN_HDR_CREATION_DATE
          ,cast((timestampdiff(minute,FI.UTC_LPN_HDR_CREATION_DATE,from_utc_timestamp(FI.UTC_LPN_HDR_CREATION_DATE, MTZ.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_LPN_HDR_CREATION_DATE   --c1.2
          ,from_utc_timestamp(FI.UTC_EXPIRATION_DATE, MTZ.MAPPED_TIME_ZONE_NM) EXPIRATION_DATE
          ,FI.UTC_EXPIRATION_DATE LOFST_EXPIRATION_DATE
          ,cast((timestampdiff(minute,FI.UTC_EXPIRATION_DATE,from_utc_timestamp(FI.UTC_EXPIRATION_DATE, MTZ.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS  TZ_OFFSET_EXPIRATION_DATE --c1.2
          ,FI.UTC_EXPIRATION_DATE
          ,from_utc_timestamp(FI.UTC_RECEIVED_DATE, MTZ.MAPPED_TIME_ZONE_NM) RECEIVED_DATE
          ,FI.UTC_RECEIVED_DATE
          ,FI.UTC_RECEIVED_DATE LOFST_RECEIVED_DATE
          ,cast((timestampdiff(minute,FI.UTC_RECEIVED_DATE,from_utc_timestamp(FI.UTC_RECEIVED_DATE, MTZ.MAPPED_TIME_ZONE_NM))/60) as decimal(4,2)) AS TZ_OFFSET_RECEIVED_DATE   --c1.2
          ,CAST(FI.RECEIVED_QUANTITY AS DECIMAL(22, 4))
          ,CAST(FI.ON_HAND_QUANTITY AS DECIMAL(22, 4))
          ,CAST(FI.ON_HOLD_QUANTITY AS DECIMAL(22, 4))
          ,CAST(FI.ALLOCATED_QUANTITY AS DECIMAL(22, 4))
          ,CAST(FI.AVAILABLE_QUANTITY AS DECIMAL(22, 4))
          ,CAST(FI.UNALLOCATABLE_QUANTITY AS DECIMAL(22, 4))
          ,CAST(FI.PRN_QUANTITY AS DECIMAL(22, 4))
          ,CAST(FI.QUARANTINE_QUANTITY AS DECIMAL(22, 4))
          ,CAST(FI.POTENTIAL_VARIANCE_QUANTITY AS DECIMAL(22, 4))
          ,CAST(FI.GOOD_QUANTITY AS DECIMAL(22, 4))
          ,CAST(FI.NEW_QUANTITY AS DECIMAL(22, 4))
          ,FI.INVENTORY_SDUK
          ,CAST(FI.CLIENT_SDUK AS STRING)
          ,CAST((CASE WHEN CHARINDEX('-',FI.WAREHOUSE_SDUK) = 0 THEN  FI.WAREHOUSE_SDUK ELSE LEFT(FI.WAREHOUSE_SDUK,CHARINDEX('-',FI.WAREHOUSE_SDUK)-1) END) AS STRING) WAREHOUSE_SDUK -- FIX IMPLEMENTED FOR UPSGLD-23361
          ,CAST(FI.ITEM_SDUK AS STRING)
          ,FI.AVAILABLE_FLAG
          ,CAST(IFNULL(FI.CLIENT_SDUK, -1) AS STRING) CLIENT_KEY
          ,CAST(IFNULL(FI.ITEM_SDUK, -1) AS STRING) ITEM_KEY
          ,FI.DESIGNATOR
          ,FI.VENDOR_SERIAL_NUMBER
          ,FI.VENDOR_LOT_NUMBER
          ,FI.INV_REF_1
          ,FI.INV_REF_2
          ,FI.INV_REF_3
          ,FI.INV_REF_4
          ,FI.INV_REF_5
          ,FI.is_deleted                --c1.1
      FROM cte5 FI
      LEFT JOIN {dim_warehouse} W  
        ON FI.SOURCE_SYSTEM_KEY=W.SOURCE_SYSTEM_KEY 
          AND CASE WHEN CHARINDEX('-',FI.WAREHOUSE_SDUK) = 0 THEN  FI.WAREHOUSE_SDUK ELSE LEFT(FI.WAREHOUSE_SDUK,CHARINDEX('-',FI.WAREHOUSE_SDUK)-1) END =W.WAREHOUSE_SDUK
      LEFT JOIN {map_time_zone} MTZ  ON (W.WAREHOUSE_TIME_ZONE = MTZ.TIME_ZONE_NM)
	  where FI.is_deleted <> 1 -- T0.1

    """.format(**source_tables)
    return query

# COMMAND ----------

# DBTITLE 1,MAIN NEW
def main_new():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'fact_inventory_snapshot'
    target_table = f'{schema}.{table_name}'
    source=splus_source
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'dim_service'  ####Notebook name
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
        source_query = inventory_snapshot_load()
        
        logger.info('Reading source data...')
        src_df = spark.sql(source_query)
        
        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                

        ############################ SCD1 processing #####################################################
        logger.info('Overwriting data to delta table')
        src_df.write.format("delta").mode("overwrite").option("replaceWhere",  "SOURCE_SYSTEM_KEY = 1002").saveAsTable(target_table)
        logger.info('Overwriting to delta table finished')
        ##################################################################################################
                

        ## Setting HWM
        logger.info('setting hwm')
        res=set_hwm(source,table_name,start_time,pid)
        logger.info(res)

        ## Audit success
        audit_result['status'] = 'success'
        logger.info('Process finished successfully.')

        #optimize
        optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1002') #c1.0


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

main_new()

# COMMAND ----------

# MAGIC %md ###END
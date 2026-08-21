# Databricks notebook source
"""
Author           : Jayaseeli Balraj
Description      : Pyspark notebook to truncate and load the fact_kpi_load table 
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

# DBTITLE 1,Importing softeon common variables
# MAGIC %run "../../includes/common_variables_softeon"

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

dbutils.widgets.text("silver_fact_kpi_load_override_hwm", "","")
dbutils.widgets.get("silver_fact_kpi_load_override_hwm")
override_hwm = getArgument("silver_fact_kpi_load_override_hwm").strip()
logger.debug("silver_fact_kpi_load_override_hwm: " + override_hwm)

dbutils.widgets.text("overall_override_hwm", "","")
dbutils.widgets.get("overall_override_hwm")
overall_override_hwm = getArgument("overall_override_hwm").strip()
logger.debug("overall_override_hwm: " + overall_override_hwm)

dbutils.widgets.text("override_optimize", "","")
dbutils.widgets.get("override_optimize")
override_optimize = getArgument("override_optimize").strip()
logger.debug("override_optimize: " + override_optimize)


# COMMAND ----------

def get_query(hwm,days_back,part_key):
    query="""
 with cte_all as (
SELECT 
1032 AS SOURCE_SYSTEM_KEY,
CAST(ogh.COMPANY_NO as String) AS COMPANY_NO,
CAST(ogh.WHSE_ID as String) AS WHSE_ID,
CAST(ogh.BLDG_ID as String) AS BLDG_ID,
Null AS SKU,
Null AS SKU_DESC,
Null AS SHIPPER_TYPE,
Null AS SKU_HEIGHT,
Null AS SKU_WIDTH,
Null AS SKU_DEPTH,
cast(0 as decimal(22,4)) AS SHIPPER_HEIGHT,
Null AS SHIPPER_WIDTH,
Null AS SHIPPER_DEPTH,
CAST(CONCAT(ogh.WHSE_ID ,' || ', ogh.BLDG_ID) AS String) AS WAREHOUSE_SDUK,
CAST(ogh.COMPANY_NO  as String) AS CLIENT_SDUK,
CAST(ogh.ORD_GROUP_NO  as String) AS UPS_ORDER_NUMBER,
cast(count(distinct spnh.SPN_NO) as decimal(22,4)) AS QUANTITY,
Count( distinct ( case when nullif(spnh.stage_dock_id, '') is not null or nullif(pcnh.stage_dock_id, '') is not null then spnh.SPN_NO end) ) AS QUANTITY_STAGED,
--CAST(ogh.CREATE_TSTAMP AS TIMESTAMP) AS CREATE_DATE,
cast(substr(ogh.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATE_DATE,
--CAST(ogh.create_tstamp AS TIMESTAMP) AS UTC_CREATE_DATE,
CAST(ogh.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATE_DATE,
--CAST(ogh.create_tstamp AS TIMESTAMP) AS LOFST_CREATE_DATE,
CAST(ogh.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATE_DATE,
CAST(date_format(cast(cast(substr(ogh.CREATE_TSTAMP from 1 for 23) as timestamp)  as timestamp),'yyyyMMdd') as int) AS CREATE_DATE_KEY,
Null AS RECEIVED_DATE,
Null AS UTC_RECEIVED_DATE,
Null AS RECEIPT_NO,
Null AS SHIPMENT_REF_NO,
Null AS AISLE,
Null AS ROW_ID,
Null AS TIER,
Null As PICK_DATE,
Null As UTC_PICK_DATE,
Null AS DONOT_SHIP_BEFORE_DATE,
Null AS UTC_DONOT_SHIP_BEFORE_DATE,
Null AS PENDING_QUANTITY,
--CAST(DONOT_SHIP_AFTER_DATE AS TIMESTAMP) AS DONOT_SHIP_AFTER_DATE,
cast(substr(DONOT_SHIP_AFTER_DATE from 1 for 23) as timestamp) as DONOT_SHIP_AFTER_DATE,
--from_utc_timestamp(DONOT_SHIP_AFTER_DATE,"+00:00") AS UTC_DONOT_SHIP_AFTER_DATE,
CAST(DONOT_SHIP_AFTER_DATE AS TIMESTAMP) AS UTC_DONOT_SHIP_AFTER_DATE,
'LTL ORDER NOT STAGED' AS KPI_NAME

from {SFTAPAC2_ORDER_GROUP_HDR} ogh
	inner join {SFTAPAC2_CARRIER} c
		on c.carr_cd = ogh.carr_cd
			and c.whse_id = ogh.WHSE_ID
			and c.carr_grp = 'LTL'
	inner join {SFTAPAC2_SPN_HDR} spnh 
		on spnh.ORD_GROUP_NO = ogh.ORD_GROUP_NO
			and spnh.WHSE_ID = ogh.WHSE_ID
			and spnh.STATUS = 10
	left outer join {SFTAPAC2_PCN_HDR} pcnh
		on pcnh.ORD_GROUP_NO = ogh.ORD_GROUP_NO
			and pcnh.WHSE_ID = ogh.WHSE_ID
			and pcnh.SPN_NO = spnh.SPN_NO
			and pcnh.STATUS > 0
group by ogh.COMPANY_NO, ogh.WHSE_ID, ogh.BLDG_ID, ogh.ORD_GROUP_NO,cast(substr(DONOT_SHIP_AFTER_DATE from 1 for 23) as timestamp),CAST(DONOT_SHIP_AFTER_DATE AS TIMESTAMP),cast(substr(ogh.CREATE_TSTAMP from 1 for 23) as timestamp),
CAST(ogh.CREATE_TSTAMP AS TIMESTAMP),CREATE_DATE_KEY

UNION ALL 
--ssis 2
select distinct

1032 AS SOURCE_SYSTEM_KEY,
CAST(oh.COMPANY_NO AS STRING) AS COMPANY_NO,
CAST(oh.WHSE_ID AS STRING) AS WHSE_ID,
CAST(oh.BLDG_ID AS STRING) AS BLDG_ID,
CAST(sku AS STRING) AS SKU,
Null AS SKU_DESC,
Null AS SHIPPER_TYPE,
Null AS SKU_HEIGHT,
Null AS SKU_WIDTH,
Null AS SKU_DEPTH,
cast(0 as decimal(22,4)) AS SHIPPER_HEIGHT,
Null AS SHIPPER_WIDTH,
Null AS SHIPPER_DEPTH,
CAST(CONCAT(oh.WHSE_ID ,' || ', oh.BLDG_ID) AS STRING) AS WAREHOUSE_SDUK,
CAST(oh.COMPANY_NO AS STRING) AS CLIENT_SDUK,
null AS UPS_ORDER_NUMBER,
Null AS QUANTITY,
Null AS QUANTITY_STAGED,
null AS CREATE_DATE,
null AS UTC_CREATE_DATE,
null AS LOFST_CREATE_DATE,
null AS CREATE_DATE_KEY,
Null AS RECEIVED_DATE,
Null AS UTC_RECEIVED_DATE,
Null AS RECEIPT_NO,
Null AS SHIPMENT_REF_NO,
Null AS AISLE,
Null AS ROW_ID,
Null AS TIER,
Null As PICK_DATE,
Null As UTC_PICK_DATE,
--CAST(DONOT_SHIP_BEFORE_DATE AS TIMESTAMP)  AS DONOT_SHIP_BEFORE_DATE,
cast(substr(DONOT_SHIP_BEFORE_DATE from 1 for 23) as timestamp) as DONOT_SHIP_BEFORE_DATE,
--from_utc_timestamp(DONOT_SHIP_BEFORE_DATE,"+00:00") AS UTC_DONOT_SHIP_BEFORE_DATE,
CAST(DONOT_SHIP_BEFORE_DATE AS TIMESTAMP) AS UTC_DONOT_SHIP_BEFORE_DATE,
Null AS PENDING_QUANTITY,
--CAST(DONOT_SHIP_AFTER_DATE AS TIMESTAMP) AS DONOT_SHIP_AFTER_DATE,
cast(substr(DONOT_SHIP_AFTER_DATE from 1 for 23) as timestamp) as DONOT_SHIP_AFTER_DATE,
--from_utc_timestamp(DONOT_SHIP_AFTER_DATE,"+00:00") AS UTC_DONOT_SHIP_AFTER_DATE,
CAST(DONOT_SHIP_AFTER_DATE AS TIMESTAMP) AS UTC_DONOT_SHIP_AFTER_DATE,
'SKU_IN_ORDER_POOL_NOT_SLOTTED_TO_ACTIVE_LOC' AS KPI_NAME

from 
	{SFTAPAC2_ORDER_HEADER} oh
		inner join {SFTAPAC2_ORDER_DETAIL} od 
			on od.company_no = oh.company_no
				and od.ord_no = oh.ord_no
				and od.std_sku_flag = 'Y'
where oh.ord_status = 20
	and oh.ord_sub_status = 20 
and not exists (
		select bldg_id,company_no,sku
		from {SFTAPAC2_REPLENISHMENT_PARAM} rp
		where rp.active_flag = 'Y'
			and rp.bldg_id = oh.bldg_id
			and rp.company_no = oh.company_no
			and rp.sku = od.sku
)
UNION ALL

--SSIS 3 --Inbound Shipments not closed >24 Hrs-

SELECT

1032 AS SOURCE_SYSTEM_KEY,
CAST(a.COMPANY_NO AS STRING) AS COMPANY_NO,
CAST(a.WHSE_ID AS STRING) AS WHSE_ID,
CAST(a.BLDG_ID AS STRING) AS BLDG_ID,
Null AS SKU,
Null AS SKU_DESC,
Null AS SHIPPER_TYPE,
Null AS SKU_HEIGHT,
Null AS SKU_WIDTH,
Null AS SKU_DEPTH,
cast(0 as decimal(22,4)) AS SHIPPER_HEIGHT,
Null AS SHIPPER_WIDTH,
Null AS SHIPPER_DEPTH,
CAST(CONCAT(a.WHSE_ID ,' || ', a.BLDG_ID) AS STRING) WAREHOUSE_SDUK,
CAST(a.COMPANY_NO AS STRING) AS CLIENT_SDUK,
Null AS UPS_ORDER_NUMBER,
Null AS QUANTITY,
Null AS QUANTITY_STAGED,
--CAST(a.CREATE_TSTAMP AS TIMESTAMP) AS CREATE_DATE,
cast(substr(a.CREATE_TSTAMP from 1 for 23) as timestamp) as CREATE_DATE,
--CAST(a.create_tstamp AS TIMESTAMP) AS UTC_CREATE_DATE,
CAST(a.CREATE_TSTAMP AS TIMESTAMP) AS UTC_CREATE_DATE,
--CAST(a.create_tstamp AS TIMESTAMP) AS LOFST_CREATE_DATE,
CAST(a.CREATE_TSTAMP AS TIMESTAMP) AS LOFST_CREATE_DATE,
CAST(date_format(cast(a.CREATE_TSTAMP  as timestamp),'yyyyMMdd') as int) AS CREATE_DATE_KEY,
--CAST(b.rcvd_tstamp AS TIMESTAMP) AS RECEIVED_DATE,
cast(substr(b.rcvd_tstamp from 1 for 23) as timestamp) as RECEIVED_DATE,
--from_utc_timestamp(b.rcvd_tstamp, "+00:00") AS UTC_RECEIVED_DATE,
CAST(b.rcvd_tstamp AS TIMESTAMP) AS UTC_RECEIVED_DATE,
CAST(a.receipt_no AS STRING) AS RECEIPT_NO,
CAST(a.SHIPMENT_REF_NO AS STRING) AS SHIPMENT_REF_NO,
Null AS AISLE,
Null AS ROW_ID,
Null AS TIER,
Null As PICK_DATE,
Null As UTC_PICK_DATE,
Null AS DONOT_SHIP_BEFORE_DATE,
Null AS UTC_DONOT_SHIP_BEFORE_DATE,
Null AS PENDING_QUANTITY,
Null AS DONOT_SHIP_AFTER_DATE,
Null AS UTC_DONOT_SHIP_AFTER_DATE,
'Inbound Shipments not closed >24 Hrs' KPI_NAME

from {SFTAPAC2_RCV_HDR} a 
	inner join {SFTAPAC2_PALLET_HDR} b 
		on  b.whse_id = a.whse_id
		and b.bldg_id = a.bldg_id
		and b.receipt_no = a.receipt_no
		and b.pallet_status != 'U'
where a.status_cd = 'RO'

UNION ALL

--SSIS 4 --SKUs in active location without picks > 30days-

select 

1032 AS SOURCE_SYSTEM_KEY,
CAST(pl.COMPANY_NO AS STRING) AS COMPANY_NO,
CAST(pl.WHSE_ID AS STRING) AS WHSE_ID,
CAST(pl.BLDG_ID AS STRING) AS BLDG_ID,
CAST(pl.SKU AS STRING) AS SKU,
Null AS SKU_DESC,
Null AS SHIPPER_TYPE,
Null AS SKU_HEIGHT,
Null AS SKU_WIDTH,
Null AS SKU_DEPTH,
cast(0 as decimal(22,4)) AS SHIPPER_HEIGHT,
Null AS SHIPPER_WIDTH,
Null AS SHIPPER_DEPTH,
CAST(CONCAT(pl.WHSE_ID ,' || ', pl.BLDG_ID) AS STRING) WAREHOUSE_SDUK,
CAST(pl.COMPANY_NO AS STRING) AS CLIENT_SDUK,
Null AS UPS_ORDER_NUMBER,
Null AS QUANTITY,
Null AS QUANTITY_STAGED,
Null AS CREATE_DATE,
Null AS UTC_CREATE_DATE,
Null AS LOFST_CREATE_DATE,
Null AS CREATE_DATE_KEY,
Null AS RECEIVED_DATE,
Null AS UTC_RECEIVED_DATE,
Null AS RECEIPT_NO,
Null AS SHIPMENT_REF_NO,
CAST(pick.AISLE AS STRING) AS AISLE,
CAST(pick.ROW_ID AS STRING) AS ROW_ID,
CAST(pick.TIER AS STRING) AS TIER,
--CAST(MAX(pick.pick_tstamp) AS TIMESTAMP) As PICK_DATE,
CAST(MAX(cast(substr(pick.pick_tstamp from 1 for 23) as timestamp)) AS TIMESTAMP) as PICK_DATE,
--from_utc_timestamp(MAX(pick.pick_tstamp), "+00:00") As UTC_PICK_DATE,
CAST(MAX(CAST(pick.pick_tstamp AS TIMESTAMP)) AS TIMESTAMP) AS UTC_PICK_DATE,
Null AS DONOT_SHIP_BEFORE_DATE,
Null AS UTC_DONOT_SHIP_BEFORE_DATE,
Null AS PENDING_QUANTITY,
Null AS DONOT_SHIP_AFTER_DATE,
Null AS UTC_DONOT_SHIP_AFTER_DATE,
'SKUs in active location without picks > 30days' AS KPI_NAME

from 
(
  select a.whse_id,a.company_no,a.bldg_id,a.sku
  from {SFTAPAC2_PALLET_DTL} a 
     join {SFTAPAC2_LOC_PAL} b 
  on  a.whse_id = b.whse_id
   and a.bldg_id = b.bldg_id
   and a.pallet_id = b.pallet_id
   and a.loc_group = 'PK'
   and a.loc_group = b.loc_group
   and a.loc_type = b.loc_type
   and b.aisle not in ('CPICK','RSTG')) pl
left outer join (
	select c.whse_id,c.company_no,c.bldg_id,c.sku, c.aisle, c.row_id, c.tier, c.pick_tstamp 
   from {SFTAPAC2_PCN_DTL} c 
   join {SFTAPAC2_LOCATION_INFO} d 
   on c.whse_id = d.whse_id
   and c.bldg_id = d.bldg_id
   and c.aisle = d.aisle
   and c.row_id = d.row_id
   and c.tier = d.tier
   and d.loc_group = 'PK'
   
   ) pick
     on pick.whse_id = pl.whse_id
           and pick.bldg_id = pl.bldg_id
           and pick.company_no = pl.company_no
     and pick.sku = pl.sku
group by pl.company_no, pl.whse_id, pl.bldg_id,pl.sku, pick.aisle, pick.row_id, pick.tier, pick.pick_tstamp

UNION ALL
(
--- Query 5
 with vw_loc AS (
    SELECT
        l.whse_id,
        l.bldg_id,
        round(SUM(l.cell_height * l.cell_width * l.cell_depth)/1728,2) AS loc_max_cubage
    FROM
        {SFTAPAC2_LOCATION_INFO} l
    WHERE
        l.whse_id = 'UPS'
        AND l.rcv_dock_flag <> 'Y'
        AND l.ret_dock_flag <> 'Y'
        AND l.intransit_flag <> 'Y'
        AND l.aisle NOT IN (
            'CPICK',
            'BHLOC'
        )
        AND l.stage_loc_flag <> 'Y'
    GROUP BY
        l.whse_id,
        l.bldg_id
),vw_inv AS (
    SELECT
        lp.whse_id,
        lp.bldg_id,
 pd.company_no,
       round(SUM(pd.onhand_qty * (sku_height * sku_width * sku_depth) )/1728,2) AS onhand_cubage 
    FROM
        {SFTAPAC2_LOCATION_INFO} l ,
        {SFTAPAC2_LOC_PAL} lp,
        {SFTAPAC2_PALLET_DTL} pd,
        {SFTAPAC2_SKU_PROFILE} sp
    WHERE
        l.whse_id = 'UPS'
        AND l.rcv_dock_flag <> 'Y'
        AND l.ret_dock_flag <> 'Y'
        AND l.intransit_flag <> 'Y'
        AND l.aisle NOT IN (
            'CPICK',
            'BHLOC'
        )
        AND l.stage_loc_flag <> 'Y'
        AND l.whse_id = lp.whse_id
        AND l.bldg_id = lp.bldg_id
        AND l.aisle = lp.aisle
        AND l.row_id = lp.row_id
        AND l.tier = lp.tier
        AND pd.whse_id = lp.whse_id
        AND pd.bldg_id = lp.bldg_id
        AND pd.pallet_id = lp.pallet_id
        AND pd.onhand_qty > 0
        AND sp.sku = pd.sku
        AND sp.company_no = pd.company_no
    GROUP BY
        lp.whse_id,
        lp.bldg_id,
 pd.company_no
)
SELECT 

1032 AS SOURCE_SYSTEM_KEY
,CAST(i.COMPANY_NO AS string) AS COMPANY_NO
,CAST(l.WHSE_ID as string) AS WHSE_ID
,CAST(l.BLDG_ID as string ) AS BLDG_ID
, null as SKU
, null as SKU_DESC
, null as SHIPPER_TYPE
, null as SKU_HEIGHT
, null as SKU_WIDTH
, null as SKU_DEPTH
, cast(0 as decimal(22,4)) as SHIPPER_HEIGHT
, null as SHIPPER_WIDTH
, null as SHIPPER_DEPTH
,CAST(concat(l.WHSE_ID ,' || ', l.BLDG_ID )as string) WAREHOUSE_SDUK
,CAST(i.COMPANY_NO as string) CLIENT_SDUK
, null as UPS_ORDER_NUMBER
,CAST(i.onhand_cubage AS NUMERIC(38,5)) QUANTITY
,CAST(l.loc_max_cubage AS NUMERIC(38,5)) QUANTITY_STAGED
, null as CREATE_DATE
, null as UTC_CREATE_DATE
, null as LOFST_CREATE_DATE
, null as CREATE_DATE_KEY
, null as RECEIVED_DATE
, null as UTC_RECEIVED_DATE
, null as RECEIPT_NO
, null as SHIPMENT_REF_NO
, null as AISLE
, null as ROW_ID
, null as TIER
, null as PICK_DATE
, null as UTC_PICK_DATE
, null as DONOT_SHIP_BEFORE_DATE
, null as UTC_DONOT_SHIP_BEFORE_DATE
, null as PENDING_QUANTITY
, null as DONOT_SHIP_AFTER_DATE
, null as UTC_DONOT_SHIP_AFTER_DATE
,'%Utilization (Cubage)' KPI_NAME  

FROM
    vw_loc l,
    vw_inv i
  
WHERE
    l.whse_id = i.whse_id
    AND l.bldg_id = i.bldg_id
    ) 


UNION ALL
--SSIS 7 ---1st Pick Effectiveness


SELECT 

 1032 AS SOURCE_SYSTEM_KEY
,CAST(COMPANY_NO AS string) COMPANY_NO
,CAST(WHSE_ID as string) WHSE_ID
,CAST(BLDG_ID as string ) BLDG_ID
, null as SKU
, null as SKU_DESC
, null as SHIPPER_TYPE
, null as SKU_HEIGHT
, null as SKU_WIDTH
, null as SKU_DEPTH
, cast(0 as decimal(22,4)) as SHIPPER_HEIGHT
, null as SHIPPER_WIDTH
, null as SHIPPER_DEPTH
,CAST(concat(WHSE_ID ,' || ', BLDG_ID )as string) WAREHOUSE_SDUK
,CAST(COMPANY_NO as string) CLIENT_SDUK
, null as UPS_ORDER_NUMBER
, null as QUANTITY
, null as QUANTITY_STAGED
, null as CREATE_DATE
, null as UTC_CREATE_DATE
, null as LOFST_CREATE_DATE
, null as CREATE_DATE_KEY
, null as RECEIVED_DATE
, null as UTC_RECEIVED_DATE
, null as RECEIPT_NO
, null as SHIPMENT_REF_NO
, null as AISLE
, null as ROW_ID
, null as TIER
, null as PICK_DATE
, null as UTC_PICK_DATE
, null as DONOT_SHIP_BEFORE_DATE
, null as UTC_DONOT_SHIP_BEFORE_DATE
, null as PENDING_QUANTITY
, null as DONOT_SHIP_AFTER_DATE
, null as UTC_DONOT_SHIP_AFTER_DATE
,'1st Pick Effectiveness' KPI_NAME 

from (
select whse_id,bldg_id,company_no,
count(*) as tot ,
sum(case when action in( 'NEXTSKU','ZERO_PICK') then 1 else 0 end) as  skipped
--null as skipped
From {SFTAPAC2_BATCH_PICKING_LOG}
where 
CAST(create_tstamp as date) = CAST(current_date()-1 as date)
and action in ('SAVE','NEXTSKU','ZERO_PICK')
group by whse_id,bldg_id,company_no 
)
UNION ALL
(
with vw_loc as (
select  l.whse_id,l.bldg_id,count(1) as max_loc
from {SFTAPAC2_LOCATION_INFO} l
where  l.rcv_dock_flag <>'Y'
and l.ret_dock_flag <>'Y'
and l.intransit_flag <>'Y'
and l.aisle not in ('CPICK','BHLOC')
and l.stage_loc_flag <> 'Y'
group by l.whse_id,l.bldg_id
) ,
vw_inv as (
select lp.whse_id,lp.bldg_id,pd.company_no,
count(distinct l.aisle+'||'+l.row_id+'||'+l.tier) as onhand_loc 
From {SFTAPAC2_LOCATION_INFO} l,
{SFTAPAC2_LOC_PAL} lp ,
{SFTAPAC2_PALLET_DTL} pd,
{SFTAPAC2_SKU_PROFILE} sp
where 
 l.rcv_dock_flag <>'Y'
and l.ret_dock_flag <>'Y'
and l.intransit_flag <>'Y'
and l.aisle not in ('CPICK','BHLOC')
and l.stage_loc_flag <> 'Y'
and l.whse_id = lp.whse_id
and l.bldg_id = lp.bldg_id
and l.aisle =lp.aisle
and l.row_id = lp.row_id
and l.tier = lp.tier
and pd.whse_id = lp.whse_id
and pd.bldg_id = lp.bldg_id
and pd.pallet_id = lp.pallet_id
and pd.onhand_qty >0
and sp.sku = pd.sku 
and sp.company_no =pd.company_no
group by lp.whse_id,lp.bldg_id,pd.company_no)

SELECT 

 1032 AS SOURCE_SYSTEM_KEY
,CAST(i.COMPANY_NO AS string) COMPANY_NO
,CAST(l.WHSE_ID as string) WHSE_ID
,CAST(l.BLDG_ID as string ) BLDG_ID
, null as SKU
, null as SKU_DESC
, null as SHIPPER_TYPE
, null as SKU_HEIGHT
, null as SKU_WIDTH
, null as SKU_DEPTH
, cast(0 as decimal(22,4)) as SHIPPER_HEIGHT
, null as SHIPPER_WIDTH
, null as SHIPPER_DEPTH
,CAST(concat(l.WHSE_ID ,' || ', l.BLDG_ID) AS STRING) AS WAREHOUSE_SDUK
,CAST(i.COMPANY_NO as string) CLIENT_SDUK
, null as UPS_ORDER_NUMBER
, CAST(i.onhand_loc AS NUMERIC(38,5))  as QUANTITY
, CAST(l.max_loc AS NUMERIC(38,5))  as QUANTITY_STAGED
, null as CREATE_DATE
, null as UTC_CREATE_DATE
, null as LOFST_CREATE_DATE
, null as CREATE_DATE_KEY
, null as RECEIVED_DATE
, null as UTC_RECEIVED_DATE
, null as RECEIPT_NO
, null as SHIPMENT_REF_NO
, null as AISLE
, null as ROW_ID
, null as TIER
, null as PICK_DATE
, null as UTC_PICK_DATE
, null as DONOT_SHIP_BEFORE_DATE
, null as UTC_DONOT_SHIP_BEFORE_DATE
, null as PENDING_QUANTITY
, null as DONOT_SHIP_AFTER_DATE
, null as UTC_DONOT_SHIP_AFTER_DATE
,'% Utilization (Locations)' AS KPI_NAME 
 
From vw_loc l ,vw_inv i
where l.whse_id = i.whse_id
and l.bldg_id = i.bldg_id
)
UNION ALL
(

WITH CTE AS
	 (select whse_id,bldg_id,max(shipper_height * shipper_width * shipper_depth) DIM
                    from {SFTAPAC2_SHIPPER_HEADER} sd
                    group by whse_id,bldg_id)

	 
SELECT distinct

1032 AS SOURCE_SYSTEM_KEY
,CAST(a.COMPANY_NO AS string) COMPANY_NO
,CAST(c.WHSE_ID as string) WHSE_ID
,CAST(c.BLDG_ID as string ) BLDG_ID
,CAST(a.sku AS string) as SKU
,CAST(a.sku_desc as string) as SKU_DESC
,CAST(e.shipper_Type as string) as SHIPPER_TYPE
,a.sku_height as SKU_HEIGHT
,a.sku_width as SKU_WIDTH
,a.sku_depth as SKU_DEPTH
, cast(e.shipper_height as decimal(22,4)) as SHIPPER_HEIGHT
,cast(e.shipper_width as decimal(22,4)) as SHIPPER_WIDTH
,cast(e.shipper_depth as decimal(22,4))  as SHIPPER_DEPTH
,CAST(concat(c.WHSE_ID ,' || ', c.BLDG_ID) AS STRING) AS WAREHOUSE_SDUK
,CAST(a.COMPANY_NO as string) CLIENT_SDUK
, null as UPS_ORDER_NUMBER
, null  as QUANTITY
, null  as QUANTITY_STAGED
, null as CREATE_DATE
, null as UTC_CREATE_DATE
, null as LOFST_CREATE_DATE
, null as CREATE_DATE_KEY
, null as RECEIVED_DATE
, null as UTC_RECEIVED_DATE
, null as RECEIPT_NO
, null as SHIPMENT_REF_NO
, null as AISLE
, null as ROW_ID
, null as TIER
, null as PICK_DATE
, null as UTC_PICK_DATE
, null as DONOT_SHIP_BEFORE_DATE
, null as UTC_DONOT_SHIP_BEFORE_DATE
, null as PENDING_QUANTITY
, null as DONOT_SHIP_AFTER_DATE
, null as UTC_DONOT_SHIP_AFTER_DATE
,'OVER_PACK' KPI_NAME 

fROM
     {SFTAPAC2_SKU_PROFILE} a , 
     {SFTAPAC2_PALLET_DTL} c,
     {SFTAPAC2_LOC_PAL} d,
     (select sh.whse_id,sh.bldg_id,sh.shipper_type,sh.shipper_height,sh.shipper_width,sh.shipper_depth 
     from {SFTAPAC2_SHIPPER_HEADER} sh , CTE where sh.whse_id=CTE.whse_id AND sh.bldg_id=CTE.bldg_id 
	 AND (sh.shipper_height * sh.shipper_width * sh.shipper_depth)=CTE.DIM) e
WHERE
     a.active_flag = 'Y'
     AND a.std_sku_flag = 'Y'
     and c.whse_id = e.whse_id
     and c.bldg_id = e.bldg_id
     and c.company_no = a.company_no
     and c.sku = a.sku
     and d.whse_id = c.whse_id
     and d.bldg_id = c.bldg_id
     and d.pallet_id = c.pallet_id
     and d.aisle != 'INT'
     and (a.sku_height * a.sku_width * a.sku_depth) > (e.shipper_height * e.shipper_width * e.shipper_depth)
)
UNION ALL

(
WITH TASK AS
  (SELECT DTL.WHSE_ID,
    DTL.BLDG_ID,
    DTL.COMPANY_NO,
    DTL.TASK_ID,
    DTL.SKU,
    DTL.TASK_QTY - dtl.TASK_COMPL_QTY AS PENDING_QTY,
    HDR.TASK_REF_VALUE12              AS ROUTE_TYPE,
	hdr.task_date
  FROM {SFTAPAC2_TASK_MGR_HDR} hdr,
    {SFTAPAC2_TASK_MGR_DTL} dtl
  WHERE hdr.task_unit_type              ='C'
  AND hdr.task_type                    IN('CASE_PICK','BATCH_PICK')
  AND hdr.whse_id                       = dtl.whse_id
  AND hdr.task_id                       = dtl.task_id
  AND dtl.status NOT                   IN('00','40','50')
  AND hdr.status NOT                   IN('00','40','50')
  
--AND hdr.whse_id                       ='UPS'
  --AND hdr.bldg_id                       ='OHWTC'
  --AND dtl.COMPANY_NO                    ='DYSON'
  AND DTL.TASK_QTY - dtl.TASK_COMPL_QTY > 0
  ),
  TASK_ROUTE_SUMMARY AS
  ( SELECT DISTINCT WHSE_ID ,
    BLDG_ID ,
    COMPANY_NO ,
    ROUTE_TYPE ,
    SKU
  FROM TASK
  ),
  inventory AS
  (SELECT PRZ.WHSE_ID ,
    PRZ.BLDG_ID ,
    PRZ.work_grp2_type ,
    pd.sku ,
    SUM(pd.onhand_qty)AS onhand
  FROM {SFTAPAC2_PICK_ROUTE_ZONE_GRP_MAP} prz,
    {SFTAPAC2_LOCATION_INFO} li,
    {SFTAPAC2_LOC_PAL} lp ,
    {SFTAPAC2_PALLET_DTL} pd ,
    TASK_ROUTE_SUMMARY T
  WHERE prz.whse_id      = T.WHSE_ID
  AND prz.work_grp2_type = T.ROUTE_TYPE
  AND prz.zone_type      ='I'
  AND prz.whse_id        = li.whse_id
  AND prz.bldg_id        = li.bldg_id
  AND li.zone_grp_pick   =
    CASE
      WHEN prz.zone_group > ' '
      THEN prz.zone_group
      ELSE li.zone_grp_pick
    END
  AND li.zone_id_pick =
    CASE
      WHEN prz.zone_id > ' '
      THEN prz.zone_id
      ELSE li.zone_id_pick
    END
  AND li.whse_id    = lp.whse_id
  AND li.bldg_id    = lp.bldg_id
  AND li.aisle      = lp.aisle
  AND li.row_id     = lp.row_id
  AND li.tier       = lp.tier
  AND lp.whse_id    = pd.whse_id
  AND lp.bldg_id    = pd.bldg_id
  AND lp.pallet_id  = pd.pallet_id
  AND PD.WHSE_ID    = T.WHSE_ID
  AND PD.BLDG_ID    = T.BLDG_ID
  AND PD.COMPANY_NO = T.COMPANY_NO
  AND PD.SKU        = T.SKU
  AND pd.status_cd1 ='OP'
  GROUP BY PRZ.WHSE_ID ,
    PRZ.BLDG_ID ,
    PRZ.work_grp2_type ,
    pd.sku
  )

SELECT 

1032 AS SOURCE_SYSTEM_KEY
,CAST(COMPANY_NO AS string) COMPANY_NO
,CAST(WHSE_ID as string) WHSE_ID
,CAST(BLDG_ID as string ) BLDG_ID
,CAST(sku AS string) as SKU
,null as SKU_DESC
,null as SHIPPER_TYPE
,null as SKU_HEIGHT
,null as SKU_WIDTH
,null as SKU_DEPTH
,cast(0 as decimal(22,4)) as SHIPPER_HEIGHT
,null as SHIPPER_WIDTH
,null as SHIPPER_DEPTH
,CAST(concat(WHSE_ID ,' || ', BLDG_ID) AS STRING) AS WAREHOUSE_SDUK
,CAST(COMPANY_NO as string) CLIENT_SDUK
, null as UPS_ORDER_NUMBER
, SUM(TASK_QTY)  as QUANTITY
, null  as QUANTITY_STAGED
, null as CREATE_DATE
, null as UTC_CREATE_DATE
, null as LOFST_CREATE_DATE
, null as CREATE_DATE_KEY
, null as RECEIVED_DATE
, null as UTC_RECEIVED_DATE
, null as RECEIPT_NO
, null as SHIPMENT_REF_NO
, null as AISLE
, null as ROW_ID
, null as TIER
, null as PICK_DATE
, null as UTC_PICK_DATE
, null as DONOT_SHIP_BEFORE_DATE
, null as UTC_DONOT_SHIP_BEFORE_DATE
, null as PENDING_QUANTITY
, null as DONOT_SHIP_AFTER_DATE
, null as UTC_DONOT_SHIP_AFTER_DATE
,'Case pick task with insufficient inventory in reserve' KPI_NAME 


FROM
  (SELECT T.TASK_ID,
    T.WHSE_ID ,
    T.BLDG_ID ,
    T.COMPANY_NO,
    T.SKU,
    T.ROUTE_TYPE ,
    T.PENDING_QTY  AS TASK_QTY, 
    t.task_date,
    nvl(I.ONHAND,'') AS TOTAL_ONHAND,
    SUM(T.PENDING_QTY) OVER(PARTITION BY T.WHSE_ID , T.BLDG_ID ,T.COMPANY_NO,T.SKU, T.ROUTE_TYPE) AS CUMM_SKU_QTY
  FROM TASK T
  LEFT OUTER JOIN INVENTORY I 
  ON T.WHSE_ID     = I.WHSE_ID
  AND T.BLDG_ID    = I.BLDG_ID
  AND T.ROUTE_TYPE = I.WORK_GRP2_TYPE
  AND T.SKU        = I.SKU
  ) asd
WHERE TOTAL_ONHAND < CUMM_SKU_QTY
GROUP BY 
WHSE_ID,
BLDG_ID,
  COMPANY_NO,
  ROUTE_TYPE,
  TASK_ID,
  SKU
ORDER BY WHSE_ID,
  BLDG_ID,
  COMPANY_NO,
  ROUTE_TYPE,
  --task_date,
  SKU

)
)
select 

 cast(SOURCE_SYSTEM_KEY as int) as SOURCE_SYSTEM_KEY
, cast(COMPANY_NO as string) as COMPANY_NO
, cast(WHSE_ID as string) as WHSE_ID
, cast(BLDG_ID as string) as BLDG_ID
, cast(SKU as string) as SKU
, cast(SKU_DESC as string) as SKU_DESC
, cast(SHIPPER_TYPE as string) as SHIPPER_TYPE
, cast(SKU_HEIGHT as decimal(22,4)) as SKU_HEIGHT
, cast(SKU_WIDTH as decimal(22,4)) as SKU_WIDTH
, cast(SKU_DEPTH as decimal(22,4)) as SKU_DEPTH
, cast(SHIPPER_HEIGHT as decimal(22,4)) as SHIPPER_HEIGHT
, cast(SHIPPER_WIDTH as decimal(22,4)) as SHIPPER_WIDTH
, cast(SHIPPER_DEPTH as decimal(22,4)) as SHIPPER_DEPTH
, cast(WAREHOUSE_SDUK as string) as WAREHOUSE_SDUK
, cast(null as decimal(18,0)) as WAREHOUSE_KEY
, cast(CLIENT_SDUK as string) as CLIENT_SDUK
, cast(null as decimal(18,0)) as CLIENT_KEY
, cast(KPI_NAME as string) as KPI_NAME
, cast(null as decimal(18,0)) as ETL_BATCH_NUMBNER
, cast(null as timestamp) as ETL_OPS_DATE
, cast(UPS_ORDER_NUMBER as string) as UPS_ORDER_NUMBER
, cast(ROW_ID as string) as ROW_ID
, cast(AISLE as string) as AISLE
, cast(TIER as string) as TIER
, cast(QUANTITY as decimal(22,4)) as QUANTITY
, cast(QUANTITY_STAGED as decimal(22,4)) as QUANTITY_STAGED
, cast(PENDING_QUANTITY as decimal(22,4)) as PENDING_QUANTITY
--, cast(CREATE_DATE as timestamp) as CREATE_DATE
,cast(substr(CREATE_DATE from 1 for 23) as timestamp) as CREATE_DATE
--, cast(UTC_CREATE_DATE as timestamp) as UTC_CREATE_DATE
,CAST(UTC_CREATE_DATE AS TIMESTAMP) AS UTC_CREATE_DATE
--, cast(LOFST_CREATE_DATE as timestamp) as LOFST_CREATE_DATE
,CAST(LOFST_CREATE_DATE AS TIMESTAMP) AS LOFST_CREATE_DATE
, cast(CREATE_DATE_KEY as int) as CREATE_DATE_KEY
--, cast(RECEIVED_DATE as timestamp) as RECEIVED_DATE
,cast(substr(RECEIVED_DATE from 1 for 23) as timestamp) as RECEIVED_DATE
--, cast(UTC_RECEIVED_DATE as timestamp) as UTC_RECEIVED_DATE
,CAST(UTC_RECEIVED_DATE AS TIMESTAMP) AS UTC_RECEIVED_DATE
, cast(RECEIPT_NO as string) as RECEIPT_NO
, cast(SHIPMENT_REF_NO as string) as SHIPMENT_REF_NO
--, cast(PICK_DATE as timestamp) as PICK_DATE
,cast(substr(PICK_DATE from 1 for 23) as timestamp) as PICK_DATE
--, cast(UTC_PICK_DATE as timestamp) as UTC_PICK_DATE
,CAST(UTC_PICK_DATE AS TIMESTAMP) AS UTC_PICK_DATE
--, cast(DONOT_SHIP_BEFORE_DATE as timestamp) as DONOT_SHIP_BEFORE_DATE
,cast(substr(DONOT_SHIP_BEFORE_DATE from 1 for 23) as timestamp) as DONOT_SHIP_BEFORE_DATE
--, cast(UTC_DONOT_SHIP_BEFORE_DATE as timestamp) as UTC_DONOT_SHIP_BEFORE_DATE
,CAST(UTC_DONOT_SHIP_BEFORE_DATE AS TIMESTAMP) AS UTC_DONOT_SHIP_BEFORE_DATE
--, cast(DONOT_SHIP_AFTER_DATE as timestamp) as DONOT_SHIP_AFTER_DATE
,cast(substr(DONOT_SHIP_AFTER_DATE from 1 for 23) as timestamp) as DONOT_SHIP_AFTER_DATE
--, cast(UTC_DONOT_SHIP_AFTER_DATE as timestamp) as UTC_DONOT_SHIP_AFTER_DATE
,CAST(UTC_DONOT_SHIP_AFTER_DATE AS TIMESTAMP) AS UTC_DONOT_SHIP_AFTER_DATE
, cast(null as string) as USERS
, cast(null as string) as TOTES
, cast(0 as int) as is_deleted


from cte_all

    """.format(**source_tables_sftapac2,hwm=hwm,days_back=days_back,part_key=part_key)
    return query

# COMMAND ----------

# DBTITLE 1,MAIN NEW
def main_new():
    logger.info('Main function is running')
    
    ############################ notebook Variable #################################################
    schema=silver_db
    table_name = 'ops_kpi_load'
    target_table = f'{schema}.{table_name}'
    source='SFTAPAC2'
    ################################################################################################
    
    
    ############################ ETL AUDIT #########################################################
    pid = get_pid()
    logger.info(f"pid: {pid}")
    audit_result['process_id'] = pid
    audit_result['process_name'] = 'ops_kpi_load'  ####Notebook name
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
        
        
        logger.debug("Adding audit columns")
        src_df = add_audit_columns(src_df, pid,datetime.now(),datetime.now())
                

        ############################ SCD1 processing #####################################################
        logger.info('Overwriting data to delta table')
        src_df.write.format("delta").mode("overwrite").option("replaceWhere",  "SOURCE_SYSTEM_KEY = 1032").saveAsTable(target_table)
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
#         optimize(schema=schema,table_name=table_name,start_time=start_time,pid=pid,override=override_optimize,sourcesystemkey='1032')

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

# MAGIC %sql select count(*) from sc360_silver.ops_kpi_load where SOURCE_SYSTEM_KEY=1032

# COMMAND ----------

# MAGIC %md ###END
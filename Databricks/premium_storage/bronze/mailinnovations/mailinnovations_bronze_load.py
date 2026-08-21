# Databricks notebook source
# MAGIC %md
# MAGIC <b>Versions</b>          
# MAGIC c1.0  SC360 UPS IT Dev Team - created Delta Live Tables notebook for MailInnovations bronze load
# MAGIC <br> Timezone- Sourav 
# MAGIC <br> V1.0 Null Zip code reprocessing for Timezone - Sourav
# MAGIC
# MAGIC <b>TODO</b>          
# MAGIC * File Modification Time (from ADLS) vs File Create Date (from MI Header row)
# MAGIC * map Scan_Event_Codes
# MAGIC * Carrier Code
# MAGIC | TCS UC V0.1 | path parameterized |

# COMMAND ----------

from pyspark.sql.types import StructType,StructField,ArrayType,IntegerType,StringType,TimestampType,DecimalType
import json
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime

# COMMAND ----------

spark.conf.set("spark.databricks.delta.properties.defaults.enableChangeDataFeed","true")

# COMMAND ----------



# COMMAND ----------

mailinnovations_interface_landing_incremental = spark.conf.get("mypipeline.mailinnovations_interface_landing_incremental")
mailinnovations_bronze_tables = spark.conf.get("mypipeline.mailinnovations_bronze_tables")
mailinnovations_dlt_errorFiles_initial = spark.conf.get("mypipeline.mailinnovations_dlt_errorFiles_initial")
mailinnovations_dlt_errorFiles_incremental = spark.conf.get("mypipeline.mailinnovations_dlt_errorFiles_incremental")

# COMMAND ----------

MI_schema = StructType([ 
    StructField("CH",StringType()),
    StructField("Customer_USPS_Tracking_Num",StringType()),
    StructField("Over_Labeled_USPS_Tracking_Num",StringType()),
    StructField("MMI_Number",StringType()),
    StructField("IMB_Number",StringType()),
    StructField("MI_Customer_ID",StringType()),
    StructField("Customer_Order_PackageID_Num",StringType()),
    StructField("MI_Assigned_Sequence_Num",StringType()),
    StructField("Package_Weight",StringType()),
    StructField("Cost_Center",StringType()),
    StructField("Cost_Center2",StringType()),
    StructField("Service_Type",StringType()),
    StructField("Receipt_Date",StringType()),
    StructField("Scan_Event_Code",StringType()),
    StructField("Scan_Event_Desc",StringType()),
    StructField("Scan_Event_Date",StringType()),
    StructField("Scan_Event_Time",StringType()),
    StructField("Scan_Event_City",StringType()),
    StructField("Scan_Event_State",StringType()),
    StructField("Scan_Event_ZIP",StringType()),
    StructField("Scan_Event_Country",StringType()),
    StructField("Shipper_Address",StringType()),
    StructField("Shipper_Address2",StringType()),
    StructField("Shipper_City",StringType()),
    StructField("Shipper_State",StringType()),
    StructField("Shipper_ZIP",StringType()),
    StructField("Shipper_Country",StringType()),
    StructField("Consignee_Address",StringType()),
    StructField("Consignee_Address2",StringType()),
    StructField("Consignee_City",StringType()),
    StructField("Consignee_State",StringType()),
    StructField("Consignee_ZIP",StringType()),
    StructField("Consignee_Country",StringType()),
	StructField("Estimated_Delivery_Date",StringType())])

# COMMAND ----------

def getOrderPlacedDate(Scan_Event_Code,Scan_Event_Date,Scan_Event_Time):
    if Scan_Event_Code=='MP' or Scan_Event_Code=='ML' :
        datetime_str=Scan_Event_Date + ' ' + Scan_Event_Time
        datetime_object = datetime.strptime(datetime_str, '%Y%m%d %H:%M')
        return datetime_object.isoformat()
    else:
        return None
    #  V1.0 starts
def getOrderPlacedDateCountry(Scan_Event_Code,Shipper_Country):
    if Scan_Event_Code=='MP' or Scan_Event_Code=='ML' :
        op_country_str=Shipper_Country
        return op_country_str
    else:
        return None

def getOrderPlacedDateZip(Scan_Event_Code,Shipper_ZIP):
    if Scan_Event_Code=='MP' or Scan_Event_Code=='ML' :
         op_zip_str=Shipper_ZIP
         return op_zip_str
    else:
        return None   
    # V1.0 ends		
def getOrderReceivedDate(Scan_Event_Code,Scan_Event_Date,Scan_Event_Time):
    if Scan_Event_Code=='ZS' :
        datetime_str=Scan_Event_Date + ' ' + Scan_Event_Time
        datetime_object = datetime.strptime(datetime_str, '%Y%m%d %H:%M')
        return datetime_object.isoformat()
    else:
        return None
    #V1.0 starts
def getOrderReceivedDateCountry(Scan_Event_Code,Scan_Event_Country):
    if Scan_Event_Code=='ZS' :
        or_country_str=Scan_Event_Country
        return or_country_str
    else:
        return None
    
def getOrderReceivedDateZip(Scan_Event_Code,Scan_Event_ZIP):
    if Scan_Event_Code=='ZS' :
        or_zip_str=Scan_Event_ZIP
        return or_zip_str
    else:
        return None     
#V1.0 ends
def getPickupDate(Scan_Event_Code,Scan_Event_Date,Scan_Event_Time):
    if Scan_Event_Code=='VS':
        datetime_str=Scan_Event_Date + ' ' + Scan_Event_Time
        datetime_object = datetime.strptime(datetime_str, '%Y%m%d %H:%M')
        return datetime_object.isoformat()
    else:
        return None
    #V1.0 starts
def getPickupDateCountry(Scan_Event_Code,Shipper_Country):
    if Scan_Event_Code=='VS':
        sd_pick_country_str=Shipper_Country
        return sd_pick_country_str
    else:
        return None    

def getPickupDateZip(Scan_Event_Code,Shipper_ZIP):
    if Scan_Event_Code=='VS':
        sd_pick_postal_str=Shipper_ZIP
        return sd_pick_postal_str
    else:
        return None     
# V1.0 ends		
def getDeliveryDate(Scan_Event_Code,Scan_Event_Date,Scan_Event_Time):
    if Scan_Event_Code=='YC':
        datetime_str=Scan_Event_Date + ' ' + Scan_Event_Time
        datetime_object = datetime.strptime(datetime_str, '%Y%m%d %H:%M')
        return datetime_object.isoformat()
    else:
        return None
   #V1.0 starts 
def getDeliveryDateCountry(Scan_Event_Code,Consignee_Country):
    if Scan_Event_Code=='YC':
        sd_delv_country_str=Consignee_Country
        return sd_delv_country_str
    else:
        return None

def getDeliveryDateZip(Scan_Event_Code,Consignee_ZIP):
    if Scan_Event_Code=='YC':
        sd_delv_postal_str=Consignee_ZIP
        return sd_delv_postal_str
    else:
        return None       
    
def getScanDate(Scan_Event_Date,Scan_Event_Time):
    datetime_str=Scan_Event_Date + ' ' + Scan_Event_Time
    datetime_object = datetime.strptime(datetime_str, '%Y%m%d %H:%M')
    return datetime_object.isoformat()

def getScheduledDeliveryDate(Estimated_Delivery_Date):
    if Estimated_Delivery_Date != None:
        datetime_object = datetime.strptime(Estimated_Delivery_Date, '%Y%m%d')
        return datetime_object.isoformat()
    else:
        return None


# COMMAND ----------

import dlt
import json
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.functions import col

data_path = f"{mailinnovations_interface_landing_incremental}" # TCS UC V0.1
#data_path = "/mnt/premium_storage/sc360/primary/sasc360int/inbound/mailinnovations/incremental/"
#data_path = "/mnt/sail/interface/inbound/mailinnovations/20230901"
@dlt.view(name = 'dlt_mailinnovations_source_data_view')
def df_source_data():
    df_source_data = (spark.readStream.format("cloudFiles")
            .option("multiLine", "true")
            .option("cloudFiles.format","csv")
            .option("delimiter", "\t")
            .schema(MI_schema)
            .load(data_path)
            .selectExpr("*", "_metadata.file_name AS FILE_NAME","_metadata.file_path AS FILE_PATH", "_metadata.file_modification_time AS FILE_CREATION_DTM")
            .withColumn("SOURCE_SYSTEM",lit("MAILINNOVATIONS"))
            .withColumn("SOURCE_SYSTEM_KEY",lit(1030))
            # .withColumn("ORDER_NUMBER",col("Customer_USPS_Tracking_Num"))
            .withColumn("ORDER_NUMBER",coalesce(col("Customer_USPS_Tracking_Num"),col("Over_Labeled_USPS_Tracking_Num")))
            .withColumn("CUSTOMER_ACCOUNT_NUMBER",col("MI_Customer_ID"))
        )

    df_source_data = df_source_data.filter(col(df_source_data.columns[0]) == 'D1')
    df_source_data=  df_source_data.where((col(df_source_data.columns[5]).isin ('29984','30419','31177','32827','32830','33013','33014')))
    return df_source_data

# COMMAND ----------

# DBTITLE 1,PIC_TRK_V3
#raw source view to load data to target table
@dlt.view(name = 'dlt_mailinnovations_pic_trk_view_v3')
def dlt_mailinnovations_order_detail_fun():
    getOrderPlacedDateUDF = udf(lambda x,y,z:getOrderPlacedDate(x,y,z),StringType())
    df_order = (dlt.read_stream("dlt_mailinnovations_source_data_view")
                .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
                .withColumn("ORDER_PLACED_DATE",lit(getOrderPlacedDateUDF(col("Scan_Event_Code"),col("Scan_Event_Date"),col("Scan_Event_Time"))))
                .withColumn("PIC_TRK_SDUK",
                                concat(col("ORDER_NUMBER")
                                       ,lit(" | ")
                                       ,col("Scan_Event_Code")
                                       ,lit(" | ")
                                       ,col("Scan_Event_Date")
                                       ,lit(" | ")
                                       ,col("Scan_Event_Time")
                                       ,lit(" | ")
                                       ,col("FILE_NAME")
                                       ,lit(" | ")
                                       ,col("FILE_PATH")
                                       ,lit(" | ")
                                       ,col("SOURCE_SYSTEM")
                                       ,lit(" | ")
                                       ,col("SOURCE_SYSTEM_KEY")
                                    )
                            )
                )
               
    return df_order

#create the order_details target table
dlt.create_streaming_table(name = "mailinnovations_pic_trk_v3",
                                 comment = "Creates a table to apply changes on from source as a merge",
      table_properties={"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
                        "pipelines.autoOptimize.managed":'true',
                        "pipelines.reset.allowed":"true"
                        ,"pipelines.delta.enableChangeDataFeed":"true"
                       },
            #path="/mnt/premium_storage/sc360/primary/sasc360/sc360/bronze/bronze_mailinnovations/mailinnovations_pic_trk_v3")
            path=f"{mailinnovations_bronze_tables}/mailinnovations_pic_trk_v3")# TCS UC V0.1
dlt.apply_changes(target='mailinnovations_pic_trk_v3',
                  source='dlt_mailinnovations_pic_trk_view_v3',
                  keys=['PIC_TRK_SDUK'],
                  sequence_by='FILE_CREATION_DTM',
                  ignore_null_updates = True                  
                 )

# COMMAND ----------

# DBTITLE 1,ORDER_DETAILS
#order_details_view to load data to target table
@dlt.view(name = 'dlt_mailinnovations_order_details_view')
def dlt_mailinnovations_order_detail_fun():
    getOrderPlacedDateUDF = udf(lambda x,y,z:getOrderPlacedDate(x,y,z),StringType())
    getOrderPlacedDateCountryUDF = udf(lambda x,y:getOrderPlacedDateCountry(x,y),StringType())  #V1.0
    getOrderPlacedDateZipUDF = udf(lambda x,y:getOrderPlacedDateZip(x,y),StringType())  #V1.0
    getOrderReceivedDateUDF = udf(lambda x,y,z:getOrderReceivedDate(x,y,z),StringType())
    getOrderReceivedDateCountryUDF = udf(lambda x,y:getOrderReceivedDateCountry(x,y),StringType()) #V1.0
    getOrderReceivedDateZipUDF = udf(lambda x,y:getOrderReceivedDateZip(x,y),StringType())  #V1.0
    df_order = (dlt.read_stream("dlt_mailinnovations_source_data_view")
                .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
                # .withColumn("ORDER_PLACED_DATE",current_timestamp())
                .withColumn("ORDER_PLACED_DATE",getOrderPlacedDateUDF(col("Scan_Event_Code"),col("Scan_Event_Date"),col("Scan_Event_Time")))
                .withColumn("ORDER_RECEIVED_DATE",getOrderReceivedDateUDF(col("Scan_Event_Code"),col("Scan_Event_Date"),col("Scan_Event_Time")))
                .withColumn("TZ_ORDER_RECEIVED_COUNTRY_CD",getOrderReceivedDateCountryUDF(col("Scan_Event_Code"),col("Scan_Event_Country")))
                .withColumn("TZ_ORDER_RECEIVED_POSTAL_CD",getOrderReceivedDateZipUDF(col("Scan_Event_Code"),col("Scan_Event_ZIP")))
                .withColumn("TZ_ORDER_PLACED_COUNTRY_CD",getOrderPlacedDateCountryUDF(col("Scan_Event_Code"),col("Shipper_Country")))
                .withColumn("TZ_ORDER_PLACED_POSTAL_CD",getOrderPlacedDateZipUDF(col("Scan_Event_Code"),col("Shipper_ZIP")))
                )
                
    df_order= df_order.select(concat(col("ORDER_NUMBER"),lit(" | "),col("SOURCE_SYSTEM"),lit(" | "),col("SOURCE_SYSTEM_KEY")).alias("ORDER_DETAILS_SDUK"),
                    "ORDER_NUMBER",
                    "CUSTOMER_ACCOUNT_NUMBER",
                    "ORDER_PLACED_DATE",
                    "TZ_ORDER_PLACED_COUNTRY_CD", #V1.0
                    "TZ_ORDER_PLACED_POSTAL_CD", #V1.0
                    date_format("ORDER_PLACED_DATE", "yyyy-MM").alias("ORDER_PLACED_DATE_MONTH_KEY"),
                    date_format("ORDER_PLACED_DATE", "yyyy-MM-dd").alias("ORDER_PLACED_DATE_KEY"),
                    "ORDER_RECEIVED_DATE",
                    "TZ_ORDER_RECEIVED_COUNTRY_CD", #V1.0 
                    "TZ_ORDER_RECEIVED_POSTAL_CD", #V1.0
                    "Scan_Event_State", #Timezone
                    "Scan_Event_City",  #Timezone
                    "Scan_Event_ZIP",   #Timezone
                    "Scan_Event_Country",#Timezone 
                    "SOURCE_SYSTEM",
                    "SOURCE_SYSTEM_KEY",
                    "FILE_CREATION_DTM",                    
                    date_format("FILE_CREATION_DTM", "yyyy-MM").alias("CREATION_MONTH_KEY"),
                    date_format("FILE_CREATION_DTM", "yyyy-MM-dd").alias("CREATION_DATE_KEY"),
                    "FILE_NAME",
                    "DL_UPDATE_TIMESTAMP")   
                           
    return df_order

#create the order_details target table
dlt.create_streaming_table(name = "mailinnovations_order_details",
                                 comment = "Creates a table to apply changes on from source as a merge",
      table_properties={"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
                        "pipelines.autoOptimize.managed":'true',
                        "pipelines.reset.allowed":"true"
                        ,"pipelines.delta.enableChangeDataFeed":"true"
                       },
            #path="/mnt/premium_storage/sc360/primary/sasc360/sc360/bronze/bronze_mailinnovations/mailinnovations_order_details")
            path=f"{mailinnovations_bronze_tables}/mailinnovations_order_details") # TCS UC V0.1
            
dlt.apply_changes(target='mailinnovations_order_details',
                  source='dlt_mailinnovations_order_details_view',
                  keys=['ORDER_NUMBER'],
                  sequence_by='FILE_CREATION_DTM',
                  ignore_null_updates = True                  
                 )

# COMMAND ----------

# DBTITLE 1,SHIPMENT_DETAILS
#shipment_details_view to load data to target table
@dlt.view(name = 'dlt_mailinnovations_shipment_details_view')
def dlt_mailinnovations_shipment_details_fun():

    getDeliveryDateUDF = udf(lambda x,y,z:getDeliveryDate(x,y,z),StringType())
    getPickupDateUDF = udf(lambda x,y,z:getPickupDate(x,y,z),StringType())
    getScheduledDeliveryDateUDF = udf(lambda x:getScheduledDeliveryDate(x),StringType())
    getPickupDateCountryUDF = udf(lambda x,y:getPickupDateCountry(x,y),StringType())  #V1.0
    getPickupDateZipUDF = udf(lambda x,y:getPickupDateZip(x,y),StringType())  #V1.0
    getDeliveryDateCountryUDF = udf(lambda x,y:getDeliveryDateCountry(x,y),StringType())  #V1.0
    getDeliveryDateZipUDF = udf(lambda x,y:getDeliveryDateZip(x,y),StringType())  #V1.0
    df_shipment_details = (dlt.read_stream("dlt_mailinnovations_source_data_view")
                .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
                .withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
                .withColumn("SCHEDULED_DELIVERY_DATE_TIME",lit(""))
                .withColumn("RESCHEDULED_DELIVERY_DATE_TIME",lit(""))
                .withColumn("EARLIEST_DELIVERY_DATE_TIME",lit(""))
                .withColumn("LATEST_DELIVERY_DATE_TIME",lit(""))
                .withColumn("PICKUP_DATE_TIME",lit(""))
                .withColumn("CARRIER_CODE",lit("MAIL INNOVATIONS"))
                .withColumn("CARRIER_NAME",lit("Mail Innovations"))
                .withColumn("CARRIER_TYPE",lit("MAIL INNOVATIONS"))
                .withColumn("TRANSPORTATION_MODE",lit(""))
                .withColumn("SERVICE_CODE",col("Service_Type"))
                .withColumn("SERVICE_DESCRIPTION",col("Service_Type"))
                .withColumn("CARRIER_SERVICE_CODE",col("Service_Type"))
                .withColumn("CARRIER_SERVICE_DESCRIPTION",col("Service_Type"))
                .withColumn("PACKAGE_WEIGHT",col("Package_Weight"))
                .withColumn("SATURDAY_DELIVERY_FLAG",lit(""))
                .withColumn("HANDLING_CODE",lit(""))
                .withColumn("HANDLING_DESCRIPTION",lit(""))              
                .withColumn("ACTUAL_SHIPMENT_DATE",lit(""))
                .withColumn("ACTUAL_DELIVERY_DATE",getDeliveryDateUDF(col("Scan_Event_Code"),col("Scan_Event_Date"),col("Scan_Event_Time")))
                .withColumn("LOAD_EARLIEST_PICKUP_DATE",getPickupDateUDF(col("Scan_Event_Code"),col("Scan_Event_Date"),col("Scan_Event_Time")))
                .withColumn("SCHEDULED_DELIVERY_DATE",getScheduledDeliveryDateUDF(col("Estimated_Delivery_Date")))
                #V1.0 starts
                .withColumn("TZ_ACTUAL_DELIVERY_COUNTRY_CD",getDeliveryDateCountryUDF(col("Scan_Event_Code"),col("Consignee_Country")))
                .withColumn("TZ_ACTUAL_DELIVERY_POSTAL_CD",getDeliveryDateZipUDF(col("Scan_Event_Code"),col("Consignee_ZIP")))
                .withColumn("TZ_EARLIEST_PICKUP_COUNTRY_CD",getPickupDateCountryUDF(col("Scan_Event_Code"),col("Shipper_Country")))
                .withColumn("TZ_EARLIEST_PICKUP_POSTAL_CD",getPickupDateZipUDF(col("Scan_Event_Code"),col("Shipper_ZIP")))
                #V1.0 ends
                ) 

    df_shipment_details = df_shipment_details.select(concat("SHIPMENT_NUMBER",lit(" | "),col("SOURCE_SYSTEM"),lit(" | "),col("SOURCE_SYSTEM_KEY")).alias("SHIPMENT_DETAILS_SDUK")
        ,concat("SHIPMENT_NUMBER",lit(" | "),col("SOURCE_SYSTEM"),lit(" | "),col("SOURCE_SYSTEM_KEY")).alias("ORDER_DETAILS_SDUK"),
                    "SHIPMENT_NUMBER",
                    "SCHEDULED_DELIVERY_DATE_TIME",
                    "RESCHEDULED_DELIVERY_DATE_TIME",
                    "EARLIEST_DELIVERY_DATE_TIME",
                    "LATEST_DELIVERY_DATE_TIME",
                    "TZ_ACTUAL_DELIVERY_COUNTRY_CD",  #V1.0
                    "TZ_ACTUAL_DELIVERY_POSTAL_CD", #V1.0
                    "TZ_EARLIEST_PICKUP_COUNTRY_CD", #V1.0
                    "TZ_EARLIEST_PICKUP_POSTAL_CD", #V1.0
                    "Scan_Event_State",  #Timezone
                    "Scan_Event_City",   #Timezone
                    "Scan_Event_ZIP",    #Timezone
                    "Scan_Event_Country", #Timezone
                    "PICKUP_DATE_TIME",
                    "CARRIER_CODE",
                    "CARRIER_NAME",
                    "CARRIER_TYPE",
                    "TRANSPORTATION_MODE",
                    "SERVICE_CODE",
                    "SERVICE_DESCRIPTION",
                    "CARRIER_SERVICE_CODE",
                    "CARRIER_SERVICE_DESCRIPTION",
                    "PACKAGE_WEIGHT",
                    "SATURDAY_DELIVERY_FLAG",
                    "HANDLING_CODE",
                    "HANDLING_DESCRIPTION",
                    "ACTUAL_SHIPMENT_DATE",
                    "ACTUAL_DELIVERY_DATE",
                    "LOAD_EARLIEST_PICKUP_DATE",
                    "SCHEDULED_DELIVERY_DATE",
                    "SOURCE_SYSTEM",
                    "SOURCE_SYSTEM_KEY",
                    "FILE_CREATION_DTM",                    
                    date_format("FILE_CREATION_DTM", "yyyy-MM").alias("CREATION_MONTH_KEY"),
                    date_format("FILE_CREATION_DTM", "yyyy-MM-dd").alias("CREATION_DATE_KEY"),
                    "FILE_NAME",
                    "DL_UPDATE_TIMESTAMP")               
                           
    return df_shipment_details

#create the shipment_details target table
dlt.create_streaming_table(name = "mailinnovations_shipment_details",
                                 comment = "Creates a table to apply changes on from source as a merge",
      table_properties={"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
                        "pipelines.autoOptimize.managed":'true',
                        "pipelines.reset.allowed":"true"
                        ,"pipelines.delta.enableChangeDataFeed":"true"
                       },
            #path="/mnt/premium_storage/sc360/primary/sasc360/sc360/bronze/bronze_mailinnovations/mailinnovations_shipment_details")
            path=f"{mailinnovations_bronze_tables}/mailinnovations_shipment_details") # TCS UC V0.1   
dlt.apply_changes(target='mailinnovations_shipment_details',
                  source='dlt_mailinnovations_shipment_details_view',
                  keys=['SHIPMENT_NUMBER'],
                  sequence_by='FILE_CREATION_DTM',
                  ignore_null_updates = True
                 )


# COMMAND ----------

# DBTITLE 1,SHIPMENT_ACTIVITIES
@dlt.view(name = 'dlt_mailinnovations_shipment_activities_view')
def dlt_mailinnovations_shipment_activities_fun():
    getScanDateUDF = udf(lambda x,y:getScanDate(x,y),StringType())
    df_shipment_activities = (dlt.read_stream("dlt_mailinnovations_source_data_view")
                .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
                .withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
                .withColumn("CITY",col("Scan_Event_City"))
                .withColumn("STATE_PROVINCE",col("Scan_Event_State"))
                .withColumn("POSTAL_CODE",col("Scan_Event_ZIP"))
                .withColumn("COUNTRY",col("Scan_Event_Country"))
                .withColumn("LATITUDE",lit(""))
                .withColumn("LONGITUDE",lit(""))
                .withColumn("EXCEPTION_REASON_CODE",lit(""))
                .withColumn("EXCEPTION_REASON_DESCRIPTION",lit(""))
                .withColumn("EXCEPTION_STATUS_CODE",lit(""))
                .withColumn("EXCEPTION_RESCHEDULED_DELIVERY_DATE_TIME",lit(""))
                .withColumn("EXCEPTION_STATUS_DESCRIPTION",lit(""))
                .withColumn("EXCEPTION_RESOLUTION_CODE",lit(""))
                .withColumn("EXCEPTION_RESOLUTION_DESCRIPTION",lit(""))
                .withColumn("POD_SIGNATURE_TEXT",lit(""))
                .withColumn("POD_SIGNATURE_IMAGE",lit(""))
                .withColumn("ACTUAL_DELIVERY_DATE_TIME",lit(""))
                .withColumn("ACTIVITY_ID",lit(""))
                .withColumn("TYPE",lit(""))
                .withColumn("TYPE_DESCRIPTION",lit(""))
                .withColumn("ACTIVITY_SUBTYPE",col("Scan_Event_Code"))
                .withColumn("ACTIVITY_SUBTYPE_DESCRIPTION",col("Scan_Event_Desc"))
                .withColumn("GMT_DATE_TIME",getScanDateUDF(col("Scan_Event_Date"),col("Scan_Event_Time")))
                .withColumn("GMT_OFFSET",lit(""))
                .withColumn("LOCAL_DATE_TIME",getScanDateUDF(col("Scan_Event_Date"),col("Scan_Event_Time")))
                )

    df_shipment_activities = df_shipment_activities.select(
		concat(col("SHIPMENT_NUMBER"),lit(" | "),col("TYPE"),lit(" | "),col("ACTIVITY_SUBTYPE_DESCRIPTION"),lit(" | "),col("SOURCE_SYSTEM"),lit(" | "),col("SOURCE_SYSTEM_KEY")).alias("SHIPMENT_ACTIVITIES_SDUK"),
		concat(col("SHIPMENT_NUMBER"),lit(" | "),col("SOURCE_SYSTEM"),lit(" | "),col("SOURCE_SYSTEM_KEY")).alias("SHIPMENT_DETAILS_SDUK"),
		"SHIPMENT_NUMBER",
		"ACTIVITY_ID",
		"TYPE",
		"TYPE_DESCRIPTION",
		"ACTIVITY_SUBTYPE",
		"ACTIVITY_SUBTYPE_DESCRIPTION",
		"GMT_DATE_TIME",
		"GMT_OFFSET",
		"LOCAL_DATE_TIME",
		"CITY",
		"STATE_PROVINCE",
		"POSTAL_CODE",
		"COUNTRY",
		"LATITUDE",
		"LONGITUDE",
		"EXCEPTION_REASON_CODE",
		"EXCEPTION_REASON_DESCRIPTION",
		"EXCEPTION_STATUS_CODE",
		"EXCEPTION_RESCHEDULED_DELIVERY_DATE_TIME",
		"EXCEPTION_STATUS_DESCRIPTION",
		"EXCEPTION_RESOLUTION_CODE",
		"EXCEPTION_RESOLUTION_DESCRIPTION",
		"POD_SIGNATURE_TEXT",
		"POD_SIGNATURE_IMAGE",
		"ACTUAL_DELIVERY_DATE_TIME",
		"SOURCE_SYSTEM",
		"SOURCE_SYSTEM_KEY",
		"FILE_CREATION_DTM",                    
		date_format("FILE_CREATION_DTM", "yyyy-MM").alias("CREATION_MONTH_KEY"),
		date_format("FILE_CREATION_DTM", "yyyy-MM-dd").alias("CREATION_DATE_KEY"),
		"FILE_NAME",
		"DL_UPDATE_TIMESTAMP")
    
    return df_shipment_activities

dlt.create_streaming_live_table(name = "mailinnovations_shipment_activities",
    comment = "Creates a table to apply changes on from source as a merge",
    table_properties={"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
                      "pipelines.autoOptimize.managed":'true',
                      "pipelines.reset.allowed":"true",
                      "pipelines.delta.enableChangeDataFeed":"true"
                     },
    #path="/mnt/premium_storage/sc360/primary/sasc360/sc360/bronze/bronze_mailinnovations/mailinnovations_shipment_activities")
    path=f"{mailinnovations_bronze_tables}/mailinnovations_shipment_activities") # TCS UC V0.1
dlt.apply_changes(target='mailinnovations_shipment_activities',
                  source='dlt_mailinnovations_shipment_activities_view',
                  keys=['SHIPMENT_ACTIVITIES_SDUK'],
                  sequence_by='FILE_CREATION_DTM',
                  ignore_null_updates = True
                  )

# COMMAND ----------

# DBTITLE 1,SHIPMENT_CONTACTS
@dlt.view(name = 'dlt_mailinnovations_shipment_contacts_view')
def dlt_mailinnovations_shipment_contacts_fun():
    df_shipment_contacts = (dlt.read_stream("dlt_mailinnovations_source_data_view")
                            .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
							.withColumn("TYPE",lit("Shipper"))
							.withColumn("NAME",lit(""))
							.withColumn("ADDRESS_LINE1",col("Shipper_Address"))
							.withColumn("ADDRESS_LINE2",col("Shipper_Address2"))
							.withColumn("ADDRESS_LINE3",lit(""))
							.withColumn("CITY",col("Shipper_City"))
							.withColumn("STATE_CODE",col("Shipper_State"))
							.withColumn("POSTAL_CODE",col("Shipper_ZIP"))
							.withColumn("COUNTRY_CODE",col("Shipper_Country"))
							.withColumn("COUNTRY",lit(""))
							.withColumn("PARTY_ID",lit(""))
							.withColumn("ATTENTION_NAME",lit(""))
							.withColumn("STATE",lit(""))
							.withColumn("PHONE",lit(""))
							.withColumn("FAX",lit(""))
							.withColumn("EMAIL",lit(""))
							.withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
       				).unionByName(dlt.read_stream("dlt_mailinnovations_source_data_view")
                            .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
							.withColumn("TYPE",lit("Consignee"))
							.withColumn("NAME",lit(""))
							.withColumn("ADDRESS_LINE1",col("Consignee_Address"))
							.withColumn("ADDRESS_LINE2",col("Consignee_Address2"))
							.withColumn("ADDRESS_LINE3",lit(""))
							.withColumn("CITY",col("Consignee_City"))
							.withColumn("STATE_CODE",col("Consignee_State"))
							.withColumn("POSTAL_CODE",col("Consignee_ZIP"))
							.withColumn("COUNTRY_CODE",col("Consignee_Country"))
							.withColumn("COUNTRY",lit(""))
							.withColumn("PARTY_ID",lit(""))
							.withColumn("ATTENTION_NAME",lit(""))
							.withColumn("STATE",lit(""))
							.withColumn("PHONE",lit(""))
							.withColumn("FAX",lit(""))
							.withColumn("EMAIL",lit(""))
							.withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
         			)

    df_shipment_contacts = df_shipment_contacts.select(concat("SHIPMENT_NUMBER",lit(" | "),col("TYPE"),lit(" | "),col("SOURCE_SYSTEM"),lit(" | "),col("SOURCE_SYSTEM_KEY")).alias("SHIPMENT_CONTACTS_SDUK"),
                    concat("SHIPMENT_NUMBER",lit(" | "),col("SOURCE_SYSTEM"),lit(" | "),col("SOURCE_SYSTEM_KEY")).alias("SHIPMENT_DETAILS_SDUK"),
                    "SHIPMENT_NUMBER",
                    "NAME",
                    "TYPE",
                    "ADDRESS_LINE1",
                    "ADDRESS_LINE2",
                    "ADDRESS_LINE3",
                    "CITY",
                    "STATE_CODE",
                    "POSTAL_CODE",
                    "COUNTRY_CODE",
                    "COUNTRY",
                    "PARTY_ID",
                    "ATTENTION_NAME",
                    "STATE",
                    "PHONE",
                    "FAX",
                    "EMAIL",
                    "SOURCE_SYSTEM",
                    "SOURCE_SYSTEM_KEY",
                    "FILE_CREATION_DTM",                    
                    date_format("FILE_CREATION_DTM", "yyyy-MM").alias("CREATION_MONTH_KEY"),
                    date_format("FILE_CREATION_DTM", "yyyy-MM-dd").alias("CREATION_DATE_KEY"),
                    "FILE_NAME","DL_UPDATE_TIMESTAMP")
    
    return df_shipment_contacts

dlt.create_streaming_live_table(name = "mailinnovations_shipment_contacts",
                                 comment = "Creates a table to apply changes on from source as a merge",
      table_properties={"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
                        "pipelines.autoOptimize.managed":'true',
                        "pipelines.reset.allowed":"true"
                        ,"pipelines.delta.enableChangeDataFeed":"true"
                       },
      #path="/mnt/premium_storage/sc360/primary/sasc360/sc360/bronze/bronze_mailinnovations/mailinnovations_shipment_contacts")
      path=f"{mailinnovations_bronze_tables}/mailinnovations_shipment_contacts") # TCS UC V0.1
dlt.apply_changes(target='mailinnovations_shipment_contacts',
                  source='dlt_mailinnovations_shipment_contacts_view',
                  keys=['SHIPMENT_CONTACTS_SDUK'],
                  sequence_by='FILE_CREATION_DTM',
                  ignore_null_updates = True
                 )

# COMMAND ----------

# DBTITLE 1,SHIPMENT_REFERENCES
@dlt.view(name = 'dlt_mailinnovations_shipment_references_view')
def dlt_mailinnovations_shipment_references_fun():
    df_shipment_references = (dlt.read_stream("dlt_mailinnovations_source_data_view")
                            .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
							.withColumn("REFERENCE_TYPE",lit("Over Labeled USPS Tracking Number"))
							.withColumn("REFERENCE_VALUE",col("Over_Labeled_USPS_Tracking_Num"))
							.withColumn("REFERENCE_CODE",lit("Over Labeled USPS Tracking Number"))
							.withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
                            ).unionByName(dlt.read_stream("dlt_mailinnovations_source_data_view")
                            .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
							.withColumn("REFERENCE_TYPE",lit("MMI Number"))
							.withColumn("REFERENCE_VALUE",col("MMI_Number"))
							.withColumn("REFERENCE_CODE",lit("MMI Number"))
							.withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
                            ).unionByName(dlt.read_stream("dlt_mailinnovations_source_data_view")
                            .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
							.withColumn("REFERENCE_TYPE",lit("IMB Number"))
							.withColumn("REFERENCE_VALUE",col("IMB_Number"))
							.withColumn("REFERENCE_CODE",lit("IMB Number"))
							.withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
                            ).unionByName(dlt.read_stream("dlt_mailinnovations_source_data_view")
                            .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
							.withColumn("REFERENCE_TYPE",lit("Package ID"))
							.withColumn("REFERENCE_VALUE",col("Customer_Order_PackageID_Num"))
							.withColumn("REFERENCE_CODE",lit("Package ID"))
							.withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
                            ).unionByName(dlt.read_stream("dlt_mailinnovations_source_data_view")
                            .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
							.withColumn("REFERENCE_TYPE",lit("Sequence Number"))
							.withColumn("REFERENCE_VALUE",col("MI_Assigned_Sequence_Num"))
							.withColumn("REFERENCE_CODE",lit("Sequence Number"))
							.withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
                            ).unionByName(dlt.read_stream("dlt_mailinnovations_source_data_view")
                            .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
							.withColumn("REFERENCE_TYPE",lit("Cost Center"))
							.withColumn("REFERENCE_VALUE",col("Cost_Center"))
							.withColumn("REFERENCE_CODE",lit("Cost Center"))
							.withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
                            ).unionByName(dlt.read_stream("dlt_mailinnovations_source_data_view")
                            .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
							.withColumn("REFERENCE_TYPE",lit("Cost Center2"))
							.withColumn("REFERENCE_VALUE",col("Cost_Center2"))
							.withColumn("REFERENCE_CODE",lit("Cost Center2"))
							.withColumn("SHIPMENT_NUMBER",col("ORDER_NUMBER"))
                            )

    # apparently, filter not needed?
    # df_shipment_references = df_shipment_references.filter(col("REFERENCE_VALUE") != '')

    df_shipment_references= df_shipment_references.select(concat("SHIPMENT_NUMBER",lit(" | "),col("REFERENCE_TYPE"),lit(" | "),col("REFERENCE_VALUE"),lit(" | "),col("SOURCE_SYSTEM"),lit(" | "),col("SOURCE_SYSTEM_KEY")).alias("SHIPMENT_REFERENCES_SDUK")
        ,concat("SHIPMENT_NUMBER",lit(" | "),col("SOURCE_SYSTEM"),lit(" | "),col("SOURCE_SYSTEM_KEY")).alias("SHIPMENT_DETAILS_SDUK"),         
                    "SHIPMENT_NUMBER",
                    "REFERENCE_TYPE",
                    "REFERENCE_VALUE",
                    "REFERENCE_CODE",
                    "SOURCE_SYSTEM",
                    "SOURCE_SYSTEM_KEY",
                    "FILE_CREATION_DTM",                    
                    date_format("FILE_CREATION_DTM", "yyyy-MM").alias("CREATION_MONTH_KEY"),
                    date_format("FILE_CREATION_DTM", "yyyy-MM-dd").alias("CREATION_DATE_KEY"),
                    "FILE_NAME" ,"DL_UPDATE_TIMESTAMP")              
                           
    return df_shipment_references

dlt.create_streaming_live_table(name = "mailinnovations_shipment_references",
                                 comment = "Creates a table to apply changes on from source as a merge",
      table_properties={"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
                        "pipelines.autoOptimize.managed":'true',
                        "pipelines.reset.allowed":"true"
                        ,"pipelines.delta.enableChangeDataFeed":"true"
                       },
            #path="/mnt/premium_storage/sc360/primary/sasc360/sc360/bronze/bronze_mailinnovations/mailinnovations_shipment_references")
            path= f"{mailinnovations_bronze_tables}/mailinnovations_shipment_references") # # TCS UC V0.1 
dlt.apply_changes(target='mailinnovations_shipment_references',
                  source='dlt_mailinnovations_shipment_references_view',
                  keys=['SHIPMENT_REFERENCES_SDUK'],
                  sequence_by='FILE_CREATION_DTM',
                  ignore_null_updates = True
                 )

# COMMAND ----------

# DBTITLE 1,Metadata_Table
@dlt.view(name = 'dlt_mailinnovations_metadata_view')
def dlt_mailinnovations_metadata_table_fun():
    df_metadata = (dlt.read_stream("dlt_mailinnovations_source_data_view")
                            .withColumn("DL_UPDATE_TIMESTAMP",current_timestamp())
							.withColumn("FILE_MODIFICATION_TIME",col("FILE_CREATION_DTM"))
                            )

    df_metadata= df_metadata.select( 
                    "ORDER_NUMBER",
                    "FILE_CREATION_DTM",
                    "FILE_NAME",
                    "FILE_PATH",
                    "FILE_MODIFICATION_TIME",
                    "DL_UPDATE_TIMESTAMP")
                     
    return df_metadata

dlt.create_streaming_live_table(name = "mailinnovations_metadata_table",
                                 comment = "Creates a table to apply changes on from source as a merge",
      table_properties={"dataSkippingNumIndexedCols" : "10",'targetFileSize':'134217728', 'tuneFileSizesForRewrites':'true',
                        "pipelines.autoOptimize.managed":'true',
                        "pipelines.reset.allowed":"true"
                        ,"pipelines.delta.enableChangeDataFeed":"true"
                       },
            #path="/mnt/premium_storage/sc360/primary/sasc360/sc360/bronze/bronze_mailinnovations/mailinnovations_metadata_table")
            path=f"{mailinnovations_bronze_tables}/mailinnovations_metadata_table") # TCS UC V0.1
dlt.apply_changes(target='mailinnovations_metadata_table',
                  source='dlt_mailinnovations_metadata_view',
                  keys=['FILE_NAME'],
                  sequence_by='FILE_MODIFICATION_TIME'
                 )
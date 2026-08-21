# Databricks notebook source
# MAGIC %md
# MAGIC | Version | Date | UPS Id | Employee Name | Description |
# MAGIC | ----------- | ----------- | ----------- | ----------- | ----------- |
# MAGIC | PS-0.1 | 2023-Sept-14 | GD000012780 | Nikhil Dhand | Create region wise mount point on databricks for primium startge account|

# COMMAND ----------

dbutils.widgets.dropdown('region', 'primary', ['primary', 'secondary'])

# COMMAND ----------

scopeName = "key-vault-secrets"
directoryId = dbutils.secrets.get(scope=scopeName, key="directory-id")
spClientId = dbutils.secrets.get(scope=scopeName, key=f"sp-client-id")
spClientSecret = dbutils.secrets.get(scope=scopeName, key=f"sp-client-secret")
endPoint = f"https://login.microsoftonline.com/{directoryId}/oauth2/token"

# COMMAND ----------

configs = {
    "fs.azure.account.auth.type": "OAuth",
    "fs.azure.account.oauth.provider.type": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
    "fs.azure.account.oauth2.client.id": spClientId,
    "fs.azure.account.oauth2.client.secret": spClientSecret,
    "fs.azure.account.oauth2.client.endpoint": endPoint,
}


# COMMAND ----------

def create_mounts(region,storage_account,container,alias):
    """
    Function to create mount points for non existing mount paths.
    Parameters:
    container :-> name of the container ex: splus, splus_ec, uspzn etc.
    source :-> source endpoint for creating mount point
    alias :-> reference name for the storage account ex: bronze, silver, gold etc.

    """
    try:
        source = f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
        print(f"Source container: {source}")
        mount_point = f"/mnt/premium_storage/sc360/{region}/{alias}/{container}"
        # check if the specified mount point doesnot exist
        if not any(
            mnt.mountPoint == mount_point and mnt.source == source
            for mnt in dbutils.fs.mounts()
        ):
            result = dbutils.fs.mount(
                source=source,
                mount_point=mount_point,
                extra_configs=configs
            )
            if result:
                print(f"mount point: {mount_point} is created")
        else:
            print(
                 f"Could not create mount point:{mount_point}  already exists"
                )
        return mount_point
    except:
        print(
                f"Could not create mount point: {mount_point}  due to error"
            )
        raise

# COMMAND ----------

region = dbutils.widgets.get('region')
if region == 'primary':
    region_name = dbutils.secrets.get(scope=scopeName, key="primaryRegion")
else:
    region_name = dbutils.secrets.get(scope=scopeName, key="seccondaryRegion")
region_name = region_name[1:]
print(region_name)

# COMMAND ----------



storage_account_dict = {
    "sasc360int": f"sasc360intuat{region_name}", #sasc360int
    "sasc360": f"sasc360uat{region_name}", # sasc360
    "sasc360arch": f"sasc360archuateastus2" #sasc360arch
}

# extend the values in the list for each container to create mount points for a new source
container_dict = {
    "sasc360int": ["inbound"],
    "sasc360": ["sc360", "metadata"],
    "sasc360arch": ["inbound", "outbound"]
}
mounts = []
for alias, container_list in container_dict.items():
    for container in container_list:
        storage_account = storage_account_dict.get(alias)
        mount = create_mounts(
            region=region,
            storage_account=storage_account,
            container=container,
            alias=alias,
        )
        mounts.append(mount)
        

# COMMAND ----------

dbutils.notebook.exit(mounts)

# COMMAND ----------

mounts =['/mnt/premium_storage/sc360/primary/sasc360int/inbound','/mnt/premium_storage/sc360/primary/sasc360/sc360','/mnt/premium_storage/sc360/primary/sasc360/metadata','/mnt/premium_storage/sc360/primary/sasc360arch/inbound','/mnt/premium_storage/sc360/primary/sasc360arch/outbound']

# for i in mounts:
#     dbutils.fs.unmount(i)
#     print(i)
# #     break
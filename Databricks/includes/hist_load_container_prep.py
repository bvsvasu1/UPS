# Databricks notebook source
# MAGIC %md
# MAGIC description: this notebook is to increase RUs in comso s, delete and recreate all the containers and disable all the indexing strategies.
# MAGIC <br> v0.1 : Making changes adjust digital summary order container --Ruby
# MAGIC <br> v0.2 : Enable ttl on the container  --Shweta Suman

# COMMAND ----------

from datetime import datetime,timedelta
from pyspark.sql.functions import col
from pytz import timezone
import azure.cosmos.cosmos_client as cosmos_client
from azure.cosmos import PartitionKey
from azure.cosmos import ThroughputProperties
import json

# COMMAND ----------

# MAGIC %run "./common_variables"

# COMMAND ----------

# MAGIC %run "./common_udfs"

# COMMAND ----------

logger = _get_logger('US/Eastern',logging.INFO)

# COMMAND ----------

client = cosmos_client.CosmosClient(cosmosEndpoint, {'masterKey': cosmosMasterKey})
database = client.get_database_client(cosmosDatabaseName)

# COMMAND ----------

database

# COMMAND ----------

# MAGIC %md
# MAGIC <h2> WARNING: running below cell will delete all the containers in cosmosdb
# MAGIC   </h2>

# COMMAND ----------

# DBTITLE 1,Delete Containers
# for con in container_list:
#     print(con)
#     database.delete_container(con[0])
#     logger.info('Deleted Container: {cont}'.format(cont=con[0]))

# COMMAND ----------

# DBTITLE 1,Create Containers
disable_index_dict = { "indexingPolicy":                         
{
    "indexingMode": "consistent",
    "automatic": True,
    "excludedPaths": [
        {
            "path": "/*"
        }
    ]
}   
}

# for con in container_list:
#     database.create_container(id=con[0], partition_key=PartitionKey(path=con[1]), offer_throughput = ThroughputProperties(auto_scale_max_throughput=con[2], auto_scale_increment_percent=0),indexing_policy=disable_index_dict['indexingPolicy'])
#     logger.info('Created Container: {cont} with Partition key: {part}'.format(cont=con[0],part=con[1]))


# COMMAND ----------

# DBTITLE 1,Update RUs to high value at DB level
# database.replace_throughput(throughput=500000)


# COMMAND ----------

for con in container_list:
    if con[3]:
        database.replace_container(container = con[0], 
                                partition_key=PartitionKey(path=con[1]), 
                                indexing_policy=index_dict[con[0]]["indexingPolicy"],default_ttl=-1) 
        logger.info('Updated indexing policy of Container along with ttl: {cont} with Partition key: {part}'.format(cont=con[0],part=con[1]))
    else:
        database.replace_container(container = con[0], 
                               partition_key=PartitionKey(path=con[1]), 
                               indexing_policy=index_dict[con[0]]["indexingPolicy"]) 
        logger.info('Updated indexing policy of Container: {cont} with Partition key: {part}'.format(cont=con[0],part=con[1]))

# COMMAND ----------

# DBTITLE 1,To Add BulkDelete stored procs in all containers
sproc_dict = {
    'id': 'bulkDelete',
    'serverScript': """function bulkDelete(query) {
    var collection = getContext().getCollection();
    var collectionLink = collection.getSelfLink();
    var response = getContext().getResponse();
    var responseBody = {
        deleted: 0,
        continuation: true
    };

    // Validate input.
    if (!query) throw new Error("The query is undefined or null.");

    tryQueryAndDelete();

    // Recursively runs the query w/ support for continuation tokens.
    // Calls tryDelete(documents) as soon as the query returns documents.
    function tryQueryAndDelete(continuation) {
        var requestOptions = {continuation: continuation};

        var isAccepted = collection.queryDocuments(collectionLink, query, requestOptions, function (err, retrievedDocs, responseOptions) {
            if (err) throw err;

            if (retrievedDocs.length > 0) {
                // Begin deleting documents as soon as documents are returned form the query results.
                // tryDelete() resumes querying after deleting; no need to page through continuation tokens.
                //  - this is to prioritize writes over reads given timeout constraints.
                tryDelete(retrievedDocs);
            } else if (responseOptions.continuation) {
                // Else if the query came back empty, but with a continuation token; repeat the query w/ the token.
                tryQueryAndDelete(responseOptions.continuation);
            } else {
                // Else if there are no more documents and no continuation token - we are finished deleting documents.
                responseBody.continuation = false;
                response.setBody(responseBody);
            }
        });

        // If we hit execution bounds - return continuation: true.
        if (!isAccepted) {
            response.setBody(responseBody);
        }
    }

    // Recursively deletes documents passed in as an array argument.
    // Attempts to query for more on empty array.
    function tryDelete(documents) {
        if (documents.length > 0) {
            // Delete the first document in the array.
            var isAccepted = collection.deleteDocument(documents[0]._self, {}, function (err, responseOptions) {
                if (err) throw err;

                responseBody.deleted++;
                documents.shift();
                // Delete the next document in the array.
                tryDelete(documents);
            });

            // If we hit execution bounds - return continuation: true.
            if (!isAccepted) {
                response.setBody(responseBody);
            }
        } else {
            // If the document array is empty, query for more documents.
            tryQueryAndDelete();
        }
    }
}
"""
}


# for con in container_list:
#     container = database.get_container_client(con[0])
#     created_sproc = container.scripts.create_stored_procedure(body=sproc_dict)

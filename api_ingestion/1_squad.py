# Databricks notebook source
from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json


# COMMAND ----------

url = 'https://sofascore.p.rapidapi.com/teams/get-squad?teamId=2817' 

# COMMAND ----------

api_token = dbutils.secrets.get(
    catalog = "barcelona_2026_27",
    schema = "source_system",
    key = "rapid_api_key"
)

# COMMAND ----------

ingestion_time = datetime.now(timezone.utc)

file_name = "None"
count = 0
status = "Soccess"
error = "None"

try:
    headers = {
        "x-rapidapi-key" : api_token
    }

    response = requests.get(url, headers = headers)

    response.raise_for_status()

    data = response.json()

    count = len(data["players"])

    status = "Success"

except Exception as e:
    error = str(e)
    status = "Failed"
    count = 0

    metadata = {
        "source_system" : "sofascore.p.rapidapi.com",
        "file_name" : file_name,
        "entity" : "squad",
        "end_point" : url,
        "count" : count,
        "status" : status,
        "error" : error,
        "ingestion_time" : ingestion_time
    }

    df_metadata = spark.createDataFrame([metadata])

    df_metadata.write\
        .format("delta")\
        .mode("append")\
        .saveAsTable("barcelona_2026_27.log.meatadata_squad")

    raise

# COMMAND ----------

file_name = (
    f"squad_{ingestion_time.strftime('%Y%m%d_%H%M%S')}.json"
)

base_path = "/Volumes/barcelona_2026_27/source_system/raw/squad/"

file_path = f"{base_path}/{file_name}"


# COMMAND ----------

data_json = json.dumps(data)

dbutils.fs.put(
    file_path,
    data_json,
    overwrite = False
)

# COMMAND ----------

metadata = {
    "source_system" : "sofascore.p.rapidapi.com",
    "file_name" : file_name,
    "entity" : "squad",
    "end_point" : url,
    "count" : count,
    "status" : status,
    "error" : error,
    "ingestion_time" : ingestion_time
}


# COMMAND ----------

df_metadata = spark.createDataFrame([metadata])

df_metadata.write\
    .format("delta")\
    .mode("append")\
    .saveAsTable("barcelona_2026_27.log.meatadata_squad")
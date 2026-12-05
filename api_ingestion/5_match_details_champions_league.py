# Databricks notebook source
tournament_id = 7
season_id = 96518

# COMMAND ----------

from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json

# COMMAND ----------

api_token = dbutils.secrets.get(
    catalog = "barcelona_2026_27",
    schema = "source_system",
    key = "rapid_api_key"
)

# COMMAND ----------

url = "https://sofascore.p.rapidapi.com/tournaments/get-matches"

# COMMAND ----------

headers = {
    "X-RapidAPI-Key": api_token
}
 
all_matches = []
page_index = 0

ingestion_time = datetime.now(timezone.utc)
file_name = "None"
count = 0
status = "Success"
error = "None"
 
while True:

    try:
            
        params = {
            "tournamentId": 7,
            "seasonId": 96518,
            "pageIndex": page_index
        }
    
        response = requests.get(
            url,
            headers=headers,
            params=params,
            timeout=30
        )
    
        response.raise_for_status()
        data = response.json()
    
        if "error" in data:
            status = "Skipped"

            error = json.dumps(data["error"])

            metadata = {
                "source_system" : "sofascore.p.rapidapi.com",
                "file_name" : file_name,
                "entity" : "match_details",
                "end_point" : url,
                "tournament_id" : tournament_id,
                "season_id" : season_id,
                "count" : count,
                "status" : status,
                "error" : error,
                "page_index" : page_index,
                "ingestion_time" : ingestion_time
            }

            df_metadata = spark.createDataFrame([metadata])

            df_metadata.write\
                .format("delta")\
                .mode("append")\
                .saveAsTable("barcelona_2026_27.log.metadata_match_details_champions_league")
            break
            
        else:
            matches = data.get("events", [])

            if not matches:
                break

            all_matches.extend(matches)
        

    except Exception as e:
        status = "Failed"

        error = str(e)
        count = 0
        file_name = "None"

        metadata = {
            "source_system" : "sofascore.p.rapidapi.com",
            "file_name" : file_name,
            "entity" : "match_details",
            "end_point" : url,
            "tournament_id" : tournament_id,
            "season_id" : season_id,
            "count" : count,
            "status" : status,
            "error" : error,
            "page_index" : page_index,
            "ingestion_time" : ingestion_time
        }

        df_metadata = spark.createDataFrame([metadata])

        df_metadata.write\
            .format("delta")\
            .mode("append")\
            .saveAsTable("barcelona_2026_27.log.metadata_match_details_champions_league")
        raise
    
    if len(matches) < 30:
        break
    page_index += 1
    
    print(
        f"Page {page_index}: {len(matches)} records | "
        f"Total: {len(all_matches)}"
    )
        


# COMMAND ----------

file_name = (
    f"match_details_{ingestion_time.strftime('%Y%m%d_%H%M%S')}.json"
)

base_path = "/Volumes/barcelona_2026_27/source_system/raw/match_details_champions_league/"

file_path = f"{base_path}/{file_name}"


# COMMAND ----------

data_json = json.dumps(all_matches)

dbutils.fs.put(
    file_path,
    data_json,
    overwrite = False
)

# COMMAND ----------


count = len(all_matches)
status = "Success"
error = "None"


# COMMAND ----------

print("total matches :", count)

# COMMAND ----------

metadata = {
    "source_system" : "sofascore.p.rapidapi.com",
    "file_name" : file_name,
    "entity" : "match_details",
    "end_point" : url,
    "tournament_id" : tournament_id,
    "season_id" : season_id,
    "count" : count,
    "status" : status,
    "error" : error,
    "page_index" : page_index,
    "ingestion_time" : ingestion_time
}

df_metadata = spark.createDataFrame([metadata])

df_metadata.write\
    .format("delta")\
    .mode("append")\
    .saveAsTable("barcelona_2026_27.log.metadata_match_details_champions_league")
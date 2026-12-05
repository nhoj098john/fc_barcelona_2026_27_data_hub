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

match_df = spark.read.table("barcelona_2026_27.gold.match_details_champions_league")

# COMMAND ----------

match_rows = match_df.collect()



# COMMAND ----------

headers = {
    "x-rapidapi-key" : api_token
}

# COMMAND ----------

url = "https://sofascore.p.rapidapi.com/matches/get-statistics"

# COMMAND ----------


for match in match_rows:

    ingestion_time = datetime.now(timezone.utc)
    file_name = "None"
    count = 0
    status = "Success"
    error = "None"

    tournament_id = tournament_id
    season_id = season_id
    match_id = match["match_id"]
    match_day = match["match_day"]
    home_team_id = match["home_team_id"]
    away_team_id = match["away_team_id"]
    

    try:
        params = {
            "matchId" : match_id,
        }

        response = requests.get(url, headers = headers, params = params)

        response.raise_for_status()

        data = response.json()

        if "error" in data:

            status = "Skipped"

            error = json.dumps(data["error"])

            metadata = {
                "source_system" : "sofascore.p.rapidapi.com",
                "file_name" : file_name,
                "entity" : "match_overall_stats",
                "end_point" : url,
                "tournament_id" : tournament_id,
                "season_id" : season_id,
                "match_id" : match_id,
                "match_day" : match_day,
                "count" : count,
                "status" : status,
                "error" : error,
                "ingestion_time" : ingestion_time
            }

            df_metadata = spark.createDataFrame([metadata])

            df_metadata.write\
                .format("delta")\
                .mode("append")\
                .saveAsTable("barcelona_2026_27.log.metadata_match_overall_stats_champions_league")

        else:

            data["statistics"][0]["tournament_id"] = tournament_id
            data["statistics"][0]["season_id"] = season_id
            data["statistics"][0]["match_id"] = match_id
            data["statistics"][0]["match_day"] = match_day
            data["statistics"][0]["home_team_id"] = home_team_id
            data["statistics"][0]["away_team_id"] = away_team_id

            data = data["statistics"][0]

            file_path = "/Volumes/barcelona_2026_27/source_system/raw/match_overall_stats_champions_league/"

            file_name = (
                f"{match_id}_{ingestion_time.strftime('%Y%m%d_%H%M%S')}.json"
            )

            file_path = f"{file_path}/{file_name}"

            data_json = json.dumps(data)

            dbutils.fs.put(
                file_path,
                data_json,
                overwrite = False
            )

            status = "Success"
            count = len(data)

            metadata = {
                "source_system" : "sofascore.p.rapidapi.com",
                "file_name" : file_name,
                "entity" : "match_overall_stats",
                "end_point" : url,
                "tournament_id" : tournament_id,
                "season_id" : season_id,
                "match_id" : match_id,
                "match_day" : match_day,
                "count" : count,
                "status" : status,
                "error" : error,
                "ingestion_time" : ingestion_time
            }

            df_metadata = spark.createDataFrame([metadata])

            df_metadata.write\
                .format("delta")\
                .mode("append")\
                .saveAsTable("barcelona_2026_27.log.metadata_match_overall_stats_champions_league")

    except Exception as e:
        status = "Failed"
        error = str(e)
        count = 0
        file_name = "None"

        
        metadata = {
                "source_system" : "sofascore.p.rapidapi.com",
                "file_name" : file_name,
                "entity" : "match_overall_stats",
                "end_point" : url,
                "tournament_id" : tournament_id,
                "season_id" : season_id,
                "match_id" : match_id,
                "match_day" : match_day,
                "count" : count,
                "status" : status,
                "error" : error,
                "ingestion_time" : ingestion_time
        }

        df_metadata = spark.createDataFrame([metadata])

        df_metadata.write\
            .format("delta")\
            .mode("append")\
            .saveAsTable("barcelona_2026_27.log.metadata_match_overall_stats_champions_league")











        


# Databricks notebook source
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

competition_df = spark.read.table("barcelona_2026_27.gold.reference_competitions")

# COMMAND ----------

competition_rows = competition_df.collect()



# COMMAND ----------

headers = {
    "x-rapidapi-key" : api_token
}

# COMMAND ----------

url = "https://sofascore.p.rapidapi.com/teams/get-statistics"

# COMMAND ----------


for competition in competition_rows:

    ingestion_time = datetime.now(timezone.utc)
    file_name = "None"
    count = 0
    status = "Success"
    error = "None"

    team_id = competition["team_id"]
    tournament_id = competition["competition_id"]
    season_id = competition["season_id"]
    competition_name = competition["competition_name"]

    try:
        params = {
            "teamId" : team_id,
            "seasonId" : season_id,
            "tournamentId" : tournament_id
        }

        response = requests.get(url, headers = headers, params = params)

        response.raise_for_status()

        data = response.json()

        if "error" in data:

            status = "Skipped"

            error = data["error"]

            metadata = {
                "source_system" : "sofascore.p.rapidapi.com",
                "file_name" : file_name,
                "entity" : "team_competition_stats",
                "end_point" : url,
                "tournament_id" : tournament_id,
                "season_id" : season_id,
                "competition_name" : competition_name,
                "count" : count,
                "status" : status,
                "error" : error,
                "ingestion_time" : ingestion_time
            }

            df_metadata = spark.createDataFrame([metadata])

            df_metadata.write\
                .format("delta")\
                .mode("append")\
                .saveAsTable("barcelona_2026_27.log.metadata_team_competition_stats")

        else:

            data["statistics"]["tournament_id"] = tournament_id
            data["statistics"]["season_id"] = season_id
            data["statistics"]["competition_name"] = competition_name

            file_path = "/Volumes/barcelona_2026_27/source_system/raw/team_competition_stats/"

            file_name = (
                f"{competition_name}_{ingestion_time.strftime('%Y%m%d_%H%M%S')}.json"
            )

            file_path = f"{file_path}/{file_name}"

            data_json = json.dumps(data)

            dbutils.fs.put(
                file_path,
                data_json,
                overwrite = False
            )

            status = "Success"
            count = len(data["statistics"])

            metadata = {
                "source_system" : "sofascore.p.rapidapi.com",
                "file_name" : file_name,
                "entity" : "team_competition_stats",
                "end_point" : url,
                "tournament_id" : tournament_id,
                "season_id" : season_id,
                "competition_name" : competition_name,
                "count" : count,
                "status" : status,
                "error" : error,
                "ingestion_time" : ingestion_time
            }

            df_metadata = spark.createDataFrame([metadata])

            df_metadata.write\
                .format("delta")\
                .mode("append")\
                .saveAsTable("barcelona_2026_27.log.metadata_team_competition_stats")

    except Exception as e:
        status = "Failed"
        error = str(e)
        count = 0
        file_name = "None"

        
        metadata = {
            "source_system" : "sofascore.p.rapidapi.com",
            "file_name" : file_name,
            "entity" : "team_competition_stats",
            "end_point" : url,
            "tournament_id" : tournament_id,
            "season_id" : season_id,
            "competition_name" : competition_name,
            "count" : count,
            "status" : status,
            "error" : error,
            "ingestion_time" : ingestion_time
        }

        df_metadata = spark.createDataFrame([metadata])

        df_metadata.write\
            .format("delta")\
            .mode("append")\
            .saveAsTable("barcelona_2026_27.log.metadata_team_competition_stats")











        


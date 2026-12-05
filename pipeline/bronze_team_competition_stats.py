from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp

path = "/Volumes/barcelona_2026_27/source_system/raw/team_competition_stats/"

@dp.table(
    name = "barcelona_2026_27.bronze.team_competition_stats"
)

def bronze_team_competition_stats():
        df = spark.readStream\
            .format("cloudFiles")\
            .option("cloudFiles.format","json")\
            .option("multiLine","true")\
            .option("CloudFiles.inferColumnTypes","true")\
            .option("cloudFiles.schemaLocation","/Volumes/barcelona_2026_27/source_system/raw/schema/team_competition_stats/")\
            .option("cloudFiles.schemaEvolutionMode","addNewColumns")\
            .load(path)

        df = df.select("statistics",
               F.col("_metadata.file_name").alias("file_name"),
               F.current_timestamp().alias("ingestion_datetime")
               )
        
        return df


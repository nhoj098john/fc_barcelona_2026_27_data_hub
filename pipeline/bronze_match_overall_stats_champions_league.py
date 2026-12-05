from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp
import re

path = "/Volumes/barcelona_2026_27/source_system/raw/match_overall_stats_champions_league/"

@dp.table(
    name = "barcelona_2026_27.bronze.match_overall_stats_champions_league"
)

def bronze_maatch_overall_stats_champions_league():
        df = spark.readStream\
            .format("cloudFiles")\
            .option("cloudFiles.format","json")\
            .option("multiLine","true")\
            .option("CloudFiles.inferColumnTypes","true")\
            .option("cloudFiles.schemaLocation","/Volumes/barcelona_2026_27/source_system/raw/schema/match_overall_stats_champions_league/")\
            .option("cloudFiles.schemaEvolutionMode","addNewColumns")\
            .load(path) 

        df = (
            df.withColumn("file_name", F.col("_metadata.file_name"))
            .withColumn("ingestion_datetime",F.current_timestamp())
        )

        return df

from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp

path = "/Volumes/barcelona_2026_27/source_system/raw/squad/"

@dp.table(
    name = "barcelona_2026_27.bronze.squad"
)

def bronze_squad():
    df = spark.readStream\
        .format("cloudFiles")\
        .option("cloudFiles.format","json")\
        .option("multiLine","true")\
        .option("CloudFiles.inferColumnTypes","true")\
        .option("cloudFiles.schemaLocation","/Volumes/barcelona_2026_27/source_system/raw/schema/squad/")\
        .option("cloudFiles.schemaEvolutionMode","addNewColumns")\
        .load(path)

    df = df.select(
        F.explode(F.col("players")).alias("players"),
        F.col("_metadata.file_name").alias("file_name"),
        F.current_timestamp().alias("ingestion_datetime")
        )
    
    return df
    

    

    

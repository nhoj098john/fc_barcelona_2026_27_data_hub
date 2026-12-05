from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp

@dp.materialized_view(
    name = "barcelona_2026_27.gold.team_competition_stats"
)

def gold_team_competition_stats():

    df = spark.read.table("barcelona_2026_27.silver.team_competition_stats")

    return df
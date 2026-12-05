from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp

@dp.materialized_view(
    name = "barcelona_2026_27.gold.player_overall_stats_laliga"
)

def gold_player_overall_stats_laliga():
    df = spark.read.table("barcelona_2026_27.silver.player_overall_stats_laliga")

    return df
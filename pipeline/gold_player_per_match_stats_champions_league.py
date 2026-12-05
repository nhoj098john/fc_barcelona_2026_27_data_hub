from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp
import re

@dp.materialized_view(
    name = "barcelona_2026_27.gold.player_per_match_stats_champions_league"
)

def gold_player_per_match_stats_champions_league():
    df = spark.read.table("barcelona_2026_27.silver.player_per_match_stats_champions_league")

    return df
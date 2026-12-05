from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp

@dp.materialized_view(
    name = "barcelona_2026_27.gold.squad"
)

def gold_squad():
    df = spark.read.table("barcelona_2026_27.silver.squad")

    return df
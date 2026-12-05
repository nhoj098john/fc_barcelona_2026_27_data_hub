from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp

@dp.temporary_view(
    name = "silver_match_details_champions_league_view"
)

def silver_match_details_champions_league():
    df = spark.readStream.table("barcelona_2026_27.bronze.match_details_champions_league")

    fcb = (
        (F.col("awayTeam.id") == 2817) | (F.col("homeTeam.id") == 2817)
     )
    
    df = df.filter(fcb)

    df = df.withColumn(
            "result",
            F.when(F.col("winnerCode") == 1, "Home team")
            .when(F.col("winnerCode") == 2, "Away team")
            .when(F.col("winnerCode") == 3, "Draw")
            .otherwise(None)
        )
    
    df = df.select(
            F.col("id").alias("match_id"),
            F.col("roundInfo.round").alias("match_day"),
            F.col("season.id").alias("season_id"),
            F.col("tournament.uniqueTournament.id").alias("tournament_id"),
            F.col("homeScore.normaltime").alias("home_team_score"),
            F.col("homeScore.period1").alias("home_team_1st_half_score"),
            F.col("homeScore.period2").alias("home_team_2nd_half_score"),
            F.col("homeTeam.id").alias("home_team_id"),
            F.col("homeTeam.name").alias("home_team_name"),
            F.col("awayScore.normaltime").alias("away_team_score"),
            F.col("awayScore.period1").alias("away_team_1st_half_score"),
            F.col("awayScore.period2").alias("away_team_2nd_half_score"),
            F.col("awayTeam.id").alias("away_team_id"),
            F.col("awayTeam.name").alias("away_team_name"),
            F.col("status.type").alias("match_status"),
            F.col("result"),
            F.col("venue.name").alias("venue"),
            F.col("changes.changeTimestamp").alias("change_timestamp"),
            F.col("file_name"),
            F.col("ingestion_datetime")
        )
    
    df = df.withColumn(
            "change_timestamp",
            F.when(F.col("change_timestamp") >= 1e12,
                F.timestamp_millis(F.col("change_timestamp")))
            .otherwise(F.timestamp_seconds(F.col("change_timestamp")))
    )

    return df

dp.create_streaming_table(
    name = "barcelona_2026_27.silver.match_details_champions_league"
)

dp.create_auto_cdc_flow(
    target = "barcelona_2026_27.silver.match_details_champions_league",
    source = "silver_match_details_champions_league_view",
    keys = ["match_id"],
    sequence_by = "change_timestamp",
    stored_as_scd_type = 1
)
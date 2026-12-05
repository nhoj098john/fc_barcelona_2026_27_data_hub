from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp

@dp.temporary_view(
    name = "silver_squad_view"
)

def silver_squad():
    df_players = spark.readStream.table("barcelona_2026_27.bronze.squad")

    df_players = df_players.select(
    F.col("players.player.contractUntilTimestamp").alias("contractUntil"),
    F.col("players.player.country.name").alias("countryName"),
    F.col("players.player.dateOfBirth"),
    F.col("players.player.firstName"),
    F.col("players.player.gender"),
    F.col("players.player.height"),
    F.col("players.player.id"),
    F.col("players.player.jerseyNumber"),
    F.col("players.player.lastName"),
    F.col("players.player.name"),
    F.col("players.player.position"),
    F.col("players.player.positionsDetailed"),
    F.col("players.player.preferredFoot"),
    F.col("players.player.proposedMarketValue"),
    F.col("players.player.shortName"),
    F.col("players.player.team.id").alias("teamId"),
    F.col("file_name"),
    F.col("ingestion_datetime")
    )

    df_players = df_players.withColumns(
    {
        "firstName": F.nullif(F.trim(F.col("firstName")), F.lit("")),
        "lastName": F.nullif(F.trim(F.col("lastName")), F.lit("")),
    }
    )

    df_players = df_players.filter(F.col("teamId") == 2817)

    df_players = df_players.withColumn(
        "positionsDetailed", F.array_join(F.col("positionsDetailed"), ", ")
    )

    df_players = df_players.withColumn(
        "gender",
        F.when(F.col("gender") == "M", "Male")
        .otherwise(F.col("gender"))
    )

    df_players = df_players.withColumn(
        "position",
        F.when(F.col("position")=="F", "Forward")
        .when(F.col("position")=="M", "Midfielder")
        .when(F.col("position")=="D", "Defender")
        .when(F.col("position")=="G", "Goal Keeper")
        .otherwise(F.col("position"))
    )

    df_players = df_players.withColumn(
        "dateOfBirth", F.date_format(F.col("dateOfBirth"), "yyyy-MM-dd")
    )

    df_players = df_players.withColumn(
        "contractUntil",
        F.to_timestamp(F.from_unixtime(F.col("contractUntil")))
    )

    df_players = df_players.withColumn(
        "contractUntil",
        F.to_date(F.col("contractUntil"))
    )

    df_players = df_players.withColumn(
        "dateOfBirth",
        F.to_date(F.col("dateOfBirth"))
    )

    df_players = df_players.select(
        "id",
        "firstName",
        "lastName",
        "name",
        "shortName",
        "dateOfBirth",
        "gender",
        "height",
        "countryName",
        "position",
        "positionsDetailed",
        "preferredFoot",
        "jerseyNumber",
        "contractUntil",
        "proposedMarketValue",
        "file_name",
        "ingestion_datetime"
    )

    df_players = df_players.withColumnsRenamed({
        "id": "player_id",
        "firstName": "first_name",
        "lastName": "last_name",
        "name": "full_name",
        "shortName": "short_name",
        "dateOfBirth": "date_of_birth",
        "gender": "gender",
        "height": "height",
        "countryName": "country_name",
        "position": "position",
        "positionsDetailed": "detailed_position",
        "preferredFoot": "preferred_foot",
        "jerseyNumber": "jersey_number",
        "contractUntil": "contract_Until",
        "proposedMarketValue": "market_value"
    })

    return df_players
    
dp.create_streaming_table(
    name = "barcelona_2026_27.silver.squad"
)

dp.create_auto_cdc_flow(
    target = "barcelona_2026_27.silver.squad",
    source = "silver_squad_view",
    keys = ["player_id"],
    sequence_by = "ingestion_datetime",
    stored_as_scd_type = 1
)
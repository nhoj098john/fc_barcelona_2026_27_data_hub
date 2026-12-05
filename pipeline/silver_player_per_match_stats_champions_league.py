from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp
import re

@dp.temporary_view(
    name = "silver_player_per_match_stats_champions_league_view"
)

def silver_player_per_match_stats_champions_league():
    df = spark.readStream.table("barcelona_2026_27.bronze.player_per_match_stats_champions_league")

    df = df.drop(
        "statistics.ratingVersions",
        "statistics.statisticsType"
    )

    df = df.select(
        F.col("statistics.player_id").alias("player_id"),
        F.col("statistics.player_name").alias("player_name"),
        F.col("statistics.match_day").alias("match_day"),
        F.col("statistics.match_id").alias("match_id"),
        F.col("statistics.season_id").alias("season_id"),
        F.col("statistics.tournament_id").alias("tournament_id"),
        
        F.col("statistics.accurateCross").alias("accurate_cross"),
        F.col("statistics.accurateKeeperSweeper").alias("accurate_goalkeeper_sweeper_actions"),
        F.col("statistics.accurateLongBalls").alias("accurate_long_balls"),
        F.col("statistics.accurateOppositionHalfPasses").alias("accurate_opposition_half_passes"),
        F.col("statistics.accurateOwnHalfPasses").alias("accurate_own_half_passes"),
        F.col("statistics.accuratePass").alias("accurate_passes"),
        F.col("statistics.aerialLost").alias("aerial_duels_lost"),
        F.col("statistics.aerialWon").alias("aerial_duels_won"),
        F.col("statistics.ballCarriesCount").alias("ball_carries_count"),
        F.col("statistics.ballRecovery").alias("ball_recoveries"),
        F.col("statistics.bestBallCarryProgression").alias("best_ball_carry_progression"),
        F.col("statistics.bigChanceCreated").alias("big_chances_created"),
        F.col("statistics.bigChanceMissed").alias("big_chances_missed"),
        F.col("statistics.blockedScoringAttempt").alias("blocked_scoring_attempts"),
        F.col("statistics.challengeLost").alias("challenges_lost"),
        F.col("statistics.clearanceOffLine").alias("clearances_off_line"),
        F.col("statistics.crossNotClaimed").alias("crosses_not_claimed"),
        F.col("statistics.defensiveValueNormalized").alias("defensive_value_normalized"),
        F.col("statistics.dispossessed").alias("times_dispossessed"),
        F.col("statistics.dribbleValueNormalized").alias("dribble_value_normalized"),
        F.col("statistics.duelLost").alias("duels_lost"),
        F.col("statistics.duelWon").alias("duels_won"),
        F.col("statistics.errorLeadToAGoal").alias("errors_leading_to_goals"),
        F.col("statistics.errorLeadToAShot").alias("errors_leading_to_shots"),
        F.col("statistics.expectedAssists").alias("expected_assists"),
        F.col("statistics.expectedGoals").alias("expected_goals"),
        F.col("statistics.expectedGoalsOnTarget").alias("expected_goals_on_target"),
        F.col("statistics.fouls").alias("fouls"),
        F.col("statistics.goalAssist").alias("goal_assists"),
        F.col("statistics.goalkeeperValueNormalized").alias("goalkeeper_value_normalized"),
        F.col("statistics.goals").alias("goals"),
        F.col("statistics.goalsConceded").alias("goals_conceded"),
        F.col("statistics.goalsPrevented").alias("goals_prevented"),
        F.col("statistics.goodHighClaim").alias("successful_high_claims"),
        F.col("statistics.hitWoodwork").alias("shots_hit_woodwork"),
        F.col("statistics.interceptionWon").alias("interceptions_won"),
        F.col("statistics.keeperSaveValue").alias("keeper_save_value"),
        F.col("statistics.keyPass").alias("key_passes"),
        F.col("statistics.kilometersCovered").alias("kilometers_covered"),
        F.col("statistics.lastManTackle").alias("last_man_tackles"),

        F.col("statistics.metersCoveredHighSpeedRunningKm").alias("high_speed_running_distance_km"),
        F.col("statistics.metersCoveredRunningKm").alias("running_distance_km"),
        F.col("statistics.metersCoveredSprintingKm").alias("sprinting_distance_km"),

        F.col("statistics.metersCoveredJoggingKm").alias("jogging_distance_km"),
        F.col("statistics.metersCoveredWalkingKm").alias("walking_distance_km"),

        F.col("statistics.minutesPlayed").alias("minutes_played"),
        F.col("statistics.numberOfSprints").alias("number_of_sprints"),
        F.col("statistics.onTargetScoringAttempt").alias("shots_on_target"),
        F.col("statistics.outfielderBlock").alias("outfield_blocks"),
        F.col("statistics.ownGoals").alias("own_goals"),
        F.col("statistics.passValueNormalized").alias("pass_value_normalized"),
        F.col("statistics.penaltyConceded").alias("penalties_conceded"),
        F.col("statistics.penaltyFaced").alias("penalties_faced"),

        F.col("statistics.penaltySave").alias("penalties_saved"),
        F.col("statistics.penaltyWon").alias("penalties_won"),

        F.col("statistics.possessionLostCtrl").alias("possession_lost_control"),
        F.col("statistics.progressiveBallCarriesCount").alias("progressive_ball_carries_count"),
        F.col("statistics.punches").alias("goalkeeper_punches"),
        F.col("statistics.rating").alias("player_rating"),
        F.col("statistics.savedShotsFromInsideTheBox").alias("saved_shots_from_inside_the_box"),
        F.col("statistics.saves").alias("goalkeeper_saves"),

        F.col("statistics.shotOffTarget").alias("shots_off_target"),
        F.col("statistics.shotValueNormalized").alias("shot_value_normalized"),
        F.col("statistics.topSpeed").alias("top_speed"),
        F.col("statistics.totalBallCarriesDistance").alias("total_ball_carries_distance"),
        F.col("statistics.totalClearance").alias("total_clearances"),
        F.col("statistics.totalContest").alias("total_contests"),
        F.col("statistics.totalCross").alias("total_crosses"),
        F.col("statistics.totalKeeperSweeper").alias("total_goalkeeper_sweeper_actions"),
        F.col("statistics.totalLongBalls").alias("total_long_balls"),
        F.col("statistics.totalOffside").alias("total_offsides"),
        F.col("statistics.totalOppositionHalfPasses").alias("total_opposition_half_passes"),
        F.col("statistics.totalOwnHalfPasses").alias("total_own_half_passes"),
        F.col("statistics.totalPass").alias("total_passes"),
        F.col("statistics.totalProgression").alias("total_progression"),
        F.col("statistics.totalProgressiveBallCarriesDistance").alias("total_progressive_ball_carries_distance"),
        F.col("statistics.totalShots").alias("total_shots"),
        F.col("statistics.totalTackle").alias("total_tackles"),
        F.col("statistics.touches").alias("total_touches"),

        F.col("statistics.unsuccessfulTouch").alias("unsuccessful_touches"),
        F.col("statistics.wasFouled").alias("times_fouled"),
        F.col("statistics.wonContest").alias("contests_won"),
        F.col("statistics.wonTackle").alias("tackles_won"),
        F.col("file_name").alias("file_name"),
        F.col("ingestion_datetime").alias("ingestion_datetime")
    )

    return df

dp.create_streaming_table(
    name = "barcelona_2026_27.silver.player_per_match_stats_champions_league"
)

dp.create_auto_cdc_flow(
    target = "barcelona_2026_27.silver.player_per_match_stats_champions_league",
    source = "silver_player_per_match_stats_champions_league_view",
    keys = ["player_id", "match_id"],
    sequence_by = "ingestion_datetime",
    stored_as_scd_type = 1
)


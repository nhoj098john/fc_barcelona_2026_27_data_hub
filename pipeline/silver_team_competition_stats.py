from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp

@dp.temporary_view(
    name = "silver_team_competition_stats_view"
)

def silver_team_competition_stats():

    df = spark.readStream.table("barcelona_2026_27.bronze.team_competition_stats")

    df = df.select("statistics.*",
               "file_name",
               "ingestion_datetime"
        )
    
    df = df.drop(
            "avgRating",
            "avgRatingVersion",
            "awardedMatches",
            "id",
            "yellowRedCards",
            "statisticsType"
        )
    
    df = df.select(
            F.col("tournament_id"),
            F.col("competition_name"),
            F.col("season_id"),
            F.col("matches"),
            F.col("accurateCrosses").alias("accurate_crosses"),
            F.col("accurateCrossesPercentage").alias("accurate_crosses_percentage"),
            F.col("accurateFinalThirdPassesAgainst").alias("accurate_final_third_passes_against"),
            F.col("accurateLongBalls").alias("accurate_long_balls"),
            F.col("accurateLongBallsPercentage").alias("accurate_long_balls_percentage"),
            F.col("accurateOppositionHalfPasses").alias("accurate_opposition_half_passes"),
            F.col("accurateOppositionHalfPassesAgainst").alias("accurate_opposition_half_passes_against"),
            F.col("accurateOppositionHalfPassesPercentage").alias("accurate_opposition_half_passes_percentage"),
            F.col("accurateOwnHalfPasses").alias("accurate_own_half_passes"),
            F.col("accurateOwnHalfPassesAgainst").alias("accurate_own_half_passes_against"),
            F.col("accurateOwnHalfPassesPercentage").alias("accurate_own_half_passes_percentage"),
            F.col("accuratePasses").alias("accurate_passes"),
            F.col("accuratePassesAgainst").alias("accurate_passes_against"),
            F.col("accuratePassesPercentage").alias("accurate_passes_percentage"),
            F.col("aerialDuelsWon").alias("aerial_duels_won"),
            F.col("aerialDuelsWonPercentage").alias("aerial_duels_won_percentage"),
            F.col("assists"),
            F.col("averageBallPossession").alias("average_ball_possession"),
            F.col("ballRecovery").alias("ball_recoveries"),
            F.col("bigChances").alias("big_chances"),
            F.col("bigChancesAgainst").alias("big_chances_against"),
            F.col("bigChancesCreated").alias("big_chances_created"),
            F.col("bigChancesCreatedAgainst").alias("big_chances_created_against"),
            F.col("bigChancesMissed").alias("big_chances_missed"),
            F.col("bigChancesMissedAgainst").alias("big_chances_missed_against"),
            F.col("blockedScoringAttempt").alias("blocked_scoring_attempts"),
            F.col("blockedScoringAttemptAgainst").alias("blocked_scoring_attempts_against"),
            F.col("cleanSheets").alias("clean_sheets"),
            F.col("clearances"),
            F.col("clearancesAgainst").alias("clearances_against"),
            F.col("clearancesOffLine").alias("clearances_off_line"),
            F.col("corners"),
            F.col("cornersAgainst").alias("corners_against"),
            F.col("crossesSuccessfulAgainst").alias("successful_crosses_against"),
            F.col("crossesTotalAgainst").alias("total_crosses_against"),
            F.col("defensiveContributions").alias("defensive_contributions"),
            F.col("dribbleAttempts").alias("dribble_attempts"),
            F.col("dribbleAttemptsTotalAgainst").alias("total_dribble_attempts_against"),
            F.col("dribbleAttemptsWonAgainst").alias("successful_dribble_attempts_against"),
            F.col("duelsWon").alias("duels_won"),
            F.col("duelsWonPercentage").alias("duels_won_percentage"),
            F.col("errorsLeadingToGoal").alias("errors_leading_to_goals"),
            F.col("errorsLeadingToGoalAgainst").alias("errors_leading_to_goals_against"),
            F.col("errorsLeadingToShot").alias("errors_leading_to_shots"),
            F.col("errorsLeadingToShotAgainst").alias("errors_leading_to_shots_against"),
            F.col("expectedAssists").alias("expected_assists"),
            F.col("expectedGoals").alias("expected_goals"),
            F.col("expectedGoalsOnTarget").alias("expected_goals_on_target"),
            F.col("fastBreakGoals").alias("fast_break_goals"),
            F.col("fastBreakShots").alias("fast_break_shots"),
            F.col("fastBreaks").alias("fast_breaks"),
            F.col("fouls"),
            F.col("freeKickGoals").alias("free_kick_goals"),
            F.col("freeKickShots").alias("free_kick_shots"),
            F.col("freeKicks").alias("free_kicks"),
            F.col("goalKicks").alias("goal_kicks"),
            F.col("goalsConceded").alias("goals_conceded"),
            F.col("goalsFromInsideTheBox").alias("goals_from_inside_the_box"),
            F.col("goalsFromOutsideTheBox").alias("goals_from_outside_the_box"),
            F.col("goalsPrevented").alias("goals_prevented"),
            F.col("goalsScored").alias("goals_scored"),
            F.col("groundDuelsWon").alias("ground_duels_won"),
            F.col("groundDuelsWonPercentage").alias("ground_duels_won_percentage"),
            F.col("headedGoals").alias("headed_goals"),
            F.col("hitWoodwork").alias("hit_woodwork"),
            F.col("hitWoodworkAgainst").alias("hit_woodwork_against"),
            F.col("interceptions"),
            F.col("interceptionsAgainst").alias("interceptions_against"),
            F.col("keyPasses").alias("key_passes"),
            F.col("keyPassesAgainst").alias("key_passes_against"),
            F.col("kilometersCovered").alias("kilometers_covered"),
            F.col("kilometersCoveredPerGame").alias("kilometers_covered_per_game"),
            F.col("lastManTackles").alias("last_man_tackles"),
            F.col("leftFootGoals").alias("left_foot_goals"),
            F.col("longBallsSuccessfulAgainst").alias("successful_long_balls_against"),
            F.col("longBallsTotalAgainst").alias("total_long_balls_against"),
            F.col("numberOfSprints").alias("number_of_sprints"),
            F.col("numberOfSprintsPerGame").alias("number_of_sprints_per_game"),
            F.col("offsides"),
            F.col("offsidesAgainst").alias("offsides_against"),
            F.col("oppositionHalfPassesTotalAgainst").alias("total_opposition_half_passes_against"),
            F.col("ownGoals").alias("own_goals"),
            F.col("ownHalfPassesTotalAgainst").alias("total_own_half_passes_against"),
            F.col("penaltiesCommited").alias("penalties_committed"),
            F.col("penaltiesTaken").alias("penalties_taken"),
            F.col("penaltyGoals").alias("penalty_goals"),
            F.col("penaltyGoalsConceded").alias("penalty_goals_conceded"),
            F.col("possessionLost").alias("possession_lost"),
            F.col("redCards").alias("red_cards"),
            F.col("redCardsAgainst").alias("red_cards_against"),
            F.col("rightFootGoals").alias("right_foot_goals"),
            F.col("saves"),
            F.col("shots"),
            F.col("shotsAgainst").alias("shots_against"),
            F.col("shotsBlockedAgainst").alias("shots_blocked_against"),
            F.col("shotsFromInsideTheBox").alias("shots_from_inside_the_box"),
            F.col("shotsFromInsideTheBoxAgainst").alias("shots_from_inside_the_box_against"),
            F.col("shotsFromOutsideTheBox").alias("shots_from_outside_the_box"),
            F.col("shotsFromOutsideTheBoxAgainst").alias("shots_from_outside_the_box_against"),
            F.col("shotsOffTarget").alias("shots_off_target"),
            F.col("shotsOffTargetAgainst").alias("shots_off_target_against"),
            F.col("shotsOnTarget").alias("shots_on_target"),
            F.col("shotsOnTargetAgainst").alias("shots_on_target_against"),
            F.col("successfulDribbles").alias("successful_dribbles"),
            F.col("tackles"),
            F.col("tacklesAgainst").alias("tackles_against"),
            F.col("throwIns").alias("throw_ins"),
            F.col("totalAerialDuels").alias("total_aerial_duels"),
            F.col("totalCrosses").alias("total_crosses"),
            F.col("totalDuels").alias("total_duels"),
            F.col("totalFinalThirdPassesAgainst").alias("total_final_third_passes_against"),
            F.col("totalGroundDuels").alias("total_ground_duels"),
            F.col("totalLongBalls").alias("total_long_balls"),
            F.col("totalOppositionHalfPasses").alias("total_opposition_half_passes"),
            F.col("totalOwnHalfPasses").alias("total_own_half_passes"),
            F.col("totalPasses").alias("total_passes"),
            F.col("totalPassesAgainst").alias("total_passes_against"),
            F.col("touches"),
            F.col("yellowCards").alias("yellow_cards"),
            F.col("yellowCardsAgainst").alias("yellow_cards_against"),
            F.col("file_name"),
            F.col("ingestion_datetime")
        )
    
    return df

dp.create_streaming_table(
    name = "barcelona_2026_27.silver.team_competition_stats"
)

dp.create_auto_cdc_flow(
    target = "barcelona_2026_27.silver.team_competition_stats",
    source = "silver_team_competition_stats_view",
    keys = ["tournament_id"],
    sequence_by = "ingestion_datetime",
    stored_as_scd_type = 1
)


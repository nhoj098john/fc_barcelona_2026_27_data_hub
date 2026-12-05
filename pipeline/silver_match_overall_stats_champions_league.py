from pyspark.sql import functions as F
import requests
from pprint import pprint
from datetime import datetime, timezone
import json
from pyspark import pipelines as dp
import re

@dp.temporary_view(
    name = "silver_match_overall_stats_champions_league_view"
)

def silver_match_overall_stats_champions_league():
    df = spark.readStream.table("barcelona_2026_27.bronze.match_overall_stats_champions_league")
        
    def get_stat_value(group_name, stat_key, field):

        expression = f"""
            get(
                transform(
                    filter(
                        groups,
                        g -> g.groupName = '{group_name}'
                    ),
                    g -> get(
                        filter(
                            g.statisticsItems,
                            x -> x.key = '{stat_key}'
                        ),
                        0
                    ).{field}
                ),
                0
            )
        """
        return F.expr(expression)
        
    df = df.select(
        F.col("match_id").alias("match_id"),
        F.col("match_day").alias("match_day"),
        F.col("season_id").alias("season_id"),
        F.col("tournament_id").alias("tournament_id"),
        F.col("away_team_id").alias("away_team_id"),
        F.col("home_team_id").alias("home_team_id"),

        # Attack
        get_stat_value("Attack", "bigChanceScored", "awayValue").alias("big_chance_scored_away"),
        get_stat_value("Attack", "bigChanceScored", "homeValue").alias("big_chance_scored_home"),

        get_stat_value("Attack", "fouledFinalThird", "awayValue").alias("fouled_final_third_away"),
        get_stat_value("Attack", "fouledFinalThird", "homeValue").alias("fouled_final_third_home"),

        get_stat_value("Attack", "accurateThroughBall", "awayValue").alias("accurate_through_ball_away"),
        get_stat_value("Attack", "accurateThroughBall", "homeValue").alias("accurate_through_ball_home"),

        get_stat_value("Attack", "offsides", "awayValue").alias("offsides_away"),
        get_stat_value("Attack", "offsides", "homeValue").alias("offsides_home"),

        get_stat_value("Attack", "touchesInOppBox", "awayValue").alias("touches_in_opposition_box_away"),
        get_stat_value("Attack", "touchesInOppBox", "homeValue").alias("touches_in_opposition_box_home"),

        get_stat_value("Attack", "bigChanceMissed", "awayValue").alias("big_chances_missed_away"),
        get_stat_value("Attack", "bigChanceMissed", "homeValue").alias("big_chances_missed_home"),

        # Passes
        get_stat_value("Passes", "accurateCross", "awayValue").alias("accurate_cross_away"),
        get_stat_value("Passes", "accurateCross", "homeValue").alias("accurate_cross_home"),

        get_stat_value("Passes", "accurateLongBalls", "awayValue").alias("accurate_long_balls_away"),
        get_stat_value("Passes", "accurateLongBalls", "homeValue").alias("accurate_long_balls_home"),

        get_stat_value("Passes", "finalThirdPhaseStatistic", "awayValue").alias("final_third_phase_statistic_away"),
        get_stat_value("Passes", "finalThirdPhaseStatistic", "homeValue").alias("final_third_phase_statistic_home"),

        get_stat_value("Passes", "throwIns", "awayValue").alias("throw_ins_away"),
        get_stat_value("Passes", "throwIns", "homeValue").alias("throw_ins_home"),

        get_stat_value("Passes", "finalThirdEntries", "awayValue").alias("final_third_entries_away"),
        get_stat_value("Passes", "finalThirdEntries", "homeValue").alias("final_third_entries_home"),

        get_stat_value("Passes", "accuratePasses", "awayValue").alias("accurate_passes_away"),
        get_stat_value("Passes", "accuratePasses", "homeValue").alias("accurate_passes_home"),

        # Duels
        get_stat_value("Duels", "duelWonPercent", "awayValue").alias("duel_won_percentage_away"),
        get_stat_value("Duels", "duelWonPercent", "homeValue").alias("duel_won_percentage_home"),

        get_stat_value("Duels", "dribblesPercentage", "awayValue").alias("dribbles_percentage_away"),
        get_stat_value("Duels", "dribblesPercentage", "homeValue").alias("dribbles_percentage_home"),

        get_stat_value("Duels", "groundDuelsPercentage", "awayValue").alias("ground_duels_percentage_away"),
        get_stat_value("Duels", "groundDuelsPercentage", "homeValue").alias("ground_duels_percentage_home"),

        get_stat_value("Duels", "aerialDuelsPercentage", "awayValue").alias("aerial_duels_percentage_away"),
        get_stat_value("Duels", "aerialDuelsPercentage", "homeValue").alias("aerial_duels_percentage_home"),

        get_stat_value("Duels", "dispossessed", "awayValue").alias("times_dispossessed_away"),
        get_stat_value("Duels", "dispossessed", "homeValue").alias("times_dispossessed_home"),

        # Match overview
        get_stat_value("Match overview", "numberOfSprints", "awayValue").alias("number_of_sprints_away"),
        get_stat_value("Match overview", "numberOfSprints", "homeValue").alias("number_of_sprints_home"),

        get_stat_value("Match overview", "passes", "awayValue").alias("passes_away"),
        get_stat_value("Match overview", "passes", "homeValue").alias("passes_home"),

        get_stat_value("Match overview", "kilometersCovered", "awayValue").alias("kilometers_covered_away"),
        get_stat_value("Match overview", "kilometersCovered", "homeValue").alias("kilometers_covered_home"),

        get_stat_value("Match overview", "totalTackle", "awayValue").alias("total_tackles_away"),
        get_stat_value("Match overview", "totalTackle", "homeValue").alias("total_tackles_home"),

        get_stat_value("Match overview", "cornerKicks", "awayValue").alias("corner_kicks_away"),
        get_stat_value("Match overview", "cornerKicks", "homeValue").alias("corner_kicks_home"),

        get_stat_value("Match overview", "yellowCards", "awayValue").alias("yellow_cards_away"),
        get_stat_value("Match overview", "yellowCards", "homeValue").alias("yellow_cards_home"),

        get_stat_value("Match overview", "freeKicks", "awayValue").alias("free_kicks_away"),
        get_stat_value("Match overview", "freeKicks", "homeValue").alias("free_kicks_home"),

        get_stat_value("Match overview", "fouls", "awayValue").alias("fouls_away"),
        get_stat_value("Match overview", "fouls", "homeValue").alias("fouls_home"),

        get_stat_value("Match overview", "goalkeeperSaves", "awayValue").alias("goalkeeper_saves_away"),
        get_stat_value("Match overview", "goalkeeperSaves", "homeValue").alias("goalkeeper_saves_home"),

        get_stat_value("Match overview", "avgRating", "awayValue").alias("average_rating_away"),
        get_stat_value("Match overview", "avgRating", "homeValue").alias("average_rating_home"),

        get_stat_value("Match overview", "ballPossession", "awayValue").alias("ball_possession_away"),
        get_stat_value("Match overview", "ballPossession", "homeValue").alias("ball_possession_home"),

        get_stat_value("Match overview", "bigChanceCreated", "awayValue").alias("big_chances_created_away"),
        get_stat_value("Match overview", "bigChanceCreated", "homeValue").alias("big_chances_created_home"),

        get_stat_value("Match overview", "expectedGoals", "awayValue").alias("expected_goals_away"),
        get_stat_value("Match overview", "expectedGoals", "homeValue").alias("expected_goals_home"),

        get_stat_value("Match overview", "totalShotsOnGoal", "awayValue").alias("total_shots_on_goal_away"),
        get_stat_value("Match overview", "totalShotsOnGoal", "homeValue").alias("total_shots_on_goal_home"),

        # Shots
        get_stat_value("Shots", "shotsOnGoal", "awayValue").alias("shots_on_goal_away"),
        get_stat_value("Shots", "shotsOnGoal", "homeValue").alias("shots_on_goal_home"),

        get_stat_value("Shots", "expectedGoalsOnTarget", "awayValue").alias("expected_goals_on_target_away"),
        get_stat_value("Shots", "expectedGoalsOnTarget", "homeValue").alias("expected_goals_on_target_home"),

        get_stat_value("Shots", "hitWoodwork", "awayValue").alias("hit_woodwork_away"),
        get_stat_value("Shots", "hitWoodwork", "homeValue").alias("hit_woodwork_home"),

        get_stat_value("Shots", "totalShotsInsideBox", "awayValue").alias("total_shots_inside_box_away"),
        get_stat_value("Shots", "totalShotsInsideBox", "homeValue").alias("total_shots_inside_box_home"),

        get_stat_value("Shots", "totalShotsOutsideBox", "awayValue").alias("total_shots_outside_box_away"),
        get_stat_value("Shots", "totalShotsOutsideBox", "homeValue").alias("total_shots_outside_box_home"),

        get_stat_value("Shots", "blockedScoringAttempt", "awayValue").alias("blocked_scoring_attempts_away"),
        get_stat_value("Shots", "blockedScoringAttempt", "homeValue").alias("blocked_scoring_attempts_home"),

        get_stat_value("Shots", "shotsOffGoal", "awayValue").alias("shots_off_goal_away"),
        get_stat_value("Shots", "shotsOffGoal", "homeValue").alias("shots_off_goal_home"),

        # Defending
        get_stat_value("Defending", "errorsLeadToShot", "awayValue").alias("errors_leading_to_shot_away"),
        get_stat_value("Defending", "errorsLeadToShot", "homeValue").alias("errors_leading_to_shot_home"),

        get_stat_value("Defending", "interceptionWon", "awayValue").alias("interceptions_won_away"),
        get_stat_value("Defending", "interceptionWon", "homeValue").alias("interceptions_won_home"),

        get_stat_value("Defending", "totalClearance", "awayValue").alias("total_clearances_away"),
        get_stat_value("Defending", "totalClearance", "homeValue").alias("total_clearances_home"),

        get_stat_value("Defending", "errorsLeadToGoal", "awayValue").alias("errors_leading_to_goal_away"),
        get_stat_value("Defending", "errorsLeadToGoal", "homeValue").alias("errors_leading_to_goal_home"),

        get_stat_value("Defending", "ballRecovery", "awayValue").alias("ball_recoveries_away"),
        get_stat_value("Defending", "ballRecovery", "homeValue").alias("ball_recoveries_home"),

        get_stat_value("Defending", "wonTacklePercent", "awayValue").alias("tackles_won_percentage_away"),
        get_stat_value("Defending", "wonTacklePercent", "homeValue").alias("tackles_won_percentage_home"),

        # Goalkeeping
        get_stat_value("Goalkeeping", "goalsPrevented", "awayValue").alias("goals_prevented_away"),
        get_stat_value("Goalkeeping", "goalsPrevented", "homeValue").alias("goals_prevented_home"),

        get_stat_value("Goalkeeping", "goalKicks", "awayValue").alias("goal_kicks_away"),
        get_stat_value("Goalkeeping", "goalKicks", "homeValue").alias("goal_kicks_home"),

        get_stat_value("Goalkeeping", "diveSaves", "awayValue").alias("diving_saves_away"),
        get_stat_value("Goalkeeping", "diveSaves", "homeValue").alias("diving_saves_home"),

        get_stat_value("Goalkeeping", "punches", "awayValue").alias("goalkeeper_punches_away"),
        get_stat_value("Goalkeeping", "punches", "homeValue").alias("goalkeeper_punches_home"),

        get_stat_value("Match overview", "redCards", "awayValue").alias("red_cards_away"),
        get_stat_value("Match overview", "redCards", "homeValue").alias("red_cards_home"),

        F.col("file_name").alias("file_name"),
        F.col("ingestion_datetime").alias("ingestion_datetime")
        )
        
    return df
 
dp.create_streaming_table(
    name = "barcelona_2026_27.silver.match_overall_stats_champions_league"
)

dp.create_auto_cdc_flow(
    target = "barcelona_2026_27.silver.match_overall_stats_champions_league",
    source = "silver_match_overall_stats_champions_league_view",
    keys = ["match_id"],
    sequence_by = "ingestion_datetime",
    stored_as_scd_type = 1
)
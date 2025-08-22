-- Create database
CREATE DATABASE IF NOT EXISTS lookup_experiment;

USE lookup_experiment;

-- Create person_performed_events table (basically a set with deduplication)
CREATE TABLE IF NOT EXISTS person_performed_events
(
    team_id Int32,
    person_id UUID,
    event_name String
) ENGINE = ReplacingMergeTree()
ORDER BY (team_id, person_id, event_name)
SETTINGS index_granularity = 8192;

-- Create behavioural_filter_matched_events table
CREATE TABLE IF NOT EXISTS behavioural_filter_matched_events
(
    team_id Int32,
    person_id UUID,
    filter_hash String,
    date Date,
    counter AggregateFunction(sum, Int32)
) ENGINE = AggregatingMergeTree()
ORDER BY (team_id, person_id, date, filter_hash)
SETTINGS index_granularity = 8192;
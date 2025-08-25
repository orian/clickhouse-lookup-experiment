-- Create database
CREATE DATABASE IF NOT EXISTS lookup_experiment;

USE lookup_experiment;

-- Create person_performed_events table (basically a set with deduplication)
CREATE TABLE IF NOT EXISTS person_performed_events
(
    team_id Int32,
    person_id UUID,
    event_name String,
    index bloom_events_index event_name type bloom_filter (0.1) granularity 4
) ENGINE = ReplacingMergeTree()
ORDER BY (team_id, person_id, event_name)
SETTINGS index_granularity = 8192;

-- Create person_performed_events2 table.
CREATE TABLE IF NOT EXISTS person_performed_events2
(
    team_id Int32,
    event_name String,
    person_id UUID,
    INDEX person_id_bloom_filter person_id TYPE bloom_filter (0.01) granularity 4
) ENGINE = ReplacingMergeTree()
ORDER BY (team_id, event_name, person_id)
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
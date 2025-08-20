# ClickHouse lookup experiment

The purpose of this repo is to experiment with ClickHouse lookup performance.

We have two tables: 

### `person_performed_events`

- team_id: int
- person_id: uuid
- event_name: string

this is basically a set

### `behavioural_filter_matched_events`

- team_id: int
- person_id: uuid
- filter_hash: string
- date: date - when
- counter: int - how many times

Scenario:

- insert 400M-1B rows to person_performed_events
- insert 2B to behavioural_filter_matched_events

Run lookups - about 5-6K sustained qps wiht peak going above 10K
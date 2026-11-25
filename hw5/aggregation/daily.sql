WITH events AS (
    SELECT
        event_id,
        any(user_id) AS event_user,
        any(movie_id) AS event_movie,
        any(event_type) AS kind,
        any(progress_seconds) AS progress
    FROM movie_events_raw
    WHERE timestamp >= toDateTime64({day:Date32}, 3, 'UTC')
        AND timestamp < toDateTime64({day:Date32} + 1, 3, 'UTC')
    GROUP BY event_id
)
SELECT
    grouping(event_movie) AS totals,
    event_movie AS movie_id,
    count() AS event_count,
    uniqExact(event_user) AS dau,
    countIf(kind = 'VIEW_STARTED') AS starts,
    countIf(kind = 'VIEW_FINISHED') AS finishes,
    if(finishes = 0, NULL, avgIf(progress, kind = 'VIEW_FINISHED')) AS avg_completed_seconds
FROM events
GROUP BY GROUPING SETS ((), (event_movie))

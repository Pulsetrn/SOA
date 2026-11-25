WITH viewing_days AS (
    SELECT DISTINCT user_id, toDate32(timestamp) AS activity_date
    FROM movie_events_raw
    WHERE event_type = 'VIEW_STARTED'
        AND timestamp < toDateTime64({day:Date32} + 8, 3, 'UTC')
), users AS (
    SELECT
        user_id,
        min(activity_date) AS first_view,
        groupUniqArrayIf(
            dateDiff('day', {day:Date32}, activity_date),
            activity_date >= {day:Date32}
        ) AS active_offsets
    FROM viewing_days
    GROUP BY user_id
    HAVING first_view = {day:Date32}
)
SELECT
    count() AS cohort_size,
    sumForEach(arrayMap(offset -> toUInt64(has(active_offsets, toInt64(offset))), range(8))) AS returned
FROM users

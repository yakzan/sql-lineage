-- q4.sql: single-table aggregation on events. No joins -> noise.
SELECT
    DATE_TRUNC('day', event_time) AS day,
    event_name,
    COUNT(*) AS event_count,
    COUNT(DISTINCT user_id) AS unique_users
FROM events
WHERE event_time >= DATEADD('day', -7, GETDATE())
  AND event_name IN ('page_view', 'click', 'signup')
GROUP BY DATE_TRUNC('day', event_time), event_name
ORDER BY day DESC

SELECT *
FROM (
    SELECT
        'Rating'                                  AS kind,
        e.exhibition_name,
        f.floor_name,
        r.rating_value,
        r.rating_description                      AS rating_label,
        ri.event_at AT TIME ZONE 'Europe/London'  AS event_time
    FROM rating_interaction ri
    JOIN exhibition e ON e.exhibition_id = ri.exhibition_id
    JOIN floor f      ON f.floor_id = e.floor_id
    JOIN rating r     ON r.rating_id = ri.rating_id

    UNION ALL

    SELECT
        q.request_description,
        e.exhibition_name,
        f.floor_name,
        NULL,
        NULL,
        qi.event_at AT TIME ZONE 'Europe/London'
    FROM request_interaction qi
    JOIN exhibition e ON e.exhibition_id = qi.exhibition_id
    JOIN floor f      ON f.floor_id = e.floor_id
    JOIN request q    ON q.request_id = qi.request_id
) AS all_presses
WHERE event_time::time BETWEEN '08:45' AND '18:15'
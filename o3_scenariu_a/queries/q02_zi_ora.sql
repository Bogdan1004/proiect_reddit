-- Întrebarea 2: În ce zi și la ce oră (UTC) au fost publicate postările de top
-- și care momente produc postări mai sus clasate în subreddit-ul lor?
-- score_rank_pct are media 0.5 pe tot setul -> valori peste 0.5 = momente "mai bune".
SELECT day_of_week,
       hour_utc,
       COUNT(*)                      AS n_posts,
       ROUND(AVG(score_rank_pct), 4) AS avg_rank_pct
FROM posts
GROUP BY day_of_week, hour_utc
ORDER BY day_of_week, hour_utc;

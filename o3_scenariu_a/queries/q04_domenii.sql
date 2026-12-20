-- Întrebarea 4: Care sunt sursele de conținut dominante și cât de bine performează?
-- Funcția fereastră SUM(...) OVER () calculează totalul general pentru procent.
SELECT domain_group,
       COUNT(*)                                          AS n_posts,
       ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)  AS pct_posts,
       COUNT(DISTINCT subreddit)                         AS n_subreddits,
       CAST(percentile_approx(score, 0.5) AS INT)        AS median_score,
       ROUND(AVG(score_rank_pct), 4)                     AS avg_rank_pct
FROM posts
GROUP BY domain_group
ORDER BY n_posts DESC
LIMIT 20;

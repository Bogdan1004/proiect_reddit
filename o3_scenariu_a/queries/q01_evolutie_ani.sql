-- Întrebarea 1: Cum au evoluat volumul și popularitatea postărilor de top de la un an la altul?
-- (filtrul pe partiții nu e necesar aici: agregarea parcurge toți anii)
SELECT year,
       COUNT(*)                                   AS n_posts,
       COUNT(DISTINCT subreddit)                  AS n_subreddits,
       CAST(percentile_approx(score, 0.5) AS INT) AS median_score,
       ROUND(AVG(num_comments), 1)                AS avg_comments,
       ROUND(100 * AVG(IF(is_self, 1, 0)), 1)     AS pct_self
FROM posts
GROUP BY year
ORDER BY year;

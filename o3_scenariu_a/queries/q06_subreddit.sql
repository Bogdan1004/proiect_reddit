-- Întrebarea 6: Au subreddit-urile mari postări mai populare? Unde se discută cel mai mult?
-- Join între tabelul de fapte (posts) și dimensiune (subreddits).
SELECT p.subreddit                                         AS subreddit,
       s.subscribers                                       AS subscribers,
       s.subscriber_rank                                   AS subscriber_rank,
       COUNT(*)                                            AS n_posts,
       CAST(percentile_approx(p.score, 0.5) AS INT)        AS median_score,
       CAST(percentile_approx(p.num_comments, 0.5) AS INT) AS median_comments,
       ROUND(SUM(p.num_comments) / SUM(p.score), 3)        AS comments_per_point,
       ROUND(AVG(IF(p.is_self, 1, 0)), 3)                  AS self_ratio
FROM posts p
JOIN subreddits s ON lower(p.subreddit) = s.subreddit_key
GROUP BY p.subreddit, s.subscribers, s.subscriber_rank
ORDER BY s.subscriber_rank;

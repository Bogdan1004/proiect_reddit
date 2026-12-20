-- Întrebarea 3: Postări text (self) vs link-uri, conținut NSFW vs SFW:
-- diferă popularitatea și cât de mult se discută?
SELECT post_type,
       content,
       COUNT(*)                                          AS n_posts,
       CAST(percentile_approx(score, 0.5) AS INT)        AS median_score,
       CAST(percentile_approx(num_comments, 0.5) AS INT) AS median_comments,
       ROUND(SUM(num_comments) / SUM(score), 3)          AS comments_per_point,
       ROUND(AVG(score_rank_pct), 4)                     AS avg_rank_pct
FROM (
  SELECT IF(is_self, 'text (self)', 'link') AS post_type,
         IF(over_18, 'NSFW', 'SFW')         AS content,
         score, num_comments, score_rank_pct
  FROM posts
) t
GROUP BY post_type, content
ORDER BY n_posts DESC;

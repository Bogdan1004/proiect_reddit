-- Întrebarea 5: Contează lungimea titlului? Dar dacă titlul este formulat ca întrebare?
-- pct_top25 = procentul postărilor aflate în primele 25% din subreddit-ul lor.
SELECT title_words_bucket,
       title_kind,
       COUNT(*)                                               AS n_posts,
       ROUND(AVG(score_rank_pct), 4)                          AS avg_rank_pct,
       ROUND(100 * AVG(IF(score_rank_pct >= 0.75, 1, 0)), 2)  AS pct_top25
FROM (
  SELECT CASE WHEN title_words <= 3  THEN '01-03'
              WHEN title_words <= 6  THEN '04-06'
              WHEN title_words <= 10 THEN '07-10'
              WHEN title_words <= 15 THEN '11-15'
              WHEN title_words <= 20 THEN '16-20'
              WHEN title_words <= 30 THEN '21-30'
              ELSE '31+' END                       AS title_words_bucket,
         IF(is_question, 'întrebare', 'afirmație') AS title_kind,
         score_rank_pct
  FROM posts
) t
GROUP BY title_words_bucket, title_kind
ORDER BY title_words_bucket, title_kind;

-- Performanța modelului pe ani: acuratețe și recall pentru clasa "top 25%".
SELECT year,
       COUNT(*)                                                       AS n_posts,
       ROUND(100 * AVG(IF(label = predicted, 1, 0)), 1)               AS accuracy_pct,
       ROUND(100 * SUM(IF(label = 1 AND predicted = 1, 1, 0))
                 / SUM(IF(label = 1, 1, 0)), 1)                       AS recall_pct
FROM predictions
WHERE year >= 2009
GROUP BY year
ORDER BY year;

-- Calibrarea modelului: împărțim postările de test în 10 grupe după probabilitatea estimată
-- (NTILE) și comparăm probabilitatea medie prezisă cu procentul real de postări de top.
-- Un model bine calibrat are cele două coloane apropiate și crescătoare.
SELECT decile,
       COUNT(*)                         AS n_posts,
       ROUND(AVG(prob_top25), 3)        AS avg_predicted_prob,
       ROUND(100 * AVG(label), 1)       AS pct_actually_top25
FROM (
  SELECT label, prob_top25, NTILE(10) OVER (ORDER BY prob_top25) AS decile
  FROM predictions
) t
GROUP BY decile
ORDER BY decile;

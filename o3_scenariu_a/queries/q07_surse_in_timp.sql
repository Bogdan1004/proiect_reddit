-- Întrebarea 7: Cum s-au schimbat sursele de conținut în timp?
-- CTE (WITH) cu primele 6 surse; restul sunt grupate în "altele".
WITH top_sources AS (
  SELECT domain_group
  FROM posts
  GROUP BY domain_group
  ORDER BY COUNT(*) DESC
  LIMIT 6
)
SELECT p.year                           AS year,
       COALESCE(t.domain_group, 'altele') AS source,
       COUNT(*)                           AS n_posts
FROM posts p
LEFT JOIN top_sources t ON p.domain_group = t.domain_group
WHERE p.year >= 2008                -- partition pruning: anii 2006-2007 nu sunt citiți deloc
GROUP BY p.year, COALESCE(t.domain_group, 'altele')
ORDER BY p.year, n_posts DESC;

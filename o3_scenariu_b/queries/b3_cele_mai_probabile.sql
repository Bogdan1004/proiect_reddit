-- Titlurile din setul de test pe care modelul le consideră cel mai probabil de top.
SELECT subreddit, title, domain_group, prob_top25, label
FROM predictions
ORDER BY prob_top25 DESC
LIMIT 15;

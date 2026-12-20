-- Scenariul B - predicțiile modelului (scrise de Spark în HDFS) devin un tabel Hive,
-- ca să poată fi analizate cu SQL de oricine, fără Spark.
--
-- Rulare: make scenario-b (după antrenarea modelului)

USE reddit;

DROP TABLE IF EXISTS predictions;
CREATE EXTERNAL TABLE predictions (
  id           STRING,
  subreddit    STRING,
  title        STRING,
  year         INT,
  domain_group STRING,
  label        INT     COMMENT '1 = postarea este în primele 25% din subreddit',
  prob_top25   DOUBLE  COMMENT 'probabilitatea estimată de model',
  predicted    INT     COMMENT 'predicția modelului (prag 0.5)'
)
COMMENT 'Predicțiile modelului LR complet pe setul de test'
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/reddit/curated/predictions';

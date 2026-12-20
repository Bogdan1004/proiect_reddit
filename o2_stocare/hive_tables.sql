-- O2 - Stocare: tabele Hive (SQL on Hadoop) peste fișierele Parquet din HDFS.
--
-- Tabelele sunt EXTERNAL: Hive păstrează doar schema (în metastore), iar datele rămân în HDFS,
-- unde le-a scris Spark. Un DROP TABLE șterge doar metadatele, nu și fișierele -> scriptul se
-- poate rula oricând din nou (de ex. după recrearea containerului Hive).
--
-- Rulare: make hive

CREATE DATABASE IF NOT EXISTS reddit
COMMENT 'Reddit Top 2.5M - proiect TBD';

USE reddit;

-- ---------------------------------------------------------------- tabelul de fapte: postări
DROP TABLE IF EXISTS posts;
CREATE EXTERNAL TABLE posts (
  id              STRING    COMMENT 'id-ul postării (base36)',
  subreddit       STRING,
  title           STRING,
  selftext        STRING    COMMENT 'textul postărilor de tip self (fără link)',
  domain          STRING,
  domain_group    STRING    COMMENT 'domeniul normalizat: imgur.com, youtube.com, self, ...',
  url             STRING,
  permalink       STRING,
  created_ts      TIMESTAMP COMMENT 'momentul publicării (UTC)',
  month           INT,
  day_of_week     INT       COMMENT '1 = luni ... 7 = duminică',
  hour_utc        INT,
  score           INT       COMMENT 'ups - downs',
  ups             INT,
  downs           INT,
  num_comments    INT,
  upvote_ratio    DOUBLE,
  score_rank_pct  DOUBLE    COMMENT 'percentila scorului în subreddit (0..1)',
  is_self         BOOLEAN,
  over_18         BOOLEAN,
  is_edited       BOOLEAN,
  distinguished   STRING,
  link_flair_text STRING,
  title_len       INT,
  title_words     INT,
  is_question     BOOLEAN,
  has_number      BOOLEAN,
  selftext_len    INT
)
COMMENT 'Postările curățate (zona curated)'
PARTITIONED BY (year INT)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/reddit/curated/posts';

-- Spark a creat directoarele year=2006 ... year=2013; Hive le descoperă și le înregistrează ca partiții.
MSCK REPAIR TABLE posts;

-- ---------------------------------------------------------------- dimensiunea: subreddit-uri
DROP TABLE IF EXISTS subreddits;
CREATE EXTERNAL TABLE subreddits (
  subreddit_key    STRING  COMMENT 'numele subreddit-ului cu litere mici (cheia de join)',
  subreddit        STRING,
  title            STRING,
  subscribers      BIGINT  COMMENT 'abonați în august 2013',
  subscriber_rank  INT,
  uri              STRING,
  posts_in_dataset INT
)
COMMENT 'Dimensiunea subreddit, din manifestul setului de date'
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/reddit/curated/subreddits';

-- ---------------------------------------------------------------- vedere pentru analiști
-- Ascunde join-ul dintre fapte și dimensiune (schemă de tip stea).
DROP VIEW IF EXISTS v_posts;
CREATE VIEW v_posts AS
SELECT p.*, s.subscribers, s.subscriber_rank
FROM posts p
JOIN subreddits s ON lower(p.subreddit) = s.subreddit_key;

-- ---------------------------------------------------------------- verificări
SHOW PARTITIONS posts;
SELECT year, COUNT(*) AS n_posts FROM posts GROUP BY year ORDER BY year;
SELECT COUNT(*) AS n_subreddits, SUM(posts_in_dataset) AS n_posts FROM subreddits;

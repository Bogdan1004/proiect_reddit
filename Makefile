# Proiect TBD - P4 Reddit Top 2.5M: comenzile pentru fiecare etapă a pipeline-ului.
#
#   make all          rulează tot, de la pornirea clusterului până la rezultate (~10 minute)
#   make help         lista comenzilor

COMPOSE  := docker compose
SUBMIT   := $(COMPOSE) exec -T spark-master bash /opt/project/scripts/spark_submit.sh
BEELINE  := $(COMPOSE) exec -T hive beeline -u jdbc:hive2://localhost:10000/ --silent=true
TOP      ?= 0

.PHONY: help up status download load curate hive benchmark scenario-a scenario-b all down reset

help:
	@echo "Infrastructură:"
	@echo "  make up          pornește clusterul (HDFS, Hive, Spark) și așteaptă să fie gata"
	@echo "  make status      starea containerelor, a HDFS și a workerilor Spark"
	@echo "  make down        oprește clusterul (datele din HDFS se păstrează)"
	@echo "  make reset       oprește clusterul și ȘTERGE volumele (HDFS, metastore)"
	@echo "O1 - colectare și pregătire:"
	@echo "  make download    descarcă setul de date în data/raw (TOP=200 pentru un subset)"
	@echo "  make load        încarcă CSV-urile în HDFS (zona raw)"
	@echo "  make curate      job Spark: raw CSV -> curated Parquet + raport de calitate"
	@echo "O2 - stocare:"
	@echo "  make hive        creează tabelele Hive externe peste Parquet"
	@echo "  make benchmark   compară CSV vs Parquet (spațiu, timp de interogare)"
	@echo "O3 - analiză:"
	@echo "  make scenario-a  scenariul A: analiză exploratorie HiveQL + grafice"
	@echo "  make scenario-b  scenariul B: model Spark MLlib + predicții interogate din Hive"
	@echo "  make all         toate etapele, în ordine"

up:
	$(COMPOSE) up -d --build
	@bash scripts/wait_for_cluster.sh

status:
	@$(COMPOSE) ps --format 'table {{.Name}}\t{{.Status}}'
	@$(COMPOSE) exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep -E 'Live datanodes|DFS Used:' | head -2
	@curl -s localhost:8080/json/ | python3 -c "import json,sys; d=json.load(sys.stdin); print('Spark workers:', d['aliveworkers'], '| nuclee:', d['cores'])"

download:
	python3 o1_colectare/download_dataset.py --out data/raw --top $(TOP)

load:
	$(COMPOSE) exec -T namenode bash /opt/project/o1_colectare/load_to_hdfs.sh

curate:
	$(SUBMIT) o1_colectare/curate_posts.py

hive:
	$(BEELINE) -f /opt/project/o2_stocare/hive_tables.sql

benchmark:
	$(SUBMIT) o2_stocare/storage_benchmark.py

scenario-a:
	bash scripts/run_hive_queries.sh o3_scenariu_a/queries results/scenario_a
	$(COMPOSE) exec -T spark-master python3 /opt/project/o3_scenariu_a/plots.py

scenario-b:
	$(SUBMIT) o3_scenariu_b/popularity_model.py
	$(BEELINE) -f /opt/project/o3_scenariu_b/hive_predictions.sql
	bash scripts/run_hive_queries.sh o3_scenariu_b/queries results/scenario_b

all: up download load curate hive benchmark scenario-a scenario-b
	@echo ">>> Gata. Rezultatele sunt în results/"

down:
	$(COMPOSE) down

reset:
	$(COMPOSE) down -v

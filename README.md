# Reddit Top 2.5M — pipeline Big Data cu HDFS, Hive și Spark

**Tehnologii Big Data, 2026–2027 · Temă: Red Pill (Programare) · Subiect: P4 — Reddit Top 2.5M**

**Autori:** Bogdan Preda · Darius Stejar

Proiectul construiește, pe un cluster Big Data local (în Docker), un scenariu complet de utilizare:
**achiziția** setului de date de pe GitHub, **stocarea** distribuită în HDFS (CSV brut → Parquet partiționat,
expus prin tabele Hive) și **două scenarii de analiză**, câte unul pentru fiecare membru al echipei:

| Scenariu | Responsabil | Tehnologii | Întrebarea |
|---|---|---|---|
| **A** — analiză exploratorie | Darius Stejar | HiveQL (Hive pe Tez) + matplotlib | Ce au în comun postările cele mai populare? |
| **B** — învățare automată | Bogdan Preda | Spark MLlib + Hive | Se poate prezice, la publicare, dacă o postare ajunge în primele 25% din subreddit-ul ei? |

## Cuprins

1. [Pe scurt: cifrele proiectului](#1-pe-scurt-cifrele-proiectului)
2. [Arhitectura](#2-arhitectura)
3. [Setul de date](#3-setul-de-date)
4. [Cum se rulează](#4-cum-se-rulează)
5. [O1 — Colectarea și pregătirea datelor](#5-o1--colectarea-și-pregătirea-datelor)
6. [O2 — Stocarea datelor](#6-o2--stocarea-datelor)
7. [O3 — Scenariile de analiză](#7-o3--scenariile-de-analiză)
8. [Decizii de proiectare și limitări](#8-decizii-de-proiectare-și-limitări)
9. [Întrebări probabile la susținere](#9-întrebări-probabile-la-susținere)
10. [Structura proiectului](#10-structura-proiectului)
11. [Bibliografie](#11-bibliografie)

---

## 1. Pe scurt: cifrele proiectului

Toate valorile de mai jos sunt măsurate pe clusterul local (MacBook, 10 nuclee, 8 GB alocați lui Docker)
și se regăsesc în fișierele din `results/`.

| | |
|---|---|
| Date brute | 2.499 fișiere CSV, 1,33 GB, **2.266.098 de postări** din 2.500 de subreddit-uri |
| Descărcare (O1) | 85 s, 16 fire paralele, fiecare fișier verificat cu hash-ul SHA-1 din Git |
| Curățare Spark (O1) | ~1 min · 1 rând corupt eliminat · 0 duplicate · 2.266.097 de postări curate |
| Stocare (O2) | Parquet: **698 MB în 12 fișiere** față de 1.334 MB în 2.499 de fișiere (1,9× mai puțin spațiu) |
| Viteză (O2) | interogări de **24–29× mai rapide** pe Parquet decât pe CSV |
| Scenariul A (O3) | 7 interogări HiveQL, 8 grafice |
| Scenariul B (O3) | 4 modele MLlib pe 1,8 milioane de postări de antrenare; cel mai bun AUC = **0,649** (baseline 0,5) |

## 2. Arhitectura

```mermaid
flowchart LR
    GH["GitHub<br/>umbrae/reddit-top-2.5-million<br/>2.499 CSV"] -->|"download_dataset.py<br/>paralel + verificare SHA-1"| LOC["data/raw<br/>(disc local)"]
    LOC -->|"load_to_hdfs.sh<br/>hdfs dfs -put"| RAW[("HDFS · zona raw<br/>CSV original")]
    RAW -->|"Spark · curate_posts.py<br/>curățare + atribute"| CUR[("HDFS · zona curated<br/>Parquet, partiționat pe an")]
    CUR --> HIVE["Hive<br/>tabele EXTERNAL<br/>posts, subreddits"]
    HIVE -->|"HiveQL"| A["Scenariul A<br/>analiză exploratorie<br/>+ grafice"]
    CUR -->|"Spark MLlib"| B["Scenariul B<br/>model de popularitate"]
    B -->|"model + predicții"| PRED[("HDFS<br/>models/, predictions/")]
    PRED --> HIVE
```

Clusterul este definit în [`docker-compose.yml`](docker-compose.yml) și folosește doar imaginile oficiale Apache:

| Container | Imagine | Rol | Interfață web |
|---|---|---|---|
| `namenode` | `apache/hadoop:3.4.1` | HDFS NameNode: ține metadatele (ce blocuri are fiecare fișier și unde sunt) | http://localhost:9870 |
| `datanode1`, `datanode2` | `apache/hadoop:3.4.1` | HDFS DataNode: stochează blocurile; fiecare bloc are 2 copii | — |
| `hive` | `apache/hive:4.0.1` | HiveServer2 + metastore (Derby); execută SQL cu Tez | http://localhost:10002 |
| `spark-master` | Spark 3.5.6 + numpy/pandas/matplotlib | Spark master; aici rulează și driver-ul job-urilor | http://localhost:8080 |
| `spark-worker-1`, `-2` | aceeași | câte un executor pe worker (2 nuclee, 1 GB heap) | — |

Volumele Docker (`namenode`, `datanode1`, `datanode2`, `hive`) păstrează datele din HDFS și metastore-ul Hive
între reporniri. Folderul proiectului este montat în containere la `/opt/project`, așa că rezultatele
job-urilor apar direct în `results/`.

## 3. Setul de date

[Reddit Top 2.5 Million](https://github.com/umbrae/reddit-top-2.5-million) (Chris Dary, 2013): cele mai
votate postări din toate timpurile din cele mai mari 2.500 de subreddit-uri (după abonați), colectate
în 15–20 august 2013. Fiecare subreddit are un fișier CSV separat, iar `manifest.json` conține numărul de abonați.

Observații descoperite la validare (secțiunea 5.3):

* setul are **2.266.098** de postări, nu 2,5 milioane cum spune descrierea: un subreddit are în medie 907 postări (minim 17), nu 1.000;
* 2.499 de fișiere pentru 2.500 de subreddit-uri, din care 2 au doar antetul (`promos`, `GiffingTool`);
* subreddit-urile marcate NSFW au fost excluse de autorul setului (dar postările NSFW individuale există);
* 88% din postări sunt din 2012–2013: Reddit a crescut atât de repede încât postările noi au strâns mai multe voturi decât cele vechi.

Coloanele relevante: `created_utc`, `score` (= ups − downs), `ups`, `downs`, `num_comments`, `title`,
`selftext`, `domain`, `url`, `is_self`, `over_18`, `edited`, `distinguished`. Setul **nu** conține autorul postării.

## 4. Cum se rulează

**Cerințe:** Docker Desktop cu cel puțin **8 GB** de memorie alocați (recomandat 10 GB: *Settings → Resources*),
Python 3.8+ și `make`. Nu e nevoie de Hadoop, Spark sau Hive instalate local.

```bash
make all
```

`make all` pornește clusterul, descarcă datele și rulează toate etapele: **≈13 minute** (măsurat: 763 s
după `make reset`). La prima rulare se adaugă descărcarea imaginilor Docker (~7,5 GB). Etapele se pot rula și separat:

| Comandă | Ce face | Durată măsurată |
|---|---|---|
| `make up` | pornește clusterul și așteaptă HDFS, Spark și Hive | ~1 min |
| `make download` | descarcă setul în `data/raw` (`TOP=200` pentru un subset) | 85 s |
| `make load` | încarcă CSV-urile în HDFS (zona raw) | 45 s |
| `make curate` | Spark: CSV → Parquet + raport de calitate | ~1 min |
| `make hive` | creează tabelele Hive | 10 s |
| `make benchmark` | compară CSV și Parquet | ~1 min |
| `make scenario-a` | 7 interogări HiveQL + grafice | ~1 min |
| `make scenario-b` | antrenează și evaluează modelele, publică predicțiile în Hive | ~6 min |
| `make status` / `make down` / `make reset` | stare / oprire (datele rămân) / oprire și ștergerea volumelor | |

Pentru explorare interactivă:

```bash
docker compose exec hive beeline -u jdbc:hive2://localhost:10000/reddit
```

```bash
docker compose exec spark-master pyspark --master spark://spark-master:7077
```

## 5. O1 — Colectarea și pregătirea datelor

### 5.1 Achiziția: [`o1_colectare/download_dataset.py`](o1_colectare/download_dataset.py)

Scriptul folosește doar biblioteca standard Python, deci rulează oriunde. Pașii:

1. **Reproductibilitate:** află commit-ul curent al depozitului (`d0efcade50`) și descarcă exact acea versiune.
2. **Inventar:** un singur apel GitHub API întoarce lista celor 2.499 de fișiere, cu dimensiunea și hash-ul lor.
3. **Descărcare paralelă:** 16 fire de execuție (`ThreadPoolExecutor`). Cere conținut comprimat gzip, care e de ~4× mai mic pe rețea.
4. **Toleranță la erori:** reîncercări cu backoff exponențial (1, 2, 4, 8 s) pentru erorile de rețea, 429 și 5xx.
5. **Integritate:** fiecare fișier este validat cu hash-ul *git blob*, `sha1("blob <n>\0" + conținut)`, care trebuie să fie identic cu cel din API.
6. **Reluare:** fișierele deja descărcate și valide sunt sărite. Scrierea e atomică (`.part` → redenumire), deci o întrerupere nu lasă fișiere pe jumătate.
7. **Dimensiunea subreddit:** `manifest.json` devine `subreddits.csv`, cu abonați și rang.

Rezultat: 2.499 de fișiere (1.334 MB) în 85 s, 0 eșecuri (`data/raw/_download_report.json`).

### 5.2 Încărcarea în HDFS: [`o1_colectare/load_to_hdfs.sh`](o1_colectare/load_to_hdfs.sh)

Fișierele sunt copiate neschimbate în zona **raw** (`/data/reddit/raw`) cu `hdfs dfs -put -t 8`
(8 fire paralele). Zona raw este imuabilă, așa că orice prelucrare se poate reface fără o nouă descărcare.
Verificarea cu `hdfs fsck` arată:

```
Status: HEALTHY
 Total size:    1334600376 B
 Total files:   2500
 Total blocks (validated):   2500 (avg. block size 533840 B)
 Under-replicated blocks:    0 (0.0 %)
 Average block replication:  2.0
```

Blocul mediu are **0,5 MB**, deși blocul HDFS are 128 MB. Este *problema fișierelor mici*: fiecare fișier
costă memorie în NameNode și un task separat la procesare. Pasul următor o rezolvă.

### 5.3 Curățarea cu Spark: [`o1_colectare/curate_posts.py`](o1_colectare/curate_posts.py)

| Problema datelor brute | Soluția din job |
|---|---|
| 2.499 de fișiere mici | compactare în 12 fișiere Parquet (`repartition("year")`, maxim 500.000 de rânduri per fișier) |
| `selftext` conține salturi de linie | citire CSV cu `multiLine=true` și `escape='"'` |
| subreddit-ul nu este o coloană | extras din numele fișierului cu `input_file_name()` |
| toate valorile sunt text | schemă explicită, apoi conversii la `int`, `boolean`, `timestamp` |
| `edited` amestecă `False`/`True` cu timestamp-uri | transformat în booleanul `is_edited` |
| aceeași sursă apare sub mai multe domenii | `domain_group`: `i.imgur.com` → `imgur.com`, `youtu.be` → `youtube.com`, postările text → `self` |
| rânduri corupte sau invalide | `mode=PERMISSIVE` + `_corrupt_record`, apoi 6 reguli de validare, fiecare numărată |
| scorurile nu se compară între subreddit-uri | `score_rank_pct` = percentila scorului în subreddit-ul lui (funcție fereastră `percent_rank`) |

Atribute derivate, calculate o singură dată aici și refolosite în O3: `year`, `month`, `day_of_week`
(1 = luni), `hour_utc`, `title_len`, `title_words`, `is_question`, `has_number`, `selftext_len`, `upvote_ratio`.

**Raportul de calitate** (`results/o1_data_quality.json`):

| Verificare | Rânduri |
|---|---:|
| rânduri citite | 2.266.098 |
| rând CSV corupt (număr greșit de câmpuri) | 1 |
| id invalid · timestamp lipsă sau în afara intervalului 2005–2013 · scor lipsă · titlu gol | 0 · 0 · 0 · 0 |
| `is_self` / `over_18` lipsă | 1 (același rând corupt) |
| duplicate după `id` | 0 |
| **postări curate** | **2.266.097** |

Numărul de rânduri a fost verificat independent cu modulul `csv` din Python: 2.266.098 de rânduri,
dintre care exact unul are alt număr de câmpuri decât 21.

## 6. O2 — Stocarea datelor

### 6.1 Organizarea în HDFS

```
/data/reddit/
├── raw/                          CSV exact cum a venit de la sursă (imuabil)
│   ├── posts/        2.499 fișiere · 1,33 GB
│   └── subreddits/   subreddits.csv
├── curated/                      date curate, gata de analiză
│   ├── posts/        Parquet + Snappy, partiționat: year=2006/ … year=2013/   (12 fișiere · 698 MB)
│   ├── subreddits/   Parquet (dimensiunea subreddit)
│   └── predictions/  predicțiile modelului din scenariul B
└── models/
    └── popularity_lr/            pipeline-ul Spark ML salvat (atribute + model)
```

**Replicare:** fiecare bloc are 2 copii, câte una pe fiecare DataNode, deci clusterul tolerează căderea
unui DataNode fără pierdere de date.

> **Ce am învățat:** prima rulare a scris Parquet-ul cu **3** copii, deși clusterul are doar 2 DataNode-uri
> (`fsck`: 100% blocuri *under-replicated*). Factorul de replicare îl alege **clientul care scrie fișierul**,
> nu NameNode-ul, iar Spark nu citea `hdfs-site.xml` din clusterul HDFS. Soluția a fost
> `--conf spark.hadoop.dfs.replication=2` în [`scripts/spark_submit.sh`](scripts/spark_submit.sh).

### 6.2 De ce Parquet partiționat pe an? Măsurători: [`o2_stocare/storage_benchmark.py`](o2_stocare/storage_benchmark.py)

![CSV vs Parquet](results/o2_storage_benchmark.png)

| | CSV (raw) | Parquet (curated) | Câștig |
|---|---:|---:|---:|
| Fișiere | 2.499 | 12 | 208× mai puține |
| Spațiu logic / fizic (cu replicare 2) | 1.334 / 2.669 MB | 698 / 1.396 MB | 1,9× |
| Agregare pe tot setul (scor mediu pe an) | 7,64 s | 0,32 s | **24×** |
| Interogare selectivă (2012, doar postări text) | 6,17 s | 0,21 s | **29×** |

_(mediana din 3 rulări. Raportul de spațiu e orientativ: în Parquet am eliminat 5 coloane inutile, precum `thumbnail`, și am adăugat 12 coloane derivate)_

De unde vine diferența (planul fizic Spark, `results/o2_explain_parquet.txt`):

```
FileScan parquet [score, is_self, year]
  PartitionFilters: [isnotnull(year), (year = 2012)]                -- partition pruning: se citește doar directorul year=2012
  PushedFilters:    [IsNotNull(is_self), EqualTo(is_self,true)]     -- predicate pushdown: filtrul se aplică la citire
  ReadSchema:       struct<score:int,is_self:boolean>               -- column pruning: 2 coloane din 29
```

* **Columnar:** o interogare citește doar coloanele de care are nevoie, nu rândul întreg (CSV trebuie parsat complet, inclusiv `selftext`).
* **Compresie:** valorile din aceeași coloană seamănă între ele, deci se comprimă bine (Snappy + dictionary encoding).
* **Statistici min/max** în fiecare fișier și *row group*: Spark sare peste blocurile care nu pot conține rezultate.
* **Partiționare pe an:** analizele filtrează des pe perioadă. Am evitat partiționarea pe subreddit, care ar fi creat 2.500 de directoare cu fișiere mici, adică exact problema de la care am plecat.
* **Schema e în fișier:** tipurile sunt stocate, deci nu mai trebuie re-deduse la fiecare citire.

### 6.3 Hive — SQL on Hadoop: [`o2_stocare/hive_tables.sql`](o2_stocare/hive_tables.sql)

* `reddit.posts` — tabel **EXTERNAL**, `STORED AS PARQUET`, `PARTITIONED BY (year INT)`, cu `LOCATION` în
  zona curated. Partițiile scrise de Spark sunt înregistrate cu `MSCK REPAIR TABLE`.
* `reddit.subreddits` — dimensiunea (abonați, rang), pentru o schemă de tip stea.
* `reddit.v_posts` — vedere care ascunde join-ul fapte–dimensiune.
* `reddit.predictions` — predicțiile modelului din scenariul B (secțiunea 7.2).

**De ce EXTERNAL:** Hive păstrează doar schema (în metastore), iar datele rămân în HDFS, unde le scrie Spark.
`DROP TABLE` șterge doar metadatele, deci scriptul DDL se poate rula oricând din nou. Același fișier Parquet
este citit de Spark (direct) și de Hive (prin tabel), fără copii. Metastore-ul este salvat într-un volum
Docker: tabelele rămân după repornirea containerului (verificat).

## 7. O3 — Scenariile de analiză

### 7.1 Scenariul A — Ce au în comun postările cele mai populare? (HiveQL + vizualizare)

_Responsabil: Darius Stejar_ · Cod: [`o3_scenariu_a/queries/`](o3_scenariu_a/queries/) (7 interogări HiveQL),
[`o3_scenariu_a/plots.py`](o3_scenariu_a/plots.py) (grafice) · Rezultate: `results/scenario_a/`

Interogările rulează prin `beeline` pe HiveServer2, cu motorul Tez. Fiecare rezultat este salvat ca CSV
(importabil direct în Power BI / Looker Studio), apoi transformat în grafic. Tehnici HiveQL folosite:
agregări cu `percentile_approx`, funcții fereastră (`SUM() OVER ()`, `NTILE`), CTE (`WITH`), `LEFT JOIN`
cu dimensiunea, subinterogări, *partition pruning* (`WHERE year >= 2008`).

Majoritatea comparațiilor folosesc `score_rank_pct` (percentila în subreddit) în loc de scor, ca un subreddit
cu 4 milioane de abonați să nu domine media. Pe tot setul, media lui `score_rank_pct` este 0,5, iar 25% din
postări sunt în „top 25%”. Abaterile de la aceste valori sunt efectele căutate.

**Î1. Evoluția în timp** (`q01`) — 88% din postările de top sunt din 2012–2013, iar scorul median a crescut
de la 16 (2008) la 49 (2013). Clasamentul „din toate timpurile” favorizează perioada recentă, pentru că
Reddit a avut tot mai mulți utilizatori care votează.

![Evoluția pe ani](results/scenario_a/a1_evolutie_ani.png)

**Î2. Ziua și ora publicării** (`q02`) — vârful de publicare este la **17:00 UTC** (prânzul pe coasta de est
a SUA), iar minimul la 09:00 UTC. Postările publicate între 04:00 și 08:00 UTC (noaptea în SUA) ajung sistematic
mai jos în clasament, cel mai slab sâmbătă la 06:00 UTC (0,451). Cele mai bune intervale sunt între 12:00 și
18:00 UTC, de luni până joi (maximul: miercuri la 12:00 UTC, 0,511).

![Zi și oră](results/scenario_a/a2_zi_ora.png)

**Î3. Link vs text** (`q03`) — link-urile (imagini, video) au scorul median **59**, iar postările text **18**.
Postările text generează însă de **4×** mai multe comentarii per punct de scor (0,72 față de 0,17):
link-urile adună voturi, textul adună discuții.

![Tip postare](results/scenario_a/a3_tip_postare.png)

**Î4. Sursele de conținut** (`q04`) — imgur (34,2%), postările text (28,2%) și YouTube (8,3%) acoperă
70% din postările de top. Imaginile (imgur, minus.com, tumblr) și generatoarele de meme (quickmeme, qkme.me)
ajung peste media clasamentului. Postările text, YouTube, flickr și soundcloud rămân sub medie.

![Domenii](results/scenario_a/a4_domenii.png)

**Î5. Titlul** (`q05`) — titlurile formulate ca **întrebare** ajung în top 25% doar în **17,7%** din cazuri,
față de 25,6% la afirmații. De la ~10 cuvinte în sus, titlurile mai lungi se descurcă tot mai bine, în ambele categorii.

![Titlu](results/scenario_a/a5_titlu.png)

**Î6. Mărimea subreddit-ului** (`q06`) — corelația Spearman dintre numărul de abonați și scorul median
este **ρ = 0,72**. Subreddit-urile de dezbatere (`DebateAChristian`, `DebateReligion`) și de schimb
(`Pokemongiveaway`) au de sute de ori mai multe comentarii per punct decât cele de imagini (`lolcats`, `SpideyMeme`).

![Mărime vs popularitate](results/scenario_a/a6_subreddit_marime.png)
![Discuție vs conținut](results/scenario_a/a6_discutie_vs_continut.png)

**Î7. Sursele în timp** (`q07`) — imgur a crescut de la **2,1%** din postările de top în 2009 la **37,1%**
în 2013, devenind principala sursă de conținut a Reddit-ului.

![Surse în timp](results/scenario_a/a7_surse_in_timp.png)

### 7.2 Scenariul B — Predicția popularității cu Spark MLlib

_Responsabil: Bogdan Preda_ · Cod: [`o3_scenariu_b/popularity_model.py`](o3_scenariu_b/popularity_model.py) ·
Rezultate: `results/scenario_b/`

**Întrebarea:** folosind doar ce se știe în momentul publicării, putem estima dacă o postare va ajunge
în primele 25% din subreddit-ul ei?

**Eticheta:** `label = 1` dacă `score_rank_pct ≥ 0,75`. Folosim percentila în subreddit, nu scorul brut:
altfel modelul ar învăța doar că r/funny are scoruri mai mari decât r/keto. Clasa pozitivă are 24,4% din postări.

**Atributele** — doar informații disponibile la publicare. Am exclus `score`, `ups`, `downs` și
`num_comments`, care sunt cunoscute abia după ce postarea a fost votată (*data leakage*).

| Grup | Atribute | Transformare MLlib |
|---|---|---|
| Titlul | cuvintele din titlu | `RegexTokenizer` → `StopWordsRemover` → `CountVectorizer` (10.000 de cuvinte, minim 100 de apariții) → `IDF` |
| Sursa | `domain_group` (primele 30 de surse + „other”) | `StringIndexer` → `OneHotEncoder` |
| Momentul | ora (UTC), ziua săptămânii, luna, anul | ora și ziua: `OneHotEncoder` (efectul nu e liniar) |
| Forma | lungimea titlului (caractere și cuvinte), lungimea textului (log), text/link, NSFW, titlu-întrebare, titlu cu cifre | numerice / 0–1 |
| | toate grupurile, asamblate | `VectorAssembler` |

**Metodologia:**
* împărțire aleatoare 80/20: **1.812.375** de postări pentru antrenare, **453.722** pentru test;
* toate transformările (vocabularul, IDF, indexarea surselor) sunt învățate **doar pe setul de antrenare**, apoi aplicate pe test;
* ponderi pe clase (0,5/0,244 pentru pozitive, 0,5/0,756 pentru negative), ca modelul să nu ignore clasa minoritară;
* `regParam` pentru LR complet a fost ales pe o validare 90/10 din setul de antrenare: 0,001 (AUC 0,6478), față de 0,01 (0,6476) și 0,1 (0,6460);
* pipeline-ul final (atribute + model) este salvat în HDFS (`/data/reddit/models/popularity_lr`), deci poate fi reîncărcat cu `PipelineModel.load()` pentru postări noi.

**Rezultate pe setul de test** (`results/scenario_b/model_comparison.csv`):

| Model | AUC-ROC | AUC-PR | Acuratețe | Precizie | Recall | F1 |
|---|---:|---:|---:|---:|---:|---:|
| baseline: prezice mereu „nu” | 0,500 | 0,244 | **0,756** | 0 | 0 | 0 |
| LR metadate | 0,631 | 0,340 | 0,593 | 0,321 | 0,601 | 0,419 |
| LR titlu (TF-IDF) | 0,582 | 0,301 | 0,567 | 0,290 | 0,538 | 0,377 |
| **LR complet (metadate + titlu)** | **0,649** | **0,355** | 0,603 | 0,332 | 0,621 | **0,433** |
| Random Forest (metadate, 40 de arbori) | 0,635 | 0,344 | 0,593 | 0,323 | 0,610 | 0,422 |

_Rulările de la zero (`make reset && make all`) pot da valori diferite cu ±0,002: `randomSplit` depinde de
ordinea partițiilor din fișierele Parquet rescrise. Rularea repetată pe aceleași fișiere dă exact aceleași valori._

![Curbe ROC](results/scenario_b/roc_curves.png)

**Interpretare:**

* **Toate modelele bat baseline-ul, dar modest.** AUC = 0,649 înseamnă că, luând la întâmplare o postare din top 25% și una din afara lui, modelul o clasează mai sus pe cea din top în 65% din cazuri (50% = ghicit). Popularitatea depinde în mare parte de conținut (imaginea, gluma, știrea), pe care nu îl vedem: avem doar titlul și metadatele.
* **Acuratețea este înșelătoare:** baseline-ul are 75,6% acuratețe fără să găsească nicio postare de top (recall 0). Modelele au acuratețe mai mică, dar găsesc 62% din postările de top. De aceea comparăm după AUC și F1.
* **Titlul singur e slab (0,582), dar completează metadatele** (0,631 → 0,649): cele două surse de informație nu se suprapun.
* **Random Forest bate LR pe aceleași metadate** (0,635 față de 0,631), semn că există interacțiuni neliniare (de exemplu ora × ziua).

![Importanța atributelor](results/scenario_b/rf_feature_importance.png)

Pentru Random Forest contează cel mai mult **sursa** (0,34) și **anul** (0,22). Anul ajută pentru că
Reddit a crescut: într-un subreddit, postările mai noi au avut mai mulți votanți (vezi Î1 din scenariul A).
Urmează lungimea textului și tipul postării (text/link), care confirmă Î3.

![Cuvinte](results/scenario_b/top_words.png)

Coeficienții modelului LR pe titlu, înmulțiți cu IDF, arată efectul fiecărui cuvânt dintre cele mai frecvente 3.000:

* **scad șansele** cererile și întrebările: *recommendations, question(s), suggestions, opinions, review, request, help, anybody, noob*, plus *lf* („looking for”, din subreddit-urile de schimb). Confirmă Î5 din scenariul A. *1024x683* vine din titlurile de wallpaper care își anunță rezoluția;
* **cresc șansele** felicitările, anunțurile și referințele la Reddit (*congratulations, announcement, upvote*), formatele de meme (*scumbag, meanwhile, 4chan*), conținutul vizual (*gif, gifs, infographic, cosplay*) și subiectele fierbinți din vara lui 2013 (*snowden, nsa*).

**Predicțiile analizate în Hive** ([`o3_scenariu_b/queries/`](o3_scenariu_b/queries/)): Spark scrie
predicțiile pe setul de test în HDFS, iar tabelul extern `reddit.predictions` le face interogabile cu SQL.

Calibrarea (`b1`, `NTILE(10)` după probabilitatea prezisă):

| Decila | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| probabilitate prezisă (medie) | 0,23 | 0,32 | 0,38 | 0,42 | 0,46 | 0,50 | 0,55 | 0,59 | 0,64 | 0,71 |
| % efectiv în top 25% | 10,4 | 13,5 | 16,5 | 19,4 | 22,2 | 24,6 | 28,0 | 31,6 | 36,2 | 41,5 |

Ordinea este corectă: cele 10% postări considerate cele mai promițătoare ajung în top de **4×** mai des decât
cele mai puțin promițătoare (41,5% față de 10,4%). Probabilitățile absolute sunt însă supraestimate, efect
al ponderilor pe clase. Pentru probabilități reale ar fi nevoie de o recalibrare (de exemplu Platt scaling).

Pe ani (`b2`), recall-ul crește de la 3% (2009) la 72% (2013): modelul a învățat că postările recente
au șanse mai mari. Titlurile cu cea mai mare probabilitate (`b3`) sunt foarte lungi și repetitive
(„Bill, Bill, Bill…”, „UPVOTE FOR VISIBILITY”). Modelul exploatează lungimea titlului, iar exemplele
arată și limitele lui: mai multe dintre ele nu au ajuns de fapt în top.

> **Ce am învățat (memoria):** la prima rulare pe tot setul, executorii au avut `OutOfMemoryError` și au fost
> opriți de sistem (`exit code 137`). `dmesg` din mașina virtuală Docker a confirmat *OOM killer*-ul kernelului.
> Cauzele au fost trei:
> 1. Parquet-ul avea doar 12 fișiere, deci datele de antrenare au ajuns în ~6 partiții uriașe.
> 2. Un executor ocupa cu ~0,5 GB mai mult decât heap-ul (buffere directe Netty, memorie nativă).
> 3. Tot clusterul (7 containere) împarte 8 GB, iar HiveServer2 crește la ~1,2 GB după interogări.
>
> Soluțiile, din [`popularity_model.py`](o3_scenariu_b/popularity_model.py), [`spark_submit.sh`](scripts/spark_submit.sh)
> și [`docker-compose.yml`](docker-compose.yml): `repartition(32)` înainte de transformare, cache `DISK_ONLY`,
> executori de 1 GB cu `-XX:MaxDirectMemorySize=256m` și `MALLOC_ARENA_MAX=2`, și heap-uri mai mici pentru
> Hive și HDFS. Chiar și când un executor era oprit, job-ul se termina corect: Spark a recalculat
> partițiile pierdute din *lineage*, o demonstrație practică a toleranței la defecte.

## 8. Decizii de proiectare și limitări

| Decizie | Motivul | Alternativa / limitarea |
|---|---|---|
| Cluster local în Docker | gratuit, reproductibil cu o comandă, toate componentele vizibile | un cluster real (Dataproc, EMR) ar avea mașini separate; aici toate containerele împart același laptop |
| Imagini oficiale Apache | sursă de încredere, versiuni fixate | `apache/hadoop` e doar amd64 și rulează prin emulare pe Apple Silicon (mai lent la pornire) |
| `dfs.permissions.enabled=false` | Spark (user `spark`) și Hive (user `root`) scriu în aceleași directoare | în producție: permisiuni POSIX/ACL + Kerberos |
| Metastore Derby | fără bază de date suplimentară | Derby acceptă un singur proces; în producție, metastore pe PostgreSQL/MySQL |
| Hive pe Tez în mod local | nu e nevoie de YARN | interogările Hive rulează într-un singur container; Spark e cel distribuit |
| Spark citește Parquet direct, Hive prin tabele externe | componentele sunt decuplate, fără probleme de compatibilitate între versiunea de metastore din Spark și Hive 4 | Spark nu „vede” automat tabelele Hive |
| Partiționare pe an | analizele filtrează pe perioadă; evită fișierele mici | interogările pe un singur subreddit citesc tot anul |
| Set de date static (2013) | subiectul P4 | nu avem flux continuu; pentru date noi, ingestia ar putea folosi Kafka + Spark Structured Streaming |

**Limitarea principală a setului:** conține doar postările de top (cele mai bune 1.000 dintr-un subreddit).
Analiza descrie ce diferențiază vârful de restul vârfului, nu o postare oarecare de una populară.

## 9. Întrebări probabile la susținere

**HDFS**
* *Ce face NameNode-ul și ce face un DataNode?* NameNode ține doar metadatele: arborele de directoare și, pentru fiecare fișier, lista blocurilor și pe ce DataNode-uri sunt. DataNode-urile stochează blocurile și trimit periodic semnale (heartbeat) și rapoarte de blocuri.
* *Ce se întâmplă dacă pică `datanode2`?* Fiecare bloc are o copie și pe `datanode1`, deci citirile continuă. NameNode-ul marchează blocurile *under-replicated* și le-ar re-replica dacă ar exista un al treilea DataNode.
* *De ce e rău să ai multe fișiere mici?* Fiecare fișier și fiecare bloc ocupă memorie în NameNode (~150 de octeți per obiect), iar Spark creează un task per fișier. Am avut 2.499 de fișiere cu bloc mediu de 0,5 MB, compactate apoi în 12.

**Formate și Hive**
* *De ce Parquet și nu CSV / ORC / Avro?* Parquet e columnar (citire selectivă, compresie bună) și e formatul nativ al Spark. ORC ar fi fost la fel de bun pentru Hive. Avro e pe rânduri, potrivit pentru scriere și streaming, nu pentru analiză.
* *Ce înseamnă schema-on-read?* Hive nu verifică datele la încărcare. Schema din `CREATE TABLE` se aplică la citire peste fișierele existente, de aceea un tabel extern poate „apărea” instantaneu peste date scrise de Spark.
* *Tabel EXTERNAL vs managed?* La managed, Hive deține datele (`DROP` le șterge). La external, Hive deține doar schema.
* *Ce face `MSCK REPAIR TABLE`?* Scanează directorul tabelului și adaugă în metastore partițiile (`year=…`) care există în HDFS dar nu sunt înregistrate.

**Spark**
* *Ce rulează unde?* Driver-ul (planul, DAG-ul) e în `spark-master`. Executorii (câte 2 nuclee, 1 GB heap) rulează pe cei doi workeri. Interfața job-ului: http://localhost:4040.
* *Ce se întâmplă dacă un executor moare?* Driver-ul marchează task-urile ca eșuate și le repornește pe un executor nou. Partițiile din cache care s-au pierdut sunt recalculate din *lineage* (lanțul de transformări care le-a produs). Am văzut asta în practică (secțiunea 7.2).
* *Ce este o operație „wide”?* Una care necesită shuffle (redistribuirea datelor între executori). La noi: `repartition("year")`, `dropDuplicates`, fereastra `percent_rank` pe subreddit și `groupBy`.
* *De ce `persist()` în curățare?* Același DataFrame e folosit de două ori (raportul de calitate și scrierea). Fără cache, CSV-ul ar fi parsat de două ori.

**Machine learning**
* *De ce AUC și nu acuratețe?* Clasele sunt 25% / 75%: un model care spune mereu „nu” are 75% acuratețe și nu e util. AUC măsoară cât de bine ordonează modelul postările, independent de prag.
* *Ce e scurgerea de informație și cum ați evitat-o?* Folosirea unor atribute care nu ar fi cunoscute la momentul predicției. Am exclus `score`, `ups`, `downs`, `num_comments`, iar vocabularul TF-IDF și indexarea domeniilor sunt învățate doar pe setul de antrenare.
* *De ce ponderi pe clase?* Fără ele, modelul optimizează pentru clasa majoritară și aproape nu prezice „top 25%”. Ponderile fac ca ambele clase să conteze egal în funcția de cost.

## 10. Structura proiectului

```
proiect_reddit/
├── README.md                      acest document
├── Makefile                       comenzile pentru fiecare etapă (make help)
├── docker-compose.yml             clusterul: HDFS (1 NN + 2 DN), Hive, Spark (1 master + 2 workeri)
├── docker/
│   ├── hadoop.env                 configurația HDFS (replicare 2, căi, permisiuni)
│   └── spark/                     imaginea Spark + numpy/pandas/matplotlib, log4j2
├── lib/
│   ├── common.py                  căile HDFS și sesiunea Spark, comune tuturor job-urilor
│   └── plot_style.py              stilul comun al graficelor
├── scripts/
│   ├── spark_submit.sh            trimite un job către clusterul Spark
│   ├── run_hive_queries.sh        rulează un director de .sql prin beeline și salvează CSV
│   └── wait_for_cluster.sh        așteaptă ca HDFS, Spark și Hive să fie gata
├── o1_colectare/
│   ├── download_dataset.py        achiziția (GitHub → data/raw)
│   ├── load_to_hdfs.sh            data/raw → HDFS raw
│   └── curate_posts.py            Spark: HDFS raw → HDFS curated (Parquet)
├── o2_stocare/
│   ├── hive_tables.sql            tabelele Hive externe
│   └── storage_benchmark.py       măsurători CSV vs Parquet
├── o3_scenariu_a/
│   ├── queries/q01…q07.sql        analiza exploratorie în HiveQL
│   └── plots.py                   grafice + key_findings.json
├── o3_scenariu_b/
│   ├── popularity_model.py        Spark MLlib: atribute, 4 modele, evaluare, salvare
│   ├── hive_predictions.sql       tabelul Hive peste predicții
│   └── queries/b1…b3.sql          analiza predicțiilor în HiveQL
├── results/                       toate rezultatele (JSON, CSV, PNG), generate de pipeline
└── data/                          datele descărcate (ignorate de git; make download le reface)
```

## 11. Bibliografie

1. C. Dary, *Reddit Top 2.5 Million*, 2013. https://github.com/umbrae/reddit-top-2.5-million
2. K. Shvachko, H. Kuang, S. Radia, R. Chansler, „The Hadoop Distributed File System”, *IEEE 26th Symposium on Mass Storage Systems and Technologies (MSST)*, 2010.
3. A. Thusoo et al., „Hive – A Warehousing Solution Over a Map-Reduce Framework”, *Proceedings of the VLDB Endowment*, 2(2), 2009.
4. B. Saha et al., „Apache Tez: A Unifying Framework for Modeling and Building Data Processing Applications”, *ACM SIGMOD*, 2015.
5. M. Zaharia et al., „Apache Spark: A Unified Engine for Big Data Processing”, *Communications of the ACM*, 59(11), 2016.
6. X. Meng et al., „MLlib: Machine Learning in Apache Spark”, *Journal of Machine Learning Research*, 17(34), 2016.
7. S. Melnik et al., „Dremel: Interactive Analysis of Web-Scale Datasets”, *Proceedings of the VLDB Endowment*, 3(1), 2010 (modelul de stocare columnară pe care se bazează Parquet).
8. T. Fawcett, „An introduction to ROC analysis”, *Pattern Recognition Letters*, 27(8), 2006.
9. Documentație: [Apache Hadoop](https://hadoop.apache.org/docs/r3.4.1/), [Apache Hive](https://hive.apache.org/docs/latest/), [Apache Spark 3.5](https://spark.apache.org/docs/3.5.6/), [Apache Parquet](https://parquet.apache.org/docs/), imaginile Docker oficiale [apache/hadoop](https://hub.docker.com/r/apache/hadoop), [apache/hive](https://hub.docker.com/r/apache/hive), [apache/spark](https://hub.docker.com/r/apache/spark).

# Brique 4 — Data Lake (HDFS) et traitements batch (Spark)

Cette brique garde tout l'historique dans HDFS, le nettoie, calcule les alertes et les indicateurs, puis publie les résultats dans PostgreSQL pour Power BI.

## Organisation des données dans HDFS

| Zone | Chemin HDFS | Contenu |
|---|---|---|
| Bronze | `/data/bronze` | CSV bruts du kit, tels quels |
| Silver | `/data/silver` | données nettoyées, en Parquet partitionné par mois |
| Gold | `/data/gold` | alertes et indicateurs, en Parquet (copie dans PostgreSQL, tables `gold_*`) |

Interface web HDFS : http://localhost:9870 (Utilities > Browse the file system).

## Scripts

| Script | Rôle |
|---|---|
| `bronze_to_silver.py` | Nettoyage : numéros de lot corrigés (`LOT-000000`, sinon `INCONNU`), dates converties, doublons supprimés, client pseudonymisé (SHA-256 salé), dates incohérentes signalées, rapports fournisseurs ≥ 1 000 ppm marqués anormaux. |
| `silver_to_gold.py` | Règle d'alerte par lot sur 7 jours glissants (CRITIQUE : réclamation + non-conformité + défaut fournisseur anormal ; SURVEILLANCE : 2 réclamations + 1 non-conformité de gravité 3), indicateurs, écriture dans HDFS et PostgreSQL. |
| `compaction_small_files.py` | Test 9 : regroupe des centaines de petits fichiers en Parquet compressé et mesure le gain. |
| `skew_aqe.py` | Test 10 : 80 % des données sur un pays, calcul avec et sans optimisation adaptative (AQE). |
| `duel_batch_vs_stream.py` | Test 8 : comparaison des alertes Spark (batch) et Flink (temps réel) — en cours, avec la brique Flink. |

## Lancement

Prérequis : services démarrés.

```bash
docker compose up -d namenode datanode spark-master spark-worker postgres-serving
```

1. Charger les données brutes (une seule fois) :

```bash
docker exec gt-hdfs-namenode hdfs dfs -mkdir -p /data/bronze
docker exec gt-hdfs-namenode hdfs dfs -put /dataset/groupe5_qualite/historique /dataset/groupe5_qualite/reference /data/bronze/
docker exec gt-hdfs-namenode hdfs dfs -chmod -R 777 /data
```

2. Nettoyer (Bronze → Silver) :

```bash
docker exec gt-spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/bronze_to_silver.py
```

3. Calculer les alertes et publier (Silver → Gold + PostgreSQL) :

```bash
docker exec gt-spark-master spark-submit --master spark://spark-master:7077 --packages org.postgresql:postgresql:42.7.3 --conf spark.jars.ivy=/tmp/.ivy /opt/spark-apps/silver_to_gold.py
```

Tests :

```bash
python 06_Tests_Robustesse/scripts_tests/test09_petits_fichiers.py
python 06_Tests_Robustesse/scripts_tests/test10_spark_a_la_diete.py
```

## Résultats obtenus

- Bronze → Silver : 6 005 réclamations, 1 501 non-conformités, 401 rapports fournisseurs, sans perte. 361 réclamations sans lot retrouvable, 2 641 réclamations datées avant la production de leur lot, 1 rapport anormal (S021, 4 200 ppm).
- Gold : 9 alertes sur le semestre, dont LOT-001234 en CRITIQUE le 03/04 à 07:00 (livré en BR, ES, FR, PL) et LOT-000379 (même fournisseur S021).
- Test 9 : 1 201 fichiers → 1 fichier, requête 30 fois plus rapide.
- Test 10 : AQE découpe la partition déséquilibrée, calcul 1,4 fois plus rapide.

## Remarques

- Le dossier `04_DataLake_Spark` est monté dans le conteneur Spark sous `/opt/spark-apps` : tout programme Spark doit s'y trouver.
- La fenêtre de 7 jours est la plus courte qui détecte l'incident réel (entre le rapport fournisseur du 28/03 et la non-conformité du 03/04) ; elle se change avec `--jours`.

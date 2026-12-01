# GlobalTech Industries — Plateforme Data Temps Réel & Traçabilité Qualité (Groupe 5)

![Status](https://img.shields.io/badge/Status-Production_Ready-success)
![Python](https://img.shields.io/badge/Python-3.11-blue)
![Kafka](https://img.shields.io/badge/Apache_Kafka-7.6.0-orange)
![Flink](https://img.shields.io/badge/Apache_Flink-1.18.1-purple)
![Spark](https://img.shields.io/badge/Apache_Spark-3.5.1-green)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-teal)
![PowerBI](https://img.shields.io/badge/Power_BI-DirectQuery-yellow)

Plateforme d'ingestion distribuée, de corrélation temps réel et d'analyse décisionnelle conçue par **OneData Consulting** pour la direction **Qualité et Réclamations** de **GlobalTech Industries**. Ce système détecte en quelques secondes la convergence de signaux faibles sur un même lot de fabrication (`Batch_ID`) afin de bloquer toute expédition défectueuse avant sa diffusion internationale.

---

## Table des matières
1. [Vision Métier & Problématique](#1-vision-métier--problématique)
2. [Organisation de l'Équipe & Matrice RACI](#2-organisation-de-léquipe--matrice-raci)
3. [Architecture Technique & Cartographie des Services](#3-architecture-technique--cartographie-des-services)
4. [Arborescence du Dépôt Git](#4-arborescence-du-dépôt-git)
5. [Inventaire des Données Sources (`08_Dataset/`)](#5-inventaire-des-données-sources-08_dataset)
6. [Guide de Démarrage Rapide (Installation Locale)](#6-guide-de-démarrage-rapide-installation-locale)
7. [Commandes de Base & Exploitation Quotidienne](#7-commandes-de-base--exploitation-quotidienne)
8. [Référentiel des Tests de Robustesse (< 2 min)](#8-référentiel-des-tests-de-robustesse--2-min)
9. [Gouvernance, Conformité RGPD & FinOps](#9-gouvernance-conformité-rgpd--finops)
10. [Workflow Git, Conventions & Jalons](#10-workflow-git-conventions--jalons)
11. [Dépannage & Résolution des Problèmes Fréquents](#11-dépannage--résolution-des-problèmes-fréquents)

---

## 1. Vision Métier & Problématique

* **Incident critique de référence :** Un lot défectueux a récemment été expédié dans **4 pays**. Alors que 3 réclamations clients avaient émis les premiers signaux d'alerte, il a fallu **11 jours** aux équipes pour établir le lien entre ces réclamations, le lot de fabrication et le fournisseur responsable.
* **Objectif opérationnel :** Réduire ce délai de détection de **11 jours à moins de 10 secondes** en corrélant en continu trois flux hétérogènes par clé métier (`Batch_ID`) :
  1. Les **réclamations clients** multilingues (7 pays : FR, ES, DE, CN, CL, BR, PL), analysées par scoring NLP.
  2. Les **non-conformités internes** détectées sur les lignes d'assemblage en usine.
  3. Les **défauts fournisseurs** remontés lors du contrôle qualité à réception des composants.
* **Arbitrage FinOps & Validation Humaine (*Human-in-the-Loop*) :** Calibrer les seuils d'alerte pour équilibrer deux risques financiers majeurs :
  * **Faux positif :** Bloquer ou rappeler inutilement un lot sain (coût logistique et arrêt de chaîne).
  * **Faux négatif :** Laisser circuler un lot défectueux à l'international (coût de rappel massif, pénalités réglementaires et perte d'image de marque).

---

## 2. Organisation de l'Équipe & Matrice RACI

Chaque membre est propriétaire technique et fonctionnel d'une brique complète, tout en maîtrisant l'architecture globale pour assurer la continuité de service et répondre aux questions croisées.

### Répartition des Rôles & Livrables par Brique

| # | Rôle | Brique & Stack | Périmètre technique & Livrables clés | Dossier(s) propriétaire(s) |
| :--- | :--- | :--- | :--- | :--- |
| **1** | **Chef de projet & Business Case** | Kanban, FinOps, Stratégie | Cadrage métier, vulgarisation sans jargon pour la direction, chiffrage FinOps (`grille_tarifaire_fictive.csv`), modèle ROI (faux positifs vs faux négatifs), décision Go/No-Go, consolidation des gains d'optimisation et suivi Kanban. | `01_Cadrage_FinOps/`<br>`07_Soutenance/` |
| **2** | **Ingénieur Ingestion** | **Apache Kafka**, Schema Registry | Déploiement du cluster Kafka (3 brokers), création des topics partitionnés par `Batch_ID`, gouvernance des schémas Avro (`BACKWARD`), configuration de la *Dead Letter Queue* (`quality.dlq`) et simulateur `producer.py`. | `02_Ingestion_Kafka/` |
| **3** | **Ingénieur Streaming & Tests** | **Apache Flink** (PyFlink) | Corrélation temps réel multi-flux (`Stream-Stream Join`), fenêtres temporelles, gestion des retardataires (*Watermarks*), classification NLP multilingue, checkpoints RocksDB **et pilotage intégral des 12 scénarios de tests de robustesse**. | `03_Streaming_Flink/`<br>`06_Tests_Robustesse/` |
| **4** | **Ingénieur Data Lake & Batch** | **Hadoop HDFS**, **Apache Spark** | Ingestion Zone Bronze, nettoyage et pseudonymisation RGPD en Parquet (Silver), agrégations Gold, compaction des petits fichiers (`make_small_files.py`), résolution du *Data Skew* (AQE) et exécution du **Duel Batch vs Stream**. | `04_DataLake_Spark/` |
| **5** | **BI & Qualité** | **Power BI**, **PostgreSQL** | Modèle sémantique en étoile, Tour de Contrôle temps réel et analytique, sécurité RBAC/RLS par pays, contrôles d'intégrité de bout en bout (`check_coherence.py`) et audit de qualité des données. | `05_BI_Qualite/` |

### Matrice RACI (`R` = Réalise, `A` = Approuve, `C` = Consulté, `I` = Informé)

| Activité / Livrable | Chef de projet (1) | Ing. Ingestion (2) | Ing. Streaming (3) | Ing. Data Lake (4) | BI & Qualité (5) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Cadrage métier, FinOps & ROI | **A / R** | C | C | C | C |
| Ingestion Kafka, Topics & Avro | I | **A / R** | C | C | I |
| Corrélation Flink, NLP & Checkpoints | I | C | **A / R** | C | C |
| Data Lake HDFS, Parquet & Jobs Spark | I | C | C | **A / R** | C |
| Dashboard Power BI, RLS & Audit Qualité | C | I | C | C | **A / R** |
| Exécution & preuves des 12 Tests | A | C (Tests 1,4,5) | **R (Pilote 1-12)** | C (Tests 8,9,10) | C (Tests 6,12) |

---

## 3. Architecture Technique & Cartographie des Services

La plateforme implémente une **architecture hybride (Speed Layer + Batch Layer)** : Kafka collecte les flux et alimente simultanément le moteur temps réel (Flink) et le Data Lake (HDFS/Spark), convergeant vers PostgreSQL pour la restitution en direct sous Power BI.

```mermaid
flowchart LR
    S["Sources CSV (08_Dataset)<br/>7 Pays : FR, ES, DE, CN, CL, BR, PL"] --> K["Apache Kafka (3 Brokers)<br/>Topics par flux + Schema Registry + DLQ"]
    K --> F["Apache Flink (PyFlink)<br/>Jointure Stream-Stream (Batch_ID) + NLP + RocksDB"]
    K --> H["Hadoop HDFS (Data Lake)<br/>Zone Bronze (Brut)"]
    H --> SP["Apache Spark<br/>Silver (Parquet/RGPD) + Gold + Duel Batch/Stream"]
    F -->|Alertes Temps Réel| PG["PostgreSQL Serving<br/>(quality_serving)"]
    SP -->|KPI Consolidés| PG
    PG -->|DirectQuery| PBI["Power BI Desktop<br/>Tour de Contrôle & RBAC"]

```

### Cartographie des 13 Conteneurs Docker & Ports Locaux

| Service | Conteneur Docker | Rôle technique | Interface / Port local | Identifiants / Accès |
| --- | --- | --- | --- | --- |
| **Zookeeper** | `gt-zookeeper` | Coordination et élection des contrôleurs Kafka | `localhost:2181` | Interne |
| **Cluster Kafka** | `gt-kafka-1`, `2`, `3` | Bus d'événements distribué (réplication x3, `min.insync.replicas=2`) | `localhost:9092-9094` | Accès libre |
| **Kafka UI** | `gt-kafka-ui` | Supervision visuelle des brokers, partitions, lag et DLQ | `http://localhost:8080` | Interface Web |
| **Schema Registry** | `gt-schema-registry` | Registre centralisé des contrats de données Avro (`BACKWARD`) | `http://localhost:8081` | API REST |
| **Apache Flink** | `gt-flink-jobmanager`<br>`gt-flink-taskmanager` | Traitement streaming, watermarks, NLP et checkpoints RocksDB | `http://localhost:8082` | Interface Web |
| **Hadoop HDFS** | `gt-hdfs-namenode`<br>`gt-hdfs-datanode` | Système de fichiers distribué (`/data/bronze`, `/silver`, `/gold`) | `http://localhost:9870`<br>`hdfs://localhost:9000` | Interface Web |
| **Apache Spark** | `gt-spark-master`<br>`gt-spark-worker` | Traitement batch Parquet, compaction, skew et Duel Batch/Stream | `http://localhost:8083`<br>Worker : `:8084` | Interface Web |
| **PostgreSQL** | `gt-postgres-bi` | Couche de service (*Serving Layer*) pour Power BI | `localhost:5432` | DB : `quality_serving`<br>User : `globaltech_bi`<br>Pass : `globaltech_password` |

---

## 4. Arborescence du Dépôt Git

```text
globaltech-quality-realtime/
│
├── 01_Cadrage_FinOps/              # BRIQUE 1 : Chef de projet & Business Case
│   ├── pitch_metier_sans_jargon.md # Vulgarisation exécutive pour la direction
│   ├── grille_tarifaire_fictive.csv  # Coûts unitaires cloud/licence de référence
│   ├── modele_finops_roi.xlsx      # Calcul coûts mensuels & arbitrage Faux Positifs/Négatifs
│   └── benchmark_optimisation.xlsx # Mesures Avant/Après (Baseline vs Optimized + échec documenté)
│
├── 02_Ingestion_Kafka/             # BRIQUE 2 : Ingénieur Ingestion (Kafka)
│   ├── topics_init.sh              # Script de création des topics et politiques de rétention
│   ├── producer.py                 # Simulateur d'ingestion temps réel multi-pays
│   └── schemas_avro/               # Contrats de données versionnés (.avsc)
│
├── 03_Streaming_Flink/             # BRIQUE 3 : Ingénieur Streaming (Flink)
│   ├── Dockerfile                  # Image Flink 1.18.1 surchargée avec Python 3 & connecteurs JAR
│   ├── batch_correlation_job.py    # Job PyFlink principal (Stream-Stream Join + routage DLQ)
│   └── multilingual_scorer.py      # Module de scoring NLP multilingue des réclamations
│
├── 04_DataLake_Spark/              # BRIQUE 4 : Ingénieur Data Lake & Batch (HDFS / Spark)
│   ├── bronze_to_silver.py         # Nettoyage, dédoublonnage, pseudonymisation RGPD & Parquet
│   ├── silver_to_gold.py           # Agrégations KPI qualité par lot, usine, pays et fournisseur
│   ├── compaction_small_files.py   # Fusion des micro-fichiers HDFS (Test 09)
│   └── duel_batch_vs_stream.py     # Réconciliation périodique Batch vs Stream
│
├── 05_BI_Qualite/                  # BRIQUE 5 : BI & Qualité (Power BI)
│   ├── GlobalTech_Qualite_TR.pbix  # Rapport Power BI (Tour de Contrôle + Analytique)
│   ├── check_coherence.py          # Script automatisé de contrôle d'intégrité de bout en bout
│   └── security_rls_rules.md       # Documentation des rôles RBAC et filtres RLS par pays
│
├── 06_Tests_Robustesse/            # BRIQUE 3 (Pilote) : Suite des 12 tests de robustesse
│   ├── make_small_files.py         # Générateur de fragmentation HDFS (Test 09)
│   ├── scripts_tests/              # Scripts autonomes exécutables en < 2 minutes
│   │   ├── 00_utils_kafka_injecteur.py
│   │   ├── test01_panne_broker.py
│   │   ├── test02_retardataires.py
│   │   ├── test03_black_friday_x10.py
│   │   ├── test04_message_empoisonne.py
│   │   ├── test05_evolution_schema.py
│   │   ├── test06_retour_dans_le_passe.py
│   │   ├── test07_crash_flink.py
│   │   ├── test08_duel_batch_stream.py
│   │   ├── test09_petits_fichiers.py
│   │   ├── test10_spark_a_la_diete.py
│   │   ├── test11_contrat_donnees.py
│   │   └── test12_red_team.py
│   └── Fiches_Tests_01_a_12.md     # Cahier de recettes rempli avec preuves et explications métier
│
├── 07_Soutenance/                  # BRIQUE 1 (Coordination) : Livrables finaux client
│   ├── Presentation_Client.pptx    # Support de soutenance (25 min)
│   └── Architecture_Finale.png     # Schéma d'architecture haute définition
│
├── 08_Dataset/                     # Données sources partagées (Groupe 5 Qualité)
│   └── groupe5_qualite/
│       ├── historique/             # complaints_2026H1.csv, nonconformities_2026H1.csv, supplier_defects_2026H1.csv
│       └── reference/              # lots.csv, lot_shipments.csv, suppliers.csv
│
├── .gitignore                      # Exclusion des artefacts lourds (.venv, .parquet, checkpoints)
├── docker-compose.yml              # Orchestration complète des 13 conteneurs
├── requirements.txt                # Dépendances Python 3.11 figées
└── README.md                       # Documentation principale du projet

```

---

## 5. Inventaire des Données Sources (`08_Dataset/`)

Les fichiers CSV du périmètre **Groupe 5 — Qualité & Réclamations** sont versionnés dans `08_Dataset/` et montés automatiquement dans les conteneurs Flink, Hadoop et Spark sous `/dataset/groupe5_qualite/` :

| Dossier | Fichier | Volume | Description & Clés de jointure |
| --- | --- | --- | --- |
| `historique/` | `complaints_2026H1.csv` | ~433 Ko | Réclamations clients multilingues (`event_id`, `batch_id`, `country`, `comment`, `timestamp`). |
| `historique/` | `nonconformities_2026H1.csv` | ~69 Ko | Non-conformités détectées en usine lors des contrôles qualité (`nc_id`, `batch_id`, `plant_id`, `severity`). |
| `historique/` | `supplier_defects_2026H1.csv` | ~38 Ko | Défauts signalés sur les lots de matières premières (`defect_id`, `batch_id`, `supplier_id`). |
| `reference/` | `lots.csv` | ~99 Ko | Référentiel maître des lots produits (`batch_id`, `product_code`, `production_date`, `plant_id`). |
| `reference/` | `lot_shipments.csv` | ~22 Ko | Expéditions par lot et pays destinataire (permet d'identifier immédiatement les pays à bloquer). |
| `reference/` | `suppliers.csv` | ~2 Ko | Référentiel des fournisseurs (`supplier_id`, `supplier_name`, `country`, `risk_tier`). |

---

## 6. Guide de Démarrage Rapide (Installation Locale)

### Prérequis Système

* **OS :** Windows 10/11 (avec WSL2 activé) ou Linux / macOS.
* **Docker Desktop :** Actif avec au moins **8 Go de RAM** et **4 vCPU** alloués (*Settings > Resources*).
* **Python 3.11 :** Obligatoire pour garantir la disponibilité des binaires précompilés (`apache-flink==1.18.1` et `pyspark==3.5.1`).
* **uv :** Gestionnaire Python utilisé pour créer l'environnement et installer les dépendances.
* **OpenJDK 11 :** Installé et référencé dans la variable d'environnement `JAVA_HOME`.

### Étape 1 : Cloner le dépôt et installer l'environnement Python 3.11

Sur **Windows (PowerShell)** :

```powershell
git clone <URL_DU_DEPOT_GITHUB>
cd globaltech-quality-realtime

# Création et activation de l'environnement virtuel Python 3.11 avec uv
uv venv --python 3.11 .venv
.\.venv\Scripts\Activate.ps1

# Installation des dépendances déclarées et de leurs dépendances
uv pip install -r requirements.txt

```

Sur **Linux / macOS (Bash)** :

```bash
git clone <URL_DU_DEPOT_GITHUB>
cd globaltech-quality-realtime

uv venv --python 3.11 .venv
source .venv/bin/activate

uv pip install -r requirements.txt

```

Si un environnement `.venv` existe déjà, le recréer avec `uv venv --clear --python 3.11 .venv`.

### Étape 2 : Construire et démarrer l'infrastructure Docker

```powershell
# 1. Construire l'image Flink embarquant Python 3 et les connecteurs JAR (Kafka + JDBC PostgreSQL)
docker compose build flink-jobmanager flink-taskmanager

# 2. Démarrer l'ensemble des 13 conteneurs en arrière-plan
docker compose up -d

```

### Étape 3 : Créer les topics Kafka du Groupe 5

```powershell
docker exec -it gt-kafka-1 kafka-topics --create --if-not-exists --topic quality.customer-claims --bootstrap-server localhost:9092 --partitions 6 --replication-factor 3
docker exec -it gt-kafka-1 kafka-topics --create --if-not-exists --topic quality.factory-nc --bootstrap-server localhost:9092 --partitions 6 --replication-factor 3
docker exec -it gt-kafka-1 kafka-topics --create --if-not-exists --topic quality.supplier-defects --bootstrap-server localhost:9092 --partitions 6 --replication-factor 3
docker exec -it gt-kafka-1 kafka-topics --create --if-not-exists --topic quality.dlq --bootstrap-server localhost:9092 --partitions 3 --replication-factor 3

```

---

## 7. Commandes de Base & Exploitation Quotidienne

### Contrôle de santé de la plateforme (Health Check)

```powershell
# Vérifier l'état des 13 conteneurs
docker compose ps

# Vérifier l'environnement Python local et Java
java -version
python -c "import confluent_kafka, pyflink, pyspark, pandas, pyarrow; print('ENVIRONNEMENT LOCAL OK')"

# Vérifier PyFlink, les connecteurs JAR et le montage du dataset dans les conteneurs
docker exec -it gt-flink-jobmanager python -c "import pyflink, confluent_kafka, psycopg2; print('CONTENEUR FLINK OK')"
docker exec -it gt-spark-master ls /dataset/groupe5_qualite
docker exec -it gt-postgres-bi pg_isready -U globaltech_bi -d quality_serving

```

### Pilotage des flux et des jobs

```powershell
# Lister les topics Kafka existants
docker exec -it gt-kafka-1 kafka-topics --list --bootstrap-server localhost:9092

# Lire les 5 derniers messages d'un topic (ex. quality.dlq ou quality.customer-claims)
docker exec -it gt-kafka-1 kafka-console-consumer --topic quality.customer-claims --bootstrap-server localhost:9092 --from-beginning --max-messages 5

# Soumettre le job PyFlink de corrélation en continu
docker exec -it gt-flink-jobmanager flink run -py /opt/flink/usrlib/batch_correlation_job.py

# Exécuter un job Spark Batch (Bronze -> Silver -> Gold) dans le conteneur
docker exec -it gt-spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/bronze_to_silver.py

# Arrêter proprement toute la stack (tout en conservant les volumes de données)
docker compose stop

# Arrêter et supprimer les conteneurs (ajouter -v pour purger les volumes)
docker compose down

```

---

## 8. Référentiel des Tests de Robustesse (< 2 min)

Tous les scénarios sont pilotés par l'**Ingénieur Streaming (Brique 3)** dans `06_Tests_Robustesse/` et documentés dans `06_Tests_Robustesse/Fiches_Tests_01_a_12.md`.

| # | Scénario | Commande d'exécution rapide | Critère de succès & Preuve |
| --- | --- | --- | --- |
| **01** | **Panne du broker** | `python 06_Tests_Robustesse/scripts_tests/test01_panne_broker.py` | 0 perte, 0 doublon après arrêt/relance de `gt-kafka-2` (réplication ISR). |
| **02** | **Les retardataires** | `python 06_Tests_Robustesse/scripts_tests/test02_retardataires.py` | Événements Chili (`T - 2h`) rattachés à la bonne fenêtre via Watermarks Flink. |
| **03** | **Black Friday x10** | `python 06_Tests_Robustesse/scripts_tests/test03_black_friday_x10.py` | Absorption d'un pic x10 pendant 5 min ; lag consommateur redescendu à 0. |
| **04** | **Message empoisonné** | `python 06_Tests_Robustesse/scripts_tests/test04_message_empoisonne.py` | Pipeline toujours actif ; JSON corrompus isolés dans `quality.dlq`. |
| **05** | **Évolution de schéma** | `python 06_Tests_Robustesse/scripts_tests/test05_evolution_schema.py` | Coexistence de l'ancien et du nouveau schéma (`BACKWARD`) sans interruption. |
| **06** | **Retour dans le passé** | `python 06_Tests_Robustesse/scripts_tests/test06_retour_dans_le_passe.py` | Replay historique corrigeant un écart simulé de 12 % dans PostgreSQL/Power BI. |
| **07** | **Le crash qui n'efface rien** | `python 06_Tests_Robustesse/scripts_tests/test07_crash_flink.py` | Redémarrage brutal du `TaskManager` ; reprise exacte via checkpoint RocksDB. |
| **08** | **Duel Batch vs Stream** *(Prioritaire)* | `python 06_Tests_Robustesse/scripts_tests/test08_duel_batch_stream.py` | Tableau comparatif Spark Batch vs Flink Stream (latence, coût, 0 % d'écart). |
| **09** | **Petits fichiers** | `python 06_Tests_Robustesse/scripts_tests/test09_petits_fichiers.py` | Gain de temps de lecture mesuré avant/après compaction Parquet sur HDFS. |
| **10** | **Spark à la diète** | `python 06_Tests_Robustesse/scripts_tests/test10_spark_a_la_diete.py` | Réduction du temps et du shuffle sur 80 % de données sur 1 pays (AQE). |
| **11** | **Contrat de données** *(Bonus)* | `python 06_Tests_Robustesse/scripts_tests/test11_contrat_donnees.py` | Consommation valide d'un topic publié par une équipe partenaire. |
| **12** | **Red Team** *(Probable)* | `python 06_Tests_Robustesse/scripts_tests/test12_red_team.py` | Rejet des données aberrantes/malveillantes avant affichage dans Power BI. |

---

## 9. Gouvernance, Conformité RGPD & FinOps

* **Conformité RGPD (*Privacy by Design*) :**
  * Pseudonymisation par hachage SHA-256 salé des identifiants clients et opérateurs lors du passage de la zone *Bronze* à la zone *Silver* (`bronze_to_silver.py`).
  * Politique de rétention différenciée : **7 jours** sur les topics Kafka actifs, **3 ans** en archivage Parquet compressé (Snappy) sur le Data Lake.

* **Contrôle d'accès (RBAC & RLS Power BI) :**
  * Cloisonnement des données par pays (`security_rls_rules.md`) : un responsable qualité local ne visualise que les lots et réclamations de son périmètre géographique ; seule la direction Qualité Groupe dispose de la vue globale multi-pays.

* **Traçabilité des décisions (*Human-in-the-Loop*) :**
  * Les scores NLP générés automatiquement sur les textes libres sont accompagnés d'un indice de confiance et journalisés avec la validation humaine de l'ingénieur qualité avant tout blocage définitif de lot.

---

## 10. Workflow Git, Conventions & Jalons

### Stratégie de branches

* `main` : Branche protégée contenant uniquement les versions validées et taguées.
* `develop` : Branche d'intégration continue de l'équipe.
* **Branches par brique :**
  * `feat/brique1-finops`
  * `feat/brique2-kafka`
  * `feat/brique3-flink-tests`
  * `feat/brique4-spark`
  * `feat/brique5-powerbi`



### Tags obligatoires (Benchmark Avant / Après)

1. **`v1.0-baseline` (Temps 5 — Gel de référence) :** Pipeline fonctionnel de bout en bout avec les paramètres par défaut, accompagné des relevés initiaux (débit, latence p99, CPU/RAM, stockage Go et coût mensuel).
2. **`v2.0-optimized` (Temps 6 — Optimisation mesurée) :** Version intégrant au minimum **3 optimisations testées unitairement** (un paramètre à la fois) consignées dans `01_Cadrage_FinOps/benchmark_optimisation.xlsx`, incluant obligatoirement **au moins une optimisation tentée puis abandonnée** et justifiée.

---

## 11. Dépannage & Résolution des Problèmes Fréquents

| Symptôme / Erreur | Cause probable | Solution immédiate |
| --- | --- | --- |
| `ModuleNotFoundError: No module named 'pkg_resources'` lors du `pip install` | Utilisation de Python 3.12+ ou 3.14 au lieu de Python 3.11. | Supprimer `.venv`, recréer avec `py -3.11 -m venv .venv` et réinstaller `requirements.txt`. |
| Un conteneur Kafka ou Flink s'arrête (`Exit 137`) | Mémoire insuffisante allouée à Docker Desktop. | Augmenter la RAM de Docker Desktop à **8 Go minimum** dans *Settings > Resources*. |
| `Broker may not be available` au lancement des scripts Python | Les brokers Kafka sont encore en cours d'initialisation (~15 secondes après `up -d`). | Attendre 15 secondes et vérifier l'état des 3 brokers sur `http://localhost:8080`. |
| Erreur `HADOOP_HOME` ou `winutils.exe` avec PySpark sous Windows | Binaires Hadoop natifs manquants sur Windows lors de l'écriture Parquet locale. | Exécuter les jobs Spark dans le conteneur (`docker exec -it gt-spark-master spark-submit ...`) ou placer `winutils.exe` dans `C:\hadoop\bin`. |
| Le fichier `Dockerfile` apparaît rouge dans VS Code | Fichier nouvellement créé non suivi par Git ou extension Docker en attente de sauvegarde. | Exécuter `git add 03_Streaming_Flink/Dockerfile` et vérifier qu'il commence par `FROM flink:1.18.1-scala_2.12-java11`. |
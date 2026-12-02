# Cahier de Tests de Robustesse — GlobalTech Industries (Groupe 5 : Qualité)

## 1. Mode de fonctionnement de l'architecture de test

L'environnement de test repose sur une architecture modulaire conçue pour déclencher n'importe lequel des scénarios en **moins de 2 minutes** lors de la démonstration client, tout en garantissant des preuves chiffrées avant/après :

1. **Module d'injection centralisé (`00_utils_kafka_injecteur.py`) :** Établit la connexion sécurisée (`acks=all`) au cluster Kafka à 3 brokers (`localhost:9092-9094`), formate les événements Qualité (`Batch_ID`, pays, gravité, texte multilingue) et interroge les offsets avant et après chaque test.
2. **Scripts autonomes par scénario (`test01_*.py` à `test12_*.py`) :** Chaque fichier pilote de manière isolée un cas d'incident (panne d'un conteneur Docker, dérive temporelle de 2 heures, pic de charge x10, messages corrompus ou duel Batch vs Stream) sans nécessiter de reconfiguration manuelle.
3. **Observabilité & Preuves en direct :**
   * **Kafka UI (`http://localhost:8080`) :** Contrôle des partitions, du lag consommateur et des messages isolés dans la *Dead Letter Queue* (`quality.dlq`).
   * **Flink Dashboard (`http://localhost:8082`) :** Vérification des fenêtres temporelles, des watermarks, du backpressure et de la reprise sur checkpoint RocksDB.
   * **Hadoop HDFS (`http://localhost:9870`) & Spark UI (`http://localhost:8083`) :** Mesure du nombre de fichiers Parquet et des temps d'exécution batch.
   * **Power BI (`GlobalTech_Qualite_TR.pbix`) :** Validation visuelle que les alertes légitimes remontent en direct et que les données polluées sont bloquées.

---

## 2. Fiches de tests détaillées (Modèle officiel 7.3)

### Test 01 : Panne du broker Kafka

| Rubrique | Détails |
| :--- | :--- |
| **Test n° et nom** | Test 01 — Panne du broker |
| **Responsable dans l'équipe** | Ingénieur Streaming & Tests (avec support Ingénieur Ingestion) |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test01_panne_broker.py` *(arrête `gt-kafka-2` en plein flux puis le relance)* |
| **Résultat attendu** | Aucune donnée perdue ni dupliquée ; élection automatique d'un nouveau leader de partition et reprise du flux. |
| **Résultat obtenu** | *(À compléter après exécution : ex. 100 messages envoyés = 100 messages reçus, 0 perte)* |
| **Preuves** | Logs d'offsets avant/après + capture d'écran Kafka UI (`:8080`) montrant la réplication ISR. |
| **Correction apportée** | *(R.A.S. ou configuration `min.insync.replicas=2` et `acks=all`)* |
| **Explication en mots métier** | Si l'un de nos serveurs de réception tombe en panne pendant que les usines envoient leurs alertes, le système bascule automatiquement sur les serveurs de secours. Aucune réclamation client ni alerte qualité n'est perdue. |

---

### Test 02 : Les retardataires (Événements tardifs)

| Rubrique | Détails |
| :--- | :--- |
| **Test n° et nom** | Test 02 — Les retardataires |
| **Responsable dans l'équipe** | Ingénieur Streaming & Tests |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test02_retardataires.py` *(injecte des événements Chili avec 2h de retard)* |
| **Résultat attendu** | Les événements sont rattachés à la bonne fenêtre temporelle via les watermarks ou routés vers la sortie tardive dédiée. |
| **Résultat obtenu** | *(À compléter après exécution)* |
| **Preuves** | Capture des métriques Watermarks dans Flink UI (`:8082`) et sortie console de corrélation par `Batch_ID`. |
| **Correction apportée** | *(Ex. Ajustement de la tolérance `BoundedOutOfOrdernessWatermarks` à 2 heures)* |
| **Explication en mots métier** | Si une usine au Chili subit une coupure réseau et envoie ses incidents avec deux heures de retard, le système les replace à l'heure réelle de l'incident plutôt que de fausser les statistiques actuelles. |

---

### Test 03 : Black Friday x10 (Pic de charge)

| Rubrique | Détails |
| :--- | :--- |
| **Test n° et nom** | Test 03 — Black Friday x10 |
| **Responsable dans l'équipe** | Ingénieur Streaming & Tests |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test03_black_friday_x10.py` *(multiplie le débit par 10 pendant 5 min)* |
| **Résultat attendu** | Le pipeline absorbe le pic sans crash ; le lag Kafka redescend à zéro et l'alerte reste sous le seuil métier. |
| **Résultat obtenu** | *(À compléter après exécution)* |
| **Preuves** | Courbe du Consumer Lag dans Kafka UI (`:8080`) + courbe de Backpressure dans Flink UI (`:8082`). |
| **Correction apportée** | *(Ex. Augmentation du parallélisme Flink à 4 slots et partitionnement par `Batch_ID`)* |
| **Explication en mots métier** | En cas d'afflux massif de signalements simultanés dans plusieurs pays, la plateforme absorbe la vague sans ralentir ni bloquer les alertes urgentes destinées aux équipes qualité. |

---

### Test 04 : Message empoisonné (Dead Letter Queue)

| Rubrique | Détails |
| :--- | :--- |
| **Test n° et nom** | Test 04 — Message empoisonné |
| **Responsable dans l'équipe** | Ingénieur Streaming & Tests |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test04_message_empoisonne.py` *(injecte JSON invalide et champs manquants)* |
| **Résultat attendu** | Le pipeline ne s'arrête pas ; les messages corrompus sont isolés dans le topic `quality.dlq`. |
| **Résultat obtenu** | *(À compléter après exécution)* |
| **Preuves** | Capture du contenu du topic `quality.dlq` dans Kafka UI (`:8080`) + statut `RUNNING` du job Flink. |
| **Correction apportée** | *(Mise en place d'un bloc `try/except` et d'un `Side Output` Flink routant vers `quality.dlq`)* |
| **Explication en mots métier** | Si un fichier ou un capteur envoie une donnée illisible ou incomplète, le système la met automatiquement de côté dans une « file de quarantaine » pour analyse, sans jamais bloquer le suivi des autres lots. |

---

### Test 05 : Évolution de schéma

| Rubrique | Détails |
| :--- | :--- |
| **Test n° et nom** | Test 05 — Évolution de schéma |
| **Responsable dans l'équipe** | Ingénieur Streaming & Tests (avec support Ingénieur Ingestion) |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test05_evolution_schema.py` *(ajoute le champ `inspector_device_id`)* |
| **Résultat attendu** | Les consommateurs existants continuent de fonctionner sans interruption et traitent ancien et nouveau formats. |
| **Résultat obtenu** | *(À compléter après exécution)* |
| **Preuves** | Capture du Schema Registry (`:8081`) en mode `BACKWARD` + logs de traitement des deux formats. |
| **Correction apportée** | *(Configuration des champs optionnels avec valeur par défaut `null` dans les schémas Avro)* |
| **Explication en mots métier** | Si une usine ajoute une nouvelle information dans ses rapports d'incident sans prévenir l'informatique, l'outil continue de fonctionner normalement sans coupure de service. |

---

### Test 06 : Retour dans le passé (Replay & Recalcul)

| Rubrique | Détails |
| :--- | :--- |
| **Test n° et nom** | Test 06 — Retour dans le passé |
| **Responsable dans l'équipe** | Ingénieur Streaming & Tests (avec support Ingénieur Data Lake) |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test06_retour_dans_le_passe.py` *(simule écart 12 % puis relance calcul)* |
| **Résultat attendu** | Cause de l'écart identifiée, historique rejoué et indicateur corrigé dans PostgreSQL et Power BI. |
| **Résultat obtenu** | *(À compléter après exécution)* |
| **Preuves** | Capture de la valeur erronée avant vs valeur rectifiée après dans Power BI / PostgreSQL. |
| **Correction apportée** | *(Correction de la règle de dédoublonnage et relance ciblée du job `silver_to_gold.py`)* |
| **Explication en mots métier** | Si une erreur de calcul fausse un indicateur qualité de 12 %, nous pouvons remonter le temps sur nos archives brutes pour corriger la règle et mettre à jour instantanément les tableaux de bord. |

---

### Test 07 : Le crash qui n'efface rien (Checkpointing)

| Rubrique | Détails |
| :--- | :--- |
| **Test n° et nom** | Test 07 — Le crash qui n'efface rien |
| **Responsable dans l'équipe** | Ingénieur Streaming & Tests |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test07_crash_flink.py` *(redémarre `gt-flink-taskmanager` en plein calcul)* |
| **Résultat attendu** | Reprise automatique depuis le dernier checkpoint RocksDB sans perte ni double comptage. |
| **Résultat obtenu** | *(À compléter après exécution)* |
| **Preuves** | Historique des Checkpoints dans Flink UI (`:8082`) + comparaison du total final avec un run sans crash. |
| **Correction apportée** | *(Activation des checkpoints incrémentaux RocksDB toutes les 30 secondes)* |
| **Explication en mots métier** | Si le serveur d'analyse redémarre brutalement en plein milieu du traitement d'une alerte, il reprend exactement là où il s'était arrêté grâce à ses sauvegardes automatiques, sans compter deux fois les mêmes réclamations. |

---

### Test 08 : Duel Batch contre Stream *(TEST PRIORITAIRE GROUPE 5)*

| Rubrique | Détails |
| :--- | :--- |
| **Test n° et nom** | Test 08 — Duel Batch contre Stream |
| **Responsable dans l'équipe** | Ingénieur Streaming & Tests (avec support Ingénieur Data Lake) |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test08_duel_batch_stream.py` |
| **Résultat attendu** | Écart de résultat expliqué (0 % sur périmètre stabilisé) et recommandation argumentée sur l'architecture hybride. |
| **Résultat obtenu** | *(À compléter : tableau comparatif latence, coût et nombre de lots suspects détectés)* |
| **Preuves** | Tableau généré par le script comparant l'exécution PySpark et la sortie Flink. |
| **Correction apportée** | *(Alignement des seuils de déclenchement d'alerte entre le job Flink et le job Spark)* |
| **Explication en mots métier** | Le traitement temps réel (Flink) détecte un lot défectueux en moins d'une seconde contre plusieurs heures en traitement classique (Spark), permettant de bloquer l'expédition avant qu'elle n'atteigne 4 pays, tandis que le mode classique reste idéal pour les bilans mensuels à moindre coût. |

---

### Test 09 : Le problème des petits fichiers

| Rubrique | À compléter |
| :--- | :--- |
| **Test n° et nom** | Test 9 : le problème des petits fichiers |
| **Responsable dans l'équipe** | Ingénieur Data Lake et Batch & Ingénieur Streaming |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test09_petits_fichiers.py` (lance `04_DataLake_Spark/compaction_small_files.py` dans le conteneur Spark). Paramètre : `--lignes 5` (lignes par petit fichier). |
| **Résultat attendu** | Après compaction, le nombre de fichiers diminue fortement et la même requête est au moins 5 fois plus rapide, sans perte de données (6 005 réclamations avant et après). |
| **Résultat obtenu** | Avant : 1 201 fichiers CSV (493 Ko), requête « réclamations par langue » en 16 953 ms. Après : 1 fichier Parquet (129 Ko), requête en 569 ms, soit 30 fois plus rapide. Compaction : 17 s. Critère atteint. |
| **Preuves** | ![Test 9 - console](preuves/test09_console.png) |
| **Correction apportée si le premier essai a échoué** | Le premier essai montre le problème (17 s pour une requête simple). Correction : regroupement en un fichier Parquet compressé Snappy avec `compaction_small_files.py`, à planifier chaque nuit sur la zone Bronze. |
| **Explication en mots métier (2 phrases maximum)** | Ranger l'historique en milliers de minuscules fichiers obligeait le système à les ouvrir un par un : une recherche prenait 17 secondes. En les regroupant chaque nuit en un seul fichier compact, la même recherche prend une demi-seconde, et le stockage est presque 4 fois plus léger. |

---

### Test 10 : Spark à la diète (Data Skew)

| Rubrique | À compléter |
| :--- | :--- |
| **Test n° et nom** | Test 10 : Spark à la diète (données déséquilibrées) |
| **Responsable dans l'équipe** | Ingénieur Data Lake & Batch (brique 4) |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test10_spark_a_la_diete.py` (lance `04_DataLake_Spark/skew_aqe.py` dans le conteneur Spark). Paramètres : `--pays PL --pct 80` (80 % des événements sur la Pologne), `--facteur 300` (volume). |
| **Résultat attendu (critère de réussite)** | Avec 80 % des données sur un seul pays, l'activation d'AQE détecte la partition déséquilibrée, la découpe et réduit la durée du calcul, avec le même résultat. |
| **Résultat obtenu** | 1 801 500 événements, dont 80 % sur PL. Sans AQE : 6,41 s. Avec AQE : 4,46 s, soit 1,4 fois plus rapide (30 % de temps en moins). Partition déséquilibrée détectée et découpée (`skew=true` dans le plan d'exécution). Critère atteint. |
| **Preuves** | ![Test 10 - console](preuves/test10_console.png) |
| **Correction apportée si le premier essai a échoué** | Le premier essai, sans AQE, montre le problème : un seul cœur traite 80 % des données pendant que l'autre attend. Correction : activation de `spark.sql.adaptive.enabled=true` et `spark.sql.adaptive.skewJoin.enabled=true`. Le gain est limité ici par le worker à 2 cœurs ; il augmente avec plus de cœurs. |
| **Explication en mots métier (2 phrases maximum)** | Quand un seul pays concentre 80 % des réclamations, une seule machine faisait tout le travail pendant que les autres attendaient. Le système découpe maintenant automatiquement ce gros volume et le répartit, ce qui réduit le temps de calcul d'environ un tiers. |

---

### Test 11 : Contrat de données *(Bonus inter-équipe)*

| Rubrique | Détails |
| :--- | :--- |
| **Test n° et nom** | Test 11 — Contrat de données (Bonus) |
| **Responsable dans l'équipe** | Ingénieur Streaming & Tests |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test11_contrat_donnees.py` |
| **Résultat attendu** | Consommation réussie d'un topic publié par une équipe partenaire (ex. Supply Chain ou Production) selon le contrat versionné. |
| **Résultat obtenu** | *(À compléter si coordonné avec un autre groupe)* |
| **Preuves** | Contrat JSON/Avro documenté + capture des messages consommés dans Kafka UI (`:8080`). |
| **Correction apportée** | *(R.A.S.)* |
| **Explication en mots métier** | Nos outils dialoguent directement avec ceux de la logistique et de la production grâce à un format d'échange standardisé, permettant de savoir instantanément où se trouvent les stocks d'un lot suspect. |

---

### Test 12 : Red Team *(Second test probable Groupe 5)*

| Rubrique | Détails |
| :--- | :--- |
| **Test n° et nom** | Test 12 — Red Team (Bonus) |
| **Responsable dans l'équipe** | Ingénieur Streaming & Tests (avec support BI & Qualité) |
| **Comment le déclencher** | `python 06_Tests_Robustesse/scripts_tests/test12_red_team.py` *(injecte pays invalide, date 2099, lot inexistant)* |
| **Résultat attendu** | Anomalies détectées et bloquées par les contrôles qualité avant d'atteindre Power BI. |
| **Résultat obtenu** | *(À compléter après exécution)* |
| **Preuves** | Alerte de rejet dans les logs de contrôle + capture du tableau de bord Power BI intact. |
| **Correction apportée** | *(Ajout de règles de validation métier strictes sur les référentiels `lots.csv` et codes pays ISO)* |
| **Explication en mots métier** | Si des données aberrantes ou falsifiées sont introduites dans le système, nos filtres de sécurité les bloquent automatiquement avant qu'elles ne faussent les indicateurs de la direction. |
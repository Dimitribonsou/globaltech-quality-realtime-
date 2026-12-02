"""
Brique 5 - Contrôle de cohérence de bout en bout
Vérifie que les chiffres sont les mêmes à chaque étape : Bronze (CSV) -> Silver -> Gold (HDFS) -> PostgreSQL (Power BI).
Affiche OK / KO pour chaque contrôle.

Lancement (depuis la racine du dépôt ; le dossier 05 n'est pas partagé avec Spark, on copie d'abord le script) :
  docker cp 05_BI_Qualite/check_coherence.py gt-spark-master:/tmp/check_coherence.py
  docker exec gt-spark-master spark-submit --master spark://spark-master:7077 \
    --packages org.postgresql:postgresql:42.7.3 --conf spark.jars.ivy=/tmp/.ivy \
    /tmp/check_coherence.py
Sans PostgreSQL : ajouter --sans-postgres
"""
import argparse, sys
from pyspark.sql import SparkSession, functions as F

p = argparse.ArgumentParser()
p.add_argument("--base", default="hdfs://namenode:9000/data")
p.add_argument("--sans-postgres", action="store_true")
p.add_argument("--jdbc", default="jdbc:postgresql://postgres-serving:5432/quality_serving")
p.add_argument("--user", default="globaltech_bi")
p.add_argument("--password", default="globaltech_password")
a = p.parse_args()
B, S, G = f"{a.base}/bronze", f"{a.base}/silver", f"{a.base}/gold"

spark = SparkSession.builder.appName("brique5-check-coherence").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
csv = lambda c: spark.read.option("header", True).csv(f"{B}/{c}")
pq = lambda c: spark.read.parquet(c)
resultats = []


def controle(nom, attendu, obtenu):
    resultats.append((nom, attendu, obtenu, attendu == obtenu))


# 1. Aucune ligne perdue entre Bronze et Silver
for fichier, silver, cle in [("historique/complaints_2026H1.csv", "reclamations", "complaint_id"),
                             ("historique/nonconformities_2026H1.csv", "non_conformites", "nc_id"),
                             ("historique/supplier_defects_2026H1.csv", "defauts_fournisseurs", "report_id")]:
    controle(f"Bronze -> Silver : {silver} (identifiants distincts)",
             csv(fichier).select(cle).distinct().count(), pq(f"{S}/{silver}").count())

# 2. Silver propre
recl = pq(f"{S}/reclamations")
controle("Silver : numéros de lot au format LOT-000000 ou INCONNU", 0,
         recl.filter(~F.col("lot_id").rlike(r"^(LOT-\d{6}|INCONNU)$")).count())
controle("Silver : pas de doublon de réclamation", 0,
         recl.groupBy("complaint_id").count().filter("count > 1").count())
controle("Silver : identifiant client supprimé (RGPD)", False, "customer_id" in recl.columns)

# 3. Gold : la règle d'alerte retrouve l'incident réel
alertes = pq(f"{G}/alertes_batch")
inc = (alertes.filter("lot_id = 'LOT-001234' AND niveau = 'CRITIQUE'")
       .select(F.date_format("date_alerte", "yyyy-MM-dd HH:mm").alias("d")).collect())
controle("Gold : LOT-001234 en CRITIQUE le 2026-04-03 07:00", "2026-04-03 07:00",
         inc[0]["d"] if inc else "absent")
controle("Gold : contrôles qualité = Silver (lots inconnus)",
         recl.filter("lot_id = 'INCONNU'").count(),
         pq(f"{G}/controles_qualite").filter("controle = 'reclamations_lot_inconnu'").first()["valeur"])

# 4. Gold (HDFS) = PostgreSQL (ce que lit Power BI)
if not a.sans_postgres:
    for t in ["alertes_batch", "kpi_lot", "kpi_mensuel", "kpi_fournisseur", "controles_qualite"]:
        pg = (spark.read.format("jdbc").option("url", a.jdbc).option("dbtable", f"gold_{t}")
              .option("user", a.user).option("password", a.password)
              .option("driver", "org.postgresql.Driver").load())
        controle(f"Gold HDFS = PostgreSQL : gold_{t} (lignes)", pq(f"{G}/{t}").count(), pg.count())

print("\n===== CONTRÔLE DE COHÉRENCE DE BOUT EN BOUT =====")
for nom, attendu, obtenu, ok in resultats:
    print(f"[{'OK' if ok else 'KO'}] {nom} | attendu {attendu} | obtenu {obtenu}")
nb_ko = sum(not r[3] for r in resultats)
print(f"\n{len(resultats) - nb_ko}/{len(resultats)} contrôles OK")
spark.stop()
sys.exit(1 if nb_ko else 0)

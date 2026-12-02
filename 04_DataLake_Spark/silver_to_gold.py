"""
Brique 4 - Silver -> Gold
Applique la règle d'alerte par lot et calcule les indicateurs, en Parquet (zone Gold)
et dans PostgreSQL (lu par Power BI en DirectQuery).

Règle d'alerte (fenêtre glissante de 7 jours, par lot) :
  CRITIQUE     : les 3 types de signaux sur le lot (réclamation, non-conformité, défaut fournisseur anormal)
  SURVEILLANCE : au moins 2 réclamations + 1 non-conformité de gravité 3
Un défaut fournisseur (sans lot) est rattaché à tous les lots de ce fournisseur.

Lancement (le pilote PostgreSQL est téléchargé au premier lancement) :
  docker exec gt-spark-master spark-submit --master spark://spark-master:7077 \
    --packages org.postgresql:postgresql:42.7.3 --conf spark.jars.ivy=/tmp/.ivy \
    /opt/spark-apps/silver_to_gold.py
Sans PostgreSQL : ajouter --sans-postgres à la fin.
"""
import argparse, time
from pyspark.sql import SparkSession, Window, functions as F

p = argparse.ArgumentParser()
p.add_argument("--base", default="hdfs://namenode:9000/data")
p.add_argument("--jours", type=int, default=7, help="taille de la fenêtre en jours")
p.add_argument("--sans-postgres", action="store_true")
p.add_argument("--jdbc", default="jdbc:postgresql://postgres-serving:5432/quality_serving")
p.add_argument("--user", default="globaltech_bi")
p.add_argument("--password", default="globaltech_password")
a = p.parse_args()
SILVER, GOLD = f"{a.base}/silver", f"{a.base}/gold"

t0 = time.time()
spark = SparkSession.builder.appName("brique4-silver-to-gold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
lire = lambda nom: spark.read.parquet(f"{SILVER}/{nom}")

recl, nc, four = lire("reclamations"), lire("non_conformites"), lire("defauts_fournisseurs")
lots, exped = lire("lots"), lire("lot_shipments")

# --- 1. Tous les signaux sur une même forme : lot, date, type, gravité
signaux = (recl.filter("lot_id != 'INCONNU'")
           .select("lot_id", F.col("complaint_ts").alias("ts"), F.lit("RECLAMATION").alias("type"),
                   F.lit(None).cast("int").alias("severity"))
           .unionByName(nc.filter("lot_id != 'INCONNU'")
                        .select("lot_id", F.col("nc_ts").alias("ts"), F.lit("NON_CONFORMITE").alias("type"), "severity"))
           .unionByName(four.filter("anormal").join(lots.select("lot_id", "supplier_id"), "supplier_id")
                        .select("lot_id", F.col("report_ts").alias("ts"), F.lit("DEFAUT_FOURNISSEUR").alias("type"),
                                F.lit(None).cast("int").alias("severity"))))

# --- 2. Fenêtre glissante de N jours par lot (en secondes)
fen = (Window.partitionBy("lot_id").orderBy(F.col("ts").cast("long"))
       .rangeBetween(-a.jours * 86400 + 1, 0))
est = lambda t: F.when(F.col("type") == t, 1).otherwise(0)
s = (signaux
     .withColumn("a_recl", F.max(est("RECLAMATION")).over(fen))
     .withColumn("a_nc", F.max(est("NON_CONFORMITE")).over(fen))
     .withColumn("a_four", F.max(est("DEFAUT_FOURNISSEUR")).over(fen))
     .withColumn("nb_recl", F.sum(est("RECLAMATION")).over(fen))
     .withColumn("nc_grave", F.max(F.when((F.col("type") == "NON_CONFORMITE") & (F.col("severity") >= 3), 1)
                                    .otherwise(0)).over(fen))
     .withColumn("nb_signaux", F.count("*").over(fen))
     .withColumn("niveau", F.when(F.col("a_recl") + F.col("a_nc") + F.col("a_four") == 3, "CRITIQUE")
                 .when((F.col("nb_recl") >= 2) & (F.col("nc_grave") == 1), "SURVEILLANCE")))

# --- 3. Première fois où chaque lot atteint chaque niveau (une alerte par lot et par niveau)
premier = Window.partitionBy("lot_id", "niveau").orderBy("ts")
alertes = (s.filter(F.col("niveau").isNotNull())
           .withColumn("rang", F.row_number().over(premier)).filter("rang = 1")
           .select("lot_id", "niveau", F.col("ts").alias("date_alerte"), "nb_signaux"))
# On ne garde une SURVEILLANCE que si elle précède la CRITIQUE du même lot
crit = alertes.filter("niveau = 'CRITIQUE'").select("lot_id", F.col("date_alerte").alias("date_crit"))
alertes = (alertes.join(crit, "lot_id", "left")
           .filter((F.col("niveau") == "CRITIQUE") | F.col("date_crit").isNull() | (F.col("date_alerte") < F.col("date_crit")))
           .drop("date_crit"))
pays = exped.groupBy("lot_id").agg(F.concat_ws(", ", F.sort_array(F.collect_set("country"))).alias("pays_livres"))
alertes = (alertes.join(pays, "lot_id", "left").join(lots.select("lot_id", "supplier_id", "product_id"), "lot_id", "left")
           .orderBy("date_alerte"))

# --- 4. Indicateurs
kpi_lot = (signaux.groupBy("lot_id").agg(
    F.sum(est("RECLAMATION")).alias("nb_reclamations"),
    F.sum(est("NON_CONFORMITE")).alias("nb_non_conformites"),
    F.sum(F.when((F.col("type") == "NON_CONFORMITE") & (F.col("severity") >= 3), 1).otherwise(0)).alias("nb_nc_graves"))
    .join(lots.select("lot_id", "supplier_id", "product_id"), "lot_id", "left"))
kpi_mois = (signaux.withColumn("mois", F.date_format("ts", "yyyy-MM"))
            .groupBy("mois", "type").count().orderBy("mois", "type"))
kpi_fournisseur = four.groupBy("supplier_id").agg(
    F.count("*").alias("nb_rapports"), F.max("defect_rate_ppm").alias("ppm_max"),
    F.round(F.avg("defect_rate_ppm"), 1).alias("ppm_moyen"), F.sum(F.col("anormal").cast("int")).alias("nb_anormaux"))
qualite = spark.createDataFrame([
    ("reclamations_lot_inconnu", recl.filter("lot_id = 'INCONNU'").count()),
    ("reclamations_date_incoherente", recl.filter("date_incoherente").count()),
    ("rapports_fournisseur_anormaux", four.filter("anormal").count())], ["controle", "valeur"])

tables = {"alertes_batch": alertes, "kpi_lot": kpi_lot, "kpi_mensuel": kpi_mois,
          "kpi_fournisseur": kpi_fournisseur, "controles_qualite": qualite}
for nom, df in tables.items():
    df.write.mode("overwrite").parquet(f"{GOLD}/{nom}")
    if not a.sans_postgres:
        (df.write.mode("overwrite").format("jdbc")
         .option("url", a.jdbc).option("dbtable", f"gold_{nom}")
         .option("user", a.user).option("password", a.password)
         .option("driver", "org.postgresql.Driver").save())

print("\n===== ALERTES (batch) =====")
alertes.show(50, truncate=False)
print(f"{alertes.count()} alerte(s) | fenêtre {a.jours} jours | durée {time.time() - t0:.1f} s"
      + ("" if a.sans_postgres else " | tables gold_* écrites dans PostgreSQL"))
spark.stop()

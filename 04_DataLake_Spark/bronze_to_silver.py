"""
Brique 4 - Bronze -> Silver
Lit les CSV bruts (zone Bronze), les nettoie et les écrit en Parquet (zone Silver).

Nettoyage appliqué :
  - numéros de lot corrigés : 'lot-001234', 'LOT 1234' -> 'LOT-001234' ;
    lot vide -> 6 chiffres cherchés dans le texte de la réclamation ; sinon 'INCONNU'
  - dates converties, doublons supprimés (même identifiant)
  - identifiant client pseudonymisé (SHA-256 salé, RGPD)
  - incohérence signalée (pas corrigée) : réclamation datée avant la production du lot
  - rapport fournisseur marqué « anormal » à partir de 1 000 ppm

Lancement (dans le conteneur Spark) :
  docker exec gt-spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/bronze_to_silver.py
"""
import argparse
from pyspark.sql import SparkSession, functions as F

p = argparse.ArgumentParser()
p.add_argument("--base", default="hdfs://namenode:9000/data", help="racine du data lake")
p.add_argument("--sel", default="globaltech-groupe5", help="sel de la pseudonymisation")
a = p.parse_args()
BRONZE, SILVER = f"{a.base}/bronze", f"{a.base}/silver"

spark = SparkSession.builder.appName("brique4-bronze-to-silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")


def lire(chemin):
    return spark.read.option("header", True).csv(f"{BRONZE}/{chemin}")


def lot_normalise(col_lot, col_texte=None):
    chiffres = F.regexp_extract(col_lot, r"(\d{1,6})", 1)
    depuis_lot = F.when(chiffres != "", F.concat(F.lit("LOT-"), F.lpad(chiffres, 6, "0")))
    if col_texte is None:
        return F.coalesce(depuis_lot, F.lit("INCONNU"))
    dans_texte = F.regexp_extract(col_texte, r"\b(\d{6})\b", 1)
    depuis_texte = F.when(dans_texte != "", F.concat(F.lit("LOT-"), dans_texte))
    return F.coalesce(depuis_lot, depuis_texte, F.lit("INCONNU"))


lots = lire("reference/lots.csv").withColumn("production_date", F.to_date("production_date"))

# --- Réclamations
recl_brut = lire("historique/complaints_2026H1.csv")
recl = (recl_brut
        .dropDuplicates(["complaint_id"])
        .withColumn("lot_id", lot_normalise(F.col("lot_id"), F.col("text")))
        .withColumn("complaint_ts", F.to_timestamp("complaint_ts"))
        .withColumn("client_pseudo", F.sha2(F.concat(F.lit(a.sel), F.col("customer_id")), 256))
        .drop("customer_id")
        .join(lots.select("lot_id", "production_date"), "lot_id", "left")
        .withColumn("date_incoherente", F.to_date("complaint_ts") < F.col("production_date"))
        .drop("production_date")
        .withColumn("mois", F.date_format("complaint_ts", "yyyy-MM")))

# --- Non-conformités
nc_brut = lire("historique/nonconformities_2026H1.csv")
nc = (nc_brut
      .dropDuplicates(["nc_id"])
      .withColumn("lot_id", lot_normalise(F.col("lot_id")))
      .withColumn("nc_ts", F.to_timestamp("nc_ts"))
      .withColumn("severity", F.col("severity").cast("int"))
      .withColumn("mois", F.date_format("nc_ts", "yyyy-MM")))

# --- Défauts fournisseurs
four_brut = lire("historique/supplier_defects_2026H1.csv")
four = (four_brut
        .dropDuplicates(["report_id"])
        .withColumn("report_ts", F.to_timestamp("report_ts"))
        .withColumn("defect_rate_ppm", F.col("defect_rate_ppm").cast("int"))
        .withColumn("anormal", F.col("defect_rate_ppm") >= 1000)
        .withColumn("mois", F.date_format("report_ts", "yyyy-MM")))

# --- Écriture Silver (Parquet, partitionné par mois)
recl.write.mode("overwrite").partitionBy("mois").parquet(f"{SILVER}/reclamations")
nc.write.mode("overwrite").partitionBy("mois").parquet(f"{SILVER}/non_conformites")
four.write.mode("overwrite").partitionBy("mois").parquet(f"{SILVER}/defauts_fournisseurs")
for ref in ["lots", "lot_shipments", "suppliers"]:
    lire(f"reference/{ref}.csv").write.mode("overwrite").parquet(f"{SILVER}/{ref}")

# --- Bilan (à reporter dans la fiche ou le journal)
r = spark.read.parquet(f"{SILVER}/reclamations")
print("\n===== BILAN BRONZE -> SILVER =====")
print(f"Réclamations : {recl_brut.count()} lues, {r.count()} écrites")
print(f"  lots INCONNU (introuvables) : {r.filter(F.col('lot_id') == 'INCONNU').count()}")
print(f"  dates incohérentes (avant production) : {r.filter('date_incoherente').count()}")
print(f"Non-conformités : {nc_brut.count()} lues, {spark.read.parquet(f'{SILVER}/non_conformites').count()} écrites")
print(f"Défauts fournisseurs : {four_brut.count()} lus, "
      f"{spark.read.parquet(f'{SILVER}/defauts_fournisseurs').filter('anormal').count()} anormaux (>= 1000 ppm)")
spark.stop()

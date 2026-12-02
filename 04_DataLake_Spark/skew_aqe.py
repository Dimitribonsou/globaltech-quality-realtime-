"""
Brique 4 - Test 10 : Spark à la diète (données déséquilibrées / data skew)

On reprend les réclamations (Silver), on les multiplie pour avoir du volume, et on met
80 % des lignes sur un seul pays (PL), comme `producer.py --skew PL --skew-pct 80`.
Puis on fait le même calcul (jointure avec la table des pays + empreinte de chaque ligne) deux fois :
  1. AQE désactivé : une seule tâche reçoit 80 % des données et ralentit tout le job
  2. AQE activé (spark.sql.adaptive.enabled + skewJoin) : Spark découpe la partition trop grosse

Lancement :
  docker exec gt-spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/test10_desequilibre.py
Options : --facteur 300 (multiplication du volume), --pays PL, --pct 80
"""
import argparse, time
from pyspark.sql import SparkSession, functions as F

p = argparse.ArgumentParser()
p.add_argument("--base", default="hdfs://namenode:9000/data")
p.add_argument("--facteur", type=int, default=300)
p.add_argument("--pays", default="PL")
p.add_argument("--pct", type=int, default=80)
a = p.parse_args()
SILVER = f"{a.base}/silver"

spark = SparkSession.builder.appName("brique4-test10-desequilibre").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
# Petit volume de test : on abaisse les seuils pour que Spark considère une partition comme « trop grosse »
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")  # force une vraie jointure avec échange (shuffle)
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "1MB")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "1MB")

autres = ["BR", "CL", "CN", "DE", "ES", "FR", "IT"]
recl = spark.read.parquet(f"{SILVER}/reclamations").select("complaint_id", "lot_id", "text")
evenements = (recl.withColumn("copie", F.explode(F.sequence(F.lit(1), F.lit(a.facteur))))
              .withColumn("tirage", F.rand(42))
              .withColumn("pays", F.when(F.col("tirage") < a.pct / 100, F.lit(a.pays))
                          .otherwise(F.element_at(F.array(*[F.lit(c) for c in autres]),
                                                  (F.rand(7) * len(autres)).cast("int") + 1)))
              .drop("tirage"))
evenements = evenements.repartition(16).cache()
nb = evenements.count()

# Table des pays (dimension) : nombre de lots livrés par pays, en 3 exemplaires pour que la jointure ait du travail
lots_par_pays = (spark.read.parquet(f"{SILVER}/lot_shipments").groupBy("country")
                 .agg(F.countDistinct("lot_id").alias("nb_lots_livres")).collect())
dim = (spark.createDataFrame([(r["country"], r["nb_lots_livres"]) for r in lots_par_pays], ["pays", "nb_lots_livres"])
       .withColumn("copie_dim", F.explode(F.sequence(F.lit(1), F.lit(3)))))


def calcul():
    """Jointure événements x pays, puis une empreinte calculée sur chaque ligne (vrai travail par ligne)."""
    t = time.time()
    df = (evenements.join(dim, "pays")
          .agg(F.count("*").alias("lignes"),
               F.max(F.sha2(F.concat_ws("|", "complaint_id", "text", "copie_dim"), 256)).alias("controle")))
    df.collect()
    plan = df._jdf.queryExecution().executedPlan().toString()
    return time.time() - t, "skew=true" in plan


repartition = (evenements.groupBy("pays").count()
               .withColumn("part", F.round(F.col("count") * 100 / nb, 1)).orderBy(F.desc("count")).collect())

spark.conf.set("spark.sql.adaptive.enabled", "false")
calcul()                       # échauffement (non compté)
s_sans, _ = calcul()

spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
calcul()                       # échauffement (non compté)
s_avec, decoupe = calcul()

print("\n===== TEST 10 : DONNÉES DÉSÉQUILIBRÉES =====")
print(f"{nb} événements (réclamations x {a.facteur})")
print("Répartition : " + ", ".join(f"{r['pays']} {r['part']} %" for r in repartition))
print(f"{'AQE désactivé':16}{s_sans:>8.2f} s")
print(f"{'AQE activé':16}{s_avec:>8.2f} s")
print(f"Gain : {s_sans / max(s_avec, 0.01):.1f} fois plus rapide")
print("Partition déséquilibrée détectée et découpée par AQE (skew=true dans le plan) : " + ("OUI" if decoupe else "NON"))
spark.stop()

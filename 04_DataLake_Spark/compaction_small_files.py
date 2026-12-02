"""
Brique 4 - Test 9 : le problème des petits fichiers

1. AVANT  : découpe les réclamations en centaines de minuscules fichiers CSV dans HDFS
            (même principe que make_small_files.py du kit), puis chronomètre une requête.
2. CORRECTION : compaction = on relit ces fichiers et on les regroupe en un petit nombre
            de fichiers Parquet compressés (Snappy).
3. APRÈS  : même requête, chronométrée sur les fichiers compactés.

Lancement :
  docker exec gt-spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/compaction_small_files.py
Options : --lignes 5 (lignes par petit fichier), --fichiers 1 (nombre de fichiers après compaction)
"""
import argparse, math, time
from pyspark.sql import SparkSession, functions as F

p = argparse.ArgumentParser()
p.add_argument("--base", default="hdfs://namenode:9000/data")
p.add_argument("--lignes", type=int, default=5, help="lignes par petit fichier")
p.add_argument("--fichiers", type=int, default=1, help="nombre de fichiers après compaction")
a = p.parse_args()
SOURCE = f"{a.base}/bronze/historique/complaints_2026H1.csv"
PETITS = f"{a.base}/test9/petits_fichiers"
COMPACTE = f"{a.base}/test9/compacte"

spark = SparkSession.builder.appName("brique4-test9-petits-fichiers").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def nb_fichiers_et_taille(chemin):
    """Compte les fichiers de données (part-...) d'un dossier HDFS et leur taille totale."""
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(chemin)
    fs = path.getFileSystem(conf)
    fichiers = [f for f in fs.listStatus(path)
                if f.getPath().getName().startswith("part-") and not f.getPath().getName().endswith(".crc")]
    return len(fichiers), sum(f.getLen() for f in fichiers)


def requete(df):
    """Requête type d'un analyste : nombre de réclamations par langue."""
    return df.groupBy("language").count().collect()


def chronometre(lire):
    t = time.time()
    requete(lire())
    return (time.time() - t) * 1000


# Préparation : on fabrique les petits fichiers
src = spark.read.option("header", True).csv(SOURCE)
nb_lignes = src.count()
nb_petits = math.ceil(nb_lignes / a.lignes)
src.repartition(nb_petits).write.mode("overwrite").option("header", True).csv(PETITS)

# Échauffement (pour ne pas compter le démarrage de Spark dans la mesure « avant »)
spark.range(1000).count()

# AVANT
f_avant, o_avant = nb_fichiers_et_taille(PETITS)
ms_avant = chronometre(lambda: spark.read.option("header", True).csv(PETITS))

# CORRECTION : compaction
t = time.time()
(spark.read.option("header", True).csv(PETITS)
 .coalesce(a.fichiers)
 .write.mode("overwrite").option("compression", "snappy").parquet(COMPACTE))
ms_compaction = (time.time() - t) * 1000

# APRÈS
f_apres, o_apres = nb_fichiers_et_taille(COMPACTE)
ms_apres = chronometre(lambda: spark.read.parquet(COMPACTE))

print("\n===== TEST 9 : PETITS FICHIERS =====")
print(f"Données : {nb_lignes} réclamations, découpées par {a.lignes} lignes")
print(f"{'':12}{'fichiers':>10}{'taille (Ko)':>14}{'requête (ms)':>15}")
print(f"{'AVANT':12}{f_avant:>10}{o_avant / 1024:>14.0f}{ms_avant:>15.0f}")
print(f"{'APRÈS':12}{f_apres:>10}{o_apres / 1024:>14.0f}{ms_apres:>15.0f}")
print(f"Compaction : {ms_compaction:.0f} ms | requête {ms_avant / max(ms_apres, 1):.0f} fois plus rapide | "
      f"{f_avant - f_apres} fichiers en moins")
print(f"Dossiers HDFS : {PETITS} (avant) et {COMPACTE} (après)")
spark.stop()

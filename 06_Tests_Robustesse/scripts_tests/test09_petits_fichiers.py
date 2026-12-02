"""
Test 09 - Le problème des petits fichiers (lancement depuis le PC, à la racine du dépôt)
  python 06_Tests_Robustesse/scripts_tests/test09_petits_fichiers.py
Le calcul tourne dans le conteneur Spark : aucune bibliothèque Python à installer.
"""
import subprocess, sys

commande = ["docker", "exec", "gt-spark-master", "spark-submit",
            "--master", "spark://spark-master:7077",
            "/opt/spark-apps/compaction_small_files.py", *sys.argv[1:]]
print("Lancement :", " ".join(commande))
sys.exit(subprocess.call(commande))

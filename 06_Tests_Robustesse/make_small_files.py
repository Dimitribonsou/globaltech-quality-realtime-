#!/usr/bin/env python3
"""Test 9 - Le probleme des petits fichiers.
Decoupe un CSV d'historique en milliers de petits fichiers dans un dossier (a copier ensuite dans le data lake).
Exemple : python make_small_files.py groupe3_supply_chain/historique/stock_movements_2026H1.csv lake_raw/ --rows 50
"""
import sys, os, argparse, pandas as pd
p=argparse.ArgumentParser(); p.add_argument("src"); p.add_argument("dst"); p.add_argument("--rows",type=int,default=50); a=p.parse_args()
os.makedirs(a.dst,exist_ok=True); n=0
for i,chunk in enumerate(pd.read_csv(a.src,chunksize=a.rows)):
    chunk.to_csv(f"{a.dst}/part-{i:07d}.csv",index=False); n+=1
print(f"{n} fichiers ecrits dans {a.dst}")

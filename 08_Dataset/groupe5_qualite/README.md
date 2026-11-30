# ONE DATA GROUP - Etape 3 - groupe5_qualite

Probleme : Un lot defectueux expedie dans 4 pays a ete identifie en 11 jours.

## Fichiers fournis

| Fichier | Contenu |
|---|---|
| reference/lots.csv | Lots, produit, fournisseur |
| reference/lot_shipments.csv | Pays de livraison des lots |
| reference/suppliers.csv | Fournisseurs |
| historique/complaints_2026H1.csv | Reclamations en texte libre multilingue ; lots parfois mal saisis ou absents |
| historique/nonconformities_2026H1.csv | Non-conformites internes |
| historique/supplier_defects_2026H1.csv | Rapports de defauts fournisseurs |

## Flux temps reel

Topic Kafka par defaut : `quality.events`

```
pip install kafka-python
python ../producer.py --team quality --rate 200                 # cas normal
python ../producer.py --team quality --rate 2000 --duration 300 # test 3 : Black Friday x10
python ../producer.py --team quality --late 7200 --late-pct 5   # test 2 : retardataires
python ../producer.py --team quality --poison 1                 # test 4 : message empoisonne
python ../producer.py --team quality --duplicates 5             # doublons
python ../producer.py --team quality --new-field                # test 5 : evolution de schema
python ../producer.py --team quality --skew PL --skew-pct 80    # test 10 : skew
python ../producer.py --team quality --stdout --count 10        # verifier le format sans Kafka
```

Test 9 (petits fichiers) : `python ../make_small_files.py <fichier_historique.csv> <dossier_sortie> --rows 50`

Grille tarifaire pour le chiffrage et l'optimisation : `../grille_tarifaire_fictive.csv`

Les donnees contiennent volontairement des defauts de qualite et au moins un incident metier reel. A vous de les trouver.

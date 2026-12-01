# HDFS - Guide d'installation et de test

Ce guide couvre les services Hadoop HDFS ajoutés au fichier `../docker-compose.yml`.

## Services

| Service | Conteneur | Port local | Rôle |
|---|---|---:|---|
| `namenode` | `gt-hdfs-namenode` | `9870` (Web UI), `9000` (HDFS) | Gère l'espace de noms et les métadonnées |
| `datanode` | `gt-hdfs-datanode` | Interne Docker | Stocke les blocs de données |

## Demarrage

Depuis le dossier contenant `../docker-compose.yml` :

```bash
docker compose up -d namenode datanode
docker compose ps
```

Pour démarrer toute la plateforme :

```bash
docker compose up -d
```

## Interfaces

- Web UI du NameNode : http://localhost:9870
- URI HDFS depuis Docker : `hdfs://namenode:9000`
- URI HDFS depuis la machine hôte : `hdfs://localhost:9000`

## Tests de fonctionnement

Verifier que les conteneurs sont sains :

```bash
docker compose ps
```

Attendre que `namenode` et `datanode` affichent `healthy`.

Verifier l'interface Web :

```bash
curl -I http://localhost:9870
```

La réponse doit contenir `HTTP/1.1 200`.

### Creer les zones du Data Lake

```bash
docker exec gt-hdfs-namenode bash -lc \
  "/opt/hadoop-3.2.1/bin/hdfs dfs -mkdir -p /data/bronze /data/silver /data/gold"
```

Zones recommandees :

- `/data/bronze` : données sources et données brutes
- `/data/silver` : données nettoyées et conformes RGPD
- `/data/gold` : données agrégées

### Test d'ecriture et de lecture

```bash
printf "HDFS_OK\n" | docker exec -i gt-hdfs-namenode bash -lc \
  "/opt/hadoop-3.2.1/bin/hdfs dfs -put -f - /data/bronze/README_HDFS_TEST.txt"

docker exec gt-hdfs-namenode bash -lc \
  "/opt/hadoop-3.2.1/bin/hdfs dfs -cat /data/bronze/README_HDFS_TEST.txt"
```

La lecture doit afficher `HDFS_OK`.

Verifier les DataNodes enregistrés :

```bash
docker exec gt-hdfs-namenode bash -lc \
  "/opt/hadoop-3.2.1/bin/hdfs dfsadmin -report"
```

La section `Live datanodes` doit afficher au moins un DataNode.

## Commandes utiles

Lister les répertoires :

```bash
docker exec gt-hdfs-namenode bash -lc \
  "/opt/hadoop-3.2.1/bin/hdfs dfs -ls -R /data"
```

Supprimer un fichier de test :

```bash
docker exec gt-hdfs-namenode bash -lc \
  "/opt/hadoop-3.2.1/bin/hdfs dfs -rm /data/bronze/README_HDFS_TEST.txt"
```

Consulter les logs :

```bash
docker compose logs --tail=100 namenode
docker compose logs --tail=100 datanode
```

## Dépannage

Si les conteneurs restent non disponibles, vérifiez d'abord les ports publiés :

```bash
docker compose ps
ss -ltn | grep -E ':(9870|9000)\b'
```

Si le DataNode ne rejoint pas le NameNode :

```bash
docker compose restart namenode datanode
docker compose logs --tail=100 namenode datanode
```

Si `localhost:9000` n'est pas accessible depuis un autre conteneur, utilisez `hdfs://namenode:9000` sur le réseau Docker Compose.

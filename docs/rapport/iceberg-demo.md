# Démonstration Iceberg : time travel et évolution de schéma (#18)

Sortie réelle de `sql/iceberg_demo.sql`, lancé le 2026-12-19 (date UTC en première ligne de la sortie).
Poste local x86 : la table actuelle contient des pageviews réelles (1er et 4 novembre) et 4 lignes
d'essai datées de 2031 ; le premier instantané est un jeu d'essai de 3 lignes. À refaire sur la VM
avec les 14 jours avant le rapport.

```bash
docker compose --profile stockage --profile calcul up -d
docker compose exec spark-worker /opt/spark/bin/spark-sql --conf spark.sql.cli.print.header=true \
  -f /opt/wikipulse/sql/iceberg_demo.sql
```

Ce qu'il faut lire, dans l'ordre :

1. les instantanés de `gold.fait_consultation` (un par écriture du job gold) ;
2. le nombre de lignes actuel, puis au premier instantané (`VERSION AS OF`, `TIMESTAMP AS OF`) ;
3. le fichier de la table `demo.dim_wiki` avant et après `ADD COLUMN` : le même, donc aucune réécriture ;
4. les anciennes lignes avec `famille = NULL`, puis la nouvelle ligne `itwiki` ;
5. la version d'avant : ancien schéma, sans `famille` ni `itwiki`.

```text
date_de_la_demo
2026-12-19 14:25:09.34838
committed_at	snapshot_id	operation
2026-12-15 14:57:52.916	2999126081412206563	overwrite
2026-12-15 14:59:13.934	229580456055589592	overwrite
2026-12-15 15:01:43.767	4595124434967669621	overwrite
2026-12-15 15:05:22.515	1424271448637180418	overwrite
2026-12-16 21:43:13.589	9022698217462315062	overwrite
2026-12-18 23:03:56.968	2410540351465176760	overwrite
lignes_actuelles
74310607
lignes_version_as_of
3
lignes_timestamp_as_of
3
file_path	record_count
hdfs://namenode:8020/datalake/warehouse/demo/dim_wiki/data/00000-224-d32ce927-a8a8-4781-82c6-2a683bcc70d5-0-00001.parquet	7
file_path	record_count
hdfs://namenode:8020/datalake/warehouse/demo/dim_wiki/data/00000-224-d32ce927-a8a8-4781-82c6-2a683bcc70d5-0-00001.parquet	7
wiki	langue	nom	famille
arwiki	ar	Arabe	NULL
dewiki	de	Allemand	NULL
enwiki	en	Anglais	NULL
eswiki	es	Espagnol	NULL
frwiki	fr	Français	NULL
ptwiki	pt	Portugais	NULL
wowiki	wo	Wolof	NULL
wiki	langue	nom	famille
arwiki	ar	Arabe	NULL
dewiki	de	Allemand	NULL
enwiki	en	Anglais	NULL
eswiki	es	Espagnol	NULL
frwiki	fr	Français	NULL
itwiki	it	Italien	romane
ptwiki	pt	Portugais	NULL
wowiki	wo	Wolof	NULL
wiki	langue	nom
arwiki	ar	Arabe
dewiki	de	Allemand
enwiki	en	Anglais
eswiki	es	Espagnol
frwiki	fr	Français
ptwiki	pt	Portugais
wowiki	wo	Wolof
```

# Schéma en étoile gold (#17)

Source : `lake.silver.pageviews`. Job : `spark/batch/silver_to_gold.py --date AAAA-MM-JJ`. DDL : `sql/gold.sql`.

```mermaid
erDiagram
    dim_temps ||--o{ fait_consultation : "ts"
    dim_wiki ||--o{ fait_consultation : "id_wiki"
    dim_page ||--o{ fait_consultation : "id_page"
    dim_acces ||--o{ fait_consultation : "id_acces"

    fait_consultation {
        timestamp ts
        bigint id_wiki
        bigint id_page
        bigint id_acces
        bigint count_views
        bigint total_response_size
    }
    dim_temps {
        timestamp ts PK
        date date
        int annee
        int mois
        int jour
        int heure
        int jour_semaine
        boolean est_weekend
    }
    dim_wiki {
        bigint id_wiki PK
        string wiki
        string langue
        string nom
    }
    dim_page {
        bigint id_page PK
        string wiki
        string titre
    }
    dim_acces {
        bigint id_acces PK
        string acces
    }
```

- **Grain du fait** : une heure, un wiki, un accès, une page.
- **Clés** : `id_*` = hash `xxhash64` de la valeur naturelle (`id_page` : wiki + titre). Une relance donne les mêmes clés, le fait s'écrit sans jointure.
  Deux valeurs différentes pourraient avoir le même hash 64 bits ; pour quelques millions de pages le risque est négligeable.
- **Partitionnement** : `days(ts)` sur le fait (partitionnement caché Iceberg), un jour réécrit sans toucher aux autres.
- **Idempotence** : le fait est réécrit pour le jour demandé ; les dimensions n'ajoutent que les clés absentes.

`lake.gold.top_pages_jour` (hors étoile) : les 100 pages les plus vues par wiki et par jour, écrites par le même job et lues par la requête 1 de `sql/analytique.sql` (#19).

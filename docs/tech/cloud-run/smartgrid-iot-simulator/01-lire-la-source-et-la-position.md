# 01. Lire le fichier IoT à partir de la bonne ligne

## Que fait le simulateur ?

Le **simulateur** est un programme exécuté comme **job Cloud Run** : il démarre pour faire son travail, puis s’arrête. Son code est [`iot/simulate.py`](../../../../iot/simulate.py).

Il lit ce fichier dans Google Cloud Storage, le service qui garde les fichiers du projet :

```text
gs://smartgrid-pulse-v2-aya-raw-bronze/raw/iot/events_2018.ndjson
```

`smartgrid-pulse-v2-aya-raw-bronze` est le **bucket**, c’est-à-dire l’espace de stockage ; le reste est le chemin du fichier à l’intérieur. Le simulateur envoie les lignes une par une à Pub/Sub.

Un fichier **NDJSON** contient un objet JSON par ligne. JSON est un format texte avec des noms et des valeurs. Ici, une ligne décrit une heure pour un pays ; par exemple, l’Espagne à 08 h. Chaque ligne envoyée devient un message.

Avant de commencer, le job vérifie que le fichier qui indique le modèle actif existe. **Pourquoi ?** Le service qui reçoit les messages en a besoin pour estimer les prix.

Ce fichier est `gs://smartgrid-pulse-v2-aya-ml/ml_release/current.json`. Le simulateur vérifie son existence avant de publier ; ce n’est pas lui qui utilise le modèle pour calculer le prix. Le calcul est fait plus tard par le service `smartgrid-iot-processor`.

## Exemple : reprendre à la ligne 42

Imagine que les lignes 1 à 41 ont déjà été envoyées et confirmées. Le simulateur garde un petit fichier appelé **point de reprise** avec la dernière ligne confirmée : `41`.

Ce fichier est dans le bucket de travail IoT :

```text
gs://smartgrid-pulse-v2-aya-iot/iot_published/checkpoints/<stream>.json
```

`<stream>` n’est pas le nom d’un fichier précis : c’est un identifiant calculé à partir du chemin et de la génération du fichier source. Le JSON contient notamment `"line": 41`. Le point de reprise sert à savoir **où continuer**, pas à confirmer que le service a fini le traitement dans Silver.

Au prochain passage :

1. Il récupère les informations du fichier source dans Cloud Storage, dont son numéro de version, appelé **génération**.
2. Avec l’adresse du fichier et sa génération, il calcule `stream` et cherche le point de reprise associé.
3. Il ouvre le NDJSON, saute les lignes déjà confirmées et reprend à la ligne 42. Il saute aussi les lignes vides.

S’il n’existe pas de point de reprise pour ce `stream`, le job commence au début du fichier. Une fois la ligne 42 lue, il passe à sa publication, expliquée dans la fiche suivante.

**Pourquoi associer la position à la génération ?** Si le fichier est remplacé, la ligne 42 du nouveau contenu peut être différente. Le nouveau fichier obtient donc son propre point de reprise.

Par défaut, le simulateur attend cinq secondes entre les lignes traitées. `IOT_MAX_EVENTS` peut limiter les nouvelles publications ; avec `0`, il peut aller jusqu’à la fin du fichier.

## Que regarder dans la table de suivi ?

La lecture de la position n’a pas de `step` séparé. À la fin du passage, le simulateur tente d’écrire dans `ops_smartgrid.pipeline_runs` :

- `pipeline_name = iot_simulator`, `step = publish`, avec `SUCCEEDED` ou `FAILED` ;
- `run_id` : l’exécution du job ; `rows_written` : le nombre de nouveaux messages publiés ;
- `gcs_uri` : le fichier de reprise s’il est connu ;
- `metrics.source_uri`, `source_generation` et `last_line` : fichier, génération et dernière position, quand elles sont disponibles.

Le point de reprise lui-même est dans Cloud Storage ; ce bilan ne confirme pas encore le traitement du message par le service.

[Voir le simulateur](../../../../iot/simulate.py) · [Retour au guide](../../README.md) · [Étape suivante](./02-publier-et-confirmer-chaque-message.md)

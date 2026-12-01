# 02. Normaliser et contrôler la ligne IoT

## Où sommes-nous dans le traitement ?

À l’étape précédente, le service Cloud Run `smartgrid-iot-processor` a reçu le message de Pub/Sub. Il a décodé son contenu JSON et vérifié son identifiant `event_id`. Il possède maintenant les valeurs de la ligne dans son programme.

Il doit décider si ces valeurs peuvent être utilisées. Il ne commence pas par lire une table BigQuery : il travaille d’abord sur le contenu reçu dans le message.

Le code qui organise les opérations est [`iot/service.py`](../../../../iot/service.py). Il appelle les fonctions de [`iot/quality.py`](../../../../iot/quality.py), qui effectuent la normalisation et les contrôles.

Prenons une ligne **fictive et simplifiée**, dont l’identifiant est `evt-exemple-0800` :

| Champ reçu | Exemple | Signification |
| --- | --- | --- |
| `timestamp_utc` | `2018-01-03T08:00:00Z` | Date et heure auxquelles les données correspondent. `Z` indique le fuseau UTC. |
| `country_code` | ` es ` | Code du pays tel qu’il est reçu, ici avec des espaces. |
| `total_load_mw` | `25200` | Charge électrique en mégawatts. |
| `humidity_5_city_mean_pct` | `65` | Humidité moyenne en pourcentage. |
| `electricity_price_day_ahead_eur_mwh` | `50` | Prix annoncé la veille pour cette heure, en euros par mégawattheure. |

Ce tableau ne montre pas tous les champs attendus : les valeurs sont choisies pour expliquer les étapes, pas pour constituer un message complet prêt à envoyer.

## 1. D’où viennent les règles ?

Le service utilise deux fichiers du dépôt :

| Fichier | Ce qu’il apporte |
| --- | --- |
| [`iot/quality_rules.yaml`](../../../../iot/quality_rules.yaml) | Les règles propres à l’IoT : `source = SIMULATED_IOT`, `schema_version = "3.0"`, dates de 2018 et prix annoncé la veille obligatoire. |
| [`batch/quality_rules.yaml`](../../../../batch/quality_rules.yaml) | La liste des colonnes énergie et météo, leurs types et leurs limites : par exemple, les valeurs autorisées pour le pays et les bornes de l’humidité. |

Ces fichiers sont au format **YAML** : ils contiennent la configuration des contrôles. Lors de la construction de l’image du service, Terraform copie les règles batch dans l’image sous le nom `batch_quality_rules.yaml`. L’**image** est le paquet qui contient le programme et les fichiers nécessaires à son exécution sur Cloud Run.

**Pourquoi utiliser aussi les règles batch ?** Les données historiques et les données IoT ont des colonnes communes. Le service peut ainsi appliquer les mêmes définitions aux valeurs d’énergie et de météo.

## 2. Le service vérifie le message et met les valeurs au bon format

La fonction `normalize` de [`iot/quality.py`](../../../../iot/quality.py) effectue ces opérations dans cet ordre :

1. Elle vérifie l’identifiant, puis les valeurs de `source` et `schema_version` à partir des règles IoT.
2. Elle lit `timestamp_utc`, le convertit en UTC et vérifie que la date est en 2018 et que l’heure correspond exactement au début d’une heure.
3. Elle parcourt les colonnes définies dans les règles batch et prépare leurs valeurs : par exemple, ` es ` devient `ES`, et `25200` est converti en nombre.

Cette mise au bon format s’appelle la **normalisation**. Elle ne sert pas à inventer une valeur manquante ni à corriger une donnée au hasard : elle prépare les valeurs reçues pour les contrôles et les traitements suivants.

### Que signifie « rejeter une heure » ?

Ce n’est pas l’heure seule qui est supprimée : c’est **toute la ligne reçue** qui ne continue pas dans le parcours normal.

| `timestamp_utc` reçu | Décision | Explication |
| --- | --- | --- |
| `2018-01-03T08:00:00Z` | Le contrôle de l’heure passe. | La ligne décrit exactement 08 h 00. Les autres contrôles doivent encore réussir. |
| `2018-01-03T08:15:00Z` | La ligne est rejetée avec `timestamp_not_hour`. | La ligne décrit 08 h 15, alors que le projet attend des lignes à 08 h 00, 09 h 00, etc. |

Le service ne remplace pas `08:15` par `08:00` : il ne sait pas si ce changement représenterait correctement la donnée d’origine. La ligne rejetée n’est donc pas envoyée à Staging ni à Silver par ce traitement. Le service enregistre le contenu et la raison du rejet, comme expliqué plus bas.

Si une valeur numérique ne peut pas être convertie — par exemple `abc` dans une colonne numérique — la ligne est également rejetée, avec le motif `invalid_type`.

## 3. Le service conserve la ligne normalisée

Si la fonction `normalize` a réussi, le service écrit la ligne obtenue dans Cloud Storage :

```text
gs://smartgrid-pulse-v2-aya-iot/iot_normalized/date=2018-01-03/event=evt-exemple-0800/observation.json
```

Le bucket est `smartgrid-pulse-v2-aya-iot`. Le dossier `date=2018-01-03` correspond à la date décrite par la ligne ; le dossier `event=evt-exemple-0800` correspond à son identifiant.

Ce fichier contient la ligne **après normalisation**. Son existence ne prouve pas encore que tous les contrôles de qualité ont réussi : ceux-ci viennent ensuite.

**Important :** si la normalisation échoue avant cette écriture, par exemple à cause de `08:15`, ce fichier normalisé n’est pas créé pour cette tentative.

## 4. Le service contrôle les valeurs normalisées

Le service cherche d’abord s’il existe déjà une copie préparée pour cet événement. Si elle n’existe pas, il appelle `check_quality` dans [`iot/quality.py`](../../../../iot/quality.py). Cette fonction utilise l’outil **Great Expectations** pour vérifier les règles sur la ligne normalisée.

Par exemple :

- Une humidité de `65 %` respecte la limite de 0 à 100.
- Une humidité de `120 %` ne respecte pas cette limite : la ligne est rejetée.
- Le prix annoncé la veille doit être présent, car le modèle en a besoin à l’étape de prédiction.

Lorsque les contrôles réussissent, le service écrit une deuxième copie :

```text
gs://smartgrid-pulse-v2-aya-iot/iot_prepared/date=2018-01-03/event=evt-exemple-0800/observation.json
```

Cette copie contient la ligne contrôlée et `prepared_at`, la date et l’heure de sa préparation. Elle n’est pas une table BigQuery. Lors d’une reprise, le service peut la retrouver et la réutiliser ; c’est aussi à partir de cette ligne préparée qu’il poursuit vers Staging et la prédiction.

## 5. Si un contrôle échoue, où va la ligne ?

Le service appelle sa fonction `save_rejection` dans [`iot/service.py`](../../../../iot/service.py). Elle écrit :

1. Un fichier JSON dans Cloud Storage, sous `gs://smartgrid-pulse-v2-aya-iot/iot_rejected/date=<date>/reject=<identifiant>.json`. Il contient le motif, le champ concerné et le contenu reçu.
2. Le détail du rejet dans la table BigQuery `ops_smartgrid.data_quality_rejects`.
3. Une ligne `quality / REJECTED` dans la table de suivi `ops_smartgrid.pipeline_runs`.

`<date>` et `<identifiant>` dépendent de la ligne et du rejet ; ce ne sont pas des noms de fichiers à recopier tels quels.

Par exemple, pour `08:15`, le motif est `timestamp_not_hour`. Comme cet échec se produit pendant la normalisation, avant l’écriture de la copie normalisée, la ligne ne passe pas aux étapes Staging, prédiction et Silver.

Si le rejet est bien enregistré, le service répond `204` à Pub/Sub : le message a été pris en charge, même si sa ligne n’a pas été acceptée. Si une erreur technique empêche l’enregistrement du rejet, il répond `503` afin qu’une nouvelle livraison puisse être tentée.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, filtre `pipeline_name = iot_process`, `step = quality` et, s’il est connu, `event_id` :

| `status` | Ce que cela signifie | Informations utiles |
| --- | --- | --- |
| `SUCCEEDED` | La ligne préparée est disponible ; les contrôles ont réussi ou la copie préparée a été retrouvée. | `rows_read = 1` ; `gcs_uri` pointe vers la copie normalisée. |
| `REJECTED` | Le service a enregistré un rejet. | `rows_rejected = 1` ; `gcs_uri` pointe vers le fichier de rejet et `error_message` contient le motif. |

Pour le détail, consulte `ops_smartgrid.data_quality_rejects` : `rule_id`, `field_name`, `reason`, `payload` et `gcs_uri`. Pour une erreur technique, le service tente d’écrire `step = process_event`, `status = FAILED`.

[Voir les contrôles](../../../../iot/quality.py) · [Voir le service](../../../../iot/service.py) · [Retour au guide](../../README.md) · [Étape suivante : écrire dans Staging](./03-inserer-la-mesure-dans-staging.md)

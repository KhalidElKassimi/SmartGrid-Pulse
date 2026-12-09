# Comprendre le projet étape par étape

## À quoi sert ce guide ?

Ce guide explique ce que fait le projet avec des lignes de données sur l’électricité et la météo. Imagine une feuille de calcul : chaque ligne décrit un pays et une heure, avec des colonnes pour la charge électrique, la météo et, selon la source, un prix réel ou estimé. Chaque fiche répond à ces questions :

1. Qui fait le travail ?
2. Quelles données reçoit-il ?
3. Que fait-il et pourquoi ?
4. Que peut-on voir dans la table de suivi à la fin ?

Les noms `batch-B` et `evt-exemple-0800`, les heures et les valeurs des exemples sont inventés pour faciliter la lecture.

Le guide décrit le fonctionnement prévu par le code. Lors de la dernière vérification, l’environnement Composer configuré n’existait plus : les horaires indiqués pour ses DAG ne prouvent donc pas que les lancements automatiques fonctionnent actuellement.

**Nouveau dans le projet ?** Commence par le [parcours visuel de bout en bout](./parcours-visuel.md) : schémas du batch, de l'IoT, du ML et de Gold, avec des exemples de SCD 1, SCD 2 et fonctions de fenêtre.

Pour les conditions de chaque parcours et les lignes écrites dans le suivi, ouvre les [graphes complets des décisions et du monitoring](./parcours-visuel.md).

## Le trajet d’une donnée

| Étape | En mots simples |
| --- | --- |
| **Bronze** | Le fichier ou le message arrive. On garde le contenu brut. |
| **Staging** | Les données passent dans une table de travail pour être préparées et vérifiées. |
| **Silver** | Les données contrôlées sont enregistrées dans BigQuery. Une copie est aussi sauvegardée dans Cloud Storage. |
| **Gold** | Les données sont organisées pour les rapports, notamment Looker Studio. |

Par exemple, une ligne corrigée peut passer du CSV à Silver. Après confirmation de sa sauvegarde, Gold lit cette ligne dans Silver et la prépare pour le rapport.

## Comment les parcours se rejoignent-ils ?

1. Le **batch** part de fichiers CSV historiques dans Cloud Storage, vérifie leurs lignes et les écrit dans la table BigQuery Silver. Il sauvegarde ensuite les changements dans Cloud Storage.
2. L’**entraînement** lit les lignes historiques de cette table Silver à un instant choisi. Il produit un fichier de modèle dans Cloud Storage et, si le candidat est approuvé, met à jour le fichier qui indique le modèle actif.
3. Le **simulateur IoT** lit un autre fichier dans Cloud Storage et publie ses lignes une par une dans Pub/Sub. Le service IoT les reçoit, les contrôle, utilise le modèle actif pour estimer leur prix, puis les écrit dans Silver et les sauvegarde.
4. La **publication Gold** consulte les confirmations des sauvegardes batch et IoT dans la table de suivi. Elle retrouve les lignes correspondantes dans Silver, puis les écrit dans les tables Gold pour les rapports.

Le batch et l’IoT n’ont donc pas la même entrée ni le même rythme, mais ils alimentent tous les deux Silver. La sauvegarde confirme qu’une copie existe ; Gold lit les valeurs à publier dans la table Silver.

| Si tu cherches… | Emplacement |
| --- | --- |
| Le code des programmes et leurs règles | Dans le dépôt, par exemple `iot/service.py`, `batch/clean_history.py` ou `ml/train_price.py`. Les liens des fiches ouvrent ces fichiers. |
| Les fichiers de données et de résultats | Dans Cloud Storage, à des adresses commençant par `gs://` : CSV source, fichiers JSON, modèles et sauvegardes. |
| Les lignes préparées, les données Silver, Gold et le suivi | Dans des tables BigQuery, désignées par un dataset et un nom de table, par exemple `silver_smartgrid.energy_weather_clean`. |
| L’ordre et les lancements prévus | Dans les DAG Airflow hébergés par Composer, par exemple `load_history`, `train_model` et `publish_gold`. |

## Par où commencer ?

### 1. Les fichiers historiques : batch

Un **batch** traite un fichier contenant plusieurs lignes.

Composer trouve un CSV, en garde une copie et lance son nettoyage. Puis BigQuery met à jour Silver et sauvegarde les changements.

- [Commencer : trouver les CSV](./composer/load_history/01-detecter-les-csv-bronze.md)
- [Voir toutes les tâches Airflow du batch](./composer/load_history/06-dag-load-history.md)
- [Comprendre le script de nettoyage](./cloud-run/smartgrid-batch-clean-history/01-lire-le-csv-et-le-yaml.md)

### 2. Le modèle qui estime les prix

Composer choisit un état de Silver et lance un job Cloud Run. Le job apprend avec les mesures de 2015–2016, puis teste le modèle sur 2017. Composer l’active seulement s’il passe les comparaisons.

- [Commencer : choisir les données Silver](./composer/train_model/01-choisir-le-snapshot-silver.md)
- [Comprendre le suivi de l’entraînement](./composer/train_model/04-lire-le-monitoring-ml.md)
- [Comprendre le calcul du modèle](./cloud-run/smartgrid-train-price/01-lire-les-versions-silver.md)

### 3. Les messages IoT

Le simulateur envoie des mesures de 2018 une par une à Pub/Sub. Un service Cloud Run les contrôle, estime leur prix, les écrit dans Silver et sauvegarde le résultat.

- [Commencer : lire le fichier du simulateur](./cloud-run/smartgrid-iot-simulator/01-lire-la-source-et-la-position.md)
- [Suivre le message dans le service](./cloud-run/smartgrid-iot-processor/01-recevoir-et-identifier-le-message.md)

### 4. La publication dans Gold

Gold cherche les sauvegardes confirmées, lit les lignes correspondantes dans Silver et les prépare pour les rapports.

- [Commencer : choisir les sauvegardes prêtes](./composer/publish_gold/01-selectionner-les-sauvegardes-confirmees.md)
- [Voir la tâche Airflow de Gold](./composer/publish_gold/04-dag-publish-gold.md)

## Les mots utiles

| Mot | Explication |
| --- | --- |
| Cloud Storage ou GCS | Le service où le projet garde ses fichiers. Un **bucket** est un espace de stockage ; une adresse commence par `gs://`. |
| BigQuery | Le service où le projet garde et interroge ses tables. Un **dataset** est un groupe de tables. |
| Composer et Airflow | Composer héberge Airflow, qui lance les tâches dans l’ordre prévu. |
| DAG | La liste des tâches Airflow et leur ordre. |
| Job Cloud Run | Un programme lancé pour un travail précis, qui s’arrête ensuite. |
| Service Cloud Run | Un programme qui reçoit des demandes, ici les messages Pub/Sub. |
| Pub/Sub | Le service qui reçoit et distribue les messages. Un **topic** reçoit les messages ; un **abonnement** indique où les livrer. |
| JSON / NDJSON | JSON représente des données par noms et valeurs ; NDJSON contient un objet JSON par ligne de fichier. |
| CSV | Un fichier texte avec des colonnes séparées et plusieurs lignes. |
| SQL | Le langage utilisé ici pour demander à BigQuery de lire ou modifier des tables. |
| Manifeste | Un petit fichier qui décrit des résultats et indique où les trouver. |
| MERGE | Une requête BigQuery qui cherche des lignes existantes et applique les changements prévus. |
| SCD 2 | Une façon de garder les anciennes versions d’une mesure après une correction. |

## Comment lire le suivi ?

La table `ops_smartgrid.pipeline_runs` est le journal des traitements. Dans chaque fiche, la dernière section indique quel `pipeline_name` et quel `step` chercher.

- `pipeline_name` : le nom du parcours.
- `step` : l’étape enregistrée.
- `status` : le résultat, par exemple `SUCCEEDED` pour un succès ou `FAILED` pour un échec.
- `run_id` : l’identifiant du lot ou du passage, selon le parcours.
- `event_id` : l’identifiant d’un message IoT.
- `gcs_uri` : l’adresse d’un fichier ou dossier utile, quand elle est renseignée.
- `error_message` : le message d’erreur, quand il a pu être enregistré.

La table `ops_smartgrid.data_quality_rejects` contient les raisons des rejets de données. Si l’écriture du suivi échoue elle-même, consulte aussi les logs Airflow ou Cloud Run.

### Exemple : chercher un lot

Dans BigQuery, remplace `<PROJET>` par ton projet et `<LOT>` par l’identifiant du lot :

```sql
SELECT pipeline_name, step, status, started_at, rows_read, rows_written,
       rows_rejected, duplicate_rows, gcs_uri, error_message
FROM `<PROJET>.ops_smartgrid.pipeline_runs`
WHERE (pipeline_name = 'load_history' AND run_id = '<LOT>')
   OR (pipeline_name = 'publish_gold' AND step = 'publish_backup' AND run_id = 'batch__<LOT>')
ORDER BY started_at, finished_at;
```

Cette requête montre les étapes du lot et, s’il existe, son reçu Gold.

### Exemple : chercher un message IoT

Remplace `<PROJET>` et `<EVENT_ID>` :

```sql
SELECT pipeline_name, run_id, step, status, started_at, finished_at,
       model_version, gcs_uri, error_message
FROM `<PROJET>.ops_smartgrid.pipeline_runs`
WHERE event_id = '<EVENT_ID>'
ORDER BY started_at, finished_at;
```

Pour connaître la raison d’un rejet :

```sql
SELECT rejected_at, rule_id, field_name, reason, gcs_uri
FROM `<PROJET>.ops_smartgrid.data_quality_rejects`
WHERE event_id = '<EVENT_ID>'
ORDER BY rejected_at;
```

## Que regarder dans la table de suivi ?

Le guide lui-même n’écrit aucune ligne. Pour choisir le bon `step` :

| `pipeline_name` | Exemples de `step` |
| --- | --- |
| `load_history` | `detect_batches`, `clean_history`, `merge_silver`, `backup_silver` |
| `train_model` | `check_silver`, `spark_train`, `register_model`, `release_model` |
| `iot_simulator` | `publish` |
| `iot_process` | `quality`, `predict_price`, `merge_silver`, `backup_silver` |
| `publish_gold` | `publish`, `publish_backup` |

Une action n’a pas toujours sa propre ligne. La fiche de l’étape précise alors quel bilan consulter.

[Schéma d’architecture](../architecture.md) · [Dictionnaire de données](../dictionnaire-donnees.md) · [Étapes de déploiement](../etapes/)

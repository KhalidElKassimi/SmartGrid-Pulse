# SmartGrid Pulse : le pipeline en schémas

Ce guide montre comment une mesure d'électricité et de météo arrive dans le projet, est contrôlée, enregistrée, puis affichée dans un rapport.

Les schémas décrivent le code prévu, pas l'état réel des ressources GCP. Les exemples sont fictifs.

## Comment lire les schémas

Chaque boîte contient :

- **le titre** : ce qui se passe ;
- **Qui** : le programme qui exécute l'étape ;
- **Appel** : le service Google Cloud sollicité ;
- **Mécanisme** : la règle qui rend l'étape sûre à relancer (génération, checkpoint, manifeste, précondition) ;
- **Exemple** : un cas concret ;
- **Suivi** : le `step` à chercher dans `ops_smartgrid.pipeline_runs`.

Les flèches indiquent l'ordre. Une flèche vers **Rejet** n'apparaît que si un contrôle échoue.

Abréviations : **BATCH** = `gs://smartgrid-pulse-v2-aya-batch-work`, **IOT** = `gs://smartgrid-pulse-v2-aya-iot`, **ML** = `gs://smartgrid-pulse-v2-aya-ml`.

### Qui exécute quoi

| Programme | Rôle |
| --- | --- |
| **Composer (Airflow)** | Lance les étapes dans l'ordre. Ses tâches Python appellent les API Cloud Storage, BigQuery, Cloud Run et Vertex AI. |
| **Job Cloud Run** | Démarre, fait son travail, puis s'arrête (nettoyage batch, entraînement, simulateur IoT). |
| **Service Cloud Run** | Attend des requêtes HTTP (processeur IoT, qui reçoit chaque message de Pub/Sub). |
| **Pub/Sub** | Transporte les messages du simulateur vers le processeur. |

**Le point clé :** BigQuery n'exécute rien tout seul. Un programme (Composer ou un service Cloud Run) envoie la requête SQL à l'API BigQuery, qui l'exécute et renvoie le résultat.

### Les mécanismes qui rendent les relances sûres

| Mécanisme | Ce que ça garantit |
| --- | --- |
| **Génération GCS** | Chaque version d'un fichier a un numéro. Un fichier remplacé est traité comme un nouveau lot. |
| **Checkpoint** | Le simulateur sait où reprendre dans le fichier source. |
| **Manifeste** | Un fichier écrit en dernier. Sa présence dit que les résultats sont complets. |
| **Précondition** (`if_generation_match=0`) | Un fichier n'est écrit qu'une fois : deux écritures concurrentes ne s'écrasent pas. |
| **Identifiant de job fixe** (IoT) | Une livraison répétée retrouve le même job BigQuery, sans doublon. |
| **Fichier `done.json`** | Un événement déjà terminé est ignoré. |

### Les zones de données

| Zone | Rôle |
| --- | --- |
| **Bronze** | Données brutes, telles qu'elles arrivent. |
| **Staging** | Zone de travail avant l'écriture finale. |
| **Silver** | Mesures contrôlées. Les corrections batch y sont historisées (SCD 2). |
| **Gold** | Mesures prêtes pour l'analyse et les rapports. |

### La table de suivi

`ops_smartgrid.pipeline_runs` est le journal des traitements. Elle ne contient pas les mesures : elle indique quel lot ou événement a été traité et si chaque étape a réussi. Exemple : `step = backup_silver` et `status = SUCCEEDED` signifient qu'une sauvegarde Silver est confirmée.

---

## 1. Batch : traiter un fichier historique

Un CSV historique est copié, nettoyé, contrôlé, puis fusionné dans Silver. Le DAG `load_history` tourne chaque nuit à 02 h.

```mermaid
flowchart TD
    B1["1. Dépôt du CSV dans GCS, zone Bronze<br/>Déposé par Terraform<br/>Chaque version du fichier a un numéro de génération GCS<br/><i>Exemple : mesures.csv, génération 124</i>"]

    B2["2. Détection des nouveaux fichiers<br/>Qui : Composer, code Python du DAG load_history<br/>Appel : API Cloud Storage (liste) et API BigQuery (lots déjà suivis)<br/>Mécanisme : run_id = SHA-256 de (chemin + génération)<br/>Un run_id déjà suivi est ignoré. Un lot interrompu est repris.<br/>Suivi : detect_batches"]

    B3["3. Copie figée du fichier (snapshot_input)<br/>Qui : Composer<br/>Appel : API Cloud Storage (copy_blob)<br/>Mécanisme : précondition sur la génération 124 et destination absente<br/>Copie vers batch/RUN_ID/bronze/date=.../input.csv<br/>Suivi : snapshot_input"]

    B4["4. Lancement du nettoyage<br/>Qui : Composer lance le job Cloud Run smartgrid-batch-clean-history<br/>Appel : API Cloud Run (jobs:run), puis attente de l'opération<br/>Mécanisme : si manifest.json existe déjà, le job ne refait rien<br/>PySpark : espaces retirés, types convertis, pays en majuscules<br/>Règles : batch/quality_rules.yaml"]

    B5["5. Contrôle qualité et manifeste (dans le même job)<br/>Qui : le job Cloud Run<br/>Great Expectations et PySpark : champs requis, pays, dates 2015 à 2017, heure entière, bornes<br/>Doublons exacts retirés. Même clé avec valeurs différentes : rejet.<br/>Parquet (acceptées) et JSON (rejets) écrits dans un dossier propre à l'exécution<br/>Dernier fichier écrit : manifest.json, une seule fois<br/><i>Exemple : humidité de 120 % rejetée.</i><br/>Suivi : clean_history"]

    B6["6. Chargement dans Staging<br/>Qui : Composer lit manifest.json<br/>Appel : API BigQuery (job de chargement depuis GCS)<br/>Acceptées : batch_observations_clean. Rejets : batch_quality_rejects.<br/>Contrôle : lignes chargées = rows_accepted du manifeste<br/>Suivi : load_staging"]

    B7["7. Fusion dans Silver (SCD 2)<br/>Qui : Composer envoie merge_silver.sql<br/>Appel : API BigQuery (job de requête MERGE)<br/>Vérifie : une ligne par pays et heure dans Staging, aucun conflit dans Silver<br/>Compare à la version courante (pays + heure, is_current = TRUE)<br/>Valeur identique : rien. Valeur différente : ancienne fermée (valid_to), nouvelle insérée (valid_from).<br/><i>Exemple : charge de 25 000 à 25 200 MW.</i><br/>Suivi : merge_silver, puis merge_job"]

    B8["8. Sauvegarde de Silver (backup_silver.sql)<br/>Qui : Composer<br/>Appel : API BigQuery (EXPORT DATA en Parquet)<br/>Exporte les versions modifiées vers un dossier attempt=ID propre à l'essai<br/>Écrit manifest.json de sauvegarde (snapshot_at, lignes, chemin)<br/>Suivi : backup_silver (confirme le lot pour Gold)"]

    R["Rejets<br/>Fichiers rejects dans GCS, écrits par le job Cloud Run<br/>Qui : Composer<br/>Appel : API BigQuery (MERGE avec reject_id)<br/>Une ligne par rejet dans ops_smartgrid.data_quality_rejects<br/>Suivi : clean_history"]

    B1 --> B2 --> B3 --> B4 --> B5 --> B6 --> B7 --> B8
    B5 -->|"lignes invalides"| R
```

### Ce qu'il faut savoir

- **Pourquoi la génération compte :** si le fichier est remplacé dans GCS, sa génération change. Composer le traite comme un nouveau lot, même si le chemin est le même.
- **Pourquoi le manifeste est le dernier fichier :** Composer ne charge les résultats que si `manifest.json` existe. Un job interrompu avant cette écriture n'est donc jamais chargé à moitié.
- **Silver ne change que pour les lignes modifiées :** si une seule charge change, une seule version est fermée et une seule est créée.

### Exemple : modifier une seule ligne du CSV

Le fichier CSV est remplacé. Toutes les lignes sont identiques, sauf la charge de l'Espagne à 08 h, qui passe de 25 000 à 25 200 MW.

1. GCS donne une nouvelle génération au fichier : Composer le traite comme un nouveau lot.
2. Le job Cloud Run lit et contrôle **tout** le fichier.
3. BigQuery compare chaque ligne à Silver sur **pays + heure**.
4. Pour l'Espagne à 08 h, l'ancienne version est fermée à 25 000 MW et une nouvelle version courante est créée à 25 200 MW.

**Principe SCD 2 :** l'historique est conservé avec `valid_from`, `valid_to` et `is_current`. On peut retrouver la valeur connue à un instant passé.

[Détection du batch](./composer/load_history/01-detecter-les-csv-bronze.md) · [Nettoyage](./cloud-run/smartgrid-batch-clean-history/02-normaliser-et-controler-les-lignes.md) · [Historisation SCD 2](./composer/load_history/04-appliquer-le-merge-scd2.md)

---

## 2. IoT : traiter une mesure à la fois

Le flux IoT a **deux programmes Cloud Run différents** :

- le **simulateur** (`smartgrid-iot-simulator`), un *job* qui lit le fichier et envoie chaque ligne ;
- le **processeur** (`smartgrid-iot-processor`), un *service* qui traite chaque message reçu.

```mermaid
flowchart TD
    subgraph SIM["Simulateur : job Cloud Run smartgrid-iot-simulator"]
        direction TB
        S1["1. Vérifier et lire la source<br/>Qui : le simulateur<br/>Appel : API Cloud Storage (NDJSON et checkpoint)<br/>Refuse de démarrer sans manifeste de modèle approuvé<br/>Identifiant du flux = SHA-256 de (adresse + génération)<br/>Lit le checkpoint, saute les lignes déjà confirmées<br/><i>Exemple : checkpoint à 41, il lit la ligne 42.</i>"]
        S2["2. Publier et confirmer, ligne par ligne<br/>Qui : le simulateur<br/>Appel : API Pub/Sub (topic grid-telemetry-topic)<br/>Attend la confirmation (message_id), écrit le reçu line=42.json s'il n'existe pas<br/>Met le checkpoint à jour avec une précondition de génération<br/>Suivi : publish (un seul enregistrement en fin de passage)"]
        S1 --> S2
    end

    PS["Topic Pub/Sub grid-telemetry-topic<br/>Reçoit le message publié par le simulateur<br/>Chaque abonnement reçoit sa propre copie"]
    BRZ["Abonnement grid-telemetry-bronze-bq<br/>Qui : Pub/Sub, sans code Python<br/>Appel : API BigQuery (écriture native)<br/>Écrit chaque message dans la table Bronze IoT<br/>Indépendant du processeur : écrit même si le message est rejeté"]
    ARC["Abonnement grid-telemetry-bronze-gcs<br/>Qui : Pub/Sub, sans code Python<br/>Appel : API Cloud Storage<br/>Archive dans raw/iot/date=... au format Avro (60 s au plus)"]
    PUSH["Abonnement de push HTTP vers le processeur<br/>Si la réponse n'est pas un succès (204), Pub/Sub renvoie le message"]

    subgraph PROC["Processeur : service Cloud Run smartgrid-iot-processor"]
        direction TB
        P3["3. Décoder et identifier<br/>Qui : le processeur (POST /)<br/>Décode le message base64 en JSON<br/>identity.json = empreinte du contenu<br/>Même event_id avec un autre contenu : rejet<br/>done.json déjà présent : ignoré (deduplication SKIPPED)<br/>Normalise : heure en UTC, nombres, pays en majuscules<br/><i>Exemple : es devient ES.</i>"]
        P4["4. Contrôle qualité (si pas de copie préparée)<br/>Qui : le processeur<br/>Appel : Great Expectations et pandas, règles batch et IoT (YAML)<br/>Champs requis, année 2018, heure entière, prix de la veille présent, bornes<br/>Une copie préparée existante est réutilisée, sans nouveau contrôle<br/><i>Exemple : humidité de 65 % acceptée.</i><br/>Suivi : quality"]
        P5["5. Préparation dans Staging<br/>Qui : le processeur<br/>Appel : API BigQuery (MERGE prepare_event.sql)<br/>Mécanisme : job_id fixe dérivé de l'event_id, donc une relance ne crée pas de doublon<br/>Écrit iot_prepared dans GCS, puis la ligne dans iot_observations_clean<br/>Suivi : stage_observation"]
        P6["6. Estimation du prix<br/>Qui : le processeur<br/>Appel : API Cloud Storage (current.json, puis le modèle indiqué)<br/>Estime le prix de la même heure, écrit prediction.json s'il n'existe pas<br/><i>Exemple : 55 €/MWh pour 08 h.</i><br/>Suivi : predict_price"]
        P7["7. Fusion dans Silver<br/>Qui : le processeur<br/>Appel : API BigQuery (MERGE merge_iot_silver.sql, job_id fixe)<br/>Pays + heure libres : insertion avec source SIMULATED_IOT et event_id<br/>Même event_id : rien de nouveau<br/>Autre source ou autre événement : rejet (silver_hour_conflict)<br/><i>Exemple : ES à 08 h est libre, evt-42 est inséré.</i><br/>Suivi : merge_silver"]
        P8["8. Sauvegarde, confirmation et déclenchement de Gold<br/>Qui : le processeur<br/>Appel : API BigQuery (relecture) et API Cloud Storage (écriture)<br/>Écrit observation.ndjson puis manifest.json (sauvegarde Silver)<br/>Demande à Composer de lancer publish_gold (API Airflow, dag_run_id = iot__evt-42)<br/>Réponse 409 = déjà lancé, considérée comme réussie<br/>Écrit done.json en dernier<br/>Suivi : backup_silver, puis trigger_gold"]
        P3 --> P4 --> P5 --> P6 --> P7 --> P8
    end

    REJ["Rejet : message accepté, réponse 204<br/>Qui : le processeur<br/>Écrit iot_rejected/.../reject=ID.json avec le motif<br/>Appel : API BigQuery (MERGE dans data_quality_rejects, clé reject_id)<br/><i>Exemple : une heure à 08 h 15 est rejetée.</i>"]
    ERR["Erreur technique : réponse 503<br/>Pub/Sub renvoie le message plus tard<br/>Suivi : process_event / FAILED"]

    S2 --> PS
    PS --> PUSH --> P3
    PS --> BRZ
    PS --> ARC
    P3 -->|"normalisation impossible"| REJ
    P4 -->|"contrôle qualité échoué"| REJ
    P3 -->|"erreur BigQuery ou GCS"| ERR
    P8 -->|"erreur BigQuery ou GCS"| ERR
```

### Ce qu'il faut savoir

- **Confirmation Pub/Sub ≠ traitement :** la confirmation veut dire que le message est accepté. Le processeur ne l'a pas encore traité.
- **Le processeur ne lance pas Gold :** il demande à Composer de le faire. `trigger_gold / SUCCEEDED` veut dire que la demande est acceptée, pas que Gold a fini.
- **Réponse HTTP = sort du message :** 204 = message traité ou rejeté, à ne pas renvoyer. 503 = erreur technique, à renvoyer.

**Checkpoint du simulateur :** `iot_published/checkpoints/<stream>.json`. Le champ `line` est la dernière ligne confirmée par Pub/Sub.

**Reçu par ligne :** `iot_published/date=<DATE>/stream=<STREAM>/line=<N>.json`.

[Détail du simulateur](./cloud-run/smartgrid-iot-simulator/01-lire-la-source-et-la-position.md) · [Qualité IoT](./cloud-run/smartgrid-iot-processor/02-normaliser-et-controler-le-message.md) · [Écriture Silver IoT](./cloud-run/smartgrid-iot-processor/05-fusionner-la-mesure-dans-silver.md)

---

## 3. Machine learning : apprendre puis choisir un modèle

Le modèle apprend à estimer le prix de l'électricité à partir des données historiques. Le service IoT l'utilise ensuite.

```mermaid
flowchart TD
    M1["1. Prendre le dernier lot batch sauvegardé (chaque jour à 05 h)<br/>Qui : Composer<br/>Appel : API BigQuery (silver_snapshot.sql)<br/>Repère l'heure de sauvegarde la plus récente d'un lot batch<br/>Identifiant de l'essai : empreinte de cette heure et de la version du code<br/>Même identifiant que le dernier essai : arrêt (SKIPPED)<br/>Sauf le 1er du mois : arrêt si une évaluation existe (sauf lancement manuel)<br/>Écrit les entrées figées dans ml_training/inputs/ID_ESSAI.json<br/>Suivi : check_silver"]

    M2["2. Lancement du job smartgrid-train-price<br/>Qui : Composer<br/>Appel : API Cloud Run (jobs:run) avec les arguments (snapshot, features, modèle actif)<br/>Attend la fin de l'opération, avec un délai maximal<br/>Suivi : aucun (voir spark_train)"]

    M3["3. Lecture et préparation (dans le job)<br/>Qui : le job<br/>Appel : API BigQuery (training_rows.sql)<br/>Lignes batch de 2015 à 2017, valides au snapshot (valid_from ≤ snapshot, valid_to vide ou après)<br/>Avec prix réel et prix annoncé la veille<br/>Spark : heure en cycle, météo, écart de charge<br/>2015 et 2016 pour apprendre, 2017 pour tester<br/>Suivi : spark_train"]

    M4["4. Entraînement Spark ML (dans le job)<br/>Un GBTRegressor estime la correction au prix annoncé la veille<br/>Au moins 1 000 lignes pour apprendre et 1 000 pour tester<br/><i>Exemple : 50 + 4 donne 54 €/MWh.</i>"]

    M5["5. Évaluation sur 2017 (dans le job)<br/>MAE = erreur absolue moyenne. RMSE = pénalise les grosses erreurs.<br/>Référence 1 : prix annoncé. Référence 2 : modèle actif, s'il existe.<br/>Approuvé si, pour chaque référence : MAE strictement plus petite ET RMSE plus petite ou égale<br/>Vérifie que l'export JSON reproduit le modèle natif<br/>Écrit report.json<br/>Suivi : spark_train (scores, approved)"]

    M6["6. Enregistrement du candidat<br/>Qui : Composer<br/>Appel : API Vertex AI Model Registry (upload_model)<br/>Enregistré même s'il est refusé<br/>Suivi : register_model"]

    DEC{"approved = vrai ?"}

    M7A["7a. Activation du candidat<br/>Qui : Composer<br/>Appel : API Cloud Storage<br/>Écrit ml_release/current.json si ce n'est pas déjà ce trial<br/>Écrit last_evaluation.json<br/>Décision : PROMOTE_CANDIDATE<br/>Suivi : release_model"]

    M7B["7b. Modèle actif conservé<br/>Qui : Composer<br/>current.json reste inchangé<br/>Écrit last_evaluation.json<br/>Décision : KEEP_ACTIVE, ou NO_APPROVED_MODEL s'il n'y a pas de modèle actif<br/>Suivi : release_model"]

    M8["8. Utilisation par le service IoT<br/>Qui : le processeur IoT<br/>Appel : API Cloud Storage (lit current.json, puis le predictor_uri indiqué)"]

    M1 --> M2 --> M3 --> M4 --> M5 --> M6 --> DEC
    DEC -->|"oui"| M7A --> M8
    DEC -->|"non"| M7B --> M8
```

### Ce qu'il faut savoir

- **Pourquoi un `trial_id` :** le même lot de données et la même version du code donnent le même essai. Un essai déjà évalué n'est pas refait.
- **Pourquoi `ml_training/inputs/` :** les entrées sont figées dans un fichier. Si le job est relancé, il reprend exactement les mêmes entrées.
- **Un modèle refusé reste enregistré :** il apparaît dans le registre, mais `current.json` ne change pas.

**Principes :**

- **Snapshot** : `valid_from` et `valid_to` permettent de relire les versions Silver valides à un instant donné. Ce n'est pas la date de mesure.
- **Test chronologique** : apprendre sur 2015–2016 et tester sur 2017 évite de tester sur des heures déjà vues.

[Choix du snapshot](./composer/train_model/01-choisir-le-snapshot-silver.md) · [Entraînement et métriques](./cloud-run/smartgrid-train-price/03-entrainer-et-evaluer-les-composants.md) · [Activation](./composer/train_model/03-enregistrer-et-activer-un-modele.md)

---

## 4. Gold : les données prêtes pour le rapport

Gold est la partie que Looker Studio affiche. Une donnée n'arrive dans Gold que si sa sauvegarde dans Silver est confirmée. Gold lit les lignes dans Silver, pas les fichiers de sauvegarde.

Le DAG `publish_gold` tourne toutes les 5 minutes. Le processeur IoT peut aussi le lancer dès qu'un événement est sauvegardé. Toutes les étapes sont faites par **une seule requête SQL** envoyée à BigQuery.

```mermaid
flowchart TD
    G1["1. Chercher les sauvegardes prêtes<br/>Qui : Composer (DAG publish_gold)<br/>Une sauvegarde prête = un lot batch ou un événement IoT dont la sauvegarde est confirmée<br/><i>Exemple : evt-42 est prêt.</i>"]

    G2["2. Ignorer celles déjà publiées<br/>Une sauvegarde qui a déjà un reçu publish_backup est ignorée<br/>S'il n'en reste aucune : arrêt, Gold ne change pas"]

    G3["3. Récupérer les lignes dans Silver<br/>Batch : les lignes créées par ce lot<br/>IoT : la ligne de cet événement"]

    G4{"Le nombre de lignes trouvées<br/>est-il celui annoncé ?"}

    G5["4. Mettre à jour Gold<br/>Garder la version la plus récente par pays et heure<br/>Mettre à jour la table principale Fact_Energy_KPI et les 9 tables de détails<br/><i>Exemple : la mesure ES à 08 h entre dans Gold.</i>"]

    G6["5. Écrire les reçus publish_backup<br/>Dans la même opération que la mise à jour<br/>Si une étape échoue, tout est annulé"]

    G7["6. Écrire le bilan publish<br/>Nombre de lignes lues, écrites, et de sauvegardes publiées"]

    G8["7. Looker Studio affiche Gold<br/>Il lit la vue vw_demand_weather<br/><i>Exemple : la charge de ES à 08 h.</i>"]

    STOP["Arrêt : publish FAILED<br/>Gold n'est pas modifié"]

    G1 --> G2 --> G3 --> G4
    G4 -->|"oui"| G5 --> G6 --> G7 --> G8
    G4 -->|"non"| STOP
```

### Ce qu'il faut savoir

- **Le reçu évite les doublons :** chaque sauvegarde n'est publiée qu'une fois.
- **Une sauvegarde reçue tard est quand même publiée :** le DAG regarde si le reçu existe, pas la date du lot.
- **Prix réel ou estimé :** la colonne `source` indique si la ligne vient du batch (prix réel) ou de l'IoT (estimation).

**Modèle en étoile :** la table principale contient une ligne par pays et par heure. Les tables de détails décrivent chaque ligne : la date, la température, etc.

[Sélection des sauvegardes](./composer/publish_gold/01-selectionner-les-sauvegardes-confirmees.md) · [Faits et dimensions](./composer/publish_gold/02-charger-les-dimensions-et-la-table-de-faits.md)

---

## 5. Deux notions data à retenir

### SCD 1 ou SCD 2 ?

| Principe | Exemple : charge de 25 000 à 25 200 MW | Dans le projet |
| --- | --- | --- |
| **SCD 1** | La nouvelle valeur remplace l'ancienne. L'ancienne est perdue. | Dans Gold, un fait est remplacé par la version Silver la plus récente. |
| **SCD 2** | L'ancienne valeur est fermée, une nouvelle version est ajoutée. | Silver garde l'historique des corrections batch (`valid_from`, `valid_to`, `is_current`). |

### Fonction de fenêtre : choisir la ligne la plus récente

Une **fonction de fenêtre** calcule un rang dans un groupe de lignes. Gold l'utilise pour garder une seule version par pays et heure :

```sql
SELECT *
FROM confirmed_rows
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY country_code, timestamp_utc
  ORDER BY valid_from DESC, backup_id
) = 1;
```

- `PARTITION BY` forme les groupes (un par pays et heure).
- `ORDER BY` met la version la plus récente en premier.
- `QUALIFY` garde la ligne de rang 1.
- `backup_id` départage les égalités.

Ce n'est pas `window_start` ni `window_end`, qui sont les bornes d'une période de mesures.

---

## 6. Retrouver une exécution dans le monitoring

Dans BigQuery, remplacez `<PROJET>` et `<IDENTIFIANT>` par le projet et le `run_id` ou l'`event_id` recherché :

```sql
SELECT pipeline_name, run_id, event_id, step, status,
       started_at, finished_at, snapshot_at,
       rows_read, rows_written, rows_rejected, duplicate_rows,
       model_version, gcs_uri, error_message, metrics
FROM `<PROJET>.ops_smartgrid.pipeline_runs`
WHERE run_id = '<IDENTIFIANT>' OR event_id = '<IDENTIFIANT>'
ORDER BY started_at, finished_at;
```

Les reçus Gold utilisent `batch__<run_id>` pour un lot, ou `iot__<event_id>` pour un événement. Pour les motifs de rejet, consultez aussi `ops_smartgrid.data_quality_rejects`.

[Autres requêtes de suivi](./README.md#comment-lire-le-suivi) · [Architecture](../architecture.md) · [Dictionnaire de données](../dictionnaire-donnees.md)

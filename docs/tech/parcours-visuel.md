# SmartGrid Pulse : le pipeline expliqué simplement

Imagine une ligne qui décrit la consommation d'électricité et la météo d'un pays à une heure donnée. Ce guide montre comment cette ligne arrive dans le projet, est contrôlée, enrichie et affichée dans un rapport.

Les schémas décrivent le fonctionnement **prévu par le code**, pas l'état actuel des ressources GCP. Les exemples dans les boîtes sont fictifs : ils servent à illustrer chaque étape.

## Comment lire les schémas ?

Chaque boîte décrit une étape et indique le script ou le SQL qui la réalise. Le nom après **Suivi** est le `step` à chercher dans la table BigQuery `ops_smartgrid.pipeline_runs`. Le tableau juste après chaque schéma explique les conditions et ce qui est enregistré.

La **table de suivi** `ops_smartgrid.pipeline_runs` est le journal des traitements. Elle ne contient pas les mesures du CSV : ses lignes indiquent notamment quel lot ou événement a été traité, quelle étape a été exécutée et si elle a réussi ou échoué. Par exemple, `step = backup_silver` et `status = SUCCEEDED` indiquent qu'une sauvegarde Silver a été confirmée.

Dans les boîtes, **Requête** indique les principales instructions SQL utilisées : `SELECT` lit des lignes, `JOIN` relie des tables, `MERGE` insère ou met à jour selon une condition, `INSERT` ajoute des lignes et `EXPORT DATA` écrit des fichiers. `ROW_NUMBER` classe des lignes ; `ASSERT` arrête la requête si une condition n'est pas respectée. Les fichiers SQL cités contiennent les requêtes complètes.

Pour raccourcir les chemins dans les graphes, **BATCH** signifie `gs://smartgrid-pulse-v2-aya-batch-work`, **IOT** signifie `gs://smartgrid-pulse-v2-aya-iot` et **ML** signifie `gs://smartgrid-pulse-v2-aya-ml`. `RUN_ID`, `DATE`, `DATE_SOURCE`, `EVENT_ID`, `REJECT_ID`, `STREAM`, `TRIAL_ID`, `EXECUTION` et `ATTEMPT` sont des valeurs propres au traitement, pas des noms fixes. Certains fichiers ou dossiers ne sont écrits que si l'étape réussit ou contient des lignes.

Les lignes de suivi ne sont créées que si l'étape est atteinte. En cas d'erreur, le programme essaie d'enregistrer un statut `FAILED` ; si cette écriture échoue aussi, il faut consulter les logs Airflow ou Cloud Run.

### Les outils en quelques mots

| Outil | À quoi sert-il ici ? |
| --- | --- |
| **Cloud Storage (GCS)** | Garde des fichiers : sources, copies, résultats et modèles. |
| **Cloud Composer / Airflow** | Lance et organise les étapes dans le bon ordre. |
| **Cloud Run** | Exécute les programmes de nettoyage, de simulation, de traitement IoT et d'entraînement. |
| **Pub/Sub** | Transporte les messages du simulateur vers le service IoT. |
| **PySpark** | Prépare les données et calcule certaines métriques. |
| **Great Expectations** | Vérifie les règles de qualité des données. |
| **BigQuery** | Stocke et interroge les tables de données et de suivi. |
| **LightGBM** | Entraîne les modèles qui estiment le prix de l'électricité. |
| **Looker Studio** | Affiche les données Gold dans un rapport. |

### Les zones de données

| Zone | Rôle |
| --- | --- |
| **Bronze** | Données brutes, telles qu'elles arrivent. |
| **Staging** | Zone de travail avant l'écriture finale. |
| **Silver** | Mesures contrôlées ; les corrections batch y sont historisées. |
| **Gold** | Mesures organisées pour l'analyse et les rapports. |

## 1. Batch : traiter un fichier historique

Le batch traite un fichier contenant plusieurs lignes, puis sauvegarde les changements Silver.

```mermaid
flowchart TD
    A["1. Un fichier CSV brut arrive<br/>dans GCS Bronze.<br/>Exemple : mesures.csv."] --> B["2. Composer liste les CSV dans GCS.<br/>Il compare leur chemin et leur génération<br/>aux lots déjà suivis dans BigQuery.<br/>Table de suivi : ops_smartgrid.pipeline_runs.<br/>Pour un lot, metrics garde le chemin source et sa génération ;<br/>Composer compare le run_id calculé à ceux déjà suivis.<br/>Requête : SELECT + ROW_NUMBER par run_id<br/>pour retrouver l'état de chaque lot.<br/>Exemple : mesures.csv, génération 124,<br/>n'a pas encore été traité.<br/>Script : batch/load_history.py<br/>Suivi : detect_batches"]
    B --> C["3. Composer copie la génération choisie.<br/>Il vérifie qu'elle n'a pas changé dans GCS.<br/>La copie va dans le bucket de travail :<br/>smartgrid-pulse-v2-aya-batch-work,<br/>sous batch/RUN_ID/bronze/date=DATE_SOURCE/input.csv.<br/>Exemple : il demande la génération 124,<br/>pas une autre version du fichier.<br/>Script : batch/load_history.py<br/>Suivi : snapshot_input"]
    C --> D["4. Dans un job Cloud Run, PySpark lit<br/>la copie CSV et les règles YAML depuis GCS.<br/>Il enlève les espaces et convertit les types :<br/>par exemple, es devient ES et une charge devient un nombre.<br/>Sortie normalisée dans GCS :<br/>BATCH/batch/RUN_ID/attempts/EXECUTION/normalized/.<br/>Script : batch/clean_history.py<br/>Règles : batch/quality_rules.yaml"]
    D --> DC["5. Dans le même job Cloud Run, PySpark compare<br/>les valeurs aux règles : champs requis, pays, dates et bornes.<br/>Il retire les doublons exacts et rejette les conflits ;<br/>Great Expectations vérifie les lignes acceptées.<br/>Sorties GCS dans BATCH/batch/RUN_ID/attempts/EXECUTION :<br/>accepted/ pour les lignes valides et rejects/ pour les rejets.<br/>Exemple : une humidité de 120 % est rejetée.<br/>Suivi : clean_history"]
    DC --> DM["Le job Cloud Run écrit ensuite un manifeste dans GCS :<br/>un fichier qui indique où trouver les résultats<br/>et combien de lignes ont été lues, acceptées, rejetées<br/>ou comptées comme doublons.<br/>Chemin : BATCH/batch/RUN_ID/manifest.json.<br/>Exemple : le manifeste annonce 8 lignes acceptées.<br/>Écrit en dernier, il indique à Composer<br/>que les résultats sont prêts à être chargés.<br/>Script : batch/clean_history.py"]
    DM --> E["6. Composer lit le manifeste puis charge<br/>les fichiers acceptés et les rejets dans Staging.<br/>Il compare les nombres chargés au manifeste.<br/>BigQuery : les lignes acceptées vont dans<br/>staging_smartgrid.batch_observations_clean ;<br/>les rejets vont dans<br/>staging_smartgrid.batch_quality_rejects.<br/>Exemple : 8 lignes acceptées annoncées<br/>doivent donner 8 lignes chargées.<br/>Script : batch/load_history.py<br/>Suivi : load_staging"]
    E --> F["7. BigQuery compare chaque mesure à la ligne courante<br/>de même pays et heure dans Silver : silver_smartgrid.energy_weather_clean.<br/>Si les valeurs changent, SCD 2 conserve les deux versions.<br/>Requêtes : SELECT + LEFT JOIN pour trouver les changements,<br/>MERGE pour clôturer et INSERT pour créer les versions.<br/>Exemple : la charge passe de 25 000 à 25 200 MW.<br/>SQL : batch/merge_silver.sql<br/>Suivi : merge_silver"]
    F --> G["8. Composer sauvegarde les changements de silver_smartgrid.energy_weather_clean dans GCS.<br/>Requête : EXPORT DATA avec SELECT vers des fichiers Parquet.<br/>Dossier : BATCH/silver/batch/run=RUN_ID/attempt=ATTEMPT/.<br/>Il contient le manifeste et, si des lignes ont changé,<br/>les fichiers Parquet sous date=DATE/.<br/>Exemple : les versions de la mesure corrigée sont exportées.<br/>SQL : batch/backup_silver.sql<br/>Suivi : backup_silver"]
    DC -->|"si des lignes sont invalides"| R["Le job conserve les rejets dans GCS ;<br/>BigQuery enregistre leur détail dans Ops.<br/>Fichiers : BATCH/batch/RUN_ID/attempts/EXECUTION/rejects/.<br/>Table : ops_smartgrid.data_quality_rejects.<br/>Requête : MERGE, avec ROW_NUMBER pour dédupliquer les rejets.<br/>Exemple : le rejet indique le champ humidité et le motif.<br/>Script : batch/clean_history.py<br/>SQL : batch/merge_silver.sql"]
```

| Étape | Comment et sous quelle condition ? | Que trouve-t-on dans le monitoring ? |
| --- | --- | --- |
| **1. Source** | Un CSV historique est déposé dans GCS Bronze. | Pas de `step` pour le dépôt lui-même. |
| **2. Détection** | Composer liste les CSV et calcule un identifiant à partir du chemin et de la génération du fichier. Si le lot est déjà sauvegardé, il l'ignore ; s'il est commencé mais non sauvegardé, il le reprend. | `detect_batches / SUCCEEDED` : nombres de fichiers trouvés, à traiter et repris dans `metrics`. Son `run_id` est celui du passage Airflow. |
| **3. Copie** | Composer copie la génération choisie ou retrouve sa copie existante. Une condition de génération évite de copier une autre version du fichier. | `snapshot_input / SUCCEEDED` : `run_id` du lot, URI de la copie et informations du fichier. |
| **4–5. Normalisation et qualité** | PySpark enlève les espaces, transforme les valeurs vides en valeurs nulles, convertit les types et met le pays en majuscules. Il lit le contrat [`batch/quality_rules.yaml`](../../batch/quality_rules.yaml) avec PyYAML. Les dates doivent être dans la période 2015–2017 et sur une heure entière ; les champs requis et les bornes sont contrôlés. Les doublons exacts sont écartés ; des valeurs différentes pour une même clé sont rejetées. Great Expectations vérifie le lot accepté. | `clean_history / SUCCEEDED` : lignes lues, acceptées, rejetées et doublons, ainsi que l'URI des résultats. Les détails des rejets sont ensuite chargés dans `data_quality_rejects`. |
| **6. Staging** | Composer charge les fichiers acceptés et les rejets dans BigQuery, puis vérifie les nombres chargés. | `load_staging / SUCCEEDED` : compteurs du manifeste et URI des sorties. |
| **7. Silver** | BigQuery compare les lignes par **pays + heure**. Une nouvelle ligne est insérée ; une correction batch crée une nouvelle version ; une ligne inchangée n'en crée pas. Si aucune ligne n'est valide ou si les clés sont en conflit, l'étape échoue. | `merge_silver / SUCCEEDED` : `snapshot_at`, période, nombre de nouvelles versions et compteurs. Après confirmation, Composer écrit aussi `merge_job / SUCCEEDED`. |
| **8. Sauvegarde** | BigQuery exporte les changements Silver dans GCS. Si aucune version n'a changé, le programme écrit quand même un manifeste sans exporter de lignes. | `backup_silver / SUCCEEDED` : URI de sauvegarde, `snapshot_at` et nombre de versions exportées. Cette confirmation rend le lot éligible pour Gold. |

**Manifeste du nettoyage :** le job l'écrit dans GCS à `batch/<RUN_ID>/manifest.json`, après les fichiers de résultats. Il contient notamment `output_uri` et les compteurs ; Composer s'en sert pour retrouver les fichiers à charger et vérifier leurs nombres. Il ne contient pas les lignes elles-mêmes.

**Tables Staging :** `staging_smartgrid.batch_observations_clean` contient les lignes acceptées ; `staging_smartgrid.batch_quality_rejects` contient les rejets. Ce sont deux tables de travail BigQuery, remplies pour chaque lot avant le traitement Silver.

**Principe data : SCD 2.** Si une mesure est corrigée de `25 000` à `25 200 MW`, Silver clôture l'ancienne version et conserve les deux. La nouvelle devient la version courante. Cela permet de retrouver la valeur connue à un instant passé.

**Point de reprise :** le batch ne cherche pas la dernière date de mesure. Il consulte le suivi par identifiant de lot, calculé avec le chemin **et la génération** du fichier. Un fichier remplacé reçoit une nouvelle génération et peut donc être traité.

Pour un lot batch, les lignes de suivi enregistrées par Composer contiennent dans `metrics` le chemin source (`input_uri`) et sa génération (`source_generation`). Elles indiquent aussi le `run_id`, l'étape et son statut. Pour décider si un fichier est déjà suivi, Composer calcule son `run_id` à partir du chemin et de la génération, puis cherche cet identifiant dans les étapes réussies du suivi.

### Exemple : modifier une seule ligne du CSV

Imagine que tu remplaces dans GCS le CSV déjà traité par une nouvelle version. Toutes les lignes sont identiques, sauf la charge de l'Espagne à 08 h, qui passe de `25 000` à `25 200 MW`.

1. **GCS et Composer** : le fichier remplacé a une nouvelle génération. Composer l'identifie donc comme un nouveau lot.
2. **Cloud Run et PySpark** : le job lit et contrôle **tout le CSV**, puis Composer charge les lignes acceptées dans BigQuery Staging.
3. **BigQuery, entre Staging et Silver** : la requête [`batch/merge_silver.sql`](../../batch/merge_silver.sql) cherche, pour chaque ligne de Staging, la ligne Silver courante ayant le même `country_code` et le même `timestamp_utc`. Elle compare ensuite les valeurs de la mesure : charge, prix, météo, etc.
4. **Résultat dans Silver** : les lignes identiques ne sont pas réinsérées. Pour la ligne modifiée, BigQuery clôture la version à `25 000 MW` et insère une nouvelle version courante à `25 200 MW`, selon le principe SCD 2.

Le fichier entier est donc **relu et contrôlé**, mais seule la ligne modifiée crée une nouvelle version Silver dans cet exemple. Une ligne avec une clé absente de Silver serait également insérée. Cela suppose que les lignes passent les contrôles et qu'il n'y ait pas de conflit de clé.

[Détection du batch](./composer/load_history/01-detecter-les-csv-bronze.md) · [Nettoyage](./cloud-run/smartgrid-batch-clean-history/02-normaliser-et-controler-les-lignes.md) · [Historisation SCD 2](./composer/load_history/04-appliquer-le-merge-scd2.md)

## 2. IoT : traiter une mesure à la fois

Le simulateur lit un fichier de mesures de 2018 et envoie un message par ligne. Le service IoT traite chaque message séparément.

```mermaid
flowchart TD
    A["1. Le simulateur, un job Cloud Run, lit le fichier NDJSON dans GCS.<br/>Source : gs://smartgrid-pulse-v2-aya-raw-bronze/<br/>raw/iot/events_2018.ndjson.<br/>Il retrouve le checkpoint associé au chemin<br/>et à la génération, puis lit après la dernière ligne confirmée.<br/>Checkpoint : gs://smartgrid-pulse-v2-aya-iot/<br/>iot_published/checkpoints/STREAM.json.<br/>Exemple : après la ligne 41, il lit la ligne 42.<br/>Script : iot/simulate.py"] --> B["2. Le job Cloud Run publie chaque mesure dans Pub/Sub.<br/>Quand Pub/Sub confirme, il renvoie un message_id.<br/>Le job écrit dans GCS un reçu JSON pour cette ligne,<br/>avec line, event_id et message_id.<br/>Reçu : IOT/iot_published/date=DATE/stream=STREAM/line=42.json.<br/>Puis il met à jour IOT/iot_published/checkpoints/STREAM.json.<br/>Exemple : après confirmation de la ligne 42,<br/>le reçu est enregistré et le checkpoint passe à 42.<br/>Script : iot/simulate.py<br/>Suivi : publish en fin de passage"]
    B --> C["3. Le service Cloud Run décode le message et vérifie son event_id.<br/>Python convertit l'heure en UTC et les nombres,<br/>enlève les espaces et met le pays en majuscules.<br/>Identité : IOT/iot_state/EVENT_ID/identity.json.<br/>Si la normalisation réussit, copie dans GCS :<br/>IOT/iot_normalized/date=DATE/event=EVENT_ID/observation.json.<br/>Exemple : le pays es devient ES.<br/>Scripts : iot/service.py et iot/quality.py"]
    C --> CC["4. Dans le service Cloud Run, Python vérifie<br/>la période et la version du message.<br/>Si aucune copie préparée n'existe, le service effectue<br/>un contrôle qualité de la ligne :<br/>Great Expectations et pandas contrôlent les champs et bornes.<br/>Les règles viennent des YAML batch et IoT ;<br/>une copie déjà préparée peut être réutilisée.<br/>Exemple : 65 % d'humidité respecte les bornes.<br/>Règles : batch/quality_rules.yaml et iot/quality_rules.yaml<br/>Suivi : quality"]
    CC --> D["5. Le service Cloud Run conserve la ligne dans GCS<br/>et la charge dans Staging BigQuery (staging_smartgrid.iot_observations_clean) avec un MERGE.<br/>Copie : IOT/iot_prepared/date=DATE/event=EVENT_ID/observation.json.<br/>Requête : MERGE sur event_id et timestamp_utc ;<br/>INSERT si la ligne n'existe pas.<br/>Exemple : il prépare l'événement evt-42.<br/>Script : iot/service.py<br/>SQL : iot/prepare_event.sql<br/>Suivi : stage_observation"]
    D --> E["6. Le service Cloud Run lit current.json dans GCS,<br/>puis charge le modèle à l'adresse predictor_uri<br/>pour estimer le prix de la même heure.<br/>Prédiction : IOT/iot_predictions/date=DATE/event=EVENT_ID/prediction.json.<br/>Exemple : le modèle estime 55 euros par MWh à 08 h.<br/>Scripts : iot/service.py et ml/price_predictor.py<br/>Suivi : predict_price"]
    E --> F["7. BigQuery cherche la ligne courante de même pays et heure dans Silver : silver_smartgrid.energy_weather_clean.<br/>Si la clé est libre, il insère la mesure ;<br/>sinon le service vérifie que c'est le même event_id.<br/>Requêtes : MERGE avec INSERT si la clé est libre,<br/>puis SELECT pour relire la ligne courante.<br/>Exemple : si ES à 08 h est libre, evt-42 est inséré.<br/>Script : iot/service.py<br/>SQL : iot/merge_iot_silver.sql<br/>Suivi : merge_silver"]
    F --> G["8. Le service Cloud Run relit la ligne dans silver_smartgrid.energy_weather_clean<br/>et la sauvegarde dans GCS.<br/>Dossier : IOT/silver/iot/date=DATE/event=EVENT_ID/,<br/>avec observation.ndjson et manifest.json.<br/>Exemple : il sauvegarde la ligne de evt-42 dans GCS.<br/>Script : iot/service.py<br/>Suivi : backup_silver"]
    C -->|"si la normalisation échoue"| R["Le service conserve le contenu et le motif du rejet.<br/>Fichier : IOT/iot_rejected/date=DATE/reject=REJECT_ID.json.<br/>Requête : MERGE sur reject_id ; INSERT si absent.<br/>Exemple : une heure à 08 h 15 est rejetée.<br/>Script : iot/service.py<br/>SQL : iot/reject_event.sql"]
    CC -->|"si le contrôle échoue"| R
```

| Étape | Comment et sous quelle condition ? | Que trouve-t-on dans le monitoring ? |
| --- | --- | --- |
| **1. Lecture** | Le simulateur vérifie qu'un manifeste de modèle actif existe, lit le fichier GCS et cherche son point de reprise. | Pas de `step` séparé pour la lecture du fichier ou du point de reprise. |
| **2. Publication** | Pour chaque ligne non vide après la position enregistrée, le simulateur publie dans Pub/Sub. Pub/Sub renvoie un `message_id` lorsque la publication est confirmée. Le simulateur écrit alors un reçu JSON dans GCS, puis met à jour le checkpoint. Un reçu déjà présent est réutilisé. | `iot_simulator / publish / SUCCEEDED` en **fin de passage** : nombre de nouvelles publications, URI du checkpoint et `metrics.last_line`. Ce n'est pas une ligne par message. |
| **3–4. Normalisation et contrôle** | Le service décode le JSON et vérifie l'`event_id` et l'identité du contenu. Il convertit l'heure en UTC et les nombres, enlève les espaces et met le pays en majuscules. PyYAML lit les règles [`batch/quality_rules.yaml`](../../batch/quality_rules.yaml) et [`iot/quality_rules.yaml`](../../iot/quality_rules.yaml) ; Great Expectations contrôle les valeurs à l'aide d'un DataFrame pandas. L'heure doit être entière et en 2018 ; le prix annoncé la veille est obligatoire. | `iot_process / quality / SUCCEEDED` ou `REJECTED` : `event_id` si connu, URI et compteurs ; en cas de rejet, motif aussi dans `error_message` et `data_quality_rejects`. Un événement déjà terminé produit `deduplication / SKIPPED`. |
| **5. Préparation** | Le service garde une copie préparée dans GCS et utilise un `MERGE` pour écrire la ligne dans Staging. Une copie préparée existante peut être réutilisée. | `stage_observation / SUCCEEDED` : `event_id` et URI de la copie préparée. |
| **6. Prédiction** | S'il n'existe pas déjà de prédiction sauvegardée, le service lit `current.json`, charge le modèle indiqué et estime le prix de **la même heure H**. | `predict_price / SUCCEEDED` : `event_id`, URI de la prédiction et `model_version`. |
| **7. Silver** | Si la clé pays + heure est libre, BigQuery insère la ligne et son prix estimé. Si elle appartient au même événement, le service la retrouve ; si une autre ligne l'occupe, il rejette l'événement. | `merge_silver / SUCCEEDED` : `event_id`, version du modèle et confirmation de la ligne. Un conflit est enregistré comme `quality / REJECTED`. |
| **8. Sauvegarde** | Le service relit la ligne Silver, puis la sauvegarde dans GCS avec un manifeste. Il peut aussi demander un lancement Gold si la liaison est configurée. | `backup_silver / SUCCEEDED` : `event_id`, URI, `snapshot_at`, version du modèle et une ligne sauvegardée. `trigger_gold` indique ensuite si la demande de lancement est effectuée ou ignorée. |

**Principe data : idempotence.** Une nouvelle livraison du même événement peut retrouver son identité, sa préparation, sa prédiction ou son état terminé au lieu de créer une autre ligne Silver. Un même `event_id` avec un contenu différent est rejeté.

**Point de reprise :** le checkpoint GCS du simulateur se trouve dans `gs://smartgrid-pulse-v2-aya-iot/iot_published/checkpoints/<stream>.json`. `<stream>` est calculé à partir du chemin et de la génération du fichier source. Le champ `line` indique la dernière **ligne publiée et confirmée par Pub/Sub**, pas la dernière ligne traitée dans Silver : avec `"line": 41`, le simulateur reprend à la ligne suivante non vide. Sans checkpoint, il commence au début. Une panne entre la publication et l'écriture du reçu peut provoquer une nouvelle publication.

**Reçu et checkpoint : deux fichiers différents.** Pour la ligne 42, après confirmation de Pub/Sub, le simulateur écrit un reçu à l'adresse :

```text
gs://smartgrid-pulse-v2-aya-iot/iot_published/date=<DATE_MESURE>/stream=<STREAM>/line=42.json
```

Le reçu contient notamment le numéro `line`, l'`event_id`, le `message_id` renvoyé par Pub/Sub, l'heure de publication, l'URI et la génération du fichier source. Il concerne **cette ligne précise**. Le simulateur met ensuite à jour le checkpoint décrit ci-dessus avec ces informations : son champ `line` devient `42` et indique où reprendre. `<DATE_MESURE>` vient de l'heure de la mesure ; `<STREAM>` dépend du chemin et de la génération de la source.

La confirmation Pub/Sub signifie que le message a été **accepté pour publication** : elle ne signifie pas que le service IoT l'a déjà traité, ni qu'il est dans Silver ou Gold.

Les deux autres abonnements Pub/Sub archivent les messages bruts dans BigQuery Bronze et GCS. `trigger_gold / SUCCEEDED` signifie que la demande a été acceptée ou était déjà présente, pas que Gold a terminé.

L'abonnement GCS range l'archive brute sous `IOT/raw/iot/date=<DATE>/`. Après la sauvegarde Silver et la demande éventuelle de lancement Gold, le service écrit aussi `IOT/iot_state/<EVENT_ID>/done.json` pour reconnaître l'événement terminé.

[Point de reprise du simulateur](./cloud-run/smartgrid-iot-simulator/01-lire-la-source-et-la-position.md) · [Qualité IoT](./cloud-run/smartgrid-iot-processor/02-normaliser-et-controler-le-message.md) · [Écriture Silver IoT](./cloud-run/smartgrid-iot-processor/05-fusionner-la-mesure-dans-silver.md)

## 3. Machine learning : apprendre puis choisir un modèle

Le modèle apprend à estimer le prix de l'électricité à partir des mesures historiques. Il servira ensuite au service IoT.

```mermaid
flowchart TD
    A["1. Composer cherche le snapshot le plus récent<br/>d'un lot batch modifié et sauvegardé.<br/>Il compare cet instant et la révision du code<br/>au dernier essai évalué.<br/>Pour un nouvel essai, il fige les entrées dans GCS :<br/>ML/ml_training/inputs/TRIAL_ID.json.<br/>Requête : SELECT MAX avec EXISTS<br/>pour vérifier la sauvegarde du même lot.<br/>Exemple : il choisit le snapshot sauvegardé de 02 h 05.<br/>Script : ml/train_model.py<br/>SQL : ml/silver_snapshot.sql<br/>Suivi : check_silver"] --> B["2. BigQuery lit les lignes batch 2015–2017 de silver_smartgrid.energy_weather_clean<br/>ayant un prix réel et un prix annoncé.<br/>Il garde les versions commencées au plus tard au snapshot<br/>et non encore terminées à cet instant.<br/>Requête : SELECT avec WHERE sur les dates de validité.<br/>Exemple : à 02 h 05, la version à 25 200 MW est retenue.<br/>Script : ml/train_price.py<br/>SQL : ml/training_rows.sql"]
    B --> BC["3. Dans un job Cloud Run, Spark prépare les variables :<br/>heure cyclique, météo et écarts de charge, par exemple.<br/>Il sépare 2015–2016 pour apprendre et 2017 pour tester.<br/>Exemple : l'heure 08 h devient des variables cycliques.<br/>Scripts : ml/train_price.py et ml/price_predictor.py"]
    BC --> C["4. Dans le même job Cloud Run, LightGBM entraîne deux modèles :<br/>l'un corrige le prix annoncé, l'autre prédit directement.<br/>Le job fait la moyenne de leurs estimations.<br/>Exemple : la moyenne de 54 et 56 donne 55 euros par MWh.<br/>Script : ml/train_price.py"]
    C --> D["5. Dans Cloud Run, Spark compare les prix estimés<br/>aux prix réels de 2017. Le candidat est comparé au prix annoncé<br/>et au modèle actif s'il existe, avec MAE et RMSE.<br/>Si le job réussit, il dépose dans GCS les variables sous<br/>ML/ml_features/date=DATE/attempt=EXECUTION/,<br/>et le modèle sous ML/ml_training/date=DATE/run=TRIAL_ID/<br/>attempt=EXECUTION/predictor/price_model.json.<br/>Rapport : ML/ml_training/date=DATE/run=TRIAL_ID/report.json.<br/>Exemple : 55 estimé contre 58 réel donne un écart de 3.<br/>Script : ml/train_price.py<br/>Suivi : spark_train"]
    D --> E["6. Composer enregistre le candidat dans Model Registry.<br/>Exemple : une version 2 est enregistrée, même si refusée.<br/>Script : ml/train_model.py<br/>Suivi : register_model"]
    E --> F{"Le candidat est-il approuvé ?<br/>Exemple : ses erreurs sont-elles meilleures<br/>selon les critères demandés ?"}
    F -->|"oui"| G["7. Composer indique le nouveau modèle dans current.json.<br/>Fichier GCS : ML/ml_release/current.json.<br/>Il conserve aussi la dernière évaluation dans<br/>ML/ml_release/last_evaluation.json.<br/>Exemple : le fichier indique la version 2 approuvée.<br/>Script : ml/train_model.py<br/>Suivi : release_model"]
    F -->|"non"| H["7. Composer garde le modèle actif s'il existe.<br/>Il conserve la dernière évaluation dans GCS :<br/>ML/ml_release/last_evaluation.json.<br/>Exemple : la version 1 reste active si la 2 est refusée.<br/>Script : ml/train_model.py<br/>Suivi : release_model"]
    G --> I["8. Le service IoT Cloud Run utilise le modèle actif s'il existe.<br/>Exemple : il charge la version indiquée dans current.json sur GCS.<br/>Scripts : iot/service.py et ml/price_predictor.py"]
    H --> I
```

| Étape | Comment et sous quelle condition ? | Que trouve-t-on dans le monitoring ? |
| --- | --- | --- |
| **1. Choix** | Composer cherche le `snapshot_at` le plus récent d'un lot batch ayant modifié Silver et dont la sauvegarde est confirmée. Il compare cet instant et la révision du code au dernier essai évalué. Si rien n'a changé, il ignore l'entraînement. | `check_silver / SUCCEEDED` : `snapshot_at`, `trial_id` et décision `TRAIN_CANDIDATE`. `SKIPPED` indique notamment qu'aucune sauvegarde éligible n'est prête ou que les données et le code n'ont pas changé. Un passage automatique hors période peut être ignoré sans ligne dédiée. |
| **2–3. Lecture et préparation** | BigQuery lit les lignes batch de 2015–2017 qui étaient valides au snapshot et dont les prix requis sont présents. Concrètement, `valid_from` doit être inférieur ou égal au snapshot et `valid_to` doit être vide ou strictement supérieur. Spark prépare les variables et sépare 2015–2016 pour apprendre et 2017 pour tester. | Pas de `step` par lecture ou variable : le bilan apparaît dans `spark_train`. |
| **4. Entraînement** | LightGBM apprend deux modèles : l'un estime la correction du prix annoncé la veille ; l'autre estime directement le prix. Le résultat est la moyenne des deux. Le job exige au moins 1 000 lignes pour l'apprentissage et 1 000 pour le test. | `spark_train / SUCCEEDED` après validation du rapport : nombre de lignes, `snapshot_at`, URI, scores et décision `approved` dans `metrics`. |
| **5. Test** | Sur 2017, le candidat doit avoir une MAE strictement inférieure et une RMSE au plus égale à celles de chaque référence disponible : prix annoncé et modèle actif s'il existe. Le job vérifie aussi que l'export JSON reproduit le modèle natif. | Les scores globaux et mensuels et `approved` sont dans le rapport et le bilan `spark_train`. Un candidat refusé peut avoir un entraînement `SUCCEEDED`. |
| **6. Registre** | Composer enregistre le candidat dans Model Registry, même s'il est refusé, ou retrouve une version déjà enregistrée pour cet essai. | `register_model / SUCCEEDED` : version du candidat et URI des artefacts. |
| **7. Décision** | Si le candidat est approuvé, Composer met à jour `current.json`. Sinon, il garde le modèle actif s'il existe ; sans modèle actif, aucun n'est activé. Il conserve aussi le dernier essai évalué dans `last_evaluation.json`. | `release_model / SUCCEEDED` : `metrics.decision`, `model_version` du **candidat** et URI utile. Les décisions possibles sont `PROMOTE_CANDIDATE`, `KEEP_ACTIVE` et `NO_APPROVED_MODEL`. |

**Principes data et ML :**

- **Snapshot** : les champs `valid_from` et `valid_to` servent à relire les versions Silver valides à un instant choisi. Cet instant n'est pas la date de mesure.
- **Feature engineering** : Spark prépare des variables utiles, par exemple des représentations cycliques de l'heure et des écarts de charge.
- **Évaluation chronologique** : apprendre sur 2015–2016 et tester sur 2017 sépare les heures d'apprentissage et de test.
- **MAE et RMSE** : la MAE mesure l'erreur absolue moyenne ; la RMSE pénalise davantage les grandes erreurs.

**Point de reprise :** `last_evaluation.json` indique le dernier essai évalué ; `current.json` indique séparément le modèle actif. Le `trial_id` dépend du snapshot et de la révision du code. Pour les tentatives d'un même passage, le suivi ML met à jour la ligne du même `run_id` et `step`.

[Choix du snapshot](./composer/train_model/01-choisir-le-snapshot-silver.md) · [Entraînement et métriques](./cloud-run/smartgrid-train-price/03-entrainer-et-evaluer-les-composants.md) · [Activation](./composer/train_model/03-enregistrer-et-activer-un-modele.md)

## 4. Gold : préparer les données pour le rapport

Gold ne lit pas les valeurs dans les fichiers de sauvegarde : il vérifie que la sauvegarde est confirmée, puis lit les données correspondantes dans Silver.

```mermaid
flowchart TD
    A["1. Composer envoie le SQL à BigQuery.<br/>Le SQL lit les sauvegardes réussies dans le suivi ;<br/>pour le batch, il retrouve le MERGE du même lot.<br/>Requêtes : SELECT, JOIN et ROW_NUMBER.<br/>Exemple : la sauvegarde de evt-42 est confirmée.<br/>Script : gold/publish_gold.py<br/>SQL : gold/publish_gold.sql"] --> B["2. BigQuery compare ces sauvegardes<br/>aux reçus de publication déjà réussis<br/>et garde celles qui n'ont pas encore de reçu.<br/>Requête : SELECT avec NOT EXISTS et ROW_NUMBER.<br/>Exemple : evt-42 n'a pas encore de reçu Gold.<br/>SQL : gold/publish_gold.sql"]
    B --> C["3. BigQuery lit les lignes dans Silver : silver_smartgrid.energy_weather_clean.<br/>Pour le batch, valid_from doit égaler le snapshot ;<br/>pour l'IoT, event_id doit correspondre<br/>et valid_from ne doit pas dépasser le snapshot.<br/>Requête : SELECT avec JOIN sur les sauvegardes confirmées.<br/>Exemple : il retrouve la ligne Silver de evt-42.<br/>SQL : gold/publish_gold.sql"]
    C --> D["4. BigQuery compare le nombre de lignes trouvées<br/>au nombre attendu par sauvegarde.<br/>S'ils diffèrent, il arrête la publication.<br/>Requête : ASSERT avec COUNT et GROUP BY.<br/>Exemple : une ligne attendue et une ligne trouvée.<br/>SQL : gold/publish_gold.sql"]
    D --> E["5. ROW_NUMBER choisit la version confirmée<br/>la plus récente par pays et heure.<br/>BigQuery met à jour les faits et les dimensions Gold.<br/>Destination : tables du dataset gold_smartgrid,<br/>notamment Fact_Energy_KPI ; pas de fichier GCS créé ici.<br/>Requêtes : SELECT avec QUALIFY ROW_NUMBER, puis MERGE.<br/>Exemple : la mesure ES à 08 h entre dans les faits.<br/>SQL : gold/publish_gold.sql"]
    E --> F["6. BigQuery confirme chaque sauvegarde publiée.<br/>Requête : INSERT INTO pipeline_runs ;<br/>le reçu est une ligne BigQuery, pas un fichier GCS.<br/>Exemple : le reçu porte le run_id iot__evt-42.<br/>SQL : gold/publish_gold.sql<br/>Suivi : publish_backup"]
    F --> G["7. BigQuery enregistre le bilan du passage.<br/>Requête : INSERT INTO pipeline_runs.<br/>Exemple : une ligne Silver lue et un fait ajouté.<br/>SQL : gold/publish_gold.sql<br/>Suivi : publish"]
    G --> H["8. Looker Studio lit Gold<br/>pour afficher le rapport.<br/>Exemple : afficher la charge pour ES à 08 h."]
```

| Étape | Comment et sous quelle condition ? | Que trouve-t-on dans le monitoring ? |
| --- | --- | --- |
| **1. Sauvegardes** | Composer lance le SQL Gold. BigQuery lit les `backup_silver / SUCCEEDED` du batch et de l'IoT. Pour le batch, il retrouve aussi le `merge_silver` du même lot. | Pas de `step` séparé pour cette sélection. |
| **2. Déjà publié ?** | Le SQL exclut les sauvegardes ayant déjà un reçu `publish_backup / SUCCEEDED`. S'il n'y a rien à publier, il termine sans modifier Gold. | `publish / SKIPPED` si aucune sauvegarde n'est en attente, avec des compteurs à zéro. |
| **3. Lecture Silver** | Pour un lot batch, Gold retrouve les versions grâce au snapshot ; pour l'IoT, grâce à l'`event_id` et au snapshot. | Pas de `step` séparé pour la lecture. |
| **4. Vérification** | Les confirmations doivent être complètes et le nombre de lignes retrouvées doit correspondre au nombre attendu. Sinon, la publication s'arrête. | `publish / FAILED` est tenté avec `error_message` si le contrôle échoue. |
| **5. Écriture Gold** | BigQuery choisit la version confirmée la plus récente par pays et heure, puis utilise des `MERGE` pour charger les dimensions et la table de faits. Une version plus ancienne ne remplace pas un fait plus récent. Si aucune ligne n'est à écrire, les MERGE sont évités. | Pas de ligne séparée pour chaque dimension : le bilan de la table de faits apparaît dans `publish`. |
| **6. Reçu** | BigQuery enregistre un reçu pour chaque sauvegarde prise en compte, dans la même transaction que les écritures Gold. | `publish_backup / SUCCEEDED` : identifiant de sauvegarde, snapshot, URI et nombre attendu. |
| **7. Bilan** | Après la transaction, BigQuery écrit un résumé du passage. | `publish / SUCCEEDED` : lignes Silver lues, faits ajoutés ou modifiés et nombre de sauvegardes publiées. |

**Principe data : modèle en étoile.** La table de faits contient les mesures, une ligne par pays et heure. Les dimensions décrivent ces mesures, par exemple la date ou la température, pour faciliter les filtres et les analyses.

**Point de reprise :** Gold compare les confirmations de sauvegarde aux reçus `publish_backup`. Une sauvegarde ancienne reçue tardivement peut donc encore être publiée. Un reçu de sauvegarde n'est pas encore un reçu de publication.

**Attention au prix :** dans `price_actual_eur_mwh`, une ligne `BATCH` contient un prix réel, tandis qu'une ligne `SIMULATED_IOT` contient une estimation. La colonne `source` permet de les distinguer.

[Sélection des sauvegardes](./composer/publish_gold/01-selectionner-les-sauvegardes-confirmees.md) · [Faits et dimensions](./composer/publish_gold/02-charger-les-dimensions-et-la-table-de-faits.md)

## 5. Deux notions data à retenir

### SCD 1 ou SCD 2 ?

| Principe | Exemple : une charge passe de 25 000 à 25 200 MW | Dans le projet |
| --- | --- | --- |
| **SCD 1** | La nouvelle valeur remplace l'ancienne. La table ne garde pas l'ancienne valeur. | Dans Gold, la mise à jour d'un fait par une version Silver plus récente est comparable à ce principe. Certaines dimensions mettent aussi à jour leurs libellés. |
| **SCD 2** | L'ancienne valeur est clôturée et une nouvelle version est ajoutée. | Silver conserve ainsi l'historique des corrections **batch** avec `valid_from`, `valid_to` et `is_current`. |

### Window function : choisir la ligne la plus récente

Une **fonction de fenêtre** permet de calculer un rang à l'intérieur d'un groupe de lignes. Gold utilise `ROW_NUMBER()` pour choisir une version confirmée par pays et heure :

```sql
SELECT *
FROM confirmed_rows
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY country_code, timestamp_utc
  ORDER BY valid_from DESC, backup_id
) = 1;
```

`PARTITION BY` forme les groupes, `ORDER BY` place la version la plus récente en premier et `QUALIFY` garde la ligne de rang 1. `backup_id` départage les égalités. Cette fenêtre SQL est différente de `window_start` et `window_end`, qui indiquent les bornes d'une période de mesures.

## 6. Retrouver une exécution dans le monitoring

Dans BigQuery, remplacer `<PROJET>` et `<IDENTIFIANT>` par le projet et l'identifiant de lot, le `run_id` Airflow ou l'`event_id` recherché :

```sql
SELECT pipeline_name, run_id, event_id, step, status,
       started_at, finished_at, snapshot_at,
       rows_read, rows_written, rows_rejected, duplicate_rows,
       model_version, gcs_uri, error_message, metrics
FROM `<PROJET>.ops_smartgrid.pipeline_runs`
WHERE run_id = '<IDENTIFIANT>' OR event_id = '<IDENTIFIANT>'
ORDER BY started_at, finished_at;
```

Les reçus Gold utilisent `batch__<run_id>` pour un lot ou `iot__<event_id>` pour un événement. Pour connaître les règles et motifs des rejets, consulter aussi `ops_smartgrid.data_quality_rejects`.

[Autres requêtes de suivi](./README.md#comment-lire-le-suivi) · [Architecture](../architecture.md) · [Dictionnaire de données](../dictionnaire-donnees.md)

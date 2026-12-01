# Étape 5 · Préparer le flux IoT simulé vers Silver

Un Cloud Run Job simule les mesures IoT à partir du fichier de 2018. Pub/Sub transmet chaque événement à un service Cloud Run. Après le nettoyage et le contrôle qualité, le service calcule le prix de **la même heure H**, puis ajoute la ligne dans l’unique table `silver_smartgrid.energy_weather_clean`.

## Ce que Terraform prépare

La configuration [terraform/iot/main.tf](../../terraform/iot/main.tf) lit l’état des [étapes 1](./1-deployer-gcs-et-deposer-les-donnees.md) et [2](./2-creer-les-datasets-et-tables-bigquery.md) pour retrouver l’entrée du simulateur et les tables BigQuery. Le déploiement utilise un état Terraform propre à `terraform/iot/`.

| Ressource | Rôle |
| --- | --- |
| Cloud Run Job `smartgrid-iot-simulator` | Lit les événements et les publie. Le déploiement crée le job. Son exécution peut être lancée lorsque le modèle a été approuvé. |
| Pub/Sub | Le [fichier `pubsub.tf`](../../terraform/iot/pubsub.tf) crée `grid-telemetry-topic`, l’abonnement push et les abonnements Bronze BigQuery et GCS. La file `grid-telemetry-dlq` reçoit les échecs répétés de livraison. |
| Service `smartgrid-iot-processor` | Reçoit le push authentifié. Terraform donne le droit d’appeler le service au compte Pub/Sub dédié. |
| Bucket privé `smartgrid-pulse-v2-aya-iot` | Stocke le code utilisé pour construire l’image, les points de reprise et les sauvegardes. |
| IAM | Donne les droits sur les topics, les buckets et les tables existantes à chaque compte de service. Le job et le service peuvent lire le manifeste du modèle approuvé de l’[étape 4](./4-entrainer-et-versionner-le-modele-de-prix.md). |
| Cloud Build et Artifact Registry | Terraform utilise le [script partagé `build_image.ps1`](../../terraform/scripts/build_image.ps1) et la [configuration `cloudbuild.yaml`](../../terraform/scripts/cloudbuild.yaml) pour construire l’image des deux Cloud Run IoT à partir du [Dockerfile](../../iot/Dockerfile). L’image est versionnée dans le dépôt `smartgrid-batch`. L’activation de l’API Cloud Run est gérée par Terraform à l’étape 3. [Cloud Build avec un compte de service](https://docs.cloud.google.com/build/docs/securing-builds/configure-user-specified-service-accounts) |

Le compte ADC doit pouvoir créer les ressources et attribuer les droits. Le CLI `gcloud` doit être disponible dans PowerShell et connecté à un compte autorisé à soumettre le build avec le compte de service de l’étape 3. Terraform enchaîne la construction de l’image et la création des deux Cloud Run.

## Ordre d’exécution du flux

| Ordre | Outil et fichier | Entrée et sortie |
| --- | --- | --- |
| 1. Simuler | Cloud Run Job, [`simulate.py`](../../iot/simulate.py). | Lit le fichier `events_2018.ndjson`. Le job confirme la présence du modèle approuvé, puis publie un objet JSON à la fois dans Pub/Sub. Il sauvegarde la confirmation de publication et avance le point de reprise après chaque confirmation. |
| 2. Archiver et livrer | Trois abonnements Pub/Sub. | BigQuery reçoit le message brut et ses métadonnées dans `bronze_smartgrid.streaming_raw_events`. GCS reçoit l’archive brute en Avro. En parallèle, l’abonnement push transmet l’événement au service Cloud Run. [Abonnement BigQuery](https://docs.cloud.google.com/pubsub/docs/create-bigquery-subscription) · [Abonnement Cloud Storage](https://docs.cloud.google.com/pubsub/docs/create-cloudstorage-subscription) |
| 3. Nettoyer et contrôler | [`service.py`](../../iot/service.py), [`quality.py`](../../iot/quality.py), [règles batch](../../batch/quality_rules.yaml) et [règles IoT](../../iot/quality_rules.yaml). | Le service décode le message et contrôle l’identifiant, la source, l’heure UTC de 2018 et les valeurs. Great Expectations applique les types de contrôles décrits dans les YAML sur les données normalisées. Le service garde une copie GCS des données normalisées et des données acceptées. |
| 4. Préparer dans BigQuery | [`prepare_event.sql`](../../iot/prepare_event.sql). | Un `MERGE` ajoute les mesures contrôlées à `staging_smartgrid.iot_observations_clean`. Cette préparation garde l’heure et les mesures utilisées pour l’estimation. |
| 5. Estimer le prix de H | `service.py` et [`price_predictor.py`](../../ml/price_predictor.py). | Le service lit `ml_release/current.json`, charge la version approuvée et applique les mêmes variables qu’à l’entraînement. Il conserve le prix estimé et la version du modèle dans GCS. |
| 6. Écrire dans Silver | [`merge_iot_silver.sql`](../../iot/merge_iot_silver.sql). | Le `MERGE` ajoute l’observation `SIMULATED_IOT` à la table Silver commune. `electricity_price_eur_mwh` reçoit le prix estimé de H. La requête relit la ligne confirmée depuis BigQuery pour préparer sa sauvegarde. |
| 7. Sauvegarder et acquitter | `service.py` et [`common.py`](../../iot/common.py). | Le service dépose la ligne Silver en NDJSON et écrit un manifeste dans GCS. Il confirme la sauvegarde dans BigQuery, puis acquitte le message Pub/Sub. |

La cadence par défaut est de **cinq secondes entre deux publications**. `simulation_interval_seconds` permet de la changer. `simulation_max_events` permet de limiter la taille d’un essai. La valeur `0` laisse le job continuer jusqu’à la fin du fichier. Un nouveau lancement reprend au dernier numéro de ligne confirmé pour cette génération du fichier GCS.

## Événements répétés, erreurs et reprise

- **Même événement** · L’identifiant `event_id` et l’empreinte du message permettent de retrouver une exécution terminée. Si la première livraison s’est arrêtée en cours de traitement, le service réutilise la préparation et la prédiction déjà sauvegardées. Les requêtes BigQuery utilisent des identifiants de jobs stables pour la préparation et l’écriture Silver.
- **Événement invalide** · [`reject_event.sql`](../../iot/reject_event.sql) écrit la règle, le motif et les valeurs reçues dans `ops_smartgrid.data_quality_rejects`. Le service garde aussi une copie dans GCS. Après ces écritures, il acquitte le message. Une heure déjà associée à un autre événement est traitée comme un rejet.
- **Erreur temporaire** · Le service renvoie un échec de livraison, par exemple si le modèle approuvé est indisponible ou si BigQuery ne répond pas. Pub/Sub retente la livraison. Après des échecs répétés, le message peut être transféré vers `grid-telemetry-dlq`. [Traitement des messages non livrés](https://docs.cloud.google.com/pubsub/docs/dead-letter-topics)

## Sauvegardes Cloud Storage et monitoring BigQuery

| Où le flux écrit | Ce qu’il enregistre |
| --- | --- |
| Cloud Run Job vers `iot_published/date=YYYY-MM-DD/` | Confirmation Pub/Sub par date de mesure. Le point de reprise est dans `iot_published/checkpoints/`. |
| Pub/Sub vers `raw/iot/date=YYYY-MM-DD/` | Archive brute Avro. La date UTC est celle utilisée par l’abonnement au moment de la création du fichier. |
| Service vers `iot_normalized/`, `iot_prepared/`, `iot_predictions/` et `iot_rejected/` | Copies des étapes, classées par date de mesure. Pour un rejet sans heure lisible, le jour UTC de traitement est utilisé. |
| Service vers `silver/iot/date=YYYY-MM-DD/event=…/` | Copie NDJSON de la ligne relue dans Silver et manifeste avec la version du modèle. |
| Cloud Run Job vers `ops_smartgrid.pipeline_runs` | Exécution de la simulation, nombre de publications confirmées pendant l’essai, point de reprise et erreur éventuelle. |
| Service vers `ops_smartgrid.pipeline_runs` | Contrôle qualité, doublons, préparation, version du modèle, écriture Silver, sauvegarde et statut Gold. Les fichiers et les statuts sont rattachés à `event_id`. |

Après la sauvegarde, Cloud Run enregistre la confirmation dans `pipeline_runs`. Le DAG `publish_gold` utilise ces confirmations pour publier les nouvelles observations dans Gold toutes les cinq minutes. Le paramètre `enable_gold_handoff` reste à `false` et le statut `trigger_gold` correspond à l’option d’appel direct. [Fiche de l’étape 6](./6-publier-silver-dans-bigquery-gold.md)

## Prérequis et validation

L’exécution attend le bucket ML créé par Terraform à l’étape 4 et un manifeste `ml_release/current.json` publié par le DAG d’entraînement. Le plan et les contrôles de cette étape se font depuis `SmartGrid-Pulse`.

```powershell
terraform -chdir=terraform/iot init
terraform -chdir=terraform/iot validate
terraform -chdir=terraform/iot plan
```

Terraform a déployé **49 ressources** le 30 novembre 2026. Le job `smartgrid-iot-simulator` et le service `smartgrid-iot-processor` sont prêts dans `europe-west1`. Les abonnements push, BigQuery, GCS et de la file d’échecs sont actifs. L’image IoT embarque le lecteur du nouveau format LightGBM. L’abonnement GCS utilise le délai de confirmation de **60 secondes** indiqué par Pub/Sub.

Le plan Terraform après déploiement confirme que l’infrastructure correspond à la configuration. Les tests locaux ont couvert le contrôle qualité, les doublons et les reprises.

## Lancer le flux IoT

Dans PowerShell, démarre le simulateur pour publier tous les messages restants. Le job reprend au dernier message confirmé par Pub/Sub et publie environ un message toutes les cinq secondes.

```powershell
gcloud run jobs execute smartgrid-iot-simulator --project=smartgrid-pulse-v2-aya --region=europe-west1 --async
```

Pour un essai de 20 messages maximum, utilise cette commande à la place. Le terminal attend la fin de la publication. [Documentation Cloud Run](https://docs.cloud.google.com/sdk/gcloud/reference/run/jobs/execute)

```powershell
gcloud run jobs execute smartgrid-iot-simulator --project=smartgrid-pulse-v2-aya --region=europe-west1 --update-env-vars="IOT_MAX_EVENTS=20" --wait
```

Pub/Sub appelle automatiquement le service `smartgrid-iot-processor` à chaque message. Ses journaux sont dans **Cloud Run → Services → smartgrid-iot-processor → Journaux**. Les statuts du contrôle qualité, de la prédiction, du `MERGE` et de la sauvegarde sont dans BigQuery, dans `ops_smartgrid.pipeline_runs`.

## Résultat du test sur GCP

Le 30 novembre 2026, l’exécution `smartgrid-iot-simulator-cpd2r` a publié **un seul message** pour l’heure simulée du **1er janvier 2018 à 00 h UTC**. Pub/Sub a archivé le message brut dans BigQuery Bronze et en Avro dans GCS. Cloud Run a validé le message et utilisé le modèle `smartgrid-price-h@2` pour prédire le prix de cette même heure. Il a écrit la ligne avec le prix prédit de **29,02 €/MWh** dans la table commune `silver_smartgrid.energy_weather_clean`.

La copie NDJSON et le manifeste Silver sont présents dans GCS sous `silver/iot/date=2018-01-01/event=es-2018-70d77c27b244e4e803d0167f/`. La table `ops_smartgrid.pipeline_runs` confirme la publication, le contrôle qualité, la préparation, la prédiction, le `MERGE` et la sauvegarde. Le prochain lancement reprend au point de reprise du simulateur.

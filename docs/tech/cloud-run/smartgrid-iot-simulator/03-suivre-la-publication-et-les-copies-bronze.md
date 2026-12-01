# 03. Comprendre où va le message

## Après l’envoi à Pub/Sub

Le simulateur a envoyé la ligne `evt-exemple-0800` au topic `grid-telemetry-topic`. Un **topic** est l’endroit où Pub/Sub reçoit les messages. Chaque **abonnement** indique une destination pour ces messages. Le projet en utilise plusieurs :

| Abonnement Pub/Sub | Destination | À quoi sert-elle ? |
| --- | --- | --- |
| `grid-telemetry-iot-push` | Service Cloud Run `smartgrid-iot-processor` | Contrôler la ligne, estimer son prix et l’écrire dans Silver. |
| `grid-telemetry-bronze-bq` | Table BigQuery `bronze_smartgrid.streaming_raw_events` | Garder une copie du message brut et des informations de livraison. |
| `grid-telemetry-bronze-gcs` | Bucket `smartgrid-pulse-v2-aya-iot`, sous `raw/iot/date=…/` | Garder une autre copie brute, dans des fichiers Avro, un format de stockage de données. |

Ces destinations reçoivent le message par des abonnements séparés. Le service ne lit donc pas la table Bronze pour commencer son traitement : Pub/Sub lui livre directement le message par l’abonnement push. Les copies Bronze et le traitement du service ne prouvent pas à eux seuls que les autres destinations ont réussi.

**Pourquoi garder le brut ?** On peut retrouver le message tel qu’il est arrivé, même si le service le rejette ensuite.

Un fichier d’archive peut contenir plusieurs messages ; la date de son dossier est celle de création du fichier d’archive. **Bronze** désigne ici les copies brutes, avant les contrôles du service.

## Où chercher si un message manque ?

1. Regarde le reçu du simulateur dans Cloud Storage : il dit si Pub/Sub a accepté l’envoi.
2. Cherche `event_id = evt-exemple-0800` dans le suivi `iot_process` : il montre le traitement par le service.
3. Si les livraisons échouent plusieurs fois, regarde aussi `grid-telemetry-dlq`, le topic des messages en échec. Il est lié à `grid-telemetry-dlq-sub`, son abonnement. Cette destination s’appelle une **DLQ** pour *dead-letter queue* : elle aide à retrouver les messages dont la livraison a échoué de manière répétée.

**Pourquoi ne pas s’arrêter au reçu d’envoi ?** Un message accepté par Pub/Sub peut encore attendre sa livraison ou échouer pendant son traitement.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, le simulateur tente d’écrire `pipeline_name = iot_simulator`, `step = publish`, avec `SUCCEEDED` ou `FAILED`.

`rows_written` compte les nouvelles publications du passage ; `gcs_uri` indique le point de reprise s’il est connu ; `metrics` indique notamment le fichier source et la progression. `error_message` décrit un échec.

Les copies Bronze n’ont pas leur propre `step` dans cette table. Le service écrit séparément sous `pipeline_name = iot_process`.

[Voir les abonnements](../../../../terraform/iot/pubsub.tf) · [Retour au guide](../../README.md) · [Suite : le service IoT](../smartgrid-iot-processor/01-recevoir-et-identifier-le-message.md)

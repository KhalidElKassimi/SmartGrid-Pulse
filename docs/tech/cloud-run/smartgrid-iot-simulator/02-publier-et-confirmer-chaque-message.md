# 02. Envoyer une ligne à Pub/Sub

## Qui fait quoi ?

Le simulateur lit une ligne du fichier NDJSON, puis l’envoie à un **topic Pub/Sub**. Un topic est un point de réception de messages. Ici, il s’appelle `grid-telemetry-topic`.

Pub/Sub transmet ensuite le message aux **abonnements** du topic. Un abonnement est une configuration qui indique à Pub/Sub où livrer les messages, par exemple au service Cloud Run.

## Exemple : la ligne 42

La ligne 42 contient un événement nommé `evt-exemple-0800`.

Un **événement** est ici la ligne envoyée, identifiée par `event_id`. Le mot « événement » ne veut pas dire qu’il y a un autre fichier : on parle du contenu de cette ligne.

La ligne vient de `gs://smartgrid-pulse-v2-aya-raw-bronze/raw/iot/events_2018.ndjson`. Le code [`iot/simulate.py`](../../../../iot/simulate.py) lit son contenu JSON et prépare l’envoi au topic `grid-telemetry-topic` ; il ne charge pas lui-même la ligne dans Silver.

1. Le simulateur l’envoie à **Pub/Sub**, le service qui reçoit puis distribue les messages.
2. Il attend la réponse de Pub/Sub. Si Pub/Sub accepte, il donne un numéro de message, par exemple `msg-42`.
3. Le simulateur écrit un reçu dans Cloud Storage : il note la ligne, l’événement et le numéro de message.
4. Il met à jour le point de reprise : la dernière ligne confirmée passe de 41 à 42.

Le reçu de notre exemple est rangé à cette adresse :

```text
gs://smartgrid-pulse-v2-aya-iot/iot_published/date=2018-01-03/stream=<stream>/line=42.json
```

`<stream>` est l’identifiant calculé pour la version du fichier source. Le reçu contient notamment `line`, `event_id` et `message_id`. La position est dans un autre fichier, `iot_published/checkpoints/<stream>.json`.

Le reçu et le point de reprise sont deux fichiers distincts : le premier conserve la confirmation de cette ligne précise ; le second indique au simulateur jusqu’où il peut reprendre. Les deux se trouvent dans le bucket `smartgrid-pulse-v2-aya-iot`, pas dans le fichier source.

**Pourquoi attendre avant d’avancer la position ?** Sinon, une panne pourrait faire sauter une ligne que Pub/Sub n’a pas encore acceptée.

## Que se passe-t-il en cas de panne ?

| Moment de la panne | À la reprise |
| --- | --- |
| Après la réponse Pub/Sub, mais avant le reçu. | La ligne peut être envoyée une deuxième fois. |
| Après le reçu, mais avant la mise à jour de la position. | Le simulateur retrouve le reçu et peut avancer. |
| Après la mise à jour de la position. | Il passe à la ligne suivante. |

Une deuxième publication peut donc arriver. Le service utilise `event_id`, qui reste le même, pour reconnaître l’événement. Le numéro Pub/Sub identifie une publication ; `event_id` identifie la mesure.

**Attention :** le reçu dit seulement que Pub/Sub a accepté le message. Il ne dit pas que le service l’a déjà enregistré dans Silver.

## Que regarder dans la table de suivi ?

Il n’y a pas de ligne BigQuery pour chaque envoi. Le reçu de chaque message est dans Cloud Storage.

Pour le bilan du passage, cherche dans `ops_smartgrid.pipeline_runs` :

- `pipeline_name = iot_simulator`, `step = publish`, `status = SUCCEEDED` ou `FAILED` ;
- `run_id` : l’exécution ; `rows_written` : le nombre de nouvelles publications ;
- `gcs_uri` et `metrics.last_line` : le point de reprise et la dernière position connus ;
- `error_message` en cas d’échec.

Le simulateur tente d’écrire ce bilan. Pour le traitement du message, cherche ensuite son `event_id` dans `iot_process`.

[Voir le simulateur](../../../../iot/simulate.py) · [Retour au guide](../../README.md) · [Étape suivante](./03-suivre-la-publication-et-les-copies-bronze.md)

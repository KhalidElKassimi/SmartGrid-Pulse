# 01. Recevoir une ligne IoT et reconnaître si elle a déjà été traitée

## Avant de commencer : d’où vient la ligne ?

Le projet utilise un fichier contenant des lignes sur l’électricité et la météo de 2018. Chaque ligne décrit une heure : par exemple, l’Espagne à 08 h.

Un programme appelé **simulateur IoT** lit ce fichier et envoie les lignes une par une. **IoT** signifie ici que le projet simule l’arrivée de données au fil du temps ; dans ce projet, les lignes viennent du fichier.

Une ligne envoyée s’appelle un **message**. Son trajet est le suivant :

```text
Cloud Storage : raw/iot/events_2018.ndjson
    ↓ le job smartgrid-iot-simulator lit une ligne
Pub/Sub : topic grid-telemetry-topic
    ↓ l’abonnement grid-telemetry-iot-push livre cette ligne
Cloud Run : service smartgrid-iot-processor, qui exécute iot/service.py
```

**Pub/Sub** est le service Google qui reçoit les messages et les transmet à leurs destinataires. Le **service Cloud Run** est le programme qui reçoit ici le message et le traite. Son code se trouve dans [`iot/service.py`](../../../../iot/service.py).

L’adresse complète du fichier source est `gs://smartgrid-pulse-v2-aya-raw-bronze/raw/iot/events_2018.ndjson`. Ce fichier est dans Cloud Storage ; ce n’est pas le fichier [`iot/service.py`](../../../../iot/service.py), qui contient le code du programme. La [fiche du simulateur](../smartgrid-iot-simulator/01-lire-la-source-et-la-position.md) explique comment une ligne du fichier devient un message.

## 1. Que contient le message ?

Pour comprendre, prenons cette ligne **fictive et simplifiée** :

```json
{
  "event_id": "evt-exemple-0800",
  "timestamp_utc": "2018-01-03T08:00:00Z",
  "country_code": "ES",
  "total_load_mw": 25200
}
```

C’est du **JSON** : un format texte où chaque nom est associé à une valeur. L’exemple montre seulement quelques champs ; le vrai message contient aussi les autres champs attendus par le service.

| Champ | Sens |
| --- | --- |
| `event_id` | Identifiant de cette ligne : ici `evt-exemple-0800`. |
| `timestamp_utc` | Date et heure décrites par la ligne : ici le 3 janvier 2018 à 08 h, en UTC. |
| `country_code` | Pays : `ES` pour l’Espagne. |
| `total_load_mw` | Charge électrique de cette heure, en mégawatts : ici `25 200 MW`. |

**Pourquoi donner un `event_id` à la ligne ?** Si le même message arrive plusieurs fois, le service peut reconnaître qu’il concerne la même ligne.

## 2. Comment le service reçoit-il le message ?

Pub/Sub appelle le service avec une **requête HTTP** : c’est une demande envoyée au programme par le réseau. La requête contient une enveloppe JSON ; le contenu de la ligne est placé dans `message.data`.

Le contenu de `message.data` est encodé en **Base64**. Base64 est une façon de représenter les données en texte pour les transporter ; ce n’est pas le contenu final de la ligne.

Le service fait donc trois choses :

1. Il lit `message.data` dans l’enveloppe.
2. Il décode le Base64 pour retrouver le texte.
3. Il lit ce texte comme un objet JSON pour récupérer `event_id`, l’heure et les autres champs.

**Pourquoi cette étape ?** Sans décodage, le service ne peut pas lire les champs de la ligne.

Si l’enveloppe ou le JSON est illisible, le service enregistre un rejet avec le motif `invalid_pubsub_payload`. Un `event_id` absent ou invalide est aussi rejeté.

## 3. Pourquoi un même message peut-il revenir ?

Imagine que Pub/Sub livre `evt-exemple-0800`. Le service commence le travail, mais une panne coupe la réponse envoyée à Pub/Sub. Pub/Sub peut livrer le message une nouvelle fois.

Le projet utilise alors deux identifiants :

- `event_id` identifie la **ligne** ; il reste `evt-exemple-0800` lors d’une nouvelle livraison du même message.
- `run_id` identifie le **traitement d’une livraison** par le service. Une nouvelle livraison reçoit un autre `run_id`.

**Pourquoi garder les deux ?** `event_id` permet de retrouver la ligne ; `run_id` permet de voir ce qui s’est passé à chaque livraison.

Concrètement, le service fabrique le `run_id` dès la réception de la requête ; il commence par `iot-`. Il vérifie ensuite `event_id`, puis cherche ou crée les fichiers d’état ci-dessous.

## 4. Où sont `identity.json` et `done.json` ?

Ils sont dans **Google Cloud Storage**, et non dans une table BigQuery. Cloud Storage est le service qui garde les fichiers ; un **bucket** est un espace de stockage dans ce service.

Le nom du bucket est fourni au service par la variable `IOT_BUCKET`. Pour le projet configuré dans Terraform, c’est `smartgrid-pulse-v2-aya-iot`. Pour notre `event_id` fictif, les chemins sont :

```text
gs://smartgrid-pulse-v2-aya-iot/iot_state/evt-exemple-0800/identity.json
gs://smartgrid-pulse-v2-aya-iot/iot_state/evt-exemple-0800/done.json
```

`gs://` indique une adresse Cloud Storage. Le dossier `iot_state/evt-exemple-0800/` regroupe les fichiers de suivi de **cette ligne**. Pour une autre ligne, le nom du dossier change avec son `event_id`.

### À quoi sert `identity.json` ?

Quand le service voit l’identifiant pour la première fois, il calcule une **empreinte SHA-256** du contenu JSON. Une empreinte est une longue valeur calculée à partir du contenu : elle permet de vérifier si le contenu reçu est le même lors d’une autre livraison. Avant le calcul, le service représente le JSON de façon régulière, notamment en triant les noms des champs : leur ordre dans le message ne change donc pas l’empreinte.

Le service enregistre cette empreinte dans `identity.json`. Son contenu ressemble à ceci ; l’empreinte est raccourcie dans l’exemple :

```json
{"sha256": "<empreinte du contenu>"}
```

**Pourquoi garder cette empreinte ?** Si `evt-exemple-0800` revient avec des données différentes, le service détecte que le même identifiant a été réutilisé pour un autre contenu. Il rejette alors le message avec `event_payload_conflict`.

### À quoi sert `done.json` ?

Quand le service a terminé les étapes prévues pour cette ligne, il écrit `done.json`. Par exemple :

```json
{
  "manifest_uri": "gs://smartgrid-pulse-v2-aya-iot/silver/iot/date=2018-01-03/event=evt-exemple-0800/manifest.json",
  "gold_status": "SKIPPED"
}
```

`manifest_uri` est l’adresse du manifeste de sauvegarde Silver, un fichier qui décrit la copie de sécurité. Dans cet exemple, `gold_status = SKIPPED` signifie que le déclenchement direct de Gold n’était pas configuré. Ces valeurs sont fictives.

**Pourquoi attendre la fin ?** Si le service s’arrête au milieu, `identity.json` peut exister sans `done.json`. À une nouvelle livraison, le service sait que le contenu est reconnu, mais que le travail doit encore être repris.

`done.json` ne dit pas forcément que Gold a déjà publié la ligne. Il indique que le service IoT a terminé son propre parcours ; Gold a sa propre confirmation.

Après traitement, le service répond à Pub/Sub avec un code HTTP : `204` si le traitement est terminé **ou** si le rejet a bien été enregistré ; `503` si une erreur technique empêche de terminer. **Pourquoi cette réponse ?** Pub/Sub sait ainsi si la livraison a pu être prise en charge ou si elle doit être retentée.

## 5. Que fait le service si le message revient ?

| Cas | Ce que le service constate | Résultat |
| --- | --- | --- |
| Première livraison. | Il enregistre l’empreinte ; `done.json` n’existe pas. | Il commence les contrôles de la ligne. |
| Même contenu après une panne. | L’empreinte correspond ; `done.json` n’existe pas. | Il peut reprendre le traitement. |
| Même contenu déjà terminé. | L’empreinte correspond et `done.json` existe. | Il ne refait pas le traitement terminé. |
| Même `event_id`, contenu différent. | L’empreinte ne correspond pas. | Il enregistre un rejet `event_payload_conflict`. |

Pour consulter les fichiers d’un événement réel, remplace `<EVENT_ID>` :

```powershell
gcloud storage ls "gs://smartgrid-pulse-v2-aya-iot/iot_state/<EVENT_ID>/*"
gcloud storage cat "gs://smartgrid-pulse-v2-aya-iot/iot_state/<EVENT_ID>/identity.json"
gcloud storage cat "gs://smartgrid-pulse-v2-aya-iot/iot_state/<EVENT_ID>/done.json"
```

Si le traitement n’a pas encore terminé, `done.json` peut ne pas exister. Pour exécuter ces commandes, il faut avoir accès au bucket.

## Que regarder dans la table de suivi ?

Le service écrit son suivi dans la table BigQuery `ops_smartgrid.pipeline_runs`. Une table est un ensemble de lignes et de colonnes. Pour la livraison cherchée :

| Colonne | Valeur ou rôle |
| --- | --- |
| `pipeline_name` | `iot_process` : le parcours du service IoT. |
| `event_id` | Identifiant de la ligne, par exemple `evt-exemple-0800`. |
| `run_id` | Identifiant du traitement de cette livraison. |
| `step` | Nom de l’étape enregistrée. |
| `status` | Résultat de l’étape. |

- Si la ligne est déjà terminée : `step = deduplication`, `status = SKIPPED`, `duplicate_rows = 1`. **Deduplication** signifie qu’on reconnaît un message déjà traité.
- Pour une première réception normale, il n’y a pas de `step` « réception » : l’étape suivie ensuite est `quality`.
- Si le contenu ou l’identifiant est rejeté : `step = quality`, `status = REJECTED` ; le détail est dans `ops_smartgrid.data_quality_rejects`.
- En cas d’erreur technique, le service tente d’écrire `step = process_event`, `status = FAILED`, avec `error_message`.

[Voir la réception et les fichiers dans le code](../../../../iot/service.py) · [Voir la construction des chemins Cloud Storage](../../../../iot/common.py) · [Retour au guide](../../README.md) · [Étape suivante : contrôler la ligne](./02-normaliser-et-controler-le-message.md)

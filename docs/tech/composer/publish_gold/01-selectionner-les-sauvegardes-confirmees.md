# 01. Choisir les données à envoyer dans Gold

## L’idée

**Silver** est une table BigQuery qui contient les données nettoyées.
**Gold** contient les données que le rapport peut afficher.

Avant de copier des données de Silver vers Gold, le programme vérifie que leur sauvegarde est terminée.

La publication est une requête SQL : un ensemble d’instructions envoyé à BigQuery. Elle est définie dans [`publish_gold.sql`](../../../../gold/publish_gold.sql). Airflow peut la lancer par le DAG `publish_gold`, et le service IoT peut aussi demander un lancement si la liaison est configurée.

Le code du DAG est [`gold/publish_gold.py`](../../../../gold/publish_gold.py). Il récupère la version déployée du SQL depuis le bucket de l’environnement Composer, sous `data/smartgrid_gold/publish_gold.sql`, puis l’envoie à BigQuery. Le fichier du dépôt est la source de cette requête ; les noms de tables sont renseignés lors du déploiement.

## Exemple : une mesure à 25 200 MW

Imagine une ligne pour l’Espagne à 08 h :

1. La ligne est écrite dans **Silver** : sa charge est de `25 200 MW`.
2. Le programme fait une copie de cette ligne dans **Cloud Storage**.
3. Quand la copie est terminée, il écrit `backup_silver / SUCCEEDED` dans la table de suivi.

Cette ligne de suivi veut dire : **« La sauvegarde est prête. »**

La table de suivi s’appelle `ops_smartgrid.pipeline_runs` et se trouve dans BigQuery. `backup_silver` est le nom de l’étape dans la colonne `step` ; `SUCCEEDED` est le résultat dans la colonne `status`.

## Que fait Gold ensuite ?

1. Gold regarde la table de suivi. Il cherche les sauvegardes marquées `backup_silver / SUCCEEDED`.
2. Il vérifie qu’il n’a pas déjà publié ces sauvegardes. **Pourquoi ?** Pour ne pas faire deux fois le même travail.
3. Il cherche les lignes correspondantes dans **Silver**. Dans l’exemple, il y lit la charge de `25 200 MW`.
4. Il vérifie le nombre de lignes trouvées. Si ce nombre n’est pas celui attendu, il s’arrête au lieu de publier un résultat incomplet.

**Pourquoi lire Silver et non le fichier de sauvegarde ?** Dans ce projet, le fichier dans Cloud Storage sert de copie de sécurité. Le code de publication prend les valeurs à afficher directement dans BigQuery Silver.

Pour un lot batch, Gold retrouve les nouvelles versions grâce à leur heure d’écriture. Pour l’IoT, il retrouve l’événement grâce à son `event_id`, son identifiant.

Concrètement, le reçu ne contient pas toutes les valeurs à mettre dans le rapport. Il indique **quoi chercher** et confirme que la copie est prête ; Gold va lire la charge, la météo et le prix dans la table Silver. Pour notre exemple, c’est Silver qui lui donne `25 200 MW`.

Pour le batch, le programme associe la confirmation `backup_silver` au `merge_silver` du même `run_id` afin de retrouver l’instant et le nombre de nouvelles versions. Pour l’IoT, il utilise notamment `event_id`, la date et la version du modèle présents dans le suivi. Il compare ensuite le nombre de lignes Silver trouvées avec le nombre attendu avant de continuer.

## Comment savoir que Gold a terminé ?

Après la publication, Gold écrit `publish_backup / SUCCEEDED` dans le suivi. Cela veut dire : **« Cette sauvegarde a été prise en compte dans Gold. »**

Ne confonds pas les deux messages :

| Message | Signification |
| --- | --- |
| `backup_silver / SUCCEEDED` | La copie de sécurité est prête. |
| `publish_backup / SUCCEEDED` | Gold a traité cette sauvegarde. |

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs` :

- Cherche `step = backup_silver` pour savoir si la copie est prête.
- Cherche `pipeline_name = publish_gold` et `step = publish_backup` pour savoir si Gold l’a prise en compte.
- Pour un lot, le `run_id` du reçu ressemble à `batch__batch-B`. Pour un événement IoT, il ressemble à `iot__evt-exemple-0800`.
- En cas d’erreur, le programme tente d’écrire `step = publish`, `status = FAILED` et le message dans `error_message`.

La sélection seule n’écrit pas de ligne de suivi séparée.

[Voir le code SQL](../../../../gold/publish_gold.sql) · [Retour au guide](../../README.md) · [Étape suivante](./02-charger-les-dimensions-et-la-table-de-faits.md)

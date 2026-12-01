# 02. Garder une copie du fichier choisi

## Le problème

Le nom `b.csv` peut rester le même alors que son contenu change. Pour distinguer les contenus, Cloud Storage donne un numéro appelé **génération** à chaque version.

## Exemple : les versions 202 et 203

1. À 02 h, Composer choisit `b.csv`, génération **202**. Il crée le lot `batch-B` pour ce fichier et cette génération.
2. Composer demande une copie de la génération 202 dans un dossier de travail. C’est cette copie que le nettoyage devra lire.
3. Si quelqu’un remplace ensuite `b.csv`, le nouveau fichier reçoit une autre génération, par exemple **203**.

Ici, `b.csv`, `202`, `203` et `batch-B` sont des exemples. Le programme qui fait la copie est [`batch/load_history.py`](../../../../batch/load_history.py) : il demande à Cloud Storage de copier la génération choisie depuis le bucket Bronze vers le bucket de travail batch.

### Pourquoi ne pas prendre la version 203 tout de suite ?

Parce que `batch-B` désigne déjà la version **202**. Si une tentative utilisait 202 et la suivante 203, le même lot pourrait donner deux résultats différents.

La version 203 n’est pas oubliée : lors d’une prochaine recherche, Composer peut la reconnaître comme **un nouveau lot** et la traiter séparément.

### Et si le fichier change avant la copie ?

Composer demande précisément la génération 202. Si Cloud Storage ne peut plus fournir cette génération et que la copie n’existe pas encore, l’étape échoue. Il ne remplace pas automatiquement 202 par 203.

Si la copie de 202 existe déjà, une nouvelle tentative peut la réutiliser. **Pourquoi ?** Tous les essais du même lot lisent ainsi le même contenu.

L’original reste dans Bronze. La copie porte le nom `input.csv` dans le dossier de travail du lot. La date dans ce chemin correspond au fichier source ; les dates des mesures à l’intérieur du CSV ne changent pas.

Pour comprendre l’adresse, voici sa forme ; les éléments entre `<...>` sont à remplacer par les valeurs du lot :

```text
gs://smartgrid-pulse-v2-aya-batch-work/batch/<RUN_ID>/bronze/date=<DATE_SOURCE>/input.csv
```

`gs://` indique une adresse Cloud Storage, `smartgrid-pulse-v2-aya-batch-work` est le bucket de travail et `<RUN_ID>` identifie la version choisie. `<DATE_SOURCE>` est la date de création de l’objet source dans Cloud Storage ; ce n’est pas nécessairement la date des lignes du CSV. **Pourquoi un dossier par lot ?** Une autre version de `b.csv` possède un autre identifiant et ne remplace donc pas cette copie.

Après la copie, Composer transmet l’adresse de `input.csv` au job de nettoyage. Le fichier original reste à son emplacement sous `raw/batch/`.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = load_history`, `run_id = batch-B` et `step = snapshot_input` :

- `SUCCEEDED` : la copie est disponible ; `gcs_uri` indique son chemin.
- `metrics.load` contient les informations du lot, dont la génération source ; `metrics.file_size` indique la taille.
- En cas d’échec, Composer tente d’écrire `FAILED` et `error_message`.

Cette ligne confirme la **copie seulement**. Elle ne dit pas encore que les données sont dans Silver.

[Voir le code](../../../../batch/load_history.py) · [Retour au guide](../../README.md) · [Étape suivante](./03-lancer-le-nettoyage-et-charger-staging.md)

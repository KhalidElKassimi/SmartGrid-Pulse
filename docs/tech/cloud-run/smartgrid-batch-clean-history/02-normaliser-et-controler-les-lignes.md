# 02. Vérifier chaque ligne du CSV

## 1. Mettre les valeurs au bon format

Le script [`clean_history.py`](../../../../batch/clean_history.py) lit le CSV. Il enlève les espaces et essaie de convertir chaque valeur selon les règles : par exemple, `25200` devient un nombre et ` es ` devient le code pays `ES`.

L’entrée est la copie `input.csv` du lot, téléchargée depuis le bucket de travail. Les définitions des champs viennent du fichier de règles dont Composer a transmis l’adresse au job. Le script produit d’abord une copie normalisée, puis classe les lignes pour créer les sorties acceptées et rejetées.

Cette mise au bon format s’appelle la **normalisation**. Le CSV est un fichier texte : convertir `25200` en nombre permet ensuite de le comparer aux limites numériques des règles.

**Pourquoi ?** Deux valeurs écrites différemment peuvent représenter la même chose. Il faut les rendre comparables avant de chercher les doublons.

Si une colonne numérique contient `abc`, la conversion échoue pour cette ligne. Le script la rejette et garde le nom du champ en erreur.

## 2. Vérifier les règles

Le script vérifie notamment les champs obligatoires, les limites des valeurs et les dates autorisées : les mesures doivent être entre le début de 2015 et le début de 2018, et l’heure doit être entière.

Par exemple, `08:15` est rejeté : le projet attend une mesure à `08:00`, `09:00`, etc. **Pourquoi ?** Les étapes suivantes travaillent avec des mesures horaires.

Ici, rejeter signifie que la **ligne entière** ne sera pas chargée comme ligne valide dans Staging. Le script ne remplace pas `08:15` par `08:00` ; il écrit cette ligne dans les rejets avec la règle `timestamp_not_hour`. `08:00` passe ce contrôle d’heure, mais doit encore respecter les autres règles.

## 3. Enlever les doublons et les conflits

Prenons trois lignes :

| Ligne | Contenu | Résultat |
| --- | --- | --- |
| 1 | Espagne, 08 h, `25200`. | Acceptée. |
| 2 | La même mesure que la ligne 1. | Comptée comme doublon exact. |
| 3 | Espagne, 09 h, `abc` dans une colonne numérique. | Rejetée avec le motif `invalid_type`. |

Le bilan est : **3 lues, 1 acceptée, 1 rejetée, 1 doublon**.

Autre cas : deux lignes valides donnent des valeurs différentes pour le même pays et la même heure. Ce couple pays + heure est appelé **clé métier** : il indique quelle heure on décrit. Le script rejette les deux avec `conflicting_business_key`. **Pourquoi ?** Il ne sait pas quelle valeur est correcte ; il ne choisit pas au hasard.

Enfin, Great Expectations, un outil de contrôle des données, vérifie le groupe des lignes acceptées. Si ce contrôle échoue, le job s’arrête.

## Que regarder dans la table de suivi ?

Il n’y a pas de ligne par contrôle. Après le nettoyage complet, Composer écrit dans `ops_smartgrid.pipeline_runs` : `pipeline_name = load_history`, `step = clean_history`, avec le `run_id` du lot.

Pour le succès, `rows_read`, `rows_written`, `rows_rejected` et `duplicate_rows` donnent les nombres lus, acceptés, rejetés et retirés comme doublons. `gcs_uri` indique le dossier des résultats. En cas d’échec, Composer tente d’écrire `FAILED` et `error_message`.

Les détails des rejets sont d’abord dans les fichiers du job, puis dans `ops_smartgrid.data_quality_rejects` après le passage de la requête Silver.

[Voir le script](../../../../batch/clean_history.py) · [Retour au guide](../../README.md) · [Étape suivante](./03-ecrire-les-sorties-et-le-manifeste.md)

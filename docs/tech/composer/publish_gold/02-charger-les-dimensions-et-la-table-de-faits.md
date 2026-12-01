# 02. Ranger les données dans Gold

## À quoi sert cette étape ?

Gold prépare les données pour le rapport. Il crée :

- une **table de faits**, qui contient les mesures de chaque heure ;
- des **dimensions**, qui décrivent ces mesures, par exemple la date ou la température.

Plus précisément, le projet écrit les valeurs par pays et par heure dans `gold_smartgrid.Fact_Energy_KPI`. Il range des descriptions dans des tables comme `gold_smartgrid.Dim_Temperature` et `gold_smartgrid.Dim_Date_Time`. `gold_smartgrid` est le dataset, c’est-à-dire le groupe de tables BigQuery.

La requête [`gold/publish_gold.sql`](../../../../gold/publish_gold.sql) part des lignes Silver sélectionnées à l’étape précédente. Elle prépare les dimensions, puis la table de faits. Elle utilise des requêtes `MERGE` : BigQuery cherche les entrées déjà présentes et applique l’insertion ou la mise à jour prévue.

## Exemple : une température de 18 °C

Imagine deux mesures : une à 08 h et une à 09 h. Les deux indiquent `18 °C`.

1. Gold garde une ligne pour 08 h et une autre pour 09 h dans la table de faits.
2. Dans la table des températures, il garde une entrée pour `18 °C`, avec le libellé `Doux`.
3. Les deux lignes de faits pointent vers cette même entrée.

Pour faire ce lien, une ligne de faits garde l’identifiant `temperature_mean_id` ; la dimension utilise l’identifiant `temperature_id`. Le rapport peut ainsi associer la ligne de 08 h à sa description de température.

**Pourquoi ?** Le rapport peut afficher la température et filtrer sur `Doux`, sans recopier la description de `18 °C` dans chaque ligne.

## Où va le prix ?

Le prix réel et le prix estimé vont dans la **même colonne** : `price_actual_eur_mwh`. Pour savoir lequel se trouve sur une ligne, regarde la colonne `source` :

| `source` | Valeur de `price_actual_eur_mwh` |
| --- | --- |
| `BATCH` | Le prix réel de l’heure. |
| `SIMULATED_IOT` | Le prix estimé par le modèle pour cette heure. |

Par exemple, une ligne IoT peut contenir `55` dans `price_actual_eur_mwh`. Même si le nom contient « actual », il s’agit ici d’une **estimation**, pas d’un prix réel. `model_version` indique quel modèle l’a calculée.

Le prix annoncé la veille reste dans sa propre colonne, `price_day_ahead_eur_mwh`. Dans cet exemple, il pourrait valoir `50` €/MWh. **Pourquoi regarder `source` ?** La même colonne de prix ne signifie pas la même chose pour le batch et pour l’IoT.

Concrètement, la requête prend `electricity_price_eur_mwh` dans Silver et l’écrit dans `price_actual_eur_mwh` dans Gold. Pour une ligne IoT, la valeur Silver provient de la prédiction ; pour une ligne batch, elle provient des données historiques. Il n’y a pas de colonne Gold séparée pour le prix prédit dans cette configuration.

Si une heure existe déjà dans Gold, le programme la met à jour seulement si la nouvelle version Silver est plus récente. **Pourquoi ?** Une ancienne sauvegarde ne doit pas remplacer une correction déjà publiée.

## Que regarder dans la table de suivi ?

Dans `ops_smartgrid.pipeline_runs`, cherche `pipeline_name = publish_gold` :

- `step = publish_backup` : une ligne par sauvegarde prise en compte.
- `step = publish` : le bilan du passage. `rows_read` compte les lignes lues dans Silver ; `rows_written` compte les lignes ajoutées ou modifiées dans la table de faits.

Il n’y a pas de ligne de suivi séparée pour chaque dimension. Si la publication échoue, le programme essaie d’écrire `publish / FAILED` avec `error_message`.

[Voir le code SQL](../../../../gold/publish_gold.sql) · [Retour au guide](../../README.md) · [Étape suivante](./03-confirmer-la-publication-et-lire-gold.md)

# Étape 6 · Publier Silver dans BigQuery Gold

Le DAG Composer `publish_gold` alimente une seule table de faits à partir de BigQuery Silver. Il publie les données historiques du batch et les mesures du flux IoT avec leur prix prédit pour la même heure H.

## Ce que Terraform déploie

La configuration [terraform/gold/main.tf](../../terraform/gold/main.tf) utilise son propre état et lit les sorties des étapes 2 et 3. Elle ajoute dans `gold_smartgrid` la table de faits, neuf dimensions et la vue `vw_demand_weather`. Elle donne à Composer le droit d’écrire dans Gold et dépose le DAG et le SQL dans le bucket de Composer. Les schémas sont déclarés dans [schemas.tf](../../terraform/gold/schemas.tf).

## Ordre des traitements

| Ordre | Outil | Ce qu’il fait |
| --- | --- | --- |
| 1 | Composer et [publish_gold.py](../../gold/publish_gold.py) | Toutes les cinq minutes, Composer lance le SQL dans BigQuery. |
| 2 | BigQuery et [publish_gold.sql](../../gold/publish_gold.sql) | Le SQL lit les confirmations `backup_silver` réussies dans `ops_smartgrid.pipeline_runs`. Il repère les lots batch et les événements IoT déjà sauvegardés qui attendent leur publication. |
| 3 | BigQuery Silver | Pour le batch, le SQL utilise la fenêtre et l’heure du `MERGE` Silver pour retrouver les versions sauvegardées. Pour le flux IoT, il utilise le jour et l’identifiant du message. La copie GCS sert de sauvegarde et de confirmation. BigQuery Silver fournit les données. |
| 4 | BigQuery Gold | Le SQL met à jour les dimensions, puis la table de faits. Il enregistre les confirmations de publication dans la même transaction. |
| 5 | BigQuery Ops | `pipeline_runs` conserve le statut, la durée, le nombre de sauvegardes publiées et les volumes lus et écrits. Quand il n’y a rien à publier, le statut du passage est `SKIPPED`. Une erreur est enregistrée et Composer peut réessayer. |
| 6 | [Vue BigQuery](../../gold/demand_weather.sql) | `vw_demand_weather` relie les faits aux dimensions. Elle expose les prix, la charge et la température exacte pour les graphiques Looker Studio. |

## Tables et règles du MERGE

`Fact_Energy_KPI` contient **une ligne par pays et par heure UTC**. Elle est partitionnée par date de mesure. `price_actual_eur_mwh` contient le prix réel du batch ou le prix estimé par le modèle approuvé pour l’IoT. Malgré son nom, cette colonne contient donc une estimation pour l’IoT : utilise `source` pour les distinguer et `model_version` pour identifier le modèle. Le prix annoncé la veille reste séparé dans `price_day_ahead_eur_mwh`.

| Dimension | Clé | Valeur ou attributs |
| --- | --- | --- |
| `Dim_Date_Time` | `date_time_id` | Date et heure UTC, jours, mois, trimestre, année et week-end. |
| `Dim_Temperature` | `temperature_id` | Valeur exacte en °C et libellé. La table de faits s’y réfère pour la moyenne, le minimum et le maximum. |
| `Dim_Pressure` | `pressure_id` | Pression en hPa et libellé. |
| `Dim_Humidity` | `humidity_id` | Humidité en pourcentage et libellé. |
| `Dim_Wind_Speed` | `wind_speed_id` | Vitesse en m/s et libellé. |
| `Dim_Wind_Direction` | `wind_direction_id` | Direction en degrés et libellé. |
| `Dim_Precipitation` | `precipitation_id` | Type, durée, quantité en mm et libellé. La table de faits s’y réfère pour la pluie sur 1 h et 3 h et la neige sur 3 h. |
| `Dim_Cloud_Cover` | `cloud_cover_id` | Couverture nuageuse en pourcentage et libellé. |
| `Dim_Weather` | `weather_code` | Code, catégorie et description de la condition météo dominante. |

Les libellés météo servent aux filtres d’analyse. Par exemple, la température est classée *Froid* sous 10 °C, *Doux* de 10 °C à moins de 25 °C et *Chaud* à partir de 25 °C. La valeur exacte reste disponible pour les calculs. Une valeur manquante pointe vers une entrée *Inconnue*.

Le **SCD 1** met à jour les attributs d’une dimension en gardant sa clé. Pour la table de faits, le `MERGE` insère une nouvelle heure ou remplace la ligne par une version Silver plus récente et sauvegardée. Par exemple, une correction de 18 °C à 19 °C modifie la référence de la ligne concernée. Les versions du batch restent consultables dans Silver. Les reçus empêchent de republier la même sauvegarde, et la comparaison des versions empêche une ancienne correction d’écraser une ligne plus récente.

## Vérifier le déploiement

Depuis la racine de `SmartGrid-Pulse`.

```powershell
terraform '-chdir=terraform/gold' init
terraform '-chdir=terraform/gold' validate
terraform '-chdir=terraform/gold' plan
```

Dans Airflow, ouvre **publish_gold**. Dans BigQuery, consulte la vue `gold_smartgrid.vw_demand_weather` pour les résultats métier et `ops_smartgrid.pipeline_runs` pour le suivi du chargement.

```sql
SELECT timestamp_utc, total_load_mw, temperature_c, price_actual_eur_mwh, price_day_ahead_eur_mwh, source
FROM `smartgrid-pulse-v2-aya.gold_smartgrid.vw_demand_weather`
WHERE date_utc = DATE '2018-01-01'
ORDER BY timestamp_utc;
```

## Premier chargement vérifié

Le 30 novembre 2026, Terraform a créé **14 ressources** pour cette étape. Le plan exécuté après le déploiement confirme que les ressources correspondent à la configuration.

La première exécution de `publish_gold` a publié **26 405 lignes**, dont **26 304 lignes batch** et **101 lignes IoT**. La vue renvoie le même nombre de lignes que la table de faits. Le contrôle BigQuery a trouvé **zéro doublon** sur la clé pays et heure UTC. Le premier événement IoT affiche le prix prédit de **29,02 €/MWh** pour son heure, avec la version `smartgrid-price-h@2`.

Un essai dans des tables temporaires BigQuery a vérifié les mises à jour. Une correction a remplacé la valeur et la référence météo de l’heure concernée. Le SCD 1 a actualisé un libellé de pression en gardant son identifiant. Une ancienne sauvegarde traitée ensuite a laissé la correction en place.

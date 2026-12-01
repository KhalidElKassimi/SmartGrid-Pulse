# Dictionnaire des données de SmartGrid Pulse

## Jeu de données batch 2015–2017

Le [CSV combiné énergie et météo](../data/raw_batch_data/energy_temperature_2015_2017.csv) contient **26 304 lignes et 23 colonnes**. Il couvre chaque heure UTC du 1ᵉʳ janvier 2015 à 00 h au 31 décembre 2017 à 23 h.

Une ligne représente **un pays et une heure UTC**. `country_code` et `timestamp_utc` constituent la clé. Les indicateurs d’énergie, les prévisions de la source et la météo de cette heure sont sur la même ligne. Les données énergétiques portent sur l’Espagne. La météo est calculée à partir de Barcelone, Bilbao, Madrid, Séville et Valence.

Le séparateur du fichier est la virgule. Le séparateur décimal est le point. Un champ vide indique une valeur indisponible. Un `0` indique une valeur égale à zéro.

## Colonnes d’identification et d’énergie

| Colonne | Type ou unité | Signification |
| --- | --- | --- |
| `timestamp_utc` | Date et heure UTC | Heure à laquelle se rapportent les mesures, la météo et les prévisions de la ligne. Exemple `2015-01-01T00:00:00Z`. |
| `country_code` | Texte | Code du pays. Le fichier contient `ES` pour l’Espagne. |
| `generation_mw` | Nombre décimal en MW | Somme des productions réelles renseignées pour cette heure dans le CSV brut. La somme est vide si toutes ces productions sont indisponibles. |
| `pumping_consumption_mw` | Nombre décimal en MW | Puissance consommée pour remonter l’eau dans une centrale de pompage-turbinage. |
| `total_load_mw` | Nombre décimal en MW | Charge électrique totale réelle de l’Espagne. |
| `electricity_price_eur_mwh` | Nombre décimal en €/MWh | Prix réel de l’électricité pour l’heure. |
| `total_load_forecast_mw` | Nombre décimal en MW | Prévision de charge totale fournie dans le jeu de données brut pour cette heure. |
| `electricity_price_day_ahead_eur_mwh` | Nombre décimal en €/MWh | Prix arrêté sur le marché du lendemain pour l’heure de livraison. |

## Colonnes météo

Les mesures numériques sont agrégées par heure avec le même poids pour chaque ville ayant une valeur utilisable. La direction du vent utilise une moyenne circulaire. Les champs qui se terminent par `_mode` décrivent ensemble la condition météo retenue comme la plus fréquente. En cas d’égalité entre conditions, le code le plus bas est prioritaire. [Définitions des champs OpenWeather](https://openweathermap.org/api/history-bulk) · [Moyenne de la direction du vent](https://www.weather.gov/media/epz/mesonet/CWOP-WMO8.pdf)

| Colonne | Type ou unité | Signification |
| --- | --- | --- |
| `temperature_5_city_mean_c` | °C | Moyenne des températures observées à cette heure. C’est la valeur utilisée pour l’analyse température–demande. |
| `temperature_min_5_city_mean_c` | °C | Moyenne des températures minimales relevées dans chaque ville à cette heure. |
| `temperature_max_5_city_mean_c` | °C | Moyenne des températures maximales relevées dans chaque ville à cette heure. |
| `pressure_5_city_mean_hpa` | hPa | Moyenne de la pression atmosphérique ramenée au niveau de la mer. |
| `humidity_5_city_mean_pct` | % | Moyenne de l’humidité relative de l’air. |
| `wind_speed_5_city_mean_m_s` | m/s | Moyenne de la vitesse du vent. |
| `rain_1h_5_city_mean_mm` | mm | Moyenne des cumuls de pluie sur la dernière heure. |
| `rain_3h_5_city_mean_mm` | mm | Moyenne des cumuls de pluie sur les trois dernières heures. |
| `snow_3h_5_city_mean_mm` | mm d’eau | Moyenne des quantités de neige sur les trois dernières heures, exprimées en équivalent eau. |
| `cloud_cover_5_city_mean_pct` | % | Moyenne de la part du ciel couverte par les nuages. |
| `wind_direction_5_city_mean_deg` | Degrés (°) | Direction moyenne d’où vient le vent. `0` correspond au nord et `90` à l’est. Un champ vide correspond à une direction indéterminée. |
| `weather_id_mode` | Code entier | Code de la condition météo dominante. Par exemple, `800` signifie « ciel dégagé ». |
| `weather_main_mode` | Texte | Famille de la condition dominante, par exemple `clear` ou `rain`. |
| `weather_description_mode` | Texte | Description de la condition dominante, par exemple `sky is clear`. |
| `weather_icon_mode` | Code texte | Identifiant de l’icône associée à la condition retenue, par exemple `01n`. |

## Valeurs manquantes et agrégation

- La production agrégée est vide pour **16 heures** et la consommation du pompage pour **18 heures**.
- La charge réelle est disponible pour **26 270 heures**. Les **34 heures** avec une charge vide sont écartées quand on calcule la corrélation.
- La direction du vent est indéterminée pour **18 heures**.

## Correspondance avec le modèle Gold

**`Fact_Energy_KPI` est l’unique table de faits.** Elle porte les mesures horaires et les identifiants des dimensions. `Dim_Date_Time` décrit la date et l’heure UTC dans une seule table.

| Champs du CSV | Dimension Gold |
| --- | --- |
| Température moyenne, minimale et maximale | `Dim_Temperature`, référencée par trois identifiants. |
| Pression et humidité | `Dim_Pressure` et `Dim_Humidity`. |
| Vitesse et direction du vent | `Dim_Wind_Speed` et `Dim_Wind_Direction`. |
| Pluie et neige | `Dim_Precipitation`, référencée par type de précipitation et durée. |
| Couverture nuageuse | `Dim_Cloud_Cover`. |
| Condition dominante | `Dim_Weather`, à partir de `weather_id_mode`. |

Une dimension météo numérique contient un identifiant, **la valeur exacte** et **un libellé pour le filtre**. Par exemple, `Dim_Temperature` associe une température de `-0.6373` °C au libellé « Froid ». Dans Gold, `price_actual_eur_mwh` contient le prix réel pour `source = BATCH` et le prix estimé pour `source = SIMULATED_IOT`. Malgré le nom de la colonne, le prix IoT reste une estimation. Les lignes IoT portent la version du modèle. [Architecture Gold](./architecture.md)

## Exemple pour le graphique température–demande

Chaque point représente une heure UTC avec une charge renseignée. Place `temperature_5_city_mean_c` sur l’axe horizontal et `total_load_mw` sur l’axe vertical.

La première ligne correspond au **1ᵉʳ janvier 2015 à 00 h UTC**, avec une charge de **24 382 MW** et une température moyenne de **−0,6373 °C**.

Le CSV combiné est dérivé des sources d’origine `energy_dataset.csv` et `weather_features.csv`.

## Événements IoT simulés de 2018

Le [fichier NDJSON](../data/raw_event_data/events_2018.ndjson) contient **8 757 objets JSON**, un par ligne. Chacun reprend **22 champs du CSV horaire**, avec les mêmes noms, unités et règles d’agrégation. `timestamp_utc` est l’heure de mesure. Les mesures disponibles sont des nombres JSON et les valeurs indisponibles sont `null`. La direction du vent est indéterminée sur six événements. Le périmètre correspond aux événements d’origine. Les deux heures des CSV bruts où la charge réelle est absente sont exclues du flux.

Pour estimer le prix de l’heure H, `electricity_price_eur_mwh` est la cible du CSV historique à cette même heure. Le modèle utilise les entrées disponibles dans le flux à H, par exemple la charge, la production et la météo. Le champ `electricity_price_day_ahead_eur_mwh` est le prix du marché du lendemain. Pour évaluer les estimations de 2018, on compare le prix estimé au prix réel du CSV brut de 2018 sur la même heure UTC.

| Champ supplémentaire | Type | Signification |
| --- | --- | --- |
| `event_id` | Texte | Identifiant stable de l’événement, utilisé pour reconnaître une nouvelle livraison du même message. |
| `schema_version` | Texte | Version du schéma du message. La structure horaire est en version `3.0`. |
| `source` | Texte | Origine du message. `SIMULATED_IOT` identifie le flux de simulation. |

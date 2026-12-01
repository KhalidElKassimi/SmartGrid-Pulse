locals {
  gold_refresh = "Composer publish_gold vérifie toutes les cinq minutes les sauvegardes Silver confirmées et publie les nouvelles versions."
  gold_access  = "Écriture par le compte smartgrid-composer. Lecture via les droits IAM BigQuery sur gold_smartgrid."
  gold_quality = "Contrôles en Silver, puis vérification des versions sauvegardées et publication suivie dans ${local.ops_runs}."
  gold_dimension_common = {
    layer       = "Gold"
    source      = local.silver_table
    destination = "${local.gold_fact} et ${local.gold_view}"
    refresh     = local.gold_refresh
    access      = local.gold_access
    quality     = local.gold_quality
  }

  gold_dimensions = {
    Dim_Date_Time = {
      description   = "Calendrier de l’analyse horaire, avec date, heure, jour, mois, trimestre et année."
      grain_and_key = "Une heure UTC par date_time_id, au format AAAAMMJJHH."
      units         = "Heure et date UTC."
    }
    Dim_Temperature = {
      description   = "Valeurs exactes de température et libellés Froid, Doux ou Chaud. Utilisée pour la moyenne, le minimum et le maximum."
      grain_and_key = "Une valeur par temperature_id."
      units         = "Degrés Celsius (°C)."
    }
    Dim_Pressure = {
      description   = "Pression atmosphérique moyenne et libellé de niveau."
      grain_and_key = "Une valeur par pressure_id."
      units         = "Hectopascals (hPa)."
    }
    Dim_Humidity = {
      description   = "Humidité relative moyenne des cinq villes et libellé de niveau."
      grain_and_key = "Une valeur par humidity_id."
      units         = "Pourcentage (%)."
    }
    Dim_Wind_Speed = {
      description   = "Vitesse moyenne du vent et libellé de force."
      grain_and_key = "Une valeur par wind_speed_id."
      units         = "Mètres par seconde (m/s)."
    }
    Dim_Wind_Direction = {
      description   = "Direction moyenne du vent et libellé cardinal. Une valeur manquante est classée Inconnu."
      grain_and_key = "Une valeur par wind_direction_id."
      units         = "Degrés (°) depuis le nord."
    }
    Dim_Precipitation = {
      description   = "Pluie sur une ou trois heures et neige sur trois heures, avec un libellé d’intensité."
      grain_and_key = "Une valeur par type et durée, identifiée par precipitation_id."
      units         = "Millimètres (mm) et durée en heures."
    }
    Dim_Cloud_Cover = {
      description   = "Couverture nuageuse moyenne et libellé de niveau."
      grain_and_key = "Une valeur par cloud_cover_id."
      units         = "Pourcentage (%)."
    }
    Dim_Weather = {
      description   = "Catégorie et description de la condition météo dominante."
      grain_and_key = "Un code de condition par weather_code."
      units         = "Code et libellés."
    }
  }

  catalog_entries = merge({
    "${split(".", local.datasets.bronze)[1]}/tables/streaming_raw_events" = {
      layer         = "Bronze"
      description   = "Messages bruts du simulateur IoT, avec les métadonnées de livraison Pub/Sub."
      source        = "Cloud Run et Pub/Sub grid-telemetry-topic. Fichier de simulation ${local.raw_objects.iot}."
      destination   = "Archive brute pour vérifier les messages reçus. Le service IoT reçoit les mêmes messages depuis Pub/Sub."
      grain_and_key = "Une livraison Pub/Sub. message_id et subscription_name identifient le message et son abonnement."
      units         = "Heures UTC, payload JSON."
      refresh       = "À chaque message Pub/Sub."
      access        = "Accès IAM BigQuery sur bronze_smartgrid. Écriture par l’abonnement Pub/Sub."
      quality       = "Données brutes. Rejets de validation disponibles dans ${local.ops_rejects}."
    }
    "${split(".", local.datasets.silver)[1]}/tables/energy_weather_clean" = {
      layer         = "Silver"
      description   = "Énergie et météo nettoyées pour l’Espagne. Le batch porte le prix réel et le flux IoT le prix prédit pour H."
      source        = "Batch ${local.raw_objects.batch}. IoT Cloud Run et Pub/Sub à partir de ${local.raw_objects.iot}."
      destination   = "Entraînement train_model, publication publish_gold et sauvegardes GCS partitionnées par date de mesure."
      grain_and_key = "Pays et heure UTC par version. valid_from et valid_to datent les versions. Le batch utilise le SCD 2."
      units         = "MW, €/MWh, météo en °C, hPa, %, m/s, degrés et mm."
      refresh       = "Batch incrémental planifié et IoT traité à chaque message après prédiction."
      access        = "Accès IAM BigQuery sur silver_smartgrid. Écriture autorisée pour Composer et le service Cloud Run IoT."
      quality       = "Great Expectations et règles YAML. Rejets dans ${local.ops_rejects}, copies confirmées dans ${local.ops_runs}."
    }
    (local.gold_dataset) = {
      layer         = "Gold"
      description   = "Données métier horaires de SmartGrid Pulse, avec une table de faits, neuf dimensions et une vue d’analyse."
      source        = local.silver_table
      destination   = "Analyse de la demande, de la météo et des prix dans Looker Studio via ${local.gold_view}."
      grain_and_key = "Une ligne par pays et par heure UTC dans la table de faits."
      units         = "MW, €/MWh et unités météo documentées dans chaque dimension."
      refresh       = local.gold_refresh
      access        = local.gold_access
      quality       = local.gold_quality
    }
    "${local.gold_dataset}/tables/${split(".", local.gold_fact)[2]}" = {
      layer         = "Gold"
      description   = "Production, pompage, charge et prix en Espagne. price_actual_eur_mwh contient le prix réel batch ou le prix prédit IoT pour H selon la source. Le prix annoncé la veille reste séparé."
      source        = "${local.silver_table} via Composer publish_gold. ${local.ops_runs} fournit la version du modèle IoT et la confirmation de sauvegarde."
      destination   = "${local.gold_view} pour l’analyse métier dans Looker Studio."
      grain_and_key = "Une ligne par country_code et timestamp_utc. Partition par date UTC. date_time_id relie la dimension unique date et heure."
      units         = "MW pour la production, le pompage et la charge. €/MWh pour les prix. Les unités météo sont dans les dimensions."
      refresh       = local.gold_refresh
      access        = local.gold_access
      quality       = "MERGE par pays et heure. Une correction sauvegardée plus récente remplace la version courante. ${local.gold_quality}"
    }
    "${local.gold_dataset}/tables/vw_demand_weather" = {
      layer         = "Gold"
      description   = "Vue d’analyse de la charge, de la météo et des prix, avec les valeurs exactes et les libellés de filtre."
      source        = "${local.gold_fact} et les neuf dimensions du dataset ${local.datasets.gold}."
      destination   = "Source de données pour Looker Studio et pour les analyses BigQuery."
      grain_and_key = "Une ligne par pays et heure UTC, comme la table de faits."
      units         = "MW, €/MWh, °C, hPa, %, m/s, degrés et mm."
      refresh       = "Calculée lors de la lecture à partir des tables Gold publiées."
      access        = local.gold_access
      quality       = "La vue relie les faits aux dimensions. Les températures numériques servent aux calculs de corrélation."
    }
    "${split(".", local.datasets.ops)[1]}/tables/pipeline_runs" = {
      layer         = "Ops"
      description   = "Journal des exécutions, volumes, durées, versions de modèle et confirmations des sauvegardes."
      source        = "Cloud Composer, Cloud Run et BigQuery."
      destination   = "Suivi technique, reprise des traitements et sélection des sauvegardes Silver publiables."
      grain_and_key = "Une trace par exécution ou événement et par étape, avec run_id et step."
      units         = "Instants UTC, durées en millisecondes et compteurs de lignes."
      refresh       = "À chaque étape journalisée."
      access        = "Accès IAM BigQuery sur ops_smartgrid pour les comptes de service et les lecteurs autorisés."
      quality       = "Statuts, messages d’erreur, compteurs, identifiant du modèle et URI de sauvegarde."
    }
    "${split(".", local.datasets.ops)[1]}/tables/data_quality_rejects" = {
      layer         = "Ops"
      description   = "Mesures rejetées par les contrôles des flux batch et IoT."
      source        = "Great Expectations et règles de qualité YAML exécutées dans Cloud Run."
      destination   = "Diagnostic des rejets et des règles en cause."
      grain_and_key = "Un rejet identifié par reject_id."
      units         = "Instants UTC, identifiants de règles et données au format JSON."
      refresh       = "À chaque rejet détecté."
      access        = "Accès IAM BigQuery sur ops_smartgrid pour les comptes de service et les lecteurs autorisés."
      quality       = "Contient notamment la règle, la colonne concernée, le motif et la valeur ou mesure rejetée."
    }
    }, {
    for table, fields in local.gold_dimensions :
    "${local.gold_dataset}/tables/${table}" => merge(local.gold_dimension_common, fields)
  })
}

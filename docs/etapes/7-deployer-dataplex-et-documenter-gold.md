# Étape 7 · Déployer Dataplex et documenter Gold

Dataplex, présenté comme **Knowledge Catalog** dans la console, permet de retrouver les tables, leurs fiches métier et leurs liens de traçabilité. BigQuery fournit déjà au catalogue les noms, les schémas et les métadonnées techniques.

## Ce que Terraform déploie

La configuration [terraform/dataplex/main.tf](../../terraform/dataplex/main.tf) réutilise les noms de projet, les datasets et la table de faits des étapes 2 et 6. Elle gère les API `dataplex.googleapis.com` et `datalineage.googleapis.com`, puis crée en `europe-west1` le type d’aspect **Fiche de gouvernance SmartGrid Pulse**.

Un aspect est la fiche ajoutée à une entrée du catalogue. Les fiches sont déclarées dans [catalog.tf](../../terraform/dataplex/catalog.tf). Elles décrivent l’équipe responsable, la provenance, l’utilisation, la clé, les unités, la fréquence, les accès et la qualité. Le nom d’équipe par défaut est **Équipe SmartGrid Pulse**. Il se règle dans la variable Terraform `owner_team`.

## Fiches publiées

| Couche | Entrées |
| --- | --- |
| Bronze | `streaming_raw_events` |
| Silver | `energy_weather_clean`, avec les sources GCS, les contrôles et les sauvegardes |
| Gold | Dataset `gold_smartgrid`, table `Fact_Energy_KPI`, les neuf dimensions dont `Dim_Date_Time`, et la vue `vw_demand_weather` |
| Ops | `pipeline_runs` et `data_quality_rejects` |

La fiche de `Fact_Energy_KPI` indique la clé **pays et heure UTC**, les unités **MW** et **€/MWh**, et l’origine Silver par `publish_gold`. Elle précise que `price_actual_eur_mwh` contient le prix réel batch ou le prix prédit pour H par le modèle approuvé selon la source ; le prix annoncé la veille reste séparé. La fiche de la vue indique son rôle comme source pour Looker Studio.

## Ordre d’exécution

1. Terraform active les API et crée le type de fiche.
2. Terraform exécute [publish_aspects.ps1](../../terraform/dataplex/publish_aspects.ps1). Le script cherche les entrées BigQuery existantes, publie la fiche lorsqu’elle manque ou diffère, puis vérifie les champs enregistrés. L’appel modifie uniquement l’aspect SmartGrid. Les droits d’accès aux données restent gérés dans IAM BigQuery. [Documentation Google Cloud sur les aspects](https://docs.cloud.google.com/knowledge-catalog/docs/enrich-entries-metadata)
3. [lineage.tf](../../terraform/dataplex/lineage.tf) exécute [publish_gold_lineage.ps1](../../terraform/dataplex/publish_gold_lineage.ps1). Le script lit un chargement Gold réussi dans `ops_smartgrid.pipeline_runs` et enregistre les liens Silver → table de faits et dimensions sur la base de cette exécution. Pour les nouveaux jobs BigQuery pris en charge, l’API de traçabilité collecte aussi les liens automatiquement. [Documentation Google Cloud sur la traçabilité](https://docs.cloud.google.com/knowledge-catalog/docs/about-data-lineage)

## Consulter et vérifier

Dans la console du projet `smartgrid-pulse-v2-aya`, ouvre **Knowledge Catalog**, puis recherche `Fact_Energy_KPI`. La section **Aspects** contient la fiche, et l’onglet **Traçabilité** affiche les liens. Pour les nouveaux jobs suivis automatiquement, Google indique un délai d’affichage pouvant aller jusqu’à 24 heures. [Consulter la traçabilité](https://docs.cloud.google.com/knowledge-catalog/docs/use-lineage)

Depuis la racine de `SmartGrid-Pulse`, Terraform et les scripts utilisent les identifiants ADC.

```powershell
terraform '-chdir=terraform/dataplex' init
terraform '-chdir=terraform/dataplex' validate
terraform '-chdir=terraform/dataplex' plan
& './terraform/dataplex/publish_aspects.ps1' -VerifyOnly
```

## Résultat du déploiement

Le 30 novembre 2026, la relecture de l’API a confirmé **16 fiches**, dont **12 pour Gold**. La recherche dans Data Lineage a confirmé **10 liens** depuis `energy_weather_clean`, vers la table de faits et les neuf dimensions. Ces liens reprennent le premier chargement Gold réussi. La vue `vw_demand_weather` a sa propre fiche avec ses tables sources.

Le dernier plan Terraform affiche `No changes`.

# Étape 1 · Déployer Cloud Storage et déposer les données

Cette étape crée le bucket Cloud Storage qui reçoit les données d’entrée de SmartGrid Pulse. Terraform crée le bucket puis y dépose le CSV du batch 2015–2017 et le NDJSON de la simulation IoT 2018.

## Résultat du déploiement

Le bucket **`smartgrid-pulse-v2-aya-raw-bronze`** a été créé dans le projet GCP **`smartgrid-pulse-v2-aya`**, en région **`europe-west1`**. [Ouvrir le bucket dans la console GCP](https://console.cloud.google.com/storage/browser/smartgrid-pulse-v2-aya-raw-bronze?project=smartgrid-pulse-v2-aya)

```text
gs://smartgrid-pulse-v2-aya-raw-bronze/
└── raw/
    ├── batch/energy_temperature_2015_2017.csv
    └── iot/events_2018.ndjson
```

Cloud Storage affiche les préfixes `raw/batch/` et `raw/iot/` comme des dossiers. Les préfixes font partie du nom de chaque fichier dans le bucket.

| Entrée | Fichier local | Contenu |
| --- | --- | --- |
| Batch | [energy_temperature_2015_2017.csv](../../data/raw_batch_data/energy_temperature_2015_2017.csv) | Historique énergie et météo, avec une ligne par heure UTC de 2015 à 2017. |
| IoT | [events_2018.ndjson](../../data/raw_event_data/events_2018.ndjson) | Événements simulés de 2018, avec un objet JSON par ligne. |

## Comment fonctionne le code Terraform

La configuration se trouve dans [terraform/main.tf](../../terraform/main.tf). Le fournisseur `hashicorp/google` permet à Terraform d’appeler GCP. Il utilise les identifiants d’application par défaut, appelés **ADC**, déjà configurés sur le poste.

### Choisir le projet et la région

```hcl
variable "project_id" {
  description = "Identifiant du projet GCP qui héberge le bucket Bronze."
  type        = string
}

variable "region" {
  description = "Région du bucket Cloud Storage."
  type        = string
  default     = "europe-west1"
}

provider "google" {
  project = var.project_id
  region  = var.region
}
```

On donne l’identifiant du projet lors du `terraform plan`. La région par défaut correspond au choix de cette étape. Terraform utilise ces deux valeurs pour cibler le déploiement.

### Créer un bucket privé

```hcl
resource "google_storage_bucket" "raw_bronze" {
  project                     = var.project_id
  name                        = "${var.project_id}-raw-bronze"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
}
```

- `name` construit le nom du bucket à partir de l’identifiant du projet.
- `storage_class = "STANDARD"` définit la classe de stockage pour des fichiers consultés régulièrement.
- `uniform_bucket_level_access = true` fait gérer les accès par les permissions IAM du bucket. `public_access_prevention = "enforced"` bloque l’accès public.
- `force_destroy = false` empêche Terraform de vider automatiquement le bucket pour le supprimer. Les objets gérés par Terraform ont leur propre cycle de vie.

### Déposer les deux fichiers

```hcl
locals {
  raw_objects = {
    batch = {
      name         = "raw/batch/energy_temperature_2015_2017.csv"
      source       = "${path.module}/../data/raw_batch_data/energy_temperature_2015_2017.csv"
      content_type = "text/csv"
    }
    iot = {
      name         = "raw/iot/events_2018.ndjson"
      source       = "${path.module}/../data/raw_event_data/events_2018.ndjson"
      content_type = "application/x-ndjson"
    }
  }
}

resource "google_storage_bucket_object" "raw" {
  for_each = local.raw_objects

  bucket       = google_storage_bucket.raw_bronze.name
  name         = each.value.name
  source       = each.value.source
  content_type = each.value.content_type
}
```

Dans `raw_objects`, `source` indique le fichier local et `name` indique sa destination dans GCS. `path.module` désigne le dossier qui contient le fichier Terraform. `for_each` crée un objet pour l’entrée `batch` et un autre pour l’entrée `iot`. La référence à `google_storage_bucket.raw_bronze.name` indique à Terraform que le bucket doit exister avant le dépôt des fichiers.

Les sorties `raw_bucket_uri` et `raw_object_uris` donnent les chemins `gs://` du bucket et des objets. Ces chemins serviront aux traitements des prochaines étapes.

## Outils et ordre d’exécution

1. **Terraform** lit `main.tf` et prépare le plan à partir des deux fichiers locaux. Le fournisseur Google transmet les demandes à GCP avec les identifiants ADC.
2. **Cloud Storage** reçoit la création du bucket privé. Terraform envoie ensuite les deux fichiers avec `google_storage_bucket_object.raw`.
3. **Terraform** enregistre les chemins GCS dans son état. L’[étape 3](./3-preparer-le-batch-bronze-vers-silver.md) utilise ces sorties pour retrouver le CSV et le dossier `raw/batch/`. Le NDJSON est l’entrée du futur simulateur IoT.
4. **PowerShell** exécute le contrôle présenté plus bas. Il lit les empreintes du dernier état Terraform et les compare à celles des fichiers locaux pour vérifier le dépôt.

Le dépôt des fichiers fait partie de l’`apply`. Le traitement des données et les requêtes BigQuery commencent avec les pipelines des étapes suivantes.

## Commandes de déploiement

Les commandes ci-dessous se lancent dans PowerShell depuis la racine du dépôt `SmartGrid-Pulse`.

```powershell
terraform -chdir=terraform init -input=false
terraform -chdir=terraform fmt -check
terraform -chdir=terraform validate
terraform -chdir=terraform plan -input=false '-var=project_id=smartgrid-pulse-v2-aya' '-out=raw-storage.tfplan'
terraform -chdir=terraform apply -input=false raw-storage.tfplan
terraform -chdir=terraform output
```

1. `init` initialise Terraform et rend disponible le fournisseur Google.
2. `fmt -check` vérifie le format du code. `validate` vérifie la configuration.
3. `plan` affiche les opérations prévues et enregistre le plan dans `raw-storage.tfplan`. Le premier plan prévoyait trois créations, un bucket et deux objets.
4. `apply` exécute le plan enregistré. Le déploiement a créé les trois ressources.
5. `output` affiche leurs chemins dans Cloud Storage.

Pendant cette session, le registre Terraform était inaccessible depuis l’environnement d’exécution. L’initialisation a utilisé une copie du fournisseur Google déjà disponible dans le dossier `gcp` du même espace de travail.

```powershell
$providerMirror = (Resolve-Path -LiteralPath '../gcp/smartgrid-pulse/terraform/.terraform/providers').Path
terraform -chdir=terraform init -input=false "-plugin-dir=$providerMirror"
```

Le [fichier de verrouillage](../../terraform/.terraform.lock.hcl) enregistre la version **`7.46.2`** du fournisseur Google et ses empreintes de vérification.

## Vérifier les fichiers déposés

Après le déploiement, un nouveau `terraform plan` a relu les ressources dans GCP et a confirmé **zéro changement à appliquer**.

```powershell
terraform -chdir=terraform plan -input=false -detailed-exitcode '-var=project_id=smartgrid-pulse-v2-aya'
```

Le contrôle PowerShell ci-dessous compare l’empreinte MD5 de chaque fichier local à celle de l’objet que Terraform a récupérée de Cloud Storage. Les deux comparaisons ont réussi.

```powershell
$stateView = terraform -chdir=terraform show -json | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw 'Lecture Terraform impossible.' }

$localFiles = @{
    'raw/batch/energy_temperature_2015_2017.csv' = 'data/raw_batch_data/energy_temperature_2015_2017.csv'
    'raw/iot/events_2018.ndjson' = 'data/raw_event_data/events_2018.ndjson'
}
$objects = @($stateView.values.root_module.resources |
    Where-Object { $_.type -eq 'google_storage_bucket_object' })

if ($objects.Count -ne $localFiles.Count) { throw 'Nombre de fichiers inattendu.' }

foreach ($object in $objects) {
    $name = $object.values.name
    $localHash = (Get-FileHash -LiteralPath $localFiles[$name] -Algorithm MD5).Hash
    if ($localHash -ne $object.values.md5hexhash) {
        throw "Empreinte différente pour $name"
    }
    "Vérifié : gs://$($object.values.bucket)/$name"
}
```

Si une empreinte diffère, le contrôle s’arrête et indique le fichier concerné.

## Où se trouve l’état Terraform

Terraform enregistre l’infrastructure qu’il gère dans `terraform/terraform.tfstate`. Pour cette première étape, l’état est **local**. Il faut garder ce fichier pour les prochains déploiements afin que Terraform retrouve les ressources déjà créées. Le [.gitignore du dossier Terraform](../../terraform/.gitignore) exclut l’état et les plans de Git.

Chaque étape a sa fiche numérotée dans `docs/etapes`. La fiche explique ce que Terraform crée, le rôle de chaque outil, l’ordre d’exécution des scripts et des requêtes, puis les vérifications et le résultat attendu.

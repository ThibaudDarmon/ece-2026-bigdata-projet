# Collecteur de snapshots Vélib vers S3

Ce dossier collecte automatiquement **12 snapshots** de la disponibilité des stations Vélib et les dépose sur S3 :

- **matin** : 8h00, 8h10, 8h20, 8h30, 8h40, 8h50 (6 fichiers)
- **soir** : 17h00, 17h10, 17h20, 17h30, 17h40, 17h50 (6 fichiers)
- le **lundi 30 novembre 2026**, à l'heure de Paris.

| Fichier | Rôle |
|---|---|
| `collect_velib.py` | Télécharge un snapshot et l'envoie sur S3 (une exécution = un fichier) |
| `cronjob-velib.yaml` | CronJob Kubernetes qui lance le script selon le planning |
| `secret-s3.example.yaml` | Modèle de Secret pour les identifiants S3 |
| `Dockerfile` | Optionnel : image avec boto3 déjà installé |

## La source de données

Jeu de données data.gouv.fr « Vélib - Vélos et bornes - Disponibilité temps réel », ressource
`0845c838-6f18-40c3-936f-da204107759a` (CSV, environ 200 Ko, environ 1 500 stations). L'URL de téléchargement réelle est :

```
https://opendata.paris.fr/api/explore/v2.1/catalog/datasets/velib-disponibilite-en-temps-reel/exports/csv?use_labels=true
```

Colonnes utiles : code et nom de la station, `capacity`, vélos disponibles (mécaniques / électriques),
bornettes libres, `duedate` (heure de la dernière mise à jour de la station), coordonnées GPS et commune.
Le séparateur du CSV est `;`.

> Les données d'opendata.paris.fr ne sont pas rafraîchies à la minute : le 27/11 à 14h07, la dernière
> `duedate` datait de 13h44. Deux snapshots à 10 min d'intervalle peuvent donc parfois être identiques.
> Pensez à vous fier à la colonne `duedate` dans l'analyse. Si c'est gênant, deux solutions : espacer
> les snapshots (`*/20` dans le schedule et `MAX_FILES` adapté), ou changer `SOURCE_URL` vers le flux
> GBFS officiel mis à jour chaque minute :
> `https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json`
> (attention : ce flux ne donne pas les coordonnées, il faut les joindre via `station_information.json`).

## Clés S3 produites

```
s3://<bucket>/velib/2026-11-30/matin/velib_2026-11-30T08-00.csv
...
s3://<bucket>/velib/2026-11-30/soir/velib_2026-11-30T17-50.csv
```

L'heure dans le nom est l'heure de Paris. Le script compte les fichiers déjà présents sous
`S3_PREFIX/` et **ne télécharge plus rien une fois `MAX_FILES` (12) atteint**. Même si le CronJob
continue de tourner, on ne dépasse jamais 12 fichiers.

> Utilisez un `S3_PREFIX` vide de tout fichier `velib_*` avant de commencer (par exemple `velib` sur un
> bucket neuf), sinon les anciens fichiers comptent dans la limite.

## Configuration (variables d'environnement)

| Variable | Défaut | Description |
|---|---|---|
| `S3_BUCKET` | (obligatoire) | Nom du bucket |
| `S3_PREFIX` | `velib` | Dossier dans le bucket |
| `S3_ENDPOINT_URL` | vide (AWS) | Pour MinIO / OVH / Scaleway, par ex. `http://minio.minio.svc:9000` |
| `AWS_DEFAULT_REGION` | `eu-west-3` | Région du bucket |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (+ `AWS_SESSION_TOKEN`) | via le Secret | Identifiants S3 |
| `MAX_FILES` | `12` | Nombre de snapshots à collecter |
| `SOURCE_URL` | CSV ci-dessus | URL à télécharger |
| `TZ_NAME` | `Europe/Paris` | Fuseau utilisé pour les noms de fichiers |
| `DRY_RUN` | `0` | `1` = écrit dans `./snapshots/` au lieu d'envoyer sur S3 |

## 1. Tester en local avant lundi

```bash
pip install boto3
# Test sans S3 :
DRY_RUN=1 python collect_velib.py
# Test avec S3 :
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... S3_BUCKET=mon-bucket-velib S3_PREFIX=test-velib
python collect_velib.py
aws s3 ls s3://mon-bucket-velib/test-velib/ --recursive
```

Utilisez un `S3_PREFIX` de test (ici `test-velib`) pour que vos essais ne comptent pas dans les 12 fichiers de lundi.

## 2. Déployer sur Kubernetes (à faire avant lundi 8h)

```bash
# a) Les identifiants S3
cp secret-s3.example.yaml secret-s3.yaml   # remplir les valeurs
kubectl apply -f secret-s3.yaml

# b) Le script, monté dans le Pod via une ConfigMap
kubectl create configmap velib-collector-script --from-file=collect_velib.py

# c) Adapter S3_BUCKET / AWS_DEFAULT_REGION / S3_ENDPOINT_URL dans cronjob-velib.yaml, puis :
kubectl apply -f cronjob-velib.yaml
kubectl get cronjob velib-snapshots
```

Le Pod part de l'image `python:3.12-slim` et installe boto3 au démarrage (le cluster doit donc avoir
accès à Internet, ce qui est de toute façon nécessaire pour télécharger les données). Si PyPI est
bloqué, construisez l'image du `Dockerfile`, poussez-la et remplacez `image:`, `command:` et `args:`
dans le CronJob.

**Tester tout de suite, sans attendre lundi** (crée un Job unique à partir du CronJob) :

```bash
kubectl create job --from=cronjob/velib-snapshots velib-test-1
kubectl logs -f job/velib-test-1
```

Ce test compte dans les 12 fichiers s'il écrit sous le même préfixe. Supprimez ensuite le fichier de
test sur S3 (`aws s3 rm ...`) ou changez temporairement `S3_PREFIX`.

### Le planning et le champ `timeZone`

```yaml
schedule: "0-50/10 8,17 30 11 *"   # minutes 0,10,...,50 ; heures 8 et 17 ; le 30 novembre
timeZone: "Europe/Paris"
```

- Sans `timeZone`, Kubernetes interprète le schedule en **UTC** : 8h serait 9h à Paris en hiver.
- `timeZone` est stable depuis **Kubernetes 1.27** (`kubectl version` pour vérifier). Sur un cluster
  plus ancien, retirez la ligne et décalez d'une heure : `"0-50/10 7,16 30 11 *"` (Paris = UTC+1 en novembre).
- Le planning cible le 30 novembre. Pour le lancer un autre jour, remplacez `30 11 *` par le jour et le
  mois voulus, ou par `* * 1` pour « chaque lundi ».

## 3. Suivre la collecte lundi

```bash
kubectl get jobs -l app=velib-collector --sort-by=.metadata.creationTimestamp
kubectl logs job/<nom-du-job>
aws s3 ls s3://mon-bucket-velib/velib/ --recursive | wc -l   # doit finir à 12
```

## 4. Arrêter et nettoyer une fois les 12 fichiers obtenus

```bash
# Mettre en pause (réversible) :
kubectl patch cronjob velib-snapshots -p '{"spec":{"suspend":true}}'

# Ou tout supprimer (les Jobs et Pods créés par le CronJob partent avec) :
kubectl delete cronjob velib-snapshots
kubectl delete configmap velib-collector-script
kubectl delete secret velib-s3-credentials
```

Les fichiers restent sur S3 : seule l'infrastructure de collecte est supprimée.

## Alternative sans Kubernetes (cron classique)

Sur une machine Linux qui reste allumée lundi, `crontab -e` :

```cron
CRON_TZ=Europe/Paris
0-50/10 8,17 30 11 * cd /chemin/velib-collector && S3_BUCKET=mon-bucket-velib /usr/bin/python3 collect_velib.py >> collect.log 2>&1
```

(les identifiants AWS sont lus depuis `~/.aws/credentials`). Retirez la ligne une fois terminé.

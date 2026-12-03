#!/usr/bin/env python3
"""
Envoie sur S3 les snapshots enregistrés en local (mode DRY_RUN de collect_velib.py).

Les fichiers locaux s'appellent par ex. velib__2026-12-03__matin__velib_2026-12-03T08-00.csv ;
la clé S3 est reconstruite en remplaçant "__" par "/" :
    velib/2026-12-03/matin/velib_2026-12-03T08-00.csv

Usage :
    S3_BUCKET=mon-bucket python envoyer_sur_s3.py donnees/2026-12-03
Variables : S3_BUCKET (obligatoire), S3_ENDPOINT_URL, AWS_DEFAULT_REGION,
identifiants AWS habituels (~/.aws/credentials ou variables d'environnement).
Ajouter DRY_RUN=1 pour seulement afficher ce qui serait envoyé.
"""
import os
import sys

bucket = os.environ.get("S3_BUCKET")
dry = os.environ.get("DRY_RUN", "0") == "1"
folder = sys.argv[1] if len(sys.argv) > 1 else "donnees"

if not bucket and not dry:
    sys.exit("ERREUR : définir S3_BUCKET.")

files = sorted(f for f in os.listdir(folder) if f.startswith("velib__") and "__velib_" in f)
if not files:
    sys.exit(f"Aucun snapshot trouvé dans {folder}.")

s3 = None
if not dry:
    import boto3
    s3 = boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT_URL") or None,
                      region_name=os.environ.get("AWS_DEFAULT_REGION", "eu-west-3"))

for name in files:
    key = name.replace("__", "/")
    path = os.path.join(folder, name)
    if dry:
        print(f"[DRY_RUN] {path} -> s3://{bucket or '<bucket>'}/{key}")
        continue
    s3.upload_file(path, bucket, key, ExtraArgs={"ContentType": "text/csv"})
    print(f"Envoyé : s3://{bucket}/{key}")

print(f"{len(files)} fichier(s) traité(s).")

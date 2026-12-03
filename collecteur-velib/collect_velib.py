#!/usr/bin/env python3
"""
Collecteur de snapshots Vélib -> S3.

À chaque exécution :
  1. vérifie combien de snapshots existent déjà sous le préfixe S3 ;
     si MAX_FILES est atteint, le script s'arrête sans rien télécharger ;
  2. télécharge la ressource "Vélib - Vélos et bornes - Disponibilité temps réel"
     (CSV de opendata.paris.fr, ressource data.gouv.fr 0845c838-6f18-40c3-936f-da204107759a) ;
  3. l'envoie sur S3 avec une clé horodatée (heure de Paris), par ex.
       velib/2026-11-30/matin/velib_2026-11-30T08-10.csv

Toute la configuration passe par des variables d'environnement (voir README.md).
Dépendance : boto3 (pip install boto3).
"""
import gzip
import os
import sys
import time
import urllib.request
from datetime import datetime
from zoneinfo import ZoneInfo

DEFAULT_URL = (
    "https://opendata.paris.fr/api/explore/v2.1/catalog/datasets/"
    "velib-disponibilite-en-temps-reel/exports/csv?use_labels=true"
)

SOURCE_URL = os.environ.get("SOURCE_URL", DEFAULT_URL)
S3_BUCKET = os.environ.get("S3_BUCKET")              # obligatoire (sauf DRY_RUN)
S3_PREFIX = os.environ.get("S3_PREFIX", "velib").strip("/")
S3_ENDPOINT_URL = os.environ.get("S3_ENDPOINT_URL") or None  # MinIO, OVH, Scaleway... ; vide = AWS
AWS_REGION = os.environ.get("AWS_DEFAULT_REGION", "eu-west-3")
MAX_FILES = int(os.environ.get("MAX_FILES", "12"))
TZ = ZoneInfo(os.environ.get("TZ_NAME", "Europe/Paris"))
DRY_RUN = os.environ.get("DRY_RUN", "0") == "1"      # 1 = écrit en local, pas d'envoi S3
LOCAL_DIR = os.environ.get("LOCAL_DIR", "./snapshots")
TIMEOUT = int(os.environ.get("HTTP_TIMEOUT", "60"))


def log(msg):
    print(f"[{datetime.now(TZ):%Y-%m-%d %H:%M:%S %Z}] {msg}", flush=True)


def window_label(now):
    """'matin' avant 13h, 'soir' après : pratique pour séparer les deux séries."""
    return "matin" if now.hour < 13 else "soir"


def file_extension(url):
    for ext in ("geojson", "json", "csv", "shp"):
        if f"/exports/{ext}" in url or url.endswith(f".{ext}"):
            return "zip" if ext == "shp" else ext
    return "json" if url.endswith("gbfs.json") else "dat"


def download(url):
    req = urllib.request.Request(url, headers={"User-Agent": "velib-snapshot-collector/1.0"})
    with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} sur {url}")
        data = resp.read()
    # Le serveur renvoie parfois le fichier compressé en gzip sans qu'on l'ait demandé.
    return gzip.decompress(data) if data[:2] == b"\x1f\x8b" else data


def count_existing(s3):
    """Compte les snapshots déjà présents sous S3_PREFIX/."""
    n = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=f"{S3_PREFIX}/"):
        n += sum(1 for o in page.get("Contents", []) if "/velib_" in o["Key"])
    return n


def main():
    now = datetime.now(TZ)
    ext = file_extension(SOURCE_URL)
    key = f"{S3_PREFIX}/{now:%Y-%m-%d}/{window_label(now)}/velib_{now:%Y-%m-%dT%H-%M}.{ext}"

    if DRY_RUN:
        existing = len([f for f in os.listdir(LOCAL_DIR)] if os.path.isdir(LOCAL_DIR) else [])
    else:
        if not S3_BUCKET:
            log("ERREUR : la variable S3_BUCKET n'est pas définie.")
            return 2
        import boto3
        s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT_URL, region_name=AWS_REGION)
        existing = count_existing(s3)

    log(f"{existing} snapshot(s) déjà collecté(s) (limite : {MAX_FILES}).")
    if existing >= MAX_FILES:
        log("Limite atteinte : rien à faire. Vous pouvez supprimer le CronJob.")
        return 0

    log(f"Téléchargement de {SOURCE_URL}")
    # L'export CSV est parfois tronqué (ex. 74 Ko au lieu de ~200 Ko) : on retente.
    min_lines = int(os.environ.get("MIN_LINES", "1000")) if ext == "csv" else 0
    for attempt in range(1, 4):
        data = download(SOURCE_URL)
        if data.count(b"\n") >= min_lines:
            break
        log(f"Export incomplet ({data.count(b'\n')} lignes), nouvel essai {attempt}/3 dans 20 s.")
        time.sleep(20)
    if len(data) < 1000:
        raise RuntimeError(f"Fichier suspect ({len(data)} octets) : {data[:200]!r}")
    log(f"{len(data) / 1024:.0f} Ko reçus.")

    if DRY_RUN:
        path = os.path.join(LOCAL_DIR, key.replace("/", "__"))
        os.makedirs(LOCAL_DIR, exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
        log(f"[DRY_RUN] écrit dans {path}")
    else:
        content_type = {"csv": "text/csv", "json": "application/json",
                        "geojson": "application/geo+json", "zip": "application/zip"}.get(ext)
        extra = {"ContentType": content_type} if content_type else {}
        s3.put_object(Bucket=S3_BUCKET, Key=key, Body=data,
                      Metadata={"source-url": SOURCE_URL, "collected-at": now.isoformat()},
                      **extra)
        log(f"Envoyé sur s3://{S3_BUCKET}/{key}")

    log(f"Snapshot {existing + 1}/{MAX_FILES} OK.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:  # échec visible dans `kubectl logs` et le statut du Job
        log(f"ERREUR : {e}")
        sys.exit(1)

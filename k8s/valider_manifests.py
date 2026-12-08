"""Valide les manifests de k8s/ hors cluster (équivalent léger de kubeconform).

- schéma JSON strict de chaque objet (Kubernetes 1.32 + CRD SparkApplication v1beta2) :
  un champ mal orthographié ou mal placé est refusé ;
- chaque clé de ConfigMap citée dans un "items" existe bien dans creer-configmaps-code.sh
  et le fichier correspondant existe dans le repo.

Usage (depuis la racine du repo) : uv run --with jsonschema --with pyyaml python k8s/valider_manifests.py
Dépendances : pyyaml, jsonschema. Les schémas sont téléchargés dans k8s/.schemas/ (ignoré par git).
La validation côté cluster reste : kubectl apply --dry-run=server -f k8s/
"""
import glob, json, os, re, sys, urllib.request
import jsonschema, yaml

K8S = "https://raw.githubusercontent.com/yannh/kubernetes-json-schema/master/v1.32.0-standalone-strict"
SCHEMAS = {
    ("ConfigMap", "v1"): f"{K8S}/configmap-v1.json",
    ("Secret", "v1"): f"{K8S}/secret-v1.json",
    ("CronJob", "batch/v1"): f"{K8S}/cronjob-batch-v1.json",
    ("Job", "batch/v1"): f"{K8S}/job-batch-v1.json",
    ("SparkApplication", "sparkoperator.k8s.io/v1beta2"):
        "https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/sparkoperator.k8s.io/sparkapplication_v1beta2.json",
}
ICI = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(ICI)
CACHE = os.path.join(ICI, ".schemas")


def schema(kind, api):
    url = SCHEMAS[(kind, api)]
    os.makedirs(CACHE, exist_ok=True)
    path = os.path.join(CACHE, url.rsplit("/", 1)[1])
    if not os.path.exists(path):
        urllib.request.urlretrieve(url, path)
    with open(path) as f:
        return json.load(f)


def main():
    ok = True
    with open(os.path.join(ICI, "creer-configmaps-code.sh")) as f:
        fichiers = {os.path.basename(p): p for p in re.findall(r"--from-file=([\w/.]+\.\w+)", f.read())}
    for p in fichiers.values():
        if not os.path.exists(os.path.join(REPO, p)):
            ok = False
            print(f"KO  fichier absent du repo : {p}")
    for fichier in sorted(glob.glob(os.path.join(ICI, "*.yaml"))):
        nom = os.path.basename(fichier)
        with open(fichier) as f:
            texte = f.read()
        for doc in yaml.safe_load_all(texte):
            erreurs = list(jsonschema.Draft7Validator(schema(doc["kind"], doc["apiVersion"])).iter_errors(doc))
            for e in erreurs:
                print(f"KO  {nom} {'.'.join(map(str, e.path))} : {e.message[:200]}")
            ok &= not erreurs
            print(f"{'OK ' if not erreurs else 'KO '} {nom} : {doc['kind']}/{doc['metadata']['name']}")
        for cle in re.findall(r"key: ([\w.]+\.(?:py|sql|yml))", texte):
            if cle not in fichiers:
                ok = False
                print(f"KO  {nom} : la clé {cle} n'est pas créée par creer-configmaps-code.sh")
    print("\nTous les manifests sont valides." if ok else "\nÉCHEC de la validation.")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

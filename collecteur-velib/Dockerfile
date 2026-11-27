# Optionnel : image avec boto3 préinstallé (si le cluster n'a pas accès à PyPI).
FROM python:3.12-slim
RUN pip install --no-cache-dir boto3
COPY collect_velib.py /app/collect_velib.py
CMD ["python", "/app/collect_velib.py"]

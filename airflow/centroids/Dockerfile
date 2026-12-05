# the centroids job's python with its packages, so a pod of the holidayfriend_centroids dag starts without installing
# them. the script and cities.json aren't in it: the pod mounts them from the holidayfriend-centroids config map, so a
# change of them is a kubectl apply -k airflow/ and not a build. built by .github/workflows/services.yml
FROM python:3.13-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --root-user-action=ignore --disable-pip-version-check -r /tmp/requirements.txt \
    && rm /tmp/requirements.txt
# nobody: the job needs no write but the pod's xcom file, an emptyDir anyone can write
USER 65534
ENTRYPOINT ["python", "-u"]

# the kmeans job: python with its packages, kmeans.py and its cities.json, so one tag is the code and what it runs on.
# built by .github/workflows/services.yml on a push that changes airflow/kmeans/, the dag runs it by that tag
FROM python:3.13-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --root-user-action=ignore --disable-pip-version-check -r /tmp/requirements.txt \
    && rm /tmp/requirements.txt
# after the packages, so a change of the script alone reuses their layer
COPY kmeans.py cities.json /app/
# nobody: the job needs no write but the pod's xcom file, an emptyDir anyone can write
USER 65534
# the pod's arguments are the command's: list, country <code> or global
ENTRYPOINT ["python", "-u", "/app/kmeans.py"]

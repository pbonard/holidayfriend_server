"""holidayfriend's post centroids, once a day: pods in the holidayfriend namespace run centroids/centroids.py, with the
holidayfriend config map, the mysql secret, and the valkey-user and valkey-cert the reflector copies there. The
script, its cities.json and this dag are config maps (airflow/kustomization.yaml), airflow's scheduler starts the pods
with the role of airflow/rbac.yaml.

    list ──► country [AU] ─► country [CN] ─► … ──► global

list asks mysql for the countries with enough posts, then a pod a country, one at a time, writes the country's key and
its cities'. global goes last, whether the countries all went well or not: it doesn't need them. a failed country is
retried alone.
"""

from datetime import timedelta

import pendulum
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import dag
from kubernetes.client import models as k8s

NAMESPACE = "holidayfriend"
SCRIPTS = "/scripts"
VALKEY_CERT = "/cert/valkey"

# what every pod has. its image is airflow/centroids/Dockerfile's, python with requirements.txt's packages, built and
# pushed by .github/workflows/services.yml. latest, pulled each time: a change of the packages is a push and nothing
# here. the script is the config map's, its arguments are the pod's
POD = dict(
    namespace=NAMESPACE,
    in_cluster=True,
    image="ghcr.io/pbonard/holidayfriend/centroids:latest",
    image_pull_policy="Always",
    # the holidayfriend namespace's, as its services'
    image_pull_secrets=[k8s.V1LocalObjectReference(name="ghcr")],
    cmds=["python", "-u", f"{SCRIPTS}/centroids.py"],
    # MILVUS_URL, MYSQL_* and VALKEY_*, and the mysql secret's MYSQL_USERNAME and MYSQL_PASSWORD
    env_from=[
        k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="config-map")),
        k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="mysql")),
    ],
    env_vars=[
        k8s.V1EnvVar(
            name="VALKEY_PASSWORD",
            value_from=k8s.V1EnvVarSource(secret_key_ref=k8s.V1SecretKeySelector(name="valkey-user", key="lule")),
        ),
        # the run's time, so each of its pods has the same window: a retry or a later country too
        k8s.V1EnvVar(name="CENTROIDS_NOW_MS", value="{{ (dag_run.run_after.timestamp() * 1000) | int }}"),
    ],
    volumes=[
        k8s.V1Volume(name="scripts", config_map=k8s.V1ConfigMapVolumeSource(name="holidayfriend-centroids")),
        # the ca only, VALKEY_CA_CERT_PATH. the secret's key stays out of the pod
        k8s.V1Volume(
            name="valkey-cert",
            secret=k8s.V1SecretVolumeSource(
                secret_name="valkey-cert", items=[k8s.V1KeyToPath(key="ca.crt", path="ca.crt")]
            ),
        ),
    ],
    volume_mounts=[
        k8s.V1VolumeMount(name="scripts", mount_path=SCRIPTS, read_only=True),
        k8s.V1VolumeMount(name="valkey-cert", mount_path=VALKEY_CERT, read_only=True),
    ],
    # a page of 1000 posts' vectors at a time, about 4 MB: scikit-learn's own is most of it
    container_resources=k8s.V1ResourceRequirements(
        requests={"cpu": "500m", "memory": "512Mi"}, limits={"memory": "2Gi"}
    ),
    get_logs=True,
    log_events_on_failure=True,
    # a failed pod stays to be looked at, a retry makes another
    on_finish_action="delete_succeeded_pod",
    startup_timeout_seconds=300,
    execution_timeout=timedelta(minutes=30),
)


def country_arguments(country: str) -> list:
    return ["country", country]


@dag(
    dag_id="holidayfriend_centroids",
    # 03:00 UTC, a quiet hour. a missed day isn't made up: the next run clusters the same posts and more
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["holidayfriend"],
)
def holidayfriend_centroids():
    # its return value is the json list centroids.py leaves in the pod's xcom file
    countries = KubernetesPodOperator(
        task_id="list", name="holidayfriend-centroids-list", arguments=["list"], do_xcom_push=True, **POD
    )
    by_country = KubernetesPodOperator.partial(
        task_id="country",
        name="holidayfriend-centroids-country",
        # one at a time
        max_active_tis_per_dag=1,
        # the country, in the ui
        map_index_template="{{ task.arguments[1] }}",
        **POD,
    ).expand(arguments=countries.output.map(country_arguments))
    everywhere = KubernetesPodOperator(
        task_id="global",
        name="holidayfriend-centroids-global",
        arguments=["global"],
        # after the countries however they went, and without any: one pod at a time
        trigger_rule="all_done",
        **POD,
    )
    by_country >> everywhere


holidayfriend_centroids()

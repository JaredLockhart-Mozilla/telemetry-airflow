"""
See [highwind in the docker-etl repository](https://github.com/mozilla/docker-etl/tree/main/jobs/highwind).

Highwind is a proof of concept for Nimbus experiment analysis. It aggregates per-branch sufficient
statistics for guardrail metrics in BigQuery, then computes CUPED-adjusted sequential confidence
intervals from them. One run is a full recompute of every live experiment for one app: it reads
the experiment mirror, aggregates each metric over windows anchored to each analysis unit's own
enrollment, and writes results to the `highwind_poc` dataset in `moz-fx-data-experiments` plus one
JSON blob per experiment. Firefox Desktop, Fenix and Firefox for iOS each run as their own task,
since each app reads its own enrollment and guardrail tables.

It runs alongside Jetstream and replaces nothing.
"""

from collections import namedtuple
from datetime import datetime, timedelta

from airflow import DAG
from airflow.sensors.external_task import ExternalTaskSensor

from operators.gcp_container_operator import GKEPodOperator
from utils.constants import ALLOWED_STATES, FAILED_STATES
from utils.tags import Tag

default_args = {
    "owner": "jkerim@mozilla.com",
    "email": [
        "jkerim@mozilla.com",
        "ykhurana@mozilla.com",
        "telemetry-alerts@mozilla.com",
    ],
    "depends_on_past": False,
    "start_date": datetime(2026, 9, 3),
    "email_on_failure": True,
    "email_on_retry": False,
    # The job exits non-zero only when every experiment failed, which happens when a query shared by
    # all of them fails. The transient case is a query hitting BigQuery's six hour limit on a
    # saturated shared reservation, so one retry an hour later gives that contention time to clear.
    "retries": 1,
    "retry_delay": timedelta(hours=1),
}

TAGS = [Tag.ImpactTier.tier_3, Tag.Triage.no_triage]
IMAGE = "us-docker.pkg.dev/moz-fx-data-artifacts-prod/docker-etl/highwind:latest"

Upstream = namedtuple("Upstream", ["name", "dag_id", "task_id", "execution_delta"])

# The tables the job reads, and how far ahead of this DAG each one's task is scheduled. The sensors
# wait on the specific tasks rather than on a fixed offset from the schedule, so a slow upstream run
# delays this one instead of being read half-written.
UPSTREAM = [
    Upstream(
        "clients_daily",
        "bqetl_main_summary",
        "telemetry_derived__clients_daily__v6",
        timedelta(hours=9),
    ),
    Upstream(
        "clients_last_seen",
        "bqetl_main_summary",
        "telemetry_derived__clients_last_seen__v2",
        timedelta(hours=9),
    ),
    Upstream(
        "search_clients_daily",
        "bqetl_search",
        "search_derived__search_clients_daily__v8",
        timedelta(hours=8),
    ),
]

MOBILE_APPS = ["fenix", "firefox_ios"]

# Each mobile app's own channel datasets: the release and beta builds, plus Fenix's nightly and
# Firefox for iOS's developer channel. bqetl_glean_usage schedules one task per channel dataset,
# grouped under a TaskGroup named for the app (`app_name` in the Glean app-listings), so a
# channel's task id is group-prefixed.
MOBILE_CHANNEL_DATASETS = {
    "fenix": ["org_mozilla_firefox", "org_mozilla_firefox_beta", "org_mozilla_fenix"],
    "firefox_ios": [
        "org_mozilla_ios_firefox",
        "org_mozilla_ios_firefoxbeta",
        "org_mozilla_ios_fennec",
    ],
}

# The stable ping tables (read directly as the `baseline` and `metrics` sources) and the search
# aggregate are each built once for every app and channel in a single task, so every mobile task
# shares one sensor on them rather than each polling its own copy.
MOBILE_SHARED_UPSTREAM = [
    Upstream(
        "copy_deduplicate_all",
        "copy_deduplicate",
        "copy_deduplicate_all",
        timedelta(hours=10),
    ),
    Upstream(
        "mobile_search_clients_daily",
        "bqetl_mobile_search",
        "search_derived__mobile_search_clients_daily__v2",
        timedelta(hours=9),
    ),
]


def mobile_channel_upstream(app):
    # The channel-specific tables one mobile app's Highwind task reads: its enrollment
    # events_stream, and the baseline_clients_last_seen its active_users view reads from, each
    # built once per channel dataset under bqetl_glean_usage's `{app}` task group.
    return [
        Upstream(
            f"{table}_{channel}",
            "bqetl_glean_usage",
            f"{app}.{channel}_derived__{table}__v1",
            timedelta(hours=9),
        )
        for channel in MOBILE_CHANNEL_DATASETS[app]
        for table in ("events_stream", "baseline_clients_last_seen")
    ]


def wait_for(task_id, upstream):
    # An ExternalTaskSensor on one Upstream, named as this DAG's own task_id.
    return ExternalTaskSensor(
        task_id=task_id,
        external_dag_id=upstream.dag_id,
        external_task_id=upstream.task_id,
        execution_delta=upstream.execution_delta,
        check_existence=True,
        mode="reschedule",
        allowed_states=ALLOWED_STATES,
        failed_states=FAILED_STATES,
        pool="DATA_ENG_EXTERNALTASKSENSOR",
    )


with DAG(
    "highwind",
    default_args=default_args,
    # After bqetl_main_summary (02:00) and bqetl_search (03:00), far enough back that the sensors
    # below are short in the ordinary case.
    schedule_interval="0 11 * * *",
    doc_md=__doc__,
    tags=TAGS,
    # A run writes the whole partition, so two overlapping runs would each scan everything and race
    # to write the same rows.
    max_active_runs=1,
    catchup=False,
) as dag:
    highwind = GKEPodOperator(
        task_id="highwind",
        # The image's ENTRYPOINT is python, so the arguments start at -m rather than repeating it.
        arguments=["-m", "highwind.main", "--date", "{{ ds }}"],
        image=IMAGE,
        # No execution_timeout. A run's cost is fixed but its wall time is set by how many slots it
        # can get on the shared reservation, so the only timeout that would not kill a healthy run
        # on a contended day is one long enough to be no bound at all. BigQuery's own six hour limit
        # per query is what stops a run hanging indefinitely.
        dag=dag,
    )

    for upstream in UPSTREAM:
        wait_for_upstream = ExternalTaskSensor(
            task_id=f"wait_for_{upstream.name}",
            external_dag_id=upstream.dag_id,
            external_task_id=upstream.task_id,
            execution_delta=upstream.execution_delta,
            check_existence=True,
            mode="reschedule",
            allowed_states=ALLOWED_STATES,
            failed_states=FAILED_STATES,
            pool="DATA_ENG_EXTERNALTASKSENSOR",
        )

        wait_for_upstream >> highwind

    mobile_shared_sensors = [
        wait_for(f"wait_for_{upstream.name}", upstream)
        for upstream in MOBILE_SHARED_UPSTREAM
    ]

    for app in MOBILE_APPS:
        highwind_app = GKEPodOperator(
            task_id=f"highwind_{app}",
            arguments=["-m", "highwind.main", "--date", "{{ ds }}", "--app", app],
            image=IMAGE,
            # No execution_timeout, for the same reason as the desktop task above.
            dag=dag,
        )

        for sensor in mobile_shared_sensors:
            sensor >> highwind_app

        for upstream in mobile_channel_upstream(app):
            wait_for(f"wait_for_{app}_{upstream.name}", upstream) >> highwind_app

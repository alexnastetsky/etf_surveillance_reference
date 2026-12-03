"""Start or stop the two streaming pipelines from etf_session.

etf_hot and etf_history run continuously under their own continuous jobs (etf_hot_stream, etf_history_stream). Their
pipeline mode is triggered: the job sets the execution mode, so a pipeline runs continuously (at its
pipelines.trigger.interval) for as long as its job is unpaused. This script toggles the jobs rather than the pipelines,
so every pipeline update belongs to a job run (visible in job run history and to Genie ZeroOps).

  start  make sure the tables the pipelines and reports read exist (the ground-truth tables are written by the producer
         only at the end of its first run), (re)create the etf_sessions view, then unpause etf_hot_stream and
         etf_history_stream and wait until each pipeline's update is RUNNING, plus --settle_s
  stop   wait --drain_s (so etf_history ingests the last replay events), then pause both jobs (which cancels the
         active update) and wait until both pipelines are idle and neither job has an active run
Prints a JSON summary.
"""
import argparse
import json
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import Continuous, JobSettings, PauseStatus

GROUND_TRUTH_DDL = {
    "etf_producer_stats": "run_id string, started_at timestamp, ended_at timestamp, category string, n long",
    "etf_injected_anomalies": "anomaly_id string, kind string, etf_id string, venue string, start_time timestamp, "
                              "end_time timestamp, magnitude double, event_id string, run_id string",
    "etf_injected_fact_faults": "fault string, etf_id string, effective_time timestamp, fact_event_id string, "
                                "restated_by string, delay_s double, bad_value double, good_value double, run_id string",
}


TERMINAL = {"COMPLETED", "FAILED", "CANCELED"}


def latest_update(w, pid):
    u = (w.pipelines.get(pid).latest_updates or [None])[0]
    return (u.update_id, u.state.value if u.state else None) if u is not None else (None, None)


def update_state(w, pid):
    p = w.pipelines.get(pid)
    u = (p.latest_updates or [None])[0]
    return (p.state.value if p.state else None), (u.state.value if u and u.state else None)


def set_pause(w, job_id, status):
    w.jobs.update(job_id=job_id, new_settings=JobSettings(continuous=Continuous(pause_status=status)))


def active_runs(w, job_id):
    return list(w.jobs.list_runs(job_id=job_id, active_only=True))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--action", choices=["start", "stop"], required=True)
    ap.add_argument("--hot_id", required=True)
    ap.add_argument("--history_id", required=True)
    ap.add_argument("--hot_job_id", type=int, required=True)
    ap.add_argument("--history_job_id", type=int, required=True)
    ap.add_argument("--ns", required=True)
    ap.add_argument("--settle_s", type=float, default=30)
    ap.add_argument("--drain_s", type=float, default=150)
    ap.add_argument("--timeout_s", type=float, default=1200)
    a = ap.parse_args()
    w = WorkspaceClient()
    out = {"task": f"pipelines_{a.action}"}
    streams = (("etf_hot", a.hot_id, a.hot_job_id), ("etf_history", a.history_id, a.history_job_id))

    if a.action == "start":
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()
        for t, cols in GROUND_TRUTH_DDL.items():
            spark.sql(f"CREATE TABLE IF NOT EXISTS {a.ns}.{t} ({cols})")
        spark.sql(f"CREATE OR REPLACE VIEW {a.ns}.etf_sessions COMMENT 'One row per producer run (session window)' AS "
                  f"SELECT run_id, min(started_at) AS started_at, max(ended_at) AS ended_at "
                  f"FROM {a.ns}.etf_producer_stats GROUP BY run_id")
        out["tables_ensured"] = sorted(GROUND_TRUTH_DDL) + ["etf_sessions (view)"]
        for name, pid, job_id in streams:            # hot path first: etf_history reads its Bronze
            before, _ = latest_update(w, pid)
            set_pause(w, job_id, PauseStatus.UNPAUSED)   # the continuous job starts a run, which starts the update
            t0 = time.time()
            while True:
                uid, st = latest_update(w, pid)
                if st == "RUNNING":
                    break
                if uid != before and st in TERMINAL:    # the job's new update ended before reaching RUNNING
                    raise RuntimeError(f"{name} did not reach RUNNING: update {uid} is {st}")
                if time.time() - t0 > a.timeout_s:
                    raise RuntimeError(f"{name} did not reach RUNNING within {a.timeout_s}s: update {uid} is {st}")
                time.sleep(10)
            out[name] = {"job_id": job_id, "update_id": uid, "pipeline_state": update_state(w, pid)[0],
                         "update_state": "RUNNING", "seconds_to_running": round(time.time() - t0)}
        time.sleep(a.settle_s)
    else:
        time.sleep(a.drain_s)
        for name, pid, job_id in streams:
            set_pause(w, job_id, PauseStatus.PAUSED)     # pausing cancels the active run and its pipeline update
            w.pipelines.stop_and_wait(pid)               # and make sure the pipeline itself is idle
            t0 = time.time()
            while active_runs(w, job_id):
                if time.time() - t0 > a.timeout_s:
                    raise RuntimeError(f"{name}: job {job_id} still has an active run after pausing")
                time.sleep(10)
            out[name] = {"job_id": job_id, "job": "PAUSED", "pipeline_state": update_state(w, pid)[0]}
    print(json.dumps(out))


if __name__ == "__main__":
    main()

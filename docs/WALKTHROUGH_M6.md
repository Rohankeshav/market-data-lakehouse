# M6 walkthrough: Airflow batch DAG

**What M6 delivers:** an Airflow DAG, `mdlake_batch`, that runs bronze, silver, gold, and the
quality report in that order. Each task retries twice. A task that still fails is marked
failed, and the tasks after it do not run. The Airflow UI is http://localhost:8081.

---

## 1. File by file

### `airflow/Dockerfile`
Starts from `apache/airflow:2.10.5-python3.12`, installs a Java 17 runtime, and installs the
project's locked runtime dependencies. The repository is mounted when the container starts, so
the image does not copy the source.

### `airflow/dags/mdlake_batch.py`
`schedule=None`: the DAG runs when triggered, not on a clock. The input is a finished replay.

Tasks are `BashOperator`s that run `python -m mdlake.bronze` and the matching modules for
silver, gold, and quality. `PYTHONPATH` points at `/opt/mdlake/src`. Kafka is
`redpanda:9092`, the address other containers use.

`retries: 2` and `retry_delay` of one minute. Airflow's default failure state is `failed`.
`bronze >> silver >> gold >> quality` means a failed bronze task leaves the later tasks
unrun.

The producer is not a task. It is the feed. The DAG assumes `trades.raw` already has messages.

### `docker-compose.yml`
The `airflow` service depends on healthy Postgres and a finished topic-init job. It migrates
the metadata database, creates the local user `airflow` / `airflow` if needed, and starts the
webserver and scheduler. Port 8081 avoids Redpanda Console on 8080.

`AIRFLOW_UID` defaults to 1000 so files written under `data/` stay owned by a normal Linux
user. Override it if your user id is different.

### `tests/test_dag.py`
Reads the DAG source and checks the retry count and the task order. It does not start Airflow.

---

## 2. Design choices and alternatives

### One DAG vs one DAG per layer
The four steps are one pipeline with a single success or failure. Separate DAGs would need
sensors or triggers between them. One chain is easier to follow in the UI.

### BashOperator vs PythonOperator
The same commands work on the host and in the container. A PythonOperator would import Spark
inside the scheduler process. A subprocess keeps the task log equal to the command's output.

### LocalExecutor vs Celery
One machine does not need a worker queue. LocalExecutor runs tasks as processes next to the
scheduler. Celery would add Redis and a worker for no gain here.

### Manual trigger vs a schedule
A schedule would rerun silver every interval even when the topic has not changed. Bronze is
incremental, but silver rebuilds. A manual trigger matches "replay, then process."

---

## 3. M6 measurements

One manual DAG run on this machine, after the topic, bronze checkpoint, silver, and gold
already existed. Airflow 2.10.5, LocalExecutor, metadata in the Compose Postgres.

| Task | State | Start (UTC) | End (UTC) | Duration |
|---|---|---|---|---:|
| bronze | success | 05:28:21.879 | 05:28:36.876 | 15.0 s |
| silver | success | 05:28:38.068 | 05:32:27.447 | 229.4 s |
| gold | success | 05:32:27.722 | 05:32:36.864 | 9.1 s |
| quality | success | 05:32:37.747 | 05:32:38.951 | 1.2 s |

The DAG run started at 05:28:21 UTC and the last task ended at 05:32:38 UTC. Bronze appended
no new messages, because the checkpoint had already consumed the topic; it still exited 0 and
the table stayed at 1,651,293 rows. After the run, silver still had 1,651,293 rows and the
quality report still showed 0 issues.

This run did not force a task failure, so the retry path was not exercised. The retry count is
in the DAG definition.

---

## 4. Likely interview questions

**Q1. What happens if silver fails?**
Airflow retries it twice, one minute apart. If it still fails, the task is `failed` and gold
and quality do not start. Bronze's output stays as it was.

**Q2. Why is the producer outside the DAG?**
The producer is the source of messages. The DAG is the batch processing of messages already
in Kafka. Mixing them would hide whether a failure was ingest or transform.

**Q3. Why LocalExecutor?**
The pipeline runs on one machine. LocalExecutor needs no broker beyond the Postgres metadata
database that Compose already starts.

**Q4. Why does bronze finish quickly on a second run?**
The Structured Streaming checkpoint stores offsets already written. The task still runs and
succeeds when there is nothing new to append.

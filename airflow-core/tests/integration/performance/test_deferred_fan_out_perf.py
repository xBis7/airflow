# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Deferred fan-out load: many Dag runs wait deferred for one pipeline, then all expand a large mapped task
group at once, with several schedulers, with the base checkout's code and then this checkout's.

It measures how the schedulers share that work, where a task instance's time goes and what the database is
busy with. See the "Deferred fan-out load" section of README.md.
"""

from __future__ import annotations

import json
import os
import threading
import time
from typing import Any

import pytest

from integration.performance.code_under_test import CodeUnderTest, create_runs
from integration.performance.dags.perf_deferred_task_group_dag import STAGE_COUNT
from integration.performance.db_activity import StatementSampler
from integration.performance.db_locks import LockWaitSampler
from integration.performance.db_stats import TableStats, run_sql
from integration.performance.harness import DAG_FOLDER, PerformanceHarness
from tests_common.test_utils.integration_setup import print_to_terminal, terminate_processes

PIPELINE_DAG_ID = "perf_pipeline_dag"
WAITING_DAG_ID = "perf_deferred_task_group_dag"
WAIT_TASK_ID = "wait_for_pipeline"
# The stage tasks are run_stages.stage_1 to run_stages.stage_<STAGE_COUNT>.
STAGE_TASK_PREFIX = "run_stages.stage_"

PERCENTILES = "percentile_cont(ARRAY[0.5, 0.95, 1.0]) WITHIN GROUP"
IS_STAGE = f"starts_with(task_id, '{STAGE_TASK_PREFIX}')"
STAGE_PHASES_SQL = f"""
SELECT
    {PERCENTILES} (ORDER BY extract(epoch FROM queued_dttm - scheduled_dttm)::float),
    {PERCENTILES} (ORDER BY extract(epoch FROM start_date - queued_dttm)::float),
    {PERCENTILES} (ORDER BY extract(epoch FROM end_date - start_date)::float)
FROM task_instance
WHERE dag_id = :dag_id AND {IS_STAGE}
"""
# From a stage instance finishing to the next stage of the same copy being scheduled. {map_index} is the
# column that holds the copy's index, which read_timings fills in.
NEXT_STAGE_SQL = f"""
SELECT {PERCENTILES} (ORDER BY extract(epoch FROM later.scheduled_dttm - earlier.end_date)::float)
FROM task_instance AS later
JOIN task_instance AS earlier
    ON earlier.dag_id = later.dag_id AND earlier.run_id = later.run_id
    AND earlier.{{map_index}} = later.{{map_index}}
    AND earlier.task_id
        = '{STAGE_TASK_PREFIX}' || (substr(later.task_id, {len(STAGE_TASK_PREFIX) + 1})::int - 1)::text
WHERE later.dag_id = :dag_id AND starts_with(later.task_id, '{STAGE_TASK_PREFIX}')
"""
# From a run's waiting task finishing to each of its first stage instances being scheduled: the expansion.
FIRST_STAGE_SQL = f"""
SELECT {PERCENTILES} (ORDER BY extract(epoch FROM stage.scheduled_dttm - waiting.end_date)::float)
FROM task_instance AS stage
JOIN task_instance AS waiting
    ON waiting.dag_id = stage.dag_id AND waiting.run_id = stage.run_id AND waiting.task_id = '{WAIT_TASK_ID}'
WHERE stage.dag_id = :dag_id AND stage.task_id = '{STAGE_TASK_PREFIX}1'
"""
RESUME_SQL = f"""
SELECT {PERCENTILES} (ORDER BY extract(epoch FROM end_date)::float - CAST(:released_at AS float))
FROM task_instance
WHERE dag_id = :dag_id AND task_id = '{WAIT_TASK_ID}'
"""
RUN_SQL = f"""
SELECT {PERCENTILES} (ORDER BY extract(epoch FROM end_date)::float - CAST(:released_at AS float)),
    count(*) FILTER (WHERE state = 'success')
FROM dag_run
WHERE dag_id = :dag_id
"""
SCHEDULER_SHARE_SQL = f"""
SELECT count(*) FROM task_instance
WHERE dag_id = :dag_id AND {IS_STAGE}
GROUP BY queued_by_job_id ORDER BY count(*) DESC
"""
LAST_STAGE_END_SQL = f"""
SELECT extract(epoch FROM max(end_date))::float FROM task_instance
WHERE dag_id = :dag_id AND {IS_STAGE}
"""
FINISHED_BY_QUARTER_SQL = f"""
SELECT
    least(width_bucket(
        extract(epoch FROM end_date)::float, CAST(:released_at AS float), CAST(:last_end AS float), 4
    ), 4),
    count(*)
FROM task_instance
WHERE dag_id = :dag_id AND {IS_STAGE} AND end_date IS NOT NULL
GROUP BY 1
"""


def watch_fan_out(expected_count: int, stop: threading.Event, result: dict[str, float]) -> None:
    """
    Record how many runs were deferred at once and when ``expected_count`` task instances exist.

    Sets ``result["max_deferred"]`` and, as database time, ``result["expanded_at"]``.
    """
    while not stop.wait(2):
        # A failed query must not end the watch; the next interval tries again.
        try:
            [(count, deferred, now)] = run_sql(
                "SELECT count(*), count(*) FILTER (WHERE state = 'deferred'), "
                "extract(epoch FROM now())::float FROM task_instance WHERE dag_id = :dag_id",
                dag_id=WAITING_DAG_ID,
            )
        except Exception as error:
            print_to_terminal(f"[fan-out] query failed: {error!r}")
            continue
        result["max_deferred"] = max(result.get("max_deferred", 0), deferred)
        if count >= expected_count:
            result["expanded_at"] = now
            return


def format_percentiles(values: list[float] | None) -> dict[str, float] | None:
    """Name the three values of ``PERCENTILES``; None when no row had both timestamps."""
    # Postgres returns NULL for the whole array when it aggregated no rows.
    if not values:
        return None
    return dict(zip(("p50", "p95", "max"), (round(value, 2) for value in values)))


def read_table_changes(before: dict[str, TableStats], task_instance_count: int) -> dict[str, Any]:
    """What the load wrote to the tables of ``before``, per task instance."""
    result: dict[str, Any] = {}
    for table, earlier in before.items():
        changes = earlier.compare(TableStats.capture(table), operations=task_instance_count)
        # The WAL is the whole database's, so the same for every table.
        result["wal_mb_per_1000_task_instances"] = round(changes["wal_mb_per_1000_operations"], 1)
        result[f"{table}_table"] = {
            "updates_per_task_instance": round(changes["updates"] / task_instance_count, 1),
            "hot_percent": round(changes["hot_percent"], 1),
            "index_growth_mb": round(changes["index_growth_mb"], 1),
            "dead_rows_added": changes["dead_rows_added"],
        }
    return result


def read_timings(released_at: float) -> dict[str, Any]:
    """Where the time went after the pipeline finished at ``released_at``, from the rows the load left."""
    [(scheduled_to_queued, queued_to_started, running)] = run_sql(STAGE_PHASES_SQL, dag_id=WAITING_DAG_ID)
    # The index of a mapped task instance is region_index, and map_index in the schema of an older base.
    [(map_index,)] = run_sql(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() "
        "AND table_name = 'task_instance' AND column_name IN ('region_index', 'map_index')"
    )
    [(next_stage,)] = run_sql(NEXT_STAGE_SQL.format(map_index=map_index), dag_id=WAITING_DAG_ID)
    [(first_stage,)] = run_sql(FIRST_STAGE_SQL, dag_id=WAITING_DAG_ID)
    [(resume,)] = run_sql(RESUME_SQL, dag_id=WAITING_DAG_ID, released_at=released_at)
    timings: dict[str, Any] = {
        # Trigger event, scheduling and the second half of the waiting task, per run.
        "seconds_to_resume": format_percentiles(resume),
        "seconds_resumed_to_first_stage_scheduled": format_percentiles(first_stage),
        "seconds_stage_finished_to_next_scheduled": format_percentiles(next_stage),
        "seconds_scheduled_to_queued": format_percentiles(scheduled_to_queued),
        "seconds_queued_to_started": format_percentiles(queued_to_started),
        "seconds_running": format_percentiles(running),
        "stage_instances_per_scheduler": [
            count for (count,) in run_sql(SCHEDULER_SHARE_SQL, dag_id=WAITING_DAG_ID)
        ],
    }
    [(last_end,)] = run_sql(LAST_STAGE_END_SQL, dag_id=WAITING_DAG_ID)
    if last_end is not None and last_end > released_at:
        quarter_seconds = (last_end - released_at) / 4
        finished = dict(
            run_sql(
                FINISHED_BY_QUARTER_SQL, dag_id=WAITING_DAG_ID, released_at=released_at, last_end=last_end
            )
        )
        # A rate that falls from one quarter to the next means the load slows down as rows pile up.
        timings["stage_instances_per_second_by_quarter"] = [
            round(finished.get(quarter, 0) / quarter_seconds, 1) for quarter in range(1, 5)
        ]
    return timings


@pytest.mark.integration("otel")
@pytest.mark.integration("redis")
@pytest.mark.backend("postgres")
class TestDeferredFanOut(PerformanceHarness):
    """Deferred Dag runs that expand a mapped task group at the same time, under several schedulers."""

    scheduler_count = int(os.environ.get("PERF_TEST__SCHEDULER_COUNT", "3"))
    triggerer = True

    def test_deferred_fan_out_quick(self, code_under_test: CodeUnderTest):
        """A load of a few minutes with fixed sizes, to check the setup before the full load."""
        self.run_fan_out(
            code_under_test, dag_run_count=3, copy_count=10, pipeline_seconds=20, timeout_seconds=240
        )

    def test_deferred_fan_out(self, code_under_test: CodeUnderTest):
        """Release many deferred runs at once and run their mapped task groups to the end."""
        self.run_fan_out(
            code_under_test,
            dag_run_count=int(os.environ.get("PERF_TEST__DAG_RUN_COUNT", "35")),
            # Copies of the stage group per run; 667 copies of 9 stages are about 6000 task instances.
            copy_count=int(os.environ.get("PERF_TEST__GROUP_COPY_COUNT", "667")),
            pipeline_seconds=int(os.environ.get("PERF_TEST__PIPELINE_SECONDS", "60")),
            timeout_seconds=int(os.environ.get("PERF_TEST__TIMEOUT_SECONDS", "14400")),
        )

    def run_fan_out(
        self,
        code: CodeUnderTest,
        *,
        dag_run_count: int,
        copy_count: int,
        pipeline_seconds: int,
        timeout_seconds: int,
    ) -> None:
        # The stage instances plus the waiting task.
        task_instance_count = dag_run_count * (copy_count * STAGE_COUNT + 1)
        print_to_terminal(
            f"{code.name}: {dag_run_count} runs of {WAITING_DAG_ID} wait {pipeline_seconds}s for the "
            f"pipeline, then expand {copy_count} copies of {STAGE_COUNT} stages each, "
            f"{task_instance_count} task instances in total, {self.scheduler_count} schedulers, "
            f"timeout {timeout_seconds}s, "
            f"profile {self.profile}\n"
        )
        runs = create_runs(
            code,
            dag_folder=DAG_FOLDER,
            specs=[
                {
                    "dag_id": PIPELINE_DAG_ID,
                    "run_id_prefix": code.name,
                    "dag_run_count": 1,
                    "run_conf": {"wait_seconds": pipeline_seconds, "copy_count": copy_count},
                },
                {
                    "dag_id": WAITING_DAG_ID,
                    "run_id_prefix": code.name,
                    "dag_run_count": dag_run_count,
                    # create_runs names the runs <prefix>__<index>.
                    "run_conf": {"pipeline_run_id": f"{code.name}__1"},
                },
            ],
        )
        tables_before = {table: TableStats.capture(table) for table in ("task_instance", "dag_run")}
        fan_out: dict[str, float] = {}
        stop_watching = threading.Event()
        watcher = threading.Thread(
            target=watch_fan_out, args=(task_instance_count, stop_watching, fan_out), daemon=True
        )
        processes, _ = self.start_deployment(code)
        failure: AssertionError | None = None
        try:
            lock_waits = LockWaitSampler().start()
            statements = StatementSampler().start()
            watcher.start()
            try:
                self.wait_for_runs_to_succeed(runs, processes, timeout_seconds)
            except AssertionError as error:
                # Raised after the RESULT line: a timeout or a failed run is when the numbers matter most.
                failure = error
            finally:
                stop_watching.set()
                watcher.join(timeout=60)
                database = {**lock_waits.stop(), **statements.stop()}
        finally:
            terminate_processes(processes)

        summary: dict[str, Any] = {
            "code": code.name,
            "schedulers": self.scheduler_count,
            "dag_runs": dag_run_count,
            "task_instances": task_instance_count,
            # Below dag_runs, the pipeline finished before every run was waiting for it.
            "dag_runs_deferred_together": fan_out.get("max_deferred", 0),
        }
        # After hours of load, a query that fails here must not lose the numbers already collected.
        try:
            summary |= self.read_results(fan_out, dag_run_count)
            # Postgres publishes the other backends' counters with a delay of up to a second.
            time.sleep(2)
            summary |= read_table_changes(tables_before, task_instance_count)
        except Exception as error:
            summary["results_error"] = repr(error)
        summary |= database
        print_to_terminal(f"\nRESULT {json.dumps(summary)}\n")
        if failure is not None:
            raise failure
        assert database["deadlocks"] == 0, f"{database['deadlocks']} deadlocks in the metadata database"
        assert summary["dag_runs_deferred_together"] == dag_run_count, (
            f"only {summary['dag_runs_deferred_together']} of {dag_run_count} runs were deferred when the "
            "pipeline finished, so they did not expand together: raise PERF_TEST__PIPELINE_SECONDS"
        )
        assert "results_error" not in summary, summary["results_error"]

    @staticmethod
    def read_results(fan_out: dict[str, float], dag_run_count: int) -> dict[str, Any]:
        [(released_at,)] = run_sql(
            "SELECT extract(epoch FROM end_date)::float FROM dag_run WHERE dag_id = :dag_id",
            dag_id=PIPELINE_DAG_ID,
        )
        # The pipeline run did not finish, so nothing was released.
        if released_at is None:
            return {}
        [(run_seconds, succeeded)] = run_sql(RUN_SQL, dag_id=WAITING_DAG_ID, released_at=released_at)
        expanded_at = fan_out.get("expanded_at")
        return {
            "dag_runs_succeeded": succeeded,
            # All from the moment the pipeline run finished, which releases the waiting runs.
            "seconds_to_expand": round(expanded_at - released_at) if expanded_at else None,
            "seconds_to_finish": round(run_seconds[2]) if succeeded == dag_run_count else None,
            "dag_run_seconds": format_percentiles(run_seconds),
            **read_timings(released_at),
        }

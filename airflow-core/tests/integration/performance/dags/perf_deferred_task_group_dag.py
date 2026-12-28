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
A deferred task that waits for ``perf_pipeline_dag``, then a mapped task group sized by its result.

Every run defers until the pipeline run named in its conf succeeds, so all the runs resume within one
poll of each other and expand at the same time.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from airflow.providers.standard.triggers.external_task import DagStateTrigger
from airflow.sdk import DAG, BaseOperator, task, task_group
from airflow.utils.state import DagRunState

STAGE_COUNT = 9
PIPELINE_DAG_ID = "perf_pipeline_dag"
PIPELINE_TASK_ID = "run_pipeline"


class WaitForPipelineOperator(BaseOperator):
    """Defer until the pipeline run succeeds, then return one element per copy of the stage group."""

    def execute(self, context: Any) -> None:
        self.defer(
            trigger=DagStateTrigger(
                dag_id=PIPELINE_DAG_ID,
                # Failed too, so a failed pipeline fails the run instead of leaving it deferred.
                states=[DagRunState.SUCCESS, DagRunState.FAILED],
                run_ids=[context["params"]["pipeline_run_id"]],
                poll_interval=5.0,
            ),
            method_name="execute_complete",
        )

    def execute_complete(self, context: Any, event: Any = None) -> list[int]:
        pipeline_run_id = context["params"]["pipeline_run_id"]
        copy_count = context["ti"].xcom_pull(
            task_ids=PIPELINE_TASK_ID, dag_id=PIPELINE_DAG_ID, run_id=pipeline_run_id
        )
        if copy_count is None:
            raise RuntimeError(f"pipeline run {pipeline_run_id!r} finished without a copy count")
        return list(range(int(copy_count)))


@task
def run_stage(parameter: int) -> None:
    """Do nothing."""
    # Empty on purpose: any work here would measure the workers, not the scheduler.


@task_group
def run_stages(parameter: int) -> None:
    previous = None
    for stage in range(1, STAGE_COUNT + 1):
        current = run_stage.override(task_id=f"stage_{stage}")(parameter=parameter)
        # Each stage instance waits only for the previous stage's instance in the same copy.
        if previous is not None:
            previous >> current
        previous = current


with DAG(
    dag_id="perf_deferred_task_group_dag",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 0},
    params={"pipeline_run_id": ""},  # set by each run's conf
    tags=["perf"],
):
    # The group expands once, so every stage's copies exist as soon as the list is ready.
    run_stages.expand(parameter=WaitForPipelineOperator(task_id="wait_for_pipeline").output)

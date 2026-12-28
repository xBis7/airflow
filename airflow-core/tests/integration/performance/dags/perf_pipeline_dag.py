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
"""The external pipeline that the runs of ``perf_deferred_task_group_dag`` wait for."""

from __future__ import annotations

import time
from datetime import datetime
from typing import Any

from airflow.sdk import DAG, task


@task
def run_pipeline(**context: Any) -> int:
    """Wait, then return how many copies of the stage group each waiting run expands into."""
    # Long enough for every waiting run to defer first, so they all resume together.
    time.sleep(int(context["params"]["wait_seconds"]))
    return int(context["params"]["copy_count"])


with DAG(
    dag_id="perf_pipeline_dag",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 0},
    params={"wait_seconds": 60, "copy_count": 667},  # overridden by the run's conf
    tags=["perf"],
):
    run_pipeline()

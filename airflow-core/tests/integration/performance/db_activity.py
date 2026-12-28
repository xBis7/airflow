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
The statements that keep the metadata database busy, for scenarios that look for what to optimize.

It samples the backends that are executing a statement, so a statement's share of the samples is its share
of the database time. Plain SQL, so it reads either side of the comparison.
"""

from __future__ import annotations

import threading
import time
from collections import Counter
from typing import Any

from integration.performance.db_locks import shorten_query
from integration.performance.db_stats import run_sql
from tests_common.test_utils.integration_setup import print_to_terminal

# Without the harness's own statements, which all read a pg_stat_ view.
BUSY_BACKENDS_SQL = """
SELECT state, query,
    extract(epoch FROM clock_timestamp() - query_start)::float,
    extract(epoch FROM clock_timestamp() - xact_start)::float
FROM pg_stat_activity
WHERE datname = current_database() AND backend_type = 'client backend'
    AND state IN ('active', 'idle in transaction')
    AND position('pg_stat_' IN query) = 0
"""


class StatementSampler:
    """
    Sample the busy backends every ``interval`` seconds, between ``start`` and ``stop``.

    Prints the statements of the last ``report_interval`` seconds as they pass, so a change in what the
    database is busy with shows when it happens, and a run that is interrupted still shows them.
    """

    def __init__(self, interval: float = 1.0, report_interval: float = 60.0):
        self._interval = interval
        self._report_interval = report_interval
        self._started_at = 0.0
        self._reported_at = 0.0
        self._reported_active_backends = 0
        self._reported_statement_samples: Counter[str] = Counter()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._poll, daemon=True)
        self._active_backends = 0
        self._max_active_backends = 0
        self._max_idle_in_transaction = 0
        self._longest_transaction_seconds = 0.0
        self._statement_samples: Counter[str] = Counter()
        self._statement_longest_seconds: dict[str, float] = {}

    def start(self) -> StatementSampler:
        self._started_at = self._reported_at = time.monotonic()
        self._thread.start()
        return self

    def _poll(self) -> None:
        while not self._stop.wait(self._interval):
            # A failed query must not end the sampling; the next interval tries again.
            try:
                rows = run_sql(BUSY_BACKENDS_SQL)
            except Exception as error:
                print_to_terminal(f"[statements] sample failed: {error!r}")
                continue
            active = 0
            idle_in_transaction = 0
            for state, query, statement_seconds, transaction_seconds in rows:
                self._longest_transaction_seconds = max(
                    self._longest_transaction_seconds, transaction_seconds or 0.0
                )
                if state != "active":
                    idle_in_transaction += 1
                    continue
                active += 1
                statement = shorten_query(query)
                self._statement_samples[statement] += 1
                self._statement_longest_seconds[statement] = max(
                    self._statement_longest_seconds.get(statement, 0.0), statement_seconds or 0.0
                )
            self._active_backends += active
            self._max_active_backends = max(self._max_active_backends, active)
            self._max_idle_in_transaction = max(self._max_idle_in_transaction, idle_in_transaction)
            if time.monotonic() - self._reported_at >= self._report_interval:
                self._report()

    def _report(self) -> None:
        now = time.monotonic()
        recent = self._statement_samples - self._reported_statement_samples
        line = (
            f"[statements {now - self._started_at:5.0f}s] "
            f"busy {self._active_backends * self._interval:.0f}s, "
            f"{(self._active_backends - self._reported_active_backends) * self._interval:.0f}s of it in the "
            f"last {now - self._reported_at:.0f}s | max {self._max_active_backends} active at once | "
            f"longest transaction {self._longest_transaction_seconds:.1f}s"
        )
        for statement, samples in recent.most_common(3):
            line += f"\n    {samples * self._interval:.0f}s {statement[:150]}"
        print_to_terminal(line)
        self._reported_at = now
        self._reported_active_backends = self._active_backends
        self._reported_statement_samples = self._statement_samples.copy()

    def stop(self) -> dict[str, Any]:
        """Stop sampling and return the totals since ``start``."""
        self._stop.set()
        self._thread.join(timeout=self._interval + 30)
        return {
            # Estimates: a statement shorter than the interval is seen only when a sample falls inside it.
            "statement_seconds": round(self._active_backends * self._interval, 1),
            "max_active_backends": self._max_active_backends,
            "max_idle_in_transaction": self._max_idle_in_transaction,
            "longest_transaction_seconds": round(self._longest_transaction_seconds, 1),
            "top_statements": [
                {
                    "seconds": round(samples * self._interval, 1),
                    "longest_seconds": round(self._statement_longest_seconds[statement], 2),
                    "statement": statement,
                }
                for statement, samples in self._statement_samples.most_common(8)
            ],
        }

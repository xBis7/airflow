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
Lock waits and deadlocks of the metadata database, for scenarios where several processes contend.

Most scheduler queries skip locked rows instead of waiting, so this shows the writes that do wait: a
backend blocked on a lock held by another one. Plain SQL, so it reads either side of the comparison.
"""

from __future__ import annotations

import re
import threading
import time
from collections import Counter
from typing import Any

from integration.performance.db_stats import run_sql
from tests_common.test_utils.integration_setup import print_to_terminal

WAITING_BACKENDS_SQL = """
SELECT waiting.pid, waiting.query, blocking.query
FROM pg_stat_activity AS waiting
CROSS JOIN LATERAL unnest(pg_blocking_pids(waiting.pid)) AS blocker(pid)
JOIN pg_stat_activity AS blocking ON blocking.pid = blocker.pid
WHERE waiting.wait_event_type = 'Lock' AND waiting.datname = current_database()
"""
DATABASE_COUNTERS_SQL = (
    "SELECT deadlocks, xact_rollback FROM pg_stat_database WHERE datname = current_database()"
)


def shorten_query(query: str) -> str:
    """Return ``query`` without its literals and column list, cut short, so the same statement groups together."""
    query = re.sub(r"\s+", " ", re.sub(r"'[^']*'|\b\d+\b", "?", query))
    # psycopg 3 sends placeholders with a cast, such as $1::VARCHAR, where psycopg2 sends the literal.
    query = re.sub(r"\$\?(::[A-Z]+)?", "?", query)
    # An ORM column list alone is longer than the cut; the tables and the conditions tell statements apart.
    # Every list, since subqueries have their own.
    query = re.sub(r"\bSELECT .*? FROM ", "SELECT ... FROM ", query)
    # Lists of any length are the same statement.
    query = re.sub(r"\?(, \?)+", "?, ...", query)
    return query[:200]


class LockWaitSampler:
    """
    Sample the backends waiting on a lock every ``interval`` seconds, between ``start`` and ``stop``.

    Prints the totals every ``report_interval`` seconds, so a run that is interrupted still shows them.
    """

    def __init__(self, interval: float = 1.0, report_interval: float = 60.0):
        self._interval = interval
        self._report_interval = report_interval
        self._started_at = 0.0
        self._reported_at = 0.0
        self._reported_waiting_backends = 0
        self._reported_pairs: Counter[tuple[str, str]] = Counter()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._poll, daemon=True)
        self._samples = 0
        self._samples_with_waits = 0
        self._waiting_backends = 0
        self._max_waiting_backends = 0
        self._pairs: Counter[tuple[str, str]] = Counter()
        self._counters_at_start: tuple[int, int] = (0, 0)

    def start(self) -> LockWaitSampler:
        [self._counters_at_start] = [tuple(row) for row in run_sql(DATABASE_COUNTERS_SQL)]
        self._started_at = self._reported_at = time.monotonic()
        self._thread.start()
        return self

    def _poll(self) -> None:
        while not self._stop.wait(self._interval):
            # A failed query must not end the sampling; the next interval tries again.
            try:
                rows = run_sql(WAITING_BACKENDS_SQL)
            except Exception as error:
                print_to_terminal(f"[lock waits] sample failed: {error!r}")
                continue
            self._samples += 1
            # A backend blocked by several others has one row per blocker.
            waiting = len({pid for pid, _, _ in rows})
            if waiting:
                self._samples_with_waits += 1
            self._waiting_backends += waiting
            self._max_waiting_backends = max(self._max_waiting_backends, waiting)
            for _, waiting_query, blocking_query in rows:
                self._pairs[(shorten_query(waiting_query), shorten_query(blocking_query))] += 1
            if time.monotonic() - self._reported_at >= self._report_interval:
                self._report()

    def _report(self) -> None:
        now = time.monotonic()
        try:
            [(deadlocks, _)] = run_sql(DATABASE_COUNTERS_SQL)
        except Exception as error:
            print_to_terminal(f"[lock waits] report failed: {error!r}")
            return
        recent_pairs = self._pairs - self._reported_pairs
        line = (
            f"[lock waits {now - self._started_at:5.0f}s] "
            f"waited {self._waiting_backends * self._interval:.0f}s, "
            f"{(self._waiting_backends - self._reported_waiting_backends) * self._interval:.0f}s of it in the "
            f"last {now - self._reported_at:.0f}s | max {self._max_waiting_backends} backends at once | "
            f"deadlocks {deadlocks - self._counters_at_start[0]}"
        )
        for (waiting_query, blocking_query), count in recent_pairs.most_common(2):
            line += f"\n    {count * self._interval:.0f}s {waiting_query[:110]}\n      blocked by {blocking_query[:110]}"
        print_to_terminal(line)
        self._reported_at = now
        self._reported_waiting_backends = self._waiting_backends
        self._reported_pairs = self._pairs.copy()

    def stop(self) -> dict[str, Any]:
        """Stop sampling and return the totals since ``start``."""
        self._stop.set()
        self._thread.join(timeout=self._interval + 30)
        [(deadlocks, rollbacks)] = run_sql(DATABASE_COUNTERS_SQL)
        return {
            "samples": self._samples,
            "samples_with_waits": self._samples_with_waits,
            # An estimate: a wait shorter than the interval is seen only when a sample falls inside it.
            "lock_wait_seconds": round(self._waiting_backends * self._interval, 1),
            "max_waiting_backends": self._max_waiting_backends,
            "deadlocks": deadlocks - self._counters_at_start[0],
            "rollbacks": rollbacks - self._counters_at_start[1],
            "top_waits": [
                {"samples": count, "waiting": waiting_query, "blocked_by": blocking_query}
                for (waiting_query, blocking_query), count in self._pairs.most_common(5)
            ],
        }

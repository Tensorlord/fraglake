"""Retry policy of the upcoming-match feed DAG.

The feed DAG applies it to its task; the match winner daily DAG sizes its wait for the feed run from it, so that the
wait outlasts every retry. This module imports no Airflow.
"""

from datetime import timedelta

# A failed feed run is tried again this many times, after this delay, before the run fails for good.
FEED_RETRIES = 2
FEED_RETRY_DELAY = timedelta(minutes=10)
# Each attempt is bounded: one list request plus a limited number of match pages with delays.
FEED_ATTEMPT_TIMEOUT = timedelta(hours=1)

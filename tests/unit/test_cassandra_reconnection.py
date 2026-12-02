"""Tests for the reconnection policy of the Cassandra session (ADR-013, drill cassandra-outage-under-load)."""

from itertools import islice

from featureforge.streaming import cassandra_connection
from featureforge.streaming.cassandra_connection import reconnection_policy

ACCEPTED_CAP_SECONDS = 10.0


def test_the_schedule_never_ends():
    schedule = reconnection_policy().new_schedule()
    assert len(list(islice(schedule, 1000))) == 1000


def test_the_delay_stays_between_one_second_and_the_accepted_cap():
    delays = list(islice(reconnection_policy().new_schedule(), 200))
    assert min(delays) >= 1.0
    assert max(delays) <= ACCEPTED_CAP_SECONDS
    assert delays[-1] >= 4.0


def test_the_session_is_opened_with_the_policy(monkeypatch):
    seen = {}

    class FakeCluster:
        def __init__(self, contact_points, **options):
            seen.update(options)

        def connect(self):
            return "session"

        def shutdown(self):
            seen["shutdown"] = True

    monkeypatch.setattr("cassandra.cluster.Cluster", FakeCluster)
    with cassandra_connection.open_session("127.0.0.1") as session:
        assert session == "session"
    policy = seen["reconnection_policy"]
    assert policy.max_attempts is None
    assert policy.max_delay <= ACCEPTED_CAP_SECONDS
    assert seen["shutdown"]

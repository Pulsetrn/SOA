import os

from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy


def open_cluster():
    hosts = os.getenv(
        "CASSANDRA_CONTACT_POINTS",
        os.getenv("CASSANDRA_HOST", "cassandra-1,cassandra-2,cassandra-3"),
    )
    dc = os.getenv("CASSANDRA_DC", "warehouse")
    policy = TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=dc))
    return Cluster(
        [host.strip() for host in hosts.split(",") if host.strip()],
        protocol_version=4,
        execution_profiles={
            EXEC_PROFILE_DEFAULT: ExecutionProfile(load_balancing_policy=policy),
        },
    )

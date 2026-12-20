"""What the sandbox host holds: host configuration, host facts, secret files and the database.

The layout is the one a delivery and the stack it starts expect of a server: the directories under
``<base_dir>``, the secret files of the stack and of the lake runs, the host-role marker and the
installed ``config/`` files. Every secret is a random value generated for this sandbox.
"""

from __future__ import annotations

import base64
import json
import secrets
from dataclasses import dataclass, field
from pathlib import PurePosixPath

BASE_DIR = PurePosixPath("/srv/cs-platform")
# The one address the stack publishes on inside the sandbox host.
BIND_ADDRESS = "127.0.0.1"
# The deploy user of image/Dockerfile.
USER = "deploy"
USER_ID = 1000
# Name of the database container, its network and the address clients on that network use.
SHARED_PG = "shared-pg"
SHARED_PG_PORT = 5432
PLATFORM_DATABASE = "cs_platform"
PLATFORM_ROLE = "cs_platform_owner"
AIRFLOW_DATABASE = "airflow"
HOST_FACTS_VERSION = 1
# Not the bronze-writer role: the sandbox never writes real data.
HOST_ROLE = "delivery-sandbox"
HOST_ROLE_FILE = PurePosixPath("/etc/cs-platform/host-role")
SUPERUSER_ENV_FILE = PurePosixPath("/etc/delivery-sandbox/superuser.env")

# Directories under BASE_DIR besides secrets/, which has mode 700.
SUBDIRECTORIES = (
    "releases",
    "lake-runs",
    "airflow",
    "airflow/logs",
    "demos",
    "demo-staging",
    "state",
    "config",
)


@dataclass(frozen=True)
class HostFile:
    path: PurePosixPath
    content: str
    owner: str
    mode: str


def _token() -> str:
    return secrets.token_urlsafe(32)


@dataclass(frozen=True)
class Passwords:
    """Random values of one sandbox; URL-safe, so they go into connection URLs and SQL as they are."""

    superuser: str = field(default_factory=_token)
    airflow_database: str = field(default_factory=_token)
    platform_database: str = field(default_factory=_token)
    airflow_admin: str = field(default_factory=_token)
    airflow_orchestrator: str = field(default_factory=_token)
    api_secret: str = field(default_factory=_token)
    jwt_secret: str = field(default_factory=_token)
    fernet_key: str = field(
        default_factory=lambda: base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")
    )


def host_config(template: dict, docker_gid: int) -> dict:
    """The template host configuration with the values that describe the sandbox host."""
    return {
        **template,
        "base_dir": BASE_DIR.as_posix(),
        "airflow": {
            **template["airflow"],
            "bind_address": BIND_ADDRESS,
            "uid": USER_ID,
            "gid": USER_ID,
            "docker_gid": docker_gid,
        },
    }


def host_facts(docker_data_root: str) -> dict:
    return {
        "version": HOST_FACTS_VERSION,
        "base_dir": BASE_DIR.as_posix(),
        "docker_data_root": docker_data_root,
        "shared_pg_network": SHARED_PG,
        "lan_bind_address": BIND_ADDRESS,
    }


def _env(values: dict[str, str]) -> str:
    return "".join(f"{name}='{value}'\n" for name, value in values.items())


def _secret_files(passwords: Passwords) -> dict[str, str]:
    """The files of ``<base_dir>/secrets``, named and keyed as on a server."""
    platform_login = f"{PLATFORM_ROLE}:{passwords.platform_database}"
    database = f"{SHARED_PG}:{SHARED_PG_PORT}"
    # Lake run containers use the host network, so they reach the database on loopback.
    loopback_dsn = (
        f"postgresql://{platform_login}@127.0.0.1:{SHARED_PG_PORT}/{PLATFORM_DATABASE}"
        "?sslmode=disable"
    )
    return {
        "airflow.env": _env(
            {
                "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": (
                    f"postgresql+psycopg2://{AIRFLOW_DATABASE}:{passwords.airflow_database}"
                    f"@{database}/{AIRFLOW_DATABASE}"
                ),
                "AIRFLOW__CORE__FERNET_KEY": passwords.fernet_key,
                "AIRFLOW__API__SECRET_KEY": passwords.api_secret,
                "AIRFLOW__API_AUTH__JWT_SECRET": passwords.jwt_secret,
                "AIRFLOW_CONN_PLATFORM_PG": (
                    f"postgresql://{platform_login}@{database}/{PLATFORM_DATABASE}?sslmode=disable"
                ),
            }
        ),
        "airflow-passwords.json": json.dumps(
            {"admin": passwords.airflow_admin, "orchestrator": passwords.airflow_orchestrator}
        )
        + "\n",
        # A name under .invalid never resolves: no task can reach real storage from the sandbox.
        "ovh-s3.env": _env(
            {
                "OVH_S3_ENDPOINT_URL": "https://storage.invalid",
                "OVH_S3_ACCESS_KEY_ID": "sandbox",
                "OVH_S3_SECRET_ACCESS_KEY": "sandbox",
                "OVH_S3_BUCKET": "example-bucket",
                "OVH_S3_REGION": "example-region",
            }
        ),
        "gold-platform-pg.env": _env(
            {
                "PLATFORM_PG_HOST": "127.0.0.1",
                "PLATFORM_PG_PORT": str(SHARED_PG_PORT),
                "PLATFORM_PG_DB": PLATFORM_DATABASE,
                "PLATFORM_PG_USER": PLATFORM_ROLE,
                "PLATFORM_PG_PASSWORD": passwords.platform_database,
            }
        ),
        "identity-resolution.env": _env({"IDENTITY_RESOLUTION_POSTGRES_DSN": loopback_dsn}),
    }


def files(config: dict, facts: dict, passwords: Passwords) -> list[HostFile]:
    """Every file of the sandbox host; ``config/`` as a server has it installed."""
    placed = [
        HostFile(BASE_DIR / "config" / name, json.dumps(content, indent=2) + "\n", USER, "0644")
        for name, content in (("home_server.json", config), ("host-facts.json", facts))
    ]
    placed += [
        HostFile(BASE_DIR / "secrets" / name, content, USER, "0600")
        for name, content in _secret_files(passwords).items()
    ]
    placed.append(HostFile(HOST_ROLE_FILE, HOST_ROLE + "\n", "root", "0644"))
    placed.append(
        HostFile(SUPERUSER_ENV_FILE, f"POSTGRES_PASSWORD={passwords.superuser}\n", "root", "0600")
    )
    return placed


def database_sql(passwords: Passwords, fixture_sql: str) -> str:
    """Create the roles and databases of the stack, then the fixture schema as its owner."""
    return (
        f"CREATE ROLE {AIRFLOW_DATABASE} LOGIN PASSWORD '{passwords.airflow_database}';\n"
        f"CREATE DATABASE {AIRFLOW_DATABASE} OWNER {AIRFLOW_DATABASE};\n"
        f"CREATE ROLE {PLATFORM_ROLE} LOGIN PASSWORD '{passwords.platform_database}';\n"
        f"CREATE DATABASE {PLATFORM_DATABASE} OWNER {PLATFORM_ROLE};\n"
        f"\\connect {PLATFORM_DATABASE}\n"
        f"SET ROLE {PLATFORM_ROLE};\n"
        f"{fixture_sql}"
    )

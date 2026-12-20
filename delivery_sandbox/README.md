# delivery_sandbox: a disposable local delivery host

`platform_release` delivers to a Linux host over ssh. This package starts such a host on the workstation, so a delivery
can be run and checked without a server, and removes it again.

## Needs

- Docker with Linux containers, allowed to run a privileged container.
- `ssh`, `ssh-keygen`, `git` and Python 3.12 (standard library only).
- 20 GB free on the drive of the sandbox directory: `up` refuses below that. Keep Docker's own storage on a drive with
  the same room; `up` cannot see where Docker keeps it.

## Use

From the repository root. `<dir>` is any new directory; `<template>` is a host configuration (`deploy/hosts/`).
The delivered commit needs a compose file of the Airflow stack at `pipeline/docker-compose.airflow.yaml`, which this
repository does not hold ([deployment](../docs/deployment.md#the-airflow-stack)): commit your own first, or name another
file of the release with `--stack-file`. `deliver` refuses a commit without it, the dry run too.

```bash
python -m delivery_sandbox up --directory <dir> --host-config <template>
python -m platform_release --config <dir>/host_config.json deliver --ssh-profile <dir>/ssh_profile.json --commit HEAD --dry-run
python -m platform_release --config <dir>/host_config.json deliver --ssh-profile <dir>/ssh_profile.json --commit HEAD
ssh -F <dir>/ssh_config delivery-sandbox 'docker ps'
python -m delivery_sandbox down --directory <dir>
```

`up` writes `<dir>/host_config.json`: the template with the sandbox's `base_dir` (`/srv/cs-platform`), bind address
(`127.0.0.1`), uid, gid and Docker group id. The other values are the template's.

Exit codes: 0 done, 1 a Docker or ssh step failed (run `down`, then `up` again), 2 refused (free space, a sandbox
already in the directory, an invalid template or argument, no Docker daemon).

## What the sandbox host holds

| Item | Content |
|---|---|
| user `deploy` (uid and gid 1000) | key login only, member of the `docker` group |
| `<base_dir>/` | `releases/`, `lake-runs/`, `airflow/logs/`, `demos/`, `demo-staging/`, `state/`, `config/`, `secrets/` (mode 700) |
| `<base_dir>/config/` | `home_server.json` (the sandbox's host configuration) and `host-facts.json` |
| `<base_dir>/secrets/` | the stack's and the lake runs' secret files; random passwords, object storage that resolves nowhere |
| `/etc/cs-platform/host-role` | `delivery-sandbox`: not the bronze-writer role |
| `shared-pg` | `postgres:17` on the network `shared-pg`: database `airflow`, database `cs_platform` with the small schema `sandbox` (`fixture_schema.sql`) |

To read a generated password, for example the Airflow admin's:
`ssh -F <dir>/ssh_config delivery-sandbox 'cat /srv/cs-platform/secrets/airflow-passwords.json'`.

## Isolation

The sandbox is one container with its own Docker daemon (Docker-in-Docker). That daemon needs `--privileged`, which is
the only reason for it: the images, containers, networks and volumes of a delivery live inside it, so they cannot
collide with or remove anything of the workstation's Docker. Nothing of the workstation is mounted into it, its one
volume holds the inner Docker data, and its only published port is ssh on a free port of `127.0.0.1`. A privileged
container can reach the Docker host: deliver only commits you would run there.

`up` names every object it creates in `<dir>/sandbox.json`; `down` removes exactly that container, volume and image and
the files it wrote into `<dir>`. The build cache of the workstation's Docker keeps the layers of the sandbox image.

## Limits

- The ssh port changes when the sandbox container is restarted (for example with Docker): run `down`, then `up`.
- The Airflow UI is not published. Run commands through ssh.
- No real data: lake runs and object storage tasks fail against the placeholder storage.

## Tests

```bash
python -m pytest -q delivery_sandbox/tests
```

`test_live_delivery.py` starts a sandbox, delivers a tiny commit and takes the sandbox down; it skips without a Docker
daemon. Its directory is in pytest's temporary directory, so pass `--basetemp=<dir>` when the default drive has less
than 20 GB free.

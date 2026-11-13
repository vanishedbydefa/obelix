# Deploying Obelix

A single `docker-compose.yml`, configured via `deploy/.env`, runs the whole
stack: Postgres, storage (RustFS by default), and `obelixd`. The same setup
works for trying it out locally and for a real server - only the values in
`.env` differ.

Need multiple `obelixd` instances behind a load balancer later? No code
change needed - it keeps no in-memory state; point every instance at the
same Postgres and storage backend and put a load balancer in front.

## Prerequisites

- Docker + the Compose plugin
- A storage backend: self-hosted RustFS (default, no external account
  needed) or Cloudflare R2 (an API token scoped to one bucket)

## 1. Generate certificates

```sh
scripts/dev-certs.sh
```

Creates a throwaway CA, a server cert, and client certs for example services like: `fileshare`, `streaming`, `discordbot` in `certs/`. Fine for trying things out.

For a real deployment, use `scripts/pki/` instead (longer-lived certs, a CA
you actually keep and store securely): run `gen-ca.sh` once, then
`issue-cert.sh` once per service - its `--cn` becomes that service's
namespace in Obelix. Both scripts print their own usage.

## 2. Configure

```sh
cp deploy/.env.example deploy/.env
PG_PASS=$(openssl rand -hex 24)
RUSTFS_PASS=$(openssl rand -hex 24)
sed -i "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$PG_PASS/" deploy/.env
sed -i "s#^OBELIX_POSTGRES_DSN=.*#OBELIX_POSTGRES_DSN=postgres://obelix:$PG_PASS@postgres:5432/obelix?sslmode=disable#" deploy/.env
sed -i "s/^RUSTFS_ROOT_USER=.*/RUSTFS_ROOT_USER=obelix/" deploy/.env
sed -i "s/^RUSTFS_ROOT_PASSWORD=.*/RUSTFS_ROOT_PASSWORD=$RUSTFS_PASS/" deploy/.env
```

`deploy/.env` has no default secrets - compose refuses to start until
`POSTGRES_PASSWORD`, `OBELIX_POSTGRES_DSN`, `RUSTFS_ROOT_USER`, and
`RUSTFS_ROOT_PASSWORD` are all set (the snippet above generates and fills
them in). `POSTGRES_PASSWORD` and the password embedded in
`OBELIX_POSTGRES_DSN` must match - they're independent fields, nothing
derives one from the other.

Two more things worth checking before you start:

- **`OBELIX_CERTS_DIR`** - point it at wherever step 1 put your certs
  (`../certs` for `dev-certs.sh`, `./pki-out` for `scripts/pki/`).
- **`COMPOSE_PROFILES`** - drop `local-db` and/or `local-storage` to point at an external Postgres or storage backend instead of the self-hosted ones (set `OBELIX_POSTGRES_DSN` and/or `OBELIX_CONFIG_FILE` accordingly).

Everything else in `deploy/.env` and `deploy/config.*.yaml` is commented
inline - read those before changing anything non-obvious.

## 3. Start

```sh
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d --build
docker compose -f deploy/docker-compose.yml --env-file deploy/.env run --rm obelixd migrate
docker compose -f deploy/docker-compose.yml --env-file deploy/.env restart obelixd
```

The restart just makes sure `obelixd` is up immediately rather than waiting for its own retry backoff, in case it started before Postgres/RustFS finished coming up.

By design, none of this publishes anything beyond `9090` (health/metrics,
localhost-only) to the host - see "Connecting client services" below for
how client services actually reach `obelixd`.

## 4. Verify

```sh
curl -s http://localhost:9090/healthz && echo
curl -s http://localhost:9090/readyz && echo

docker run --rm --network obelix-net -v "$(pwd)/certs:/certs:ro" curlimages/curl -sk \
  --cacert /certs/ca.crt --cert /certs/clients/fileshare.crt --key /certs/clients/fileshare.key \
  -X PUT --data-binary "smoke test" https://obelixd:8443/v1/objects/smoke-test; echo
```

Expect `{"hash":...,"dedup":false}`. That last check runs `curl` in a
throwaway container on `obelix-net` instead of from the host, since
`obelixd`'s API isn't published to the host by default - the same way any
real client container would reach it. Swap in `pki-ca`/`pki-out` paths if
you used `scripts/pki/` instead of `dev-certs.sh`.

## Using Cloudflare R2 instead of RustFS

In `deploy/.env`: remove `local-storage` from `COMPOSE_PROFILES`, set
`OBELIX_CONFIG_FILE=config.r2.yaml`, and fill in
`OBELIX_R2_ACCESS_KEY_ID`/`OBELIX_R2_SECRET_ACCESS_KEY`. Then edit
`deploy/config.r2.yaml`, replacing the two `<PLACEHOLDER>` values. Same code
path as RustFS either way - only the endpoint/credentials differ.

## Storage on a separate disk

`postgres`, `postgres-backup`, and `rustfs` all persist through named
volumes (`obelix-postgres`, `obelix-postgres-backups`, `obelix-rustfs`),
which by default live under Docker's own data-root (`/var/lib/docker/...`) -
usually the boot disk, easy to outgrow on something like a Raspberry Pi
booting off an SD card. To put just Obelix's data on a separate disk
(`/mnt/sda1` here) without moving Docker's data-root for every project on
the host, give each volume a bind `driver_opts` in `deploy/docker-compose.yml`:

```yaml
volumes:
  obelix-postgres:
    driver: local
    driver_opts:
      type: none
      o: bind
      device: /mnt/sda1/obelix/postgres
  # obelix-postgres-backups, obelix-rustfs: same shape, different device path
```

The target directories have to exist before `docker compose up` (the `local`
driver's bind mode won't create them): `mkdir -p /mnt/sda1/obelix/{postgres,postgres-backups,rustfs,tmp}`.
This is still a plain named volume as far as `docker volume ls`/`inspect`
are concerned - only where the bytes physically live changes.

The fourth directory, `tmp`, backs the `obelix-tmp` volume: obelixd's spool
space for streaming uploads (`upload.temp_dir` in the config file). Every
`PUT /v1/objects/{id}` - which is what the SDK falls back to for anything
over `upload.max_direct_put_size_bytes` (~5 GiB) - is written there in full
while it's hashed, then pushed to the backend, so it needs as much free
space as the largest upload you expect. Without the volume that spool
would land in the container's own overlay layer on Docker's data-root,
i.e. the very boot disk this section is about keeping big transfers off.
obelixd runs as distroless's unprivileged `nonroot` user, so the
directory has to be writable by uid 65532
(`chown 65532:65532 /mnt/sda1/obelix/tmp`); obelixd probes it at startup
and refuses to run otherwise, rather than failing the first large upload
minutes in. It also refuses an individual upload up front with 507 when
the declared size won't fit in the free space there.

On a small host, also look at `part_size_bytes`/`upload_concurrency` in
`config.rustfs.yaml` - they bound how much a RustFS sharing the box has to
buffer while obelixd pushes a spooled upload to it in multipart chunks.

If Obelix was already running with data in the default location, stop the
stack first (`docker compose ... down`), migrate what's there
(`docker run --rm -v obelix-postgres:/from -v /mnt/sda1/obelix/postgres:/to alpine sh -c "cp -a /from/. /to/"`,
same pattern for the other two volumes), then bring it back up against the
new `driver_opts`.

## Connecting client services

Every client service should talk to
`obelixd` only - never directly to RustFS/R2. Nothing is published to the
host by default; every service reaches `obelixd` purely over the internal
Docker network.

- **Same host, as a container (the common case)**: attach it to the
  `obelix-net` Docker network (`docker network connect obelix-net
  <container>`, or `networks: { obelix-net: { external: true } }` in its
  own compose file) and reach Obelix at `https://obelixd:8443` - no host
  port involved, nothing to open up.
- **Another host, or outside Docker**: layer the expose overlay to publish
  `obelixd`'s port:

  ```sh
  docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.expose.yml --env-file deploy/.env up -d
  ```

  `OBELIX_BIND_ADDR` still defaults to `127.0.0.1` even with the overlay
  applied (published only to this host), so widen it deliberately - a
  specific private interface IP if you can, `0.0.0.0` plus a firewall rule
  otherwise - then connect to `https://<this-host>:8443`. Only expose it to
  your private network/VPN unless this host is meant to be reachable from
  anywhere untrusted.

RustFS itself is never published by default, and normally shouldn't be -
every upload/download already goes through `obelixd`, or through a
presigned URL that only needs to resolve inside `obelix-net` (any container
attached to it reaches `rustfs:9000` directly, no host port needed). The
only reason to expose RustFS's own port is a presigned-URL consumer that is
neither a container on `obelix-net` nor going through `obelixd` - rare, and
it bypasses `obelixd`'s mTLS/dedup/verification entirely for that transfer,
so treat it as a deliberate exception. If you need it: the same
`docker-compose.expose.yml` overlay also publishes RustFS's port (see
`OBELIX_RUSTFS_BIND_ADDR`/`OBELIX_RUSTFS_ENDPOINT` in `.env.example`) - and
rotate `RUSTFS_ROOT_USER`/`PASSWORD` to real secrets first if you haven't
already, since anyone who can reach that port can authenticate against
RustFS directly.

## Operations

- **Alerting**: watch `obelix_verification_failures_total` (scrape
  `<host>:9090/metrics`) - a nonzero rate means a client claimed a hash its
  bytes didn't actually match. Also alert on `/readyz` failing.
- **Cert rotation**: certs from `scripts/pki/issue-cert.sh` expire in ~13 months. Re-issue, then restart `obelixd` (server cert) or the affected client service (client cert).
- **Backups**: the `postgres-backup` service dumps the registry DB on a
  schedule (`BACKUP_INTERVAL_SECONDS`/`BACKUP_RETENTION_DAYS` in `.env`) and
  optionally pushes it off-box (`BACKUP_S3_*`). Restore with
  `scripts/restore-postgres.sh --dump <file> --dsn <target>` - do a drill at
  least once, into a scratch database, so a broken restore path doesn't
  surprise you during a real incident.
- **Postgres TLS**: off by default (that traffic never leaves the Docker
  network). For a hardened multi-tenant setup, issue `postgres` its own
  server cert via `scripts/pki/issue-cert.sh` and set `ssl=on`/
  `sslmode=verify-full` - same pattern as obelixd's own TLS config.
- **Stopping**: `docker compose ... down` (add `-v` to also delete the
  Postgres/RustFS volumes - only if you actually want to wipe data).

See [`TODO.md`](../TODO.md) for known feature gaps and deliberately
out-of-scope limitations.

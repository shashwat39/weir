# weir

## Local infra

Starts source Postgres (logical replication enabled), sink Postgres, and a single-broker
Kafka (KRaft mode, no Zookeeper).

```
docker compose up -d
```

Check that all three are healthy:

```
docker compose ps
```

Services:

- `postgres-source` — `localhost:5434`, db `weir`, user/pass `weir`/`weir`, `wal_level=logical`
- `postgres-sink` — `localhost:5435`, db `weir`, user/pass `weir`/`weir`
- `kafka` — `localhost:9092`

See `.env.example` for connection details. Copy it to `.env` and adjust as needed.

To tear down (and wipe volumes):

```
docker compose down -v
```

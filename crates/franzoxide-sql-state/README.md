# franzoxide-sql-state

A Franzoxide `StateStore` in a SQL database: the internal logs of the
workers (connector configs, source offsets, statuses) and the coordination
of the group of workers live in PostgreSQL, MySQL / MariaDB or SQLite,
apart from the backbone that carries the records.

```toml
[state]
kind = "postgres"   # or mysql, sqlite
settings = { url = "postgres://franzoxide:secret@db/franzoxide" }
```

or, in Kafka Connect properties:

```properties
franzoxide.state=postgres
franzoxide.state.url=postgres://franzoxide:secret@db/franzoxide
```

| Setting | Default | |
|---|---|---|
| `url` | (required) | `postgres://…`, `mysql://…`, `sqlite://path?mode=rwc` |
| `table.prefix` | `franzoxide_` | prefix of the tables |
| `pool.max.connections` | `5` (`1` for SQLite) | connections of the pool |
| `poll.interval.ms` | `100` | how often a member waiting for a rebalance looks at the group |
| `initial.rebalance.delay.ms` | `1000` | lets workers starting together land in the first generation |

## How it works

- **Logs**: one row per record in `<prefix>log_records`, numbered by the
  counter of the log in `<prefix>logs`. A writer increments the counter
  first, which locks it until the commit, so records become visible in
  sequence order and a reader never skips one. Writing a key deletes its
  older records, like a compacted topic. The record formats are those of
  Kafka Connect, as on Kafka.
- **Group of workers**: one row per group (`<prefix>groups`) and per member
  (`<prefix>group_members`). Every join, sync, heartbeat and leave is a
  transaction that locks the group row, with the semantics of Kafka's
  coordinator: a join starts a rebalance, the generation completes once
  every live member rejoined or the rebalance timeout expires, heartbeats
  report rebalances, silent members are evicted after the session timeout.
  The hosts' clocks are the time base: keep them synchronized (NTP).

PostgreSQL and MySQL are shared by the workers of a group; SQLite is a file
of one host, for a standalone worker or a single node.

Exactly-once sources write their offsets in the transactions of the
backbone, so `exactly.once.source.support=enabled` needs the state on the
backbone.

## Tests

The tests run on SQLite, and on PostgreSQL and MySQL when
`FRANZOXIDE_TEST_POSTGRES_URL` and `FRANZOXIDE_TEST_MYSQL_URL` are set:

```bash
FRANZOXIDE_TEST_POSTGRES_URL=postgres://postgres:pw@localhost:5432/fx \
FRANZOXIDE_TEST_MYSQL_URL=mysql://root:pw@localhost:3306/fx \
cargo test -p franzoxide-sql-state
```

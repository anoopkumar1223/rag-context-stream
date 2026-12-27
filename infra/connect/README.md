# documents-source.json


Debezium Postgres connector config. `connect-init` registers it with
`PUT http://connect:8083/connectors/documents-source/config`.


## Connector


| Key | Value | What it does |
|---|---|---|
| `connector.class` | `PostgresConnector` | Which connector plugin to run: Debezium's Postgres change-data-capture connector. |
| `tasks.max` | `1` | Number of worker tasks. The Postgres connector always uses one, because it reads one replication stream. |
| `plugin.name` | `pgoutput` | Postgres logical decoding plugin that turns the WAL into change events. `pgoutput` is built into Postgres 10+. |


## Database connection


| Key | Value | What it does |
|---|---|---|
| `database.hostname` | `source-db` | Host of the source database (the compose service name). |
| `database.port` | `5432` | Port inside the Docker network (not the host-mapped port). |
| `database.user` | `debezium` | Login role. It has only `REPLICATION` and `SELECT`, created in `V2__debezium_access.sql`. |
| `database.password` | `debezium` | Password for that role. Must match `FLYWAY_PLACEHOLDERS_DEBEZIUMPASSWORD` in `docker-compose.yml`. |
| `database.dbname` | `docs` | Database to capture changes from. |


## What to capture


| Key | Value | What it does |
|---|---|---|
| `topic.prefix` | `cdc` | Prefix for topic names. Topics are `<prefix>.<schema>.<table>`, so this one is `cdc.public.documents`. Do not change it after the first run: offsets are stored under this name. |
| `table.include.list` | `public.documents` | Comma-separated tables to capture (`schema.table`). All other tables are ignored. |
| `slot.name` | `documents_slot` | Replication slot Debezium creates in Postgres. The slot remembers how far Debezium has read, and Postgres keeps WAL until it is read. Drop the slot if you remove the connector, or WAL keeps growing. |
| `publication.name` | `documents_pub` | Postgres publication that lists which tables `pgoutput` streams. Created by the Flyway migration. |
| `publication.autocreate.mode` | `disabled` | Debezium must not create or change the publication. It already exists, and the `debezium` user does not have permission to create one. |
| `snapshot.mode` | `initial` | On the very first start, read all existing rows (events with `op=r`), then stream live changes. On later starts, continue from the stored offset. |


## Message format


| Key | Value | What it does |
|---|---|---|
| `key.converter` | `JsonConverter` | Serialize the record key (the primary key, `{"id":1}`) as JSON. |
| `key.converter.schemas.enable` | `false` | Send only the data, without a schema block around it. |
| `value.converter` | `JsonConverter` | Serialize the record value (the row) as JSON. |
| `value.converter.schemas.enable` | `false` | Send only the data. Otherwise each message carries a large `schema` block. |


## Transform (SMT)


| Key | Value | What it does |
|---|---|---|
| `transforms` | `unwrap` | Names the transforms to apply, in order. `unwrap` is just a label used in the keys below. |
| `transforms.unwrap.type` | `ExtractNewRecordState` | Replaces Debezium's envelope (`before`, `after`, `source`, `op`) with the plain row (`after`). |
| `transforms.unwrap.delete.tombstone.handling.mode` | `rewrite` | For deletes, sends the old row with `"__deleted":"true"` instead of dropping the event, and drops the extra tombstone (null-value) message. |
| `transforms.unwrap.add.fields` | `op,source.ts_ms` | Copies envelope fields into the row as `__op` (`c`, `u`, `d`, `r`) and `__source_ts_ms` (when the change was committed in Postgres). |


Tip: remove the `transforms*` keys and re-register to see the raw Debezium envelope.

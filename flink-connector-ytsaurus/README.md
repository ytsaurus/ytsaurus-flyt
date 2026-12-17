# Apache Flink YTsaurus Connector

This project contains the Apache Flink Connector for working with [YTsaurus Sorted Dynamic Tables](https://ytsaurus.tech/docs/en/user-guide/dynamic-tables/sorted-dynamic-tables).

## Table of Contents

- [Overview](#overview)
- [Supported Flink APIs](#supported-flink-apis)
- [Features](#features)
- [Supported Flink Versions](#supported-flink-versions)
- [Building from Source](#building-from-source)
- [Quick Start Guide](#quick-start-guide)
- [Configuration Options](#configuration-options)
- [Authentication](#authentication)
- [Data Partitioning](#data-partitioning)
- [Table Resharding](#table-resharding)
- [Lookup Operations](#lookup-operations)
- [Examples](#examples)
- [Queue Source (Direct Mode)](#queue-source-direct-mode)
- [Queue Sink](#queue-sink)

## Overview

The Apache Flink YTsaurus Connector enables seamless integration between Apache Flink and YTsaurus sorted dynamic tables. It provides both source and sink capabilities with advanced features like automatic table creation, data partitioning, lookup operations with caching, and multi-cluster support.

## Supported Flink APIs

- **Stream API** - Data writing and direct queue reading are supported
- **Table API/SQL** - Bounded table reading, writing, lookup operations, and unbounded queue reading are supported

## Features

- **Writing to YTsaurus dynamic tables** - Full support for data ingestion
- **Automatic table creation** - Tables are created automatically before writing if they don't exist
- **Advanced table sharding** - Configurable resharding strategies for optimal performance
- **Data partitioning** - Support for various partitioning granularities (hour, day, week, month, year)
- **External lock service support** - Coordination with external locking mechanisms
- **Sync/async lookup operations** - Both synchronous and asynchronous lookup in YTsaurus dynamic tables
- **Lookup caching** - Support for `FULL` and `PARTIAL` cache modes to optimize lookup performance
- **Multi-cluster Lookup support** - Ability to lookup in multiple YTsaurus clusters
- **Trackable fields** - Support for tracking field value via metrics

## Supported Flink Versions

This release line targets Apache Flink `2.3.X` and requires Java 11 or later. For Apache Flink
`1.20.X` clusters, use the [`1.x`](https://github.com/ytsaurus/ytsaurus-flyt/tree/flink-1.20) connector line.

## Installation

Maven

```xml
<dependency>
    <groupId>tech.ytsaurus.flyt.connectors.ytsaurus</groupId>
    <artifactId>flink-connector-ytsaurus</artifactId>
    <version>2.0.0</version>
    <classifier>all</classifier>
</dependency>
```

Gradle

```kotlin
implementation("tech.ytsaurus.flyt.connectors.ytsaurus:flink-connector-ytsaurus:2.0.0:all")
```

## Building from Source

### Prerequisites

- Git
- Gradle 8.x (we recommend 8.14.3)
- JDK 11 or later

### Build Steps

```bash
git clone https://github.com/ytsaurus/ytsaurus-flyt.git
cd ytsaurus-flyt
./gradlew shadowJar -p flink-connector-ytsaurus

# To see the assembled artifact
ls flink-connector-ytsaurus/build/libs
```

### Queue Integration Tests

Run the following command against a local YTsaurus cluster with authentication disabled and reachable HTTP and RPC proxies.

```bash
YT_QUEUE_TEST_PROXY=localhost:18000 ./gradlew :flink-connector-ytsaurus:test \
  --tests '*YtQueueSinkIntegrationTest' --tests '*YtQueueReshardIntegrationTest' --rerun-tasks
```

The sink tests run bounded Flink jobs for ROW/YSON and COLUMN/JSON and check checkpoint and close behavior against YTsaurus.
The source tests use one or two workers to read a backlogged queue. They check that a healthy partition keeps advancing while another tablet is unmounted, then exercise a full remount and growth from two to four partitions. They verify every observed offset and row ID and fail on an empty pull.
They create and remove their own queues under `//tmp`. Without `YT_QUEUE_TEST_PROXY`, these tests are skipped.

## Quick Start Guide

### Step 1 - Installing YTsaurus

Install a YTsaurus cluster to connect to. This step can be skipped if you already have a cluster configured.

For local development and testing, we recommend using the official documentation to [install the YTsaurus cluster via Kind](https://ytsaurus.tech/docs/en/overview/try-yt?tabs=defaultTabsGroup-5fe2y4hn_kind_dropdown). For production deployments, please follow the [YTsaurus Admin Guide](https://ytsaurus.tech/docs/en/admin-guide/install-ytsaurus).

> [!NOTE]
> The flink-connector-ytsaurus uses a [Java YTsaurus client](https://ytsaurus.tech/docs/en/api/java/examples) that uses RPC proxy.

### Step 2 - Installing Apache Flink cluster

Follow the [Flink 2.3 local installation guide](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/getting-started/local_installation/) to install the cluster. See [Supported Flink Versions](#supported-flink-versions) for compatibility.

### Step 3 - Install Flink Connector YTsaurus to Apache Flink cluster

Build the connector from source code (see [Building from Source](#building-from-source)). After assembling the connector, place the resulting jar file in the directory `{$FLINK_ROOT}/lib`.

### Step 4 - Change Flink Web UI port

Open the `conf/config.yaml` file and change the `rest.port` parameter from `8081` to `8083` to avoid port conflicts with YTsaurus.

### Step 5 - Start Apache Flink Cluster with Flink SQL Client

Start Apache Flink cluster:
```bash
./bin/start-cluster.sh
```

Start Flink SQL Client:
```bash
./bin/sql-client.sh
```

### Step 6 - Run Demo Job

1) Create Datagen source:

```sql
CREATE TABLE simple_datagen_source (
    id BIGINT,
    name STRING,
    age INT,
    salary DOUBLE,
    is_active BOOLEAN,
    created_at TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'rows-per-second' = '50',
    'number-of-rows' = '1000',
    'fields.id.kind' = 'sequence',
    'fields.id.start' = '1',
    'fields.id.end' = '100000',
    'fields.name.length' = '20',
    'fields.age.min' = '22',
    'fields.age.max' = '65',
    'fields.salary.min' = '30000.0',
    'fields.salary.max' = '150000.0'
);
```

2) Create YTsaurus sink:

```sql
CREATE TABLE ytsaurus_simple_sink (
    id BIGINT,
    name STRING,
    age INT,
    salary DOUBLE,
    is_active BOOLEAN,
    created_at TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path' = '//tmp/flink_simple_test_table',
    'credentials-source' = 'options',
    'username' = 'admin',
    'token' = 'password',
    'schema' = '[
        {"name"="id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="name";"type"="string";"required"=%false};
        {"name"="age";"type"="int64";"required"=%false};
        {"name"="salary";"type"="double";"required"=%false};
        {"name"="is_active";"type"="boolean";"required"=%false};
        {"name"="created_at";"type"="string";"required"=%false};
        {"name"="updated_at";"type"="string";"required"=%false}
    ]'
);
```

3) Run job that writes generated data to YTsaurus dynamic table:

```sql
INSERT INTO ytsaurus_simple_sink
SELECT
    id,
    name,
    age,
    salary,
    is_active,
    created_at,
    CURRENT_TIMESTAMP AS updated_at
FROM simple_datagen_source;
```

4) Monitor job progress at [localhost:8083](http://localhost:8083)

![](../assets/images/ytsaurus_simple_sink_job_ui.png)

5) The table `flink_simple_test_table` will be created in the `/tmp/flink_simple_test_table` directory containing the results of the Flink job.

![](../assets/images/ytsaurus_simple_sink_result_ui.png)

Congratulations! You've launched your first job with YTsaurus and Apache Flink.

## Configuration Options

The YTsaurus connector supports a wide range of configuration options to customize its behavior.

### Required Options

| Option | Type | Description|
|--------|------|------------|
| `proxy` | String | YTsaurus HTTP proxy address|
| `schema` | String | YSON schema definition for the YTsaurus table|
| `credentials-source` | String | Authentication method (`options`, `env`, `your-custom-provider`) |

### Path Configuration

| Option | Type | Default | Description|
|--------|------|---------|------------|
| `path` | String | - | Path to the YTsaurus table|
| `path-map` | Map<String, String> | - | Map of cluster-to-table-path for multi-cluster lookups |

### Authentication Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `username` | String | - | YTsaurus username (when using `options` credentials source) |
| `token` | String | - | YTsaurus token (when using `options` credentials source) |

### Table Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `optimize-for` | Enum | - | Table optimization mode (`LOOKUP`, `SCAN`) |
| `primary-medium` | Enum | - | Primary storage medium (`DEFAULT`, `SSD_BLOBS`) |
| `tablet-cell-bundle` | String | - | Tablet cell bundle name |
| `enable-dynamic-store-read` | Boolean | `true` | Enable dynamic store read attribute |
| `custom-attributes` | String | - | Custom table attributes in YSON format |

### Partitioning Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `partition-key` | String | - | Column name to use for partitioning |
| `partition-scale` | Enum | - | Partitioning granularity (`HOUR`, `HOUR_T`, `DAY`, `WEEK`, `MONTH`, `SHORT_MONTH`, `YEAR`, `SHORT_YEAR`) |
| `partition-ttl-day-cnt` | Integer | - | Number of days to keep partitions |
| `partition-ttl-in-days-from-creation` | Integer | - | TTL in days from partition creation |
| `min-partition-ttl` | Integer | `20` | Minimum partition TTL in days |

### Resharding Options

| Option | Type | Default | Description|
|--------|------|---------|------------|
| `reshard.strategy` | Enum | `NONE` | Resharding strategy (`NONE`, `FIXED`, `LAST_PARTITIONS`) |
| `reshard.tablet-count` | Integer | - | Number of tablets for resharding|
| `reshard.uniform` | Boolean | `false` | Use uniform partitioning|
| `reshard.last-partitions-count` | Integer | `7` | Number of partitions to consider in `LAST_PARTITIONS` strategy |

### Transaction and Performance Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `commit-transaction-period` | Duration | - | Period for committing transactions |
| `transaction-timeout` | Duration | - | Transaction timeout |
| `transaction-atomicity` | Enum | - | Transaction atomicity level |
| `preserve-write-order` | Boolean | `true` | Number the modifications of a transaction so that YTsaurus applies them in input order; `false` sends them unnumbered |
| `rows-in-transaction-limit` | Integer | - | Maximum rows per transaction |
| `rows-in-modification-limit` | Integer | - | Maximum rows per modification |
| `retry-strategy` | Enum | `EXPONENTIAL` | Retry strategy (`EXPONENTIAL`, `NO_RETRY`) |

### Lookup Options

| Option | Type | Default | Description                                                                                                                                                           |
|--------|------|---------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `lookup.async` | Boolean | `false` | Enable asynchronous lookup                                                                                                                                            |
| `lookup-method` | Enum | `LOOKUP` | Lookup method (`LOOKUP`, `SELECT`). `LOOKUP` method works only with key columns, but has better performance. `SELECT` method works with any colums, but works slowly. |
| `cluster-pick-strategy` | String | `FirstAvailableClusterPickStrategy` | Strategy for picking clusters in multi-cluster setup. You can choose your own implementation of the strategy.                                                         |

### Cache Options for lookup

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `lookup.cache` | Enum | `NONE` | Cache type (`NONE`, `PARTIAL`, `FULL`) |
| `lookup.partial-cache.max-rows` | Long | - | Maximum rows in partial cache |
| `lookup.partial-cache.expire-after-write` | Duration | - | Cache expiration after write |
| `lookup.partial-cache.expire-after-access` | Duration | - | Cache expiration after access |
| `lookup.partial-cache.cache-missing-key` | Boolean | - | Cache missing keys |
| `lookup.full-cache.reload-strategy` | Enum | - | Full cache reload strategy (`PERIODIC`, `TIMED`) |
| `lookup.full-cache.periodic-reload-interval` | Duration | - | Periodic reload interval |
| `lookup.full-cache.timed-reload-iso-time` | String | - | Timed reload ISO time |

### Other Options

| Option | Type | Default | Description                  |
|--------|------|---------|------------------------------|
| `trackable-field` | String | - | Field name for tracking value |
| `proxy-role` | String | - | Set proxy-role       |
| `use-tls` | Boolean | `false` | Connect to YTsaurus over HTTPS only (proxy discovery via `https://`, port 443 by default) |

## Schema Definition

YTsaurus tables require a YSON schema definition. The schema must be provided as a YSON list with column definitions.

### Schema Format

```yson
[
    {"name"="column_name";"type"="data_type";"required"=%false;"sort_order"="ascending"};
    {"name"="another_column";"type"="string";"required"=%false}
]
```

For more information about YTsaurus schemas, see the [official documentation](https://ytsaurus.tech/docs/en/user-guide/storage/static-schema).


## Authentication

The connector supports multiple authentication methods:

### Options-based Authentication

Credentials are provided directly in the table configuration:

```sql
'credentials-source' = 'options',
'username' = 'your-username',
'token' = 'your-token'
```

### Environment-based Authentication

Credentials are read from environment variables:

```sql
'credentials-source' = 'env'
```

Set the following environment variables:
- `YT_USERNAME` - YTsaurus username; `YT_USER` is read when it is not set
- `YT_TOKEN` - YTsaurus token

### Custom Authentication

To create your own authentication method, implement the interface [`CredentialsProvider`](src/main/java/tech/ytsaurus/flyt/connectors/ytsaurus/common/credentials/CredentialsProvider.java) interface.

## Connecting over HTTPS

By default the connector discovers YTsaurus proxies over plain HTTP. Set `use-tls` to connect over HTTPS only
(the `https://` endpoint of the proxy, port 443 unless the `proxy` option specifies another one):

```sql
CREATE TABLE secure_table (...) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'yt.example.com',
    'use-tls' = 'true',
    ...
);
```

The same flag is available in the Java API:

```java
// DataStream sink via YtProducers
YtClientConfig clientConfig = new YtClientConfig.Builder()
        .setProxy("yt.example.com")
        .setUseTls(true)
        .build();

// Sink / source / lookup built directly
YtDynamicTableSink.builder().useTls(true)...build();
YtRowDataInputFormat.builder().useTls(true)...build();
YtQueueSource.<T>builder().useTls(true)...build();
```

## Data Partitioning

The connector supports automatic data partitioning based on timestamp fields with various granularity:

### Supported Partition Scales

- `HOUR` - Hourly partitions (format: `YYYY-MM-DD HH:00:00`)
- `HOUR_T` - Hourly partitions with T separator (format: `YYYY-MM-DDTHH:00:00`)
- `DAY` - Daily partitions (format: `YYYY-MM-DD`)
- `WEEK` - Weekly partitions (format: `YYYY-MM-DD` with day of monday)
- `MONTH` - Monthly partitions (format: `YYYY-MM-01`)
- `SHORT_MONTH` - Short monthly partitions (format: `YYYY-MM`)
- `YEAR` - Yearly partitions (format: `YYYY-MM`)
- `SHORT_YEAR` - Short yearly partitions (format: `YYYY`)

### Partitioning Example

```sql
CREATE TABLE partitioned_data_source (
id BIGINT,
data STRING,
event_time TIMESTAMP(3)
) WITH (
'connector' = 'datagen',
'rows-per-second' = '50',
'number-of-rows' = '1000',
'fields.id.kind' = 'sequence',
'fields.id.start' = '1',
'fields.id.end' = '100000',
'fields.data.length' = '20',
'fields.event_time.max-past' = '7d'
);
```

```sql
CREATE TABLE partitioned_table (
    id BIGINT,
    data STRING,
    event_time TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'credentials-source' = 'options',
    'username' = 'admin',
    'token' = 'password',
    'path' = '//tmp/partitioned_table',
    'partition-key' = 'event_time',
    'partition-scale' = 'DAY',
    'partition-ttl-day-cnt' = '30',
    'schema' = '[
        {"name"="id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="data";"type"="string";"required"=%false};
        {"name"="event_time";"type"="string";"required"=%false}
    ]'
);
```

```sql
INSERT INTO partitioned_table
SELECT *
FROM partitioned_data_source;
```

Check result.

![](../assets/images/ytsaurus_partitioned_table_result_ui.png)

## Table Resharding

The connector supports automatic table resharding to optimize performance:

### Resharding Strategies

- **`NONE`** - Disable resharding
- **`FIXED`** - Resharding with a fixed number of tablets
- **`LAST_PARTITIONS`** - Resharding based on the average number of tablets in the last N partitions

### Resharding Example

```sql
'reshard.strategy' = 'FIXED',
'reshard.tablet-count' = '10',
'reshard.uniform' = 'true'
```

## Lookup Operations

The connector supports both synchronous and asynchronous lookup operations with caching capabilities.

### Lookup Methods

- **`LOOKUP`** - Standard lookup operation
- **`SELECT`** - SELECT-based lookup operation

### Cache Types

- **`NONE`** - No caching
- **`PARTIAL`** - Partial caching with configurable size and TTL
- **`FULL`** - Full table caching with periodic or timed reload

### Lookup Example

The lookup connector requires a yson formatter. Build the yson formatter according to the [docs](../flink-yson/README.md) and put it in `$FLINK_ROOT/lib`.

Prepare data to lookup operation.

```sql
CREATE TABLE users_datagen (
    id BIGINT,
    name STRING,
    age INT,
    created_at TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'rows-per-second' = '50',
    'number-of-rows' = '1000',
    'fields.id.kind' = 'sequence',
    'fields.id.start' = '1',
    'fields.id.end' = '1000'
);
```

```sql
CREATE TABLE lookup_table_sink (
    id BIGINT,
    name STRING,
    age INT,
    created_at TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path' = '//tmp/lookup_table',
    'credentials-source' = 'options',
    'username' = 'admin',
    'token' = 'password',
    'schema' = '[
        {"name"="id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="name";"type"="string";"required"=%false};
        {"name"="age";"type"="int64";"required"=%false};
        {"name"="created_at";"type"="string";"required"=%false}
    ]'
);
```

```sql
INSERT INTO lookup_table_sink
SELECT
    id,
    name,
    age,
    created_at
FROM users_datagen;
```

Join order data with users data

```sql
CREATE TABLE orders_datagen (
    order_id BIGINT,
    user_id BIGINT,
    total_price INT,
    created_at TIMESTAMP(3),
    proc_time AS PROCTIME()
) WITH (
    'connector' = 'datagen',
    'rows-per-second' = '1',
    'number-of-rows' = '100',
    'fields.user_id.min' = '1',
    'fields.user_id.max' = '1000',
    'fields.total_price.min' = '1',
    'fields.total_price.max' = '10000'
);
```

```sql
CREATE TABLE lookup_table (
    id BIGINT,
    name STRING,
    age INT,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'format' = 'yson',
    'proxy' = 'localhost:8081',
    'credentials-source' = 'options',
    'username' = 'admin',
    'token' = 'password',
    'path' = '//tmp/lookup_table',
    'lookup.async' = 'true',
    'lookup.cache' = 'PARTIAL',
    'lookup.partial-cache.max-rows' = '10000',
    'lookup.partial-cache.expire-after-access' = '1h',
    'lookup-method' = 'LOOKUP',
    'schema' = '[
        {"name"="id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="name";"type"="string";"required"=%false}
    ]'
);
```

```sql
SELECT 
    o.order_id,
    o.total_price,
    o.created_at,
    l.id as user_id,
    l.name,
    l.age 
FROM orders_datagen o
LEFT JOIN lookup_table FOR SYSTEM_TIME AS OF o.proc_time AS l 
ON o.user_id = l.id;
```

Check Apache Flink UI [localhost:8083](http://localhost:8083).

![](../assets/images/ytsaurus_lookup_join_job_ui.png)

The Flink SQL Client will display the result of lookups the data in real time.

![](../assets/images/ytsaurus_lookup_join_flink_sql_result.png)


## Examples

### Basic Sink Example

```sql
CREATE TABLE ytsaurus_sink (
    user_id BIGINT,
    username STRING,
    email STRING,
    created_at TIMESTAMP(3),
    PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path' = '//home/your-user/users_table',
    'credentials-source' = 'options',
    'username' = 'your-username',
    'token' = 'your-token',
    'schema' = '[
        {"name"="user_id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="username";"type"="string";"required"=%false};
        {"name"="email";"type"="string";"required"=%false};
        {"name"="created_at";"type"="string";"required"=%false}
    ]'
);
```

### Partitioned Table with Resharding

```sql
CREATE TABLE events_table (
    event_id BIGINT,
    user_id BIGINT,
    event_type STRING,
    event_data STRING,
    event_time TIMESTAMP(3),
    PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path' = '//home/your-user/events',
    'credentials-source' = 'options',
    'username' = 'your-username',
    'token' = 'your-token',
    'partition-key' = 'event_time',
    'partition-scale' = 'DAY',
    'partition-ttl-day-cnt' = '90',
    'reshard.strategy' = 'LAST_PARTITIONS',
    'reshard.tablet-count' = '20',
    'reshard.last-partitions-count' = '7',
    'reshard.uniform' = 'true',
    'optimize-for' = 'SCAN',
    'schema' = '[
        {"name"="event_id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="user_id";"type"="int64";"required"=%false};
        {"name"="event_type";"type"="string";"required"=%false};
        {"name"="event_data";"type"="string";"required"=%false};
        {"name"="event_time";"type"="string";"required"=%false}
    ]'
);
```

### Lookup Table with Full Cache

```sql
CREATE TABLE user_lookup (
    user_id BIGINT,
    username STRING,
    email STRING,
    PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path' = '//home/your-user/users',
    'credentials-source' = 'options',
    'username' = 'your-username',
    'token' = 'your-token',
    'lookup.cache' = 'FULL',
    'lookup.full-cache.reload-strategy' = 'PERIODIC',
    'lookup.full-cache.periodic-reload-interval' = '1h',
    'optimize-for' = 'LOOKUP',
    'schema' = '[
        {"name"="user_id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="username";"type"="string";"required"=%false};
        {"name"="email";"type"="string";"required"=%false}
    ]'
);
```

### Multi-cluster Configuration

```sql
CREATE TABLE multi_cluster_table (
    id BIGINT,
    data STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'ytsaurus',
    'proxy' = 'localhost:8081',
    'path-map' = 'cluster1://tmp/table1,cluster2://tmp/table2',
    'cluster-pick-strategy' = 'FirstAvailableClusterPickStrategy',
    'credentials-source' = 'options',
    'username' = 'your-username',
    'token' = 'your-token',
    'schema' = '[
        {"name"="id";"type"="int64";"required"=%false;"sort_order"="ascending"};
        {"name"="data";"type"="string";"required"=%false}
    ]'
);
```

## Queue Source

The `ytsaurus-queue` connector continuously reads an ordered dynamic table. It also supports an insert-only [queue sink](#queue-sink). Lookup, metadata columns, and multi-cluster modes are not supported.

By default, the connector uses direct mode without a registered YTsaurus consumer. Offsets are owned by Flink source state and restored from checkpoints. Set `consumer-path` to use a pre-created YTsaurus queue consumer instead. The consumer must already be registered for the queue; the connector does not create or register it and does not manage its `vital` setting.

The table schema comes from the Flink DDL. In the default `ROW` read mode queue rows are YSON maps, so this source supports only the insert-only `format = 'yson'` decoder; see [Read modes](#read-modes) for reading a payload out of a single column instead. There is no YSON table schema option. Install the [Flink YSON format](../flink-yson/README.md) alongside the connector.

The `env` credentials provider reads `YT_USERNAME` and `YT_TOKEN`. With `credentials-source = 'options'`, both `username` and `token` must be set in the table options.

For the DataStream API, construct the FLIP-27 source directly:

```java
YtQueueSource<String> source = YtQueueSource.<String>builder()
        .proxy("localhost:9013")
        .queuePath("//home/path/to/queue")
        .credentialsProvider(new EnvCredentialsProvider())
        .recordDeserializer((row, schema) -> row.toYTreeMap(schema, true).toString())
        .producedType(Types.STRING)
        .startupMode(YtQueueStartupMode.LATEST)
        .workerCount(4)
        .bufferCapacity(8)
        .useTls(true) // optional: HTTPS only
        .build();

env.fromSource(source, WatermarkStrategy.noWatermarks(), "ytsaurus-queue");
```

`EARLIEST` starts each partition at its first untrimmed row. `LATEST` starts at the tail when the partition is initialized, so it skips rows written before then. The same rules apply to newly discovered partitions. A checkpoint stores the next unread offset after the last emitted row. Flink replays any prefetched rows beyond that offset on recovery.

Queue data and metadata requests use the configured queue path. Each batch contains consecutive rows. The offset of a record is the batch start offset plus its position, and the next pull starts at the batch finish offset.

**Only append new partitions to the end of the queue.** Expanding a tablet range that ends before the last tablet inserts partitions in the middle and shifts subsequent partition indices. The source cannot detect this shift. It can apply a saved offset to the wrong partition, skipping or replaying rows.

The source checks for new partitions every `scan.partition-discovery.interval` (default `60 s`). If a newly created tablet has no cell yet, the source retries offset initialization on the next discovery. Stop the job before shrinking, reordering or recreating a queue. Check that the selected startup or restore offsets still refer to the intended rows before restarting.

A pull that encounters `TabletNotMounted` retries the same offset after one second while the worker remains free to read other partitions. This also applies when the queue has a backlog. The retry continues until the partition becomes available or the reader stops. If rows expire during the outage, `scan.trimmed-offset-policy` still applies.

`SPECIFIC` accepts one offset per partition. The list position is the partition index: `10;20;30` starts partitions 0, 1, and 2 at offsets 10, 20, and 30. Extra values are reserved for partitions discovered later. Checkpointed offsets remain authoritative after restore; configured offsets are used only for partitions that have not been initialized yet. Discovery fails if a partition has no corresponding configured offset.

Each source reader uses one shared YTsaurus client and pulls assigned partitions in background workers. The configured worker count is a maximum: a reader never starts more workers than it has assigned partitions. `fetch()` returns prefetched batches from a bounded `LinkedBlockingQueue`; its capacity is measured in batches, not rows. The capacity limits this internal queue, while each worker can additionally hold one in-flight or completed batch and Flink maintains its own handover buffer. Pausing a partition stops new pulls, but batches prefetched before the pause can still be emitted.

In consumer mode, a fresh source and newly discovered partitions start from the offsets stored in the consumer table. A partition with no stored offset starts at its first available row. The job looks up offsets using the queue cluster and path from the consumer registration, including when the configured queue path is a Cypress link. It needs read access to the consumer table for lookup and write access to commit offsets. `scan.startup.mode` and `scan.startup.specific-offsets` must not be configured with `consumer-path`.

Flink checkpoint state remains authoritative after restore, including when it differs from the current consumer offsets. Reads use the consumer API with the explicit offset from Flink state. The existing trimmed offset policy applies both to fresh and restored offsets: `FAIL` rejects a gap, while `SKIP` continues from the first available row. Consumer mode supports a queue and consumer on the same cluster.

Consumer offsets are advanced asynchronously after a Flink checkpoint completes. Each source reader uses one background thread to commit offsets in a YTsaurus tablet transaction. While it is running, only the latest completed checkpoint is retained for the next commit. Successful commits increment the reader's `commitsSucceeded` counter. Commit RPC failures are logged and increment the reader's `commitsFailed` counter without failing the source; failed attempts are not retried.

Shutdown discards waiting checkpoints and waits for the active commit up to Flink's `source.reader.close.timeout`. After a timeout, the worker is interrupted and transaction cleanup is best effort. A transaction whose start response arrives after the worker stops is left to expire on the server. A commit already sent to the server may still succeed. Shutdown does not guarantee a final commit.

Flink recovery still uses checkpoint state, but stale consumer offsets can delay trimming for vital consumers and cause replay on a fresh start without Flink state. If checkpointing is disabled or no checkpoint completes, the external consumer offsets do not advance. A consumer must be used exclusively by one Flink job; parallel subtasks of that job are supported.

```sql
CREATE TABLE queue_events (
    event_id STRING,
    payload STRING,
    created_at TIMESTAMP(3)
) WITH (
    'connector' = 'ytsaurus-queue',
    'proxy' = 'localhost:9013',
    'path' = '//tmp/events_queue',
    'credentials-source' = 'env',
    'format' = 'yson',
    'scan.startup.mode' = 'EARLIEST'
);
```

To read through a registered consumer, add its path and omit all startup options:

```sql
CREATE TABLE queue_events (
    event_id STRING,
    payload STRING,
    created_at TIMESTAMP(3)
) WITH (
    'connector' = 'ytsaurus-queue',
    'proxy' = 'localhost:9013',
    'path' = '//tmp/events_queue',
    'consumer-path' = '//tmp/events_consumer',
    'credentials-source' = 'env',
    'format' = 'yson'
);
```

For the DataStream API, set the consumer path without configuring a startup mode:

```java
YtQueueSource<String> source = YtQueueSource.<String>builder()
        .proxy("localhost:9013")
        .queuePath("//home/path/to/queue")
        .consumerPath("//home/path/to/consumer")
        .credentialsProvider(new EnvCredentialsProvider())
        .recordDeserializer((row, schema) -> row.toYTreeMap(schema, true).toString())
        .producedType(Types.STRING)
        .build();
```

### Read modes

`scan.read-mode` selects what a queue row means for the source.

`ROW`, the default, treats the whole row as a record: it is converted to a YSON map and passed to the `yson` decoder, so the Flink DDL describes the queue columns.

`COLUMN` treats the record as a payload stored in one column, which is common for queues that keep an already serialized message in `value` and, optionally, the name of the YTsaurus compression codec in `codec`. The Flink DDL then describes the payload rather than the queue row, and the payload bytes are passed to the configured format as is, so any insert-only format is accepted.

The payload column is `scan.value-column` and defaults to `value`. The codec column is `scan.codec-column` and has no default: without it the payload is read as is, which is what an uncompressed queue needs. Set it to decompress the payload with the codec named in that column. Supported codecs are `none` and `zstd_1`..`zstd_21`; any other codec fails the job with an explicit error by default.

Set `scan.ignore-decompression-errors` to `true` in `COLUMN` mode to skip rows with an unknown codec or a malformed compressed payload. It defaults to `false`. Skipped rows are not emitted downstream, but their offsets are advanced and included in subsequent checkpoints. The source reader's `numDecompressionErrors` counter counts unknown-codec and decompression failures; with this option enabled it counts the skipped rows. Queue schema/type errors are never ignored by this option, and payload format errors remain subject to the configured format's own error handling.

Both configured columns must exist in the queue schema and must be string-like, otherwise the job fails: a missing column is a configuration error rather than an uncompressed payload. A null codec value means that this particular row is not compressed, and a row whose payload column is null is skipped. The source reader's `numNullPayloads` counter tracks rows skipped because the payload is null or absent from the row; null results returned by the configured format are not included.

Column indices are resolved once from the first received rowset and remain fixed for the reader's lifetime; the queue schema is expected to remain unchanged.

```sql
CREATE TABLE queue_events (
    event_id STRING,
    payload STRING
) WITH (
    'connector' = 'ytsaurus-queue',
    'proxy' = 'localhost:9013',
    'path' = '//tmp/events_queue',
    'credentials-source' = 'env',
    'format' = 'yson',
    'scan.read-mode' = 'COLUMN',
    'scan.value-column' = 'value',
    'scan.codec-column' = 'codec'
);
```

For the DataStream API, wrap any Flink `DeserializationSchema` into `YtQueueColumnValueDeserializer`:

```java
YtQueueSource<String> source = YtQueueSource.<String>builder()
        .proxy("localhost:9013")
        .queuePath("//home/path/to/queue")
        .credentialsProvider(new EnvCredentialsProvider())
        // no codec column: the payload of the 'value' column is read as is
        .recordDeserializer(new YtQueueColumnValueDeserializer<>(new SimpleStringSchema()))
        // decompress the payload with the codec named in the 'codec' column
        .recordDeserializer(new YtQueueColumnValueDeserializer<>(new SimpleStringSchema(), "value", "codec"))
        .producedType(Types.STRING)
        .build();
```

To ignore decompression errors with the DataStream API, use `new YtQueueColumnValueDeserializer<>(format, "value", "codec", true)`; the existing constructors keep failing on decompression errors by default.

Metadata columns are not supported in either mode, so `$timestamp`, `$cumulative_data_weight`, partition index and offset are not available to the job.

### Queue Source Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `proxy` | String | - | Required YTsaurus RPC proxy address |
| `path` | String | - | Required queue path |
| `consumer-path` | String | - | Optional path to an existing consumer registered for this queue; enables consumer mode |
| `credentials-source` | String | - | Required credentials provider identifier |
| `format` | String | - | Required insert-only format; must be `yson` in `ROW` read mode |
| `username` | String | - | Username for the `options` credentials provider |
| `token` | String | - | Token for the `options` credentials provider |
| `use-tls` | Boolean | `false` | Connect to YTsaurus over HTTPS only |
| `scan.startup.mode` | Enum | `EARLIEST` | Startup mode: `EARLIEST`, `LATEST`, or `SPECIFIC` |
| `scan.startup.specific-offsets` | List&lt;Long&gt; | - | Semicolon-separated nonnegative offsets indexed by partition; required only for `SPECIFIC` |
| `scan.trimmed-offset-policy` | Enum | `FAIL` | Behavior when a requested offset has been trimmed: `FAIL` stops the source, `SKIP` continues from the first available offset |
| `scan.max-row-count` | Integer | `1000` | Maximum rows requested by one partition poll |
| `scan.max-data-weight` | Memory size | `16 mb` | Maximum data weight requested by one partition poll |
| `scan.poll-backoff` | Duration | `250 ms` | Delay after an empty poll |
| `scan.async.worker-count` | Integer | `1` | Maximum background pull workers per source reader; capped by assigned partitions |
| `scan.async.buffer-capacity` | Integer | `2` | Capacity of the internal prefetch queue, measured in batches |
| `scan.partition-discovery.interval` | Duration | `60 s` | Interval for discovering partitions appended to the end of the queue. Inserting partitions in the middle is unsupported. |
| `scan.read-mode` | Enum | `ROW` | `ROW` reads the whole queue row as a record, `COLUMN` reads a payload from one column |
| `scan.value-column` | String | `value` | Queue column with the payload; requires `scan.read-mode` = `COLUMN` |
| `scan.codec-column` | String | - | Queue column with the YTsaurus codec name; without it the payload is read as is; requires `scan.read-mode` = `COLUMN` |
| `scan.ignore-decompression-errors` | Boolean | `false` | Skip rows with unknown codecs or invalid compressed payloads; enabling requires `scan.read-mode` = `COLUMN`. Does not suppress queue schema/type errors or payload format errors |
| `scan.parallelism` | Integer | - | Optional Flink source parallelism |
| `yson.fail-on-missing-field` | Boolean | `false` | Fail when a declared field is absent in a queue row |
| `yson.ignore-parse-errors` | Boolean | `false` | Set invalid fields to null and skip rows that cannot be parsed |
| `yson.timestamp-format.standard` | String | `SQL` | Timestamp representation: `SQL` or `ISO-8601` |

## Queue Sink

The `ytsaurus-queue` sink appends records to an existing, mounted ordered dynamic table.
It checks the target schema when the task starts and does not create, mount, or alter the queue.
Only inserts are supported; updates, deletes, and primary key constraints are not supported.
Install the [Flink YSON format](../flink-yson/README.md) alongside the connector for `ROW` mode.

```sql
-- The YTsaurus queue must already have id:int64 and message:string columns.
CREATE TABLE queue_output (
    id BIGINT,
    message STRING
) WITH (
    'connector' = 'ytsaurus-queue',
    'proxy' = '<proxy>',
    'path' = '//tmp/events_queue',
    'credentials-source' = 'env',
    'format' = 'yson',
    'rows-in-modification-limit' = '1000',
    'rows-in-transaction-limit' = '99000',
    'flush-modification-period' = '1 s',
    'commit-transaction-period' = '1 s'
);

INSERT INTO queue_output VALUES (1, 'hello'), (2, 'world');
```

`ROW` is the default write mode. The Flink fields map to columns in the queue, and
`format = 'yson'` is required. Unknown columns and system columns in the Flink schema
are rejected. Use [`DISTRIBUTED BY`](#partitioning) to route rows to tablets instead of
declaring `$tablet_index` as a physical column.

The existing YSON encoder cannot preserve decimal values or fractional seconds in
`TIME`. The sink rejects these types, including nested fields, instead of writing
truncated values. This validation also applies to YSON payloads in `COLUMN` mode.

For `DECIMAL`, use `COLUMN` mode with a format such as JSON. For `TIME`, use `TIME(0)`
if whole seconds are sufficient, or represent the value as `STRING` with the required
precision.

`COLUMN` writes the configured format's serialized bytes into `sink.value-column`,
which defaults to `value`. This column must have the YTsaurus `string` type. The Flink
schema describes the message inside the column. For example, with a queue containing
a `payload:string` column and the Flink JSON format installed:

```sql
CREATE TABLE queue_messages (
    id BIGINT,
    message STRING
) WITH (
    'connector' = 'ytsaurus-queue',
    'proxy' = '<proxy>',
    'path' = '//tmp/messages_queue',
    'credentials-source' = 'env',
    'format' = 'json',
    'sink.write-mode' = 'COLUMN',
    'sink.value-column' = 'payload'
);

INSERT INTO queue_messages VALUES (1, 'hello');
```

Payloads are uncompressed. To read them back, configure the source with
`scan.read-mode = 'COLUMN'`, `scan.value-column = 'payload'`, and the same format.
Read and write mode options are independent.

For YSON payloads, the reader must accept the encoder's trailing semicolon.
On the `1.x` line this requires `flink-yson` 1.1.1 or newer. The `2.0.0` build
uses the same decoder as `1.1.0`.

### Partitioning

Use `DISTRIBUTED BY HASH(...)` or its shorthand `DISTRIBUTED BY (...)` to route rows by key.

```sql
CREATE TABLE orders_queue (
    tenant_id BIGINT,
    order_id STRING,
    status STRING
) DISTRIBUTED BY HASH(tenant_id, order_id)
WITH (
    'connector' = 'ytsaurus-queue',
    'proxy' = '<proxy>',
    'path' = '//tmp/orders_queue',
    'credentials-source' = 'env',
    'format' = 'yson'
);
```

Rows with equal keys go to tablet `(murmur2(key) & 0x7fffffff) % tablet_count`, where `key`
is the key values joined with `|`, for example `7|order-42`. Key columns must be integer,
`BOOLEAN`, or `CHAR`/`VARCHAR`. `INTO n BUCKETS` is not supported: the bucket count is the
queue tablet count.

Flink does not shuffle rows by `DISTRIBUTED BY`. To keep the order of a key, send its rows
to one sink subtask, for example with `keyBy`.

In the DataStream API, pass the partitioner in `YtQueueWriterOptions`:

```java
YtQueueWriterOptions options = new YtQueueWriterOptions(
        1000, 99000, Duration.ofSeconds(1), Duration.ofSeconds(10), Duration.ofMinutes(5),
        YtQueueHashPartitioner.of("tenant_id", "order_id"));
```

### Delivery and buffering

Rows are sent in modifications within tablet transactions using the
[dynamic table API](https://ytsaurus.tech/docs/en/user-guide/dynamic-tables/queues#writing-data).
The shared writer uses `rows-in-modification-limit` for the size of each modification
and `rows-in-transaction-limit` as the commit threshold. It checks these thresholds
before buffering the next row. A transaction can exceed its threshold because
modifications are sent as a whole. Modifications of a transaction are sent without
waiting for each other. With `preserve-write-order` enabled (the default), the sink
numbers them so that YTsaurus applies them in input order. With
`'preserve-write-order' = 'false'`, they are sent unnumbered and the RPC proxy applies
them in arrival order. The proxy uses the numbers only if its
`enable_modify_rows_request_reordering` option is enabled, which is the default.
Checkpoints and the end of bounded input flush
and commit all pending rows. Background modification flushing and
transaction commits use `flush-modification-period` and `commit-transaction-period`,
respectively. For low-volume streams, buffered rows must be flushed into the
transaction before a subsequent commit makes them visible. Enable Flink checkpointing for
**at-least-once** recovery. Rows committed after the last completed checkpoint can be
written again after a restart; the sink does not provide producer-session deduplication
or exactly-once delivery. With the default `retry-strategy = 'EXPONENTIAL'`, a failed
commit is retried up to five times with delays from 10 seconds to 2 minutes. Each retry
replays the uncommitted rows in a new transaction. If the previous commit succeeded but
its response was lost, this replay can produce duplicates. `NO_RETRY` disables these
commit retries. Errors before commit or after retries are exhausted fail the task
instead of discarding rows.

The writer retains buffered and uncommitted rows in memory. Both row limits must
be positive, and their sum must not exceed `100000`. These limits count rows, so
large messages still require appropriately sized memory.
Setting either period to `0 ms` disables its corresponding background task; setting
both to zero disables all periodic flushing and commits. Row-count, checkpoint,
and bounded input flushing remain active. Closing the sink stops its background
tasks without a final flush.

The sink exposes `sumCommittedRows`, `sumFailedRows`, and `lastCommitTimestamp`
gauges. Failed rows count failed commit attempts; a failed request before commit
does not increase this gauge.

### Queue Sink Options

`proxy`, `path`, `credentials-source`, and `format` are required, as for the source.
Credentials are resolved on the task at runtime.

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `sink.write-mode` | Enum | `ROW` | `ROW` writes columns using YSON; `COLUMN` stores a serialized message |
| `sink.value-column` | String | `value` | Payload column for `COLUMN` mode |
| `rows-in-modification-limit` | Integer | `1000` | Maximum rows per modification |
| `rows-in-transaction-limit` | Integer | `99000` | Commit threshold for rows sent to the current transaction |
| `flush-modification-period` | Duration | `1 s` | Period for sending buffered rows to the transaction; `0 ms` disables this background task |
| `commit-transaction-period` | Duration | `10 s` | Transaction commit period; `0 ms` disables periodic commits |
| `transaction-timeout` | Duration | `5 min` | Maximum wait for pending modifications before commit; at least `1 s`. Does not override RPC timeouts |
| `preserve-write-order` | Boolean | `true` | Number the modifications of a transaction so that YTsaurus applies them in input order; `false` sends them unnumbered |
| `retry-strategy` | Enum | `EXPONENTIAL` | Commit retry strategy: `EXPONENTIAL` or `NO_RETRY`; retries replay rows in a new transaction and may produce duplicates |
| `sink.parallelism` | Integer | - | Optional positive Flink sink parallelism |

## Contributing

Contributions are welcome! Please see the [CONTRIBUTING.md](../CONTRIBUTING.md) file for guidelines.

## License

This project is licensed under the Apache License 2.0. See the [LICENSE](../LICENSE) file for details.

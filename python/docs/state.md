# State and checkpoints

A stateful job keeps its state in checkpoints outside the operation, in S3 for example, and recovers from them. Every
option here is a [Flink option](flink-configuration.md) of the profile, the cluster environment or `flyt run -D`.

```yaml
jar_scan_folder: //sys/flink/libraries
flink_plugin_basenames: [flink-s3-fs-presto]
flink_config:
  flyt.cluster-mode: application
  flyt.taskmanager.disk.size: 50g
  state.backend.type: rocksdb
  execution.checkpointing.interval: 1min
  execution.checkpointing.incremental: "true"
  execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
  execution.checkpointing.dir: s3p://my-bucket/checkpoints
  execution.checkpointing.savepoint-dir: s3p://my-bucket/savepoints
  s3.endpoint: https://s3.example.com
  s3.path-style-access: "true"
  high-availability.type: zookeeper
  high-availability.zookeeper.quorum: zk.example.com:2181
  high-availability.storageDir: s3p://my-bucket/ha
```

Without `execution.checkpointing.dir` Flink keeps checkpoints in the JobManager's memory: they are limited to 5 MB per
state and are lost with the JobManager.

## File system plugins

Flink loads S3 and other file systems from `flink/plugins`, not from `flink/lib`. Upload the plugin's JAR of your Flink
version (`org.apache.flink:flink-s3-fs-presto` is Flink's choice for checkpoints, `flink-s3-fs-hadoop` for file sinks) to
`jar_scan_folder` and name it in `flink_plugin_basenames`; the latest version is taken, as for `runtime_jar_basenames`,
and every plugin gets a directory of its own.

Pass the keys as secrets, not as `s3.access-key` and `s3.secret-key`: Flink options are a part of the operation's spec
and are printed to the job's stderr. The jobs get every `FLYT_SECURE_<KEY>` as the environment variable `<KEY>`:

```bash
export FLYT_SECURE_AWS_ACCESS_KEY_ID=... FLYT_SECURE_AWS_SECRET_ACCESS_KEY=...
```

## Local state on disk

RocksDB keeps its working copy of the state in local files. With `pre_built_layer_paths` the sandbox is a tmpfs, where
they would count against the container's memory. `flyt.taskmanager.disk.size` puts the sandbox of every TaskManager, and of
the MiniCluster job, on the node's disk (YT's `disk_request`) and points `io.tmp.dirs` there:

| Key | Meaning |
|---|---|
| `flyt.taskmanager.disk.size` | limit of the whole sandbox: the state, the JARs, logs, and flyt's layers when they are unpacked there. YT fails a job that exceeds it |
| `flyt.taskmanager.disk.medium` | medium of the disk, the cluster's default one when absent |
| `flyt.taskmanager.disk.account` | YT account the disk is charged to |

With `state.backend.type: rocksdb` in the Flink configuration flyt leaves `taskmanager.memory.managed.fraction` at Flink's
default (0.4), since RocksDB takes managed memory; the task heap shrinks accordingly. A backend chosen in the pipeline's code
is unknown to flyt: set the fraction yourself.

## Recovery

| What is lost | What happens |
|---|---|
| a TaskManager | YT restarts it and Flink restores the job from the latest checkpoint |
| the JobManager (`application`) | YT restarts the cluster with a new incarnation. With `high-availability.type: zookeeper` the job continues from the latest checkpoint; without it, from `execution.state-recovery.path`, or from scratch |
| the MiniCluster job | YT runs the script anew, from `execution.state-recovery.path` or from scratch. High availability does not help there |
| the operation | a new operation starts from the savepoint or checkpoint it is given, see below |

flyt sets `high-availability.cluster-id` to the id of the operation unless you set it, so operations never share their
recovery data, and Flink derives the id of the job from it. Flink removes the recovery data of a finished job; an aborted
operation leaves its own in ZooKeeper and in `high-availability.storageDir`. With high availability Flink runs one job per
script: a script with several `execute()` calls or `INSERT` statements outside one statement set fails.

## Stop and start from a savepoint

Stop the job with a savepoint through Flink's REST API on port 27050 of the JobManager; the operation then completes:

```bash
curl -X POST -H 'Content-Type: application/json' -d '{"drain": false}' http://<jobmanager>:27050/jobs/<job id>/stop
curl http://<jobmanager>:27050/jobs/<job id>/savepoints/<request-id>
```

Read the result right away: the JobManager exits once the job has stopped. The next operation starts from the
savepoint, or from a retained checkpoint (`<checkpoint dir>/<job id>/chk-<n>`):

```bash
flyt run -D execution.state-recovery.path=s3p://my-bucket/savepoints/savepoint-1 pipeline.py
```

`execution.state-recovery.claim-mode` and `execution.state-recovery.ignore-unclaimed-state` apply in both modes. Aborting the
operation takes no savepoint.

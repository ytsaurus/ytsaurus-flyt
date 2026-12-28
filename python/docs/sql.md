# Flink SQL scripts

`flyt run script.sql` runs a Flink SQL script: flyt's runner ([`sql/runner.py`](../src/ytsaurus_flyt/sql/runner.py))
becomes the job, the script travels as a file of the operation, and there is no service wheel.
A file with another extension is a SQL script with `flyt run --sql <file>`.
Arguments after the script go to the runner: `--row-limit N` sets `flyt.sql.result-row-limit` for the run.
See [examples/simple_sql](../examples/simple_sql).
How another launcher runs a script without the CLI: [launcher-guide.md](launcher-guide.md#the-job).

## Statements

The script is split on `;` outside quotes and comments, and the statements run in order on one `TableEnvironment`.
Comments are dropped, hints (`/*+ ... */`) stay. An `EXECUTE STATEMENT SET BEGIN ... END` block
is one statement, the `;` inside it do not split it.

The runner looks at the first word of a statement only. Flink executes the statement as it is
(`TableEnvironment.execute_sql`) unless it is of a kind in the table below.
The table is not the list of supported statements: it holds the kinds the runner handles itself, because
`execute_sql` parses but does not execute them, or their result would be lost.

| Statement | Handling | Why the runner handles it |
|---|---|---|
| `SET 'k' = 'v'` | Sets the option for the statements after it, see [Options](#options). A bare `SET` does nothing | Flink's SQL client and SQL Gateway implement `SET` and `RESET`, `execute_sql` does not |
| `RESET 'k'`, `RESET` | The option, or every option the script has set, is the one of the job's Flink configuration again | |
| `SELECT`, `WITH`, `VALUES`, a query in parentheses | Up to `flyt.sql.result-row-limit` rows (default 1000) are fetched and reported as `row` [events](#progress), then the query is cancelled, see [Query results](#query-results) | The rows have to be fetched, and a streaming query never ends |
| `SHOW`, `DESCRIBE`, `DESC`, `EXPLAIN`, `CALL` | The result is reported as the one of a query, up to `flyt.sql.result-row-limit` rows | Their result is rows as well |

Every other statement goes to Flink: `CREATE`, `DROP`, `ALTER`, `USE`, `LOAD`, `ADD JAR`, `TRUNCATE`, `INSERT`,
`EXECUTE STATEMENT SET BEGIN ... END`, `CREATE TABLE ... AS SELECT` and so on. Statements that only Flink's SQL
client or SQL Gateway run, such as `SHOW JOBS`, `STOP JOB` and `REMOVE JAR`, fail.

A streaming query that neither ends nor returns that many rows is cancelled once it brings no row for
a while, see [Query results](#query-results).

### Query results

A streaming query returns changes: a row is inserted (`+I`), updated (`-U` with the old values, then `+U`) or
deleted (`-D`). `flyt.sql.result-mode` says what the runner prints, as the result modes of Flink's SQL client do:

| Value | Printed |
|---|---|
| `table`, the default | The rows left after the fetched changes are applied |
| `changelog` | Every fetched change, its kind in the first column `op` |

Any other value fails.

`flyt.sql.result-row-limit` counts fetched changes in both modes, so `table` shows the result as of the moment the
limit was reached. A result cut right after a `-U` leaves that change out, so the row is shown as it was and not
half-updated. A batch query returns inserts only.

A streaming query is cancelled once it brings no change for `flyt.sql.result-idle-timeout` (default `60 s`); before
its first change the limit is `flyt.sql.result-start-timeout` (default `5 min`). `0` waits forever. The result is
what the query brought so far, marked as cut: a query over an endless source that goes silent after some rows ends
this way. Only a running job is cancelled: while it starts the runner waits. A batch query ends by itself and is not
timed. The value is a Flink duration such as `30 s` or `5 min`; a number without a unit is milliseconds.

A job that fails for good fails the statement with its error. So does a job that the restart strategy restarts,
with the error that failed the job: without checkpoints Flink cannot go on with the result of a restarted query,
even one that has brought no change yet. With checkpoints the runner waits for the restarted job.

A value of these options that the runner cannot use fails the script before a query's job is submitted: at its
`SET`, or at the first query when it comes from a leading `SET` or from the job's Flink configuration.

`flyt run` prints the result of every query as a table once the operation ends, with a line break or a tab of
a value shown as `\n` or `\t`. The results of `SHOW`, `DESCRIBE`, `EXPLAIN` and `CALL` are printed the same way;
`flyt.sql.result-mode` and the result timeouts do not apply to them.

- A script that fails still prints the queries that ran before the failure, then the statement that failed, and
  `flyt run` exits with an error.
- The results are read from the job's stderr, which YT serves up to a minute after the operation ends. If they do
  not arrive in that time, `flyt run` says so and exits 0: read the job's stderr.
- With `-d` `flyt run` does not wait for the script and prints nothing.

## Jobs

Every statement that submits a job (`INSERT`, `CREATE TABLE ... AS SELECT`, a statement set) submits it at its
place in the script, as a job of its own. `INSERT`s that must share a job go into
`EXECUTE STATEMENT SET BEGIN ... END`.

- Batch mode: the runner waits for the job before the next statement, so that statement reads what the job wrote.
- Streaming mode: the runner does not wait and goes on to the next statement; after the last statement it waits
  for all the jobs. What may follow a running job depends on the cluster mode:
  - `minicluster`: one job runs at a time, so after a statement that submitted a job only `SET`, `RESET`, `SHOW`,
    `DESCRIBE`, `EXPLAIN` and `CALL` are accepted, and any other statement fails the script. Put the `INSERT`s into
    one statement set, or run the script with `--mode application`.
  - `application`: the jobs run at the same time on the task slots of the cluster. `parallelism.default` is every
    slot of a cluster you sized ([Resources](flink-configuration.md#resources)), so the first job takes them all
    and the next one waits for a slot: `SET` a `parallelism.default` that lets the jobs fit.

## Options

Where a `SET` works depends on when Flink reads the option:

| Option | `SET` and `RESET` |
|---|---|
| Read for every statement: `table.*`, `pipeline.name`, `parallelism.default` and the like | Anywhere; it applies to the statements after it |
| Fixed when the `TableEnvironment` is created: `execution.runtime-mode` | Only at the top of the script, before the first statement that is not `SET` or `RESET`; later it fails |
| Of the cluster: memory, CPU and the number of TaskManagers | No effect, and no error: the cluster is running by then. Pass them to `flyt run -D` |

Without a `SET` an option is the one of the job's Flink configuration (`flyt run -D`, `--flink-conf`, the profile,
the cluster environment). `execution.runtime-mode` is streaming by default.

## Progress

The runner reports its progress on the job's stderr, one `FLYT_SQL {json}` line per event:

| `event` | When | Fields |
|---|---|---|
| `script_started` | The script is split and its leading `SET`s are read | `statements` (count), `mode` (`batch` or `streaming`), `settings` (keys of the leading `SET`s) |
| `job_submitted` | A statement has submitted a job | `job_id` |
| `query_result` | A query's rows are fetched; `row_count` events `row` follow | `row_count`, `truncated`, `columns` |
| `row` | A row of the last `query_result` | `values`: strings in the order of `columns`, `null` for NULL |
| `statement_failed` | A statement failed | `index` (from 0, in the whole script), `kind` (`set`, `query`, `show`, `other`), `error` |
| `script_finished` | Every statement ran and every job ended | `queries`, `jobs` (counts) |
| `script_failed` | The script failed anywhere, a `statement_failed` may precede it | `error` |

`truncated` of `query_result` says the result may be incomplete: the row limit was reached or a timeout cancelled
the query.

The last event is `script_finished` or `script_failed`. Lines of the job's log come between the events: read the
lines that start with `FLYT_SQL`.

## Layers

The runner and `sqlparse` come with the `flyt` layer.

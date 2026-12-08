# simple_sql

Run a Flink SQL script on YTsaurus without writing Python. From the repo `python/` directory, with a profile
selected (see [simple_wordcount](../simple_wordcount)):

```bash
flyt build-layer base flyt
flyt run examples/simple_sql/wordcount.sql
flyt run --mode application examples/simple_sql/wordcount.sql
```

The script is bounded and ends by itself. How the statements are handled: [docs/sql.md](../../docs/sql.md).

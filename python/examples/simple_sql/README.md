# simple_sql

Run a Flink SQL script on YTsaurus without writing Python:

```bash
flyt build-layer base flyt
flyt run examples/simple_sql/wordcount.sql
flyt run --mode application examples/simple_sql/wordcount.sql
```

It needs a profile with the layer directories, such as the one of [simple_wordcount](../simple_wordcount).

See "Flink SQL scripts" in the top-level README for statement handling.

# Examples

See [../README.md](../README.md) for install and `flyt` commands.

Example profiles build flyt's own base layer, which the jobs unpack in the sandbox, so they work locally and on Kind without extra setup. Clusters with their own runtime layers use `pre_built_layer_paths` (see [../README.md](../README.md#layers)).

| Path | Notes |
|------|-------|
| [simple_wordcount/](simple_wordcount/) | Datagen and print; [profile.yaml](simple_wordcount/profile.yaml) |
| [simple_java_udf/](simple_java_udf/) | PyFlink + Java `ScalarFunction` JAR (Gradle); [profile.yaml](simple_java_udf/profile.yaml) |
| [simple_sql/](simple_sql/) | Flink SQL script run with `flyt run script.sql`, no Python |
| [kind/](kind/) | Kind cluster setup; [kind/README.md](kind/README.md) |

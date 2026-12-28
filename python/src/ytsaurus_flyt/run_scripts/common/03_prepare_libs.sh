echo "JARs in sandbox:" 1>&2
ls *.jar 2>/dev/null 1>&2 || echo "No *.jar found in $(pwd)" 1>&2

# A Flink plugin is a directory of its own under plugins/, loaded by its own class loader.
for jar in ${{FLYT_FLINK_PLUGINS:-}}; do
    mkdir -p "$FLINK_PLUGINS_DIR/${{jar%.jar}}"
    mv "$jar" "$FLINK_PLUGINS_DIR/${{jar%.jar}}"/
    echo "Flink plugin: $jar" 1>&2
done

for jar in *.jar; do
    if [ "$jar" != "*.jar" ]; then
        mv "$jar" "$FLINK_LIB_DIR"
    fi
done

echo "JARs in FLINK_LIB_DIR:" 1>&2
ls "$FLINK_LIB_DIR"/*.jar 2>/dev/null | head -20 1>&2

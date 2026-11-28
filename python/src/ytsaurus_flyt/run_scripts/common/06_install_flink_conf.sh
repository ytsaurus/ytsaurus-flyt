# Flink configuration written by ytsaurus_flyt.job, identical for every YT job of the operation. It replaces
# the distribution's config.yaml; only per-container addresses stay on the command line (application mode).
mkdir -p "$FLINK_CONF_DIR"
# Flink >= 1.19 falls back to the legacy flink-conf.yaml when it exists, which would hide config.yaml.
rm -f "$FLINK_CONF_DIR/flink-conf.yaml"
cp "$ROOT_DIR/{flink_conf_filename}" "$FLINK_CONF_DIR/config.yaml"
echo "Flink configuration ($FLINK_CONF_DIR/config.yaml):" 1>&2
cat "$FLINK_CONF_DIR/config.yaml" 1>&2

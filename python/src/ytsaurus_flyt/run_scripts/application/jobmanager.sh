echo "START FLINK JOBMANAGER (application mode)" 1>&2

JM_HOST="$CLUSTER_IP"
REST_HOST="${{SLOT_IP:-$CLUSTER_IP}}"
announce_web_ui "$REST_HOST"

# The job is a script, or `-m <module>`. flyt's runner starts it and leaves this file when the script ends
# with an error: PythonDriver does not pass the script's exit code on.
set -- {job_args}
export FLYT_SCRIPT_FAILED_FILE="$ROOT_DIR/.flyt_script_failed"

# TaskManagers discover this JobManager through the YT API (list_jobs -> job addresses ->
# /jobmanager/config), so jobmanager.rpc.address must be the address they can reach.
# Per-container values first (the rest is in config.yaml): addresses, and the YT job id that
# TaskManagers check in /jobmanager/config when they probe a shared node address. Then the
# driver's own arguments (PythonDriver parses -pym and the rest; the Python executables come from config.yaml).
"$FLINK_HOME/bin/standalone-job.sh" start-foreground \
    "-Djobmanager.rpc.address=$JM_HOST" "-Drest.address=$REST_HOST" \
    "-Dflyt.yt.job-id=$YT_JOB_ID" \
    --job-classname org.apache.flink.client.python.PythonDriver \
    -pym ytsaurus_flyt.run_scripts.user_script "$@" 1>&2 \
    && EXIT_CODE=0 || EXIT_CODE=$?
echo "FLINK JOBMANAGER FINISHED (exit code: $EXIT_CODE)" 1>&2

if [ -f "$FLYT_SCRIPT_FAILED_FILE" ]; then
    # Another run would fail the same way: the operation does not tolerate this exit code (job_fails_tolerance).
    exit {script_failed_exit_code}
fi
if [ "$EXIT_CODE" -ne 0 ]; then
    # A failed gang job: YT restarts the whole cluster with a new incarnation.
    exit "$EXIT_CODE"
fi
# The driver finished (bounded sources, or a cancel or stop through the REST API). Completing the operation ends
# the TaskManagers at once; if YT refuses, they exit 0 on their own once they see this job completed.
# Never fail here: a failed JobManager job would re-run the finished pipeline through a gang restart.
"${{FLYT_HELPER[@]}}" complete-operation --operation-id "$YT_OPERATION_ID" 1>&2 \
    || echo "complete_operation failed; the TaskManagers finish when they see this job completed" 1>&2
exit 0

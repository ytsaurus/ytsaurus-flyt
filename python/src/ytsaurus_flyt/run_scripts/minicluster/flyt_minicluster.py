"""Runs a PyFlink script whose local MiniCluster gets flyt's ``config.yaml``.

PyFlink's local execution environment ignores ``$FLINK_CONF_DIR/config.yaml``, so this installs a
context environment with that configuration before the script runs, the way ``flink run`` and the
application-mode ``PythonDriver`` do. Options the script sets in code still win, as in application mode.

Usage: ``python flyt_minicluster.py <conf_dir> <script.py> [args...]``, or ``-m <module>`` for the script.
"""

import sys

from ytsaurus_flyt.run_scripts import user_script


def install_context_environment(conf_dir):
    from pyflink.java_gateway import get_gateway

    jvm = get_gateway().jvm
    conf = jvm.org.apache.flink.configuration.GlobalConfiguration.loadConfiguration(conf_dir)
    # The MiniCluster does not initialize the file systems: without this Flink ignores plugins/ and s3.* options.
    plugins = jvm.org.apache.flink.core.plugin.PluginUtils.createPluginManagerFromRootFolder(conf)
    jvm.org.apache.flink.core.fs.FileSystem.initialize(conf, plugins)
    # A local (MiniCluster) executor that waits for the job: a detached one would end with the script.
    conf.setString("execution.target", "local")
    conf.setString("execution.attached", "true")
    jvm.org.apache.flink.client.program.StreamContextEnvironment.setAsContext(
        jvm.org.apache.flink.core.execution.DefaultExecutorServiceLoader(),
        conf,
        jvm.java.lang.Thread.currentThread().getContextClassLoader(),
        False,  # enforceSingleJobExecution: a script may run several jobs
        False,  # suppressSysout
    )


def main(argv):
    if len(argv) < 2 or (argv[1] == "-m" and len(argv) < 3):
        raise SystemExit("usage: flyt_minicluster <conf_dir> <script.py | -m module> [args...]")
    install_context_environment(argv[0])
    user_script.main(argv[1:])


if __name__ == "__main__":
    main(sys.argv[1:])

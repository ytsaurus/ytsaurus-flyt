"""CLI entry point for ytsaurus-flyt."""

from __future__ import annotations

import contextlib
import dataclasses
import logging
import os
import shlex
import shutil
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import click
import yaml
from yt.wrapper.errors import YtOperationFailedError

from ytsaurus_flyt.cli_helpers import (
    find_pyproject_for_job,
    job_command_relative_to_project,
    resolve_proxy,
    resolve_proxy_pool,
)
from ytsaurus_flyt.config import SQUASHFS_LAYER_NAMES, ClusterMode, FlytConfig
from ytsaurus_flyt.flink_conf import FLYT_TM_REPLICAS_KEY, FlinkConfigError
from ytsaurus_flyt.jobshell_resolve import flyt_profile_marker, resolve_default_jobshell_argv
from ytsaurus_flyt.launcher import launch_vanilla_job
from ytsaurus_flyt.layer_builder import (
    LayerNotFoundError,
    ensure_base_layer,
    ensure_flyt_layer,
    ensure_unsquashfs_tool_remote,
    ensure_user_deps_layer,
    flyt_is_under_development,
)
from ytsaurus_flyt.profiles import (
    DEFAULT_ENVIRONMENT_PATH,
    apply_environment,
    environment_document,
    environment_path,
    list_profile_names,
    load_environment,
    load_profile_dict,
    profile_dict_to_flyt_config,
    profile_yaml_path,
    read_active_profile_name,
    resolve_connection_from_profile,
    resolve_effective_profile_name,
    save_profile_dict,
    write_active_profile_name,
)
from ytsaurus_flyt.sql_job import (
    SQL_JOB_COMMAND,
    SQL_JOB_SERVICE_NAME,
    format_results,
    read_sql_events,
    script_error,
    upload_sql_script,
)
from ytsaurus_flyt.sql_runner import build_arg_parser as sql_arg_parser
from ytsaurus_flyt.validate_config import validate_flyt_config
from ytsaurus_flyt.yt_client import env_yt_token, make_yt_client


@click.group()
@click.option(
    "--profile",
    "global_profile",
    envvar="FLYT_PROFILE",
    default=None,
    help="Named profile (or set FLYT_PROFILE). Overrides active profile.",
)
@click.pass_context
def cli(ctx: click.Context, global_profile: Optional[str]) -> None:
    """flyt: PyFlink jobs on YTsaurus Vanilla operations."""
    ctx.ensure_object(dict)
    ctx.obj["profile"] = global_profile


def _setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )


def _load_profile_dict(ctx: Optional[click.Context]) -> Dict[str, Any]:
    """Raw profile dict of the active or selected profile."""
    gp = ctx.obj.get("profile") if ctx else None
    name = resolve_effective_profile_name(gp)
    if not name:
        raise click.ClickException(
            "No profile selected. Run: flyt profile add <name> --proxy URL && flyt profile select <name>"
        )
    try:
        return load_profile_dict(name)
    except FileNotFoundError as e:
        raise click.ClickException(str(e)) from e


def _load_flyt_config_from_profile(
    ctx: Optional[click.Context], cli_proxy: Optional[str] = None
) -> Tuple[FlytConfig, Dict[str, Any]]:
    """Load FlytConfig and raw profile dict from the active or selected profile. The config is the profile over
    the cluster's environment, read through the profile's proxy (``cli_proxy`` when given)."""
    profile_data = _load_profile_dict(ctx)
    # The pool is not needed to read the environment; without a proxy there is nothing to read it from.
    proxy = resolve_proxy(resolve_connection_from_profile(profile_data)[0], cli_proxy)
    try:
        environment = load_environment(make_yt_client(proxy), profile_data.get("environment_path")) if proxy else {}
        cfg = profile_dict_to_flyt_config(apply_environment(environment, profile_data))
    except ValueError as e:
        raise click.ClickException(str(e)) from e
    if environment:
        logging.getLogger(__name__).info(
            "Cluster environment %s: %s",
            environment_path(profile_data),
            ", ".join(sorted(environment)),
        )
    return cfg, profile_data


def _echo_profile_line(ctx: Optional[click.Context]) -> None:
    """Print the effective profile name (CLI --profile, FLYT_PROFILE, or active file)."""
    gp = ctx.obj.get("profile") if ctx else None
    name = resolve_effective_profile_name(gp)
    if name:
        click.echo(f"Profile: {name!r}")
    else:
        click.echo("Profile: (none)")


def _resolve_connection(
    profile_data: Dict[str, Any],
    cli_proxy: Optional[str],
    cli_pool: Optional[str],
) -> Tuple[str, str]:
    pr, pl = resolve_connection_from_profile(profile_data)
    try:
        return resolve_proxy_pool(pr, pl, cli_proxy, cli_pool)
    except ValueError as e:
        raise click.ClickException(str(e)) from e


STARTER_ENVIRONMENT: Dict[str, Any] = {
    "flink_version": "1.20.1",
    "runtime_python_version": "3.10",
    "squashfs_layer_dirs": {"base": "//sys/flink/layers/base", "flyt": "//sys/flink/layers/flyt"},
}


@cli.group("profile")
def profile_cli() -> None:
    """Manage named flyt profiles (proxy, pool, runtime defaults)."""


@profile_cli.command("add")
@click.argument("name")
@click.option("--proxy", required=True, help="YT HTTP proxy URL.")
@click.option("--pool", default="default", show_default=True)
def profile_add(
    name: str,
    proxy: str,
    pool: str,
) -> None:
    """Create a profile of the proxy and the pool. If it is the first profile, it becomes active.

    Versions and layer directories come from the cluster environment (flyt environment publish) or are added
    to the profile by hand.
    """
    if profile_yaml_path(name).exists():
        raise click.ClickException(f"Profile already exists: {name!r}")
    save_profile_dict(name, {"proxy": proxy, "pool": pool})
    names = list_profile_names()
    if len(names) == 1 or not read_active_profile_name():
        write_active_profile_name(name)
        click.echo(f"Active profile set to {name!r}.")
    click.echo(f"Wrote profile {name!r} to {profile_yaml_path(name)}")


@profile_cli.command("import")
@click.argument("file", type=click.Path(exists=True, dir_okay=False, path_type=Path))
@click.option("--as", "name", required=True, help="Profile name to create.")
@click.option("--proxy", default=None, help="Override YT HTTP proxy URL.")
@click.option("--pool", default=None, help="Override pool.")
def profile_import(
    file: Path,
    name: str,
    proxy: Optional[str],
    pool: Optional[str],
) -> None:
    """Import a YAML file as a named profile. If it is the first profile, it becomes active."""
    if profile_yaml_path(name).exists():
        raise click.ClickException(f"Profile already exists: {name!r}")
    with open(file, encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    if not isinstance(raw, dict):
        raise click.ClickException("Profile file must contain a YAML mapping (object).")
    data: Dict[str, Any] = dict(raw)
    if proxy is not None:
        data["proxy"] = proxy.strip()
    if pool is not None:
        data["pool"] = pool.strip()
    save_profile_dict(name, data)
    out_path = profile_yaml_path(name)
    names = list_profile_names()
    if len(names) == 1 or not read_active_profile_name():
        write_active_profile_name(name)
        click.echo(f"Active profile set to {name!r}.")
    click.echo(f"Imported profile {name!r} to {out_path}")


@profile_cli.command("select")
@click.argument("name")
def profile_select(name: str) -> None:
    """Set the active profile."""
    if not profile_yaml_path(name).is_file():
        raise click.ClickException(f"Unknown profile: {name!r}")
    write_active_profile_name(name)
    click.echo(f"Active profile: {name!r}")


@profile_cli.command("update")
@click.argument("name")
@click.argument("file", type=click.Path(exists=True, dir_okay=False, path_type=Path))
def profile_update(name: str, file: Path) -> None:
    """Replace an existing profile's body with the YAML at FILE."""
    if not profile_yaml_path(name).is_file():
        raise click.ClickException(f"Unknown profile: {name!r}. Use `flyt profile add` or `flyt profile import`.")
    with open(file, encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    if not isinstance(raw, dict):
        raise click.ClickException("Profile file must contain a YAML mapping (object).")
    save_profile_dict(name, dict(raw))
    click.echo(f"Updated profile {name!r} from {file} at {profile_yaml_path(name)}")


@profile_cli.command("remove")
@click.argument("name")
def profile_remove(name: str) -> None:
    """Delete a local profile file (does not delete Cypress data)."""
    p = profile_yaml_path(name)
    if not p.is_file():
        raise click.ClickException(f"Unknown profile: {name!r}")
    p.unlink()
    if read_active_profile_name() == name:
        write_active_profile_name(None)
        click.echo("Cleared active profile (no profile selected).")
    click.echo(f"Removed {name!r}")


@profile_cli.command("list")
def profile_list() -> None:
    """List profile names and mark the active one."""
    active = read_active_profile_name()
    names = list_profile_names()
    if not names:
        click.echo("No profiles. Use: flyt profile add <name> --proxy URL")
        return
    for n in names:
        mark = " *" if n == active else ""
        p = profile_yaml_path(n)
        click.echo(f"  {n}{mark} ({p})")


@profile_cli.command("show")
@click.argument("name", required=False)
def profile_show(name: Optional[str]) -> None:
    """Print a profile YAML (active profile if NAME omitted)."""
    n = name or read_active_profile_name()
    if not n:
        raise click.ClickException("No profile name and no active profile.")
    data = load_profile_dict(n)
    click.echo(yaml.safe_dump(data, default_flow_style=False, allow_unicode=True))


@cli.group("environment")
def environment_cli() -> None:
    """The cluster's environment: profile fields every run on the cluster shares."""


@environment_cli.command("publish")
@click.pass_context
@click.argument("file", required=False, type=click.Path(exists=True, dir_okay=False, path_type=Path))
@click.option(
    "--path",
    "path",
    default=None,
    help=f"Cypress path of the document (default: environment_path of the profile, or {DEFAULT_ENVIRONMENT_PATH}).",
)
def environment_publish(ctx: click.Context, file: Optional[Path], path: Optional[str]) -> None:
    """Write the YAML at FILE as the environment of the active profile's cluster.

    FILE holds profile fields (layers, versions, extra_environment, JARs, Flink options, ...); profiles of the
    cluster then need only what differs. It may also set flyt_version: the flyt layer for launchers that have
    no flyt of their own. Without FILE a cluster that has no environment gets a starter one: versions and
    layer directories.
    """
    _setup_logging()
    _echo_profile_line(ctx)
    profile_data = _load_profile_dict(ctx)
    raw: Any = STARTER_ENVIRONMENT
    if file:
        with open(file, encoding="utf-8") as f:
            raw = yaml.safe_load(f)
    if not isinstance(raw, dict):
        raise click.ClickException("Environment file must contain a YAML mapping (object).")
    try:
        document = environment_document(raw)
    except ValueError as e:
        raise click.ClickException(str(e)) from e
    proxy, _ = _resolve_connection(profile_data, None, None)
    yt_client = make_yt_client(proxy)
    path = (path or "").strip() or environment_path(profile_data)
    # one request either way: a run never reads a half-written document
    if yt_client.exists(path):
        if not file:
            raise click.ClickException(f"Cluster environment {path} exists; pass a file to replace it.")
        yt_client.set(path, document)
    else:
        yt_client.create("document", path, recursive=True, attributes={"value": document})
    click.echo(f"Cluster environment: {path}")


@cli.command("build-layer")
@click.pass_context
@click.argument("names", nargs=-1, required=True, type=click.Choice([*SQUASHFS_LAYER_NAMES, "user_deps"]))
@click.option("--force", is_flag=True, help="Rebuild a layer that is already on Cypress.")
def build_layer(ctx: click.Context, names: Tuple[str, ...], force: bool) -> None:
    """Build SquashFS layers of the active profile and upload them to Cypress.

    base: CPython, a JRE and PyFlink (flink_version, runtime_python_version), plus the unsquashfs helper
    that unpacks layers in the sandbox.

    flyt: the package of this flyt, named by its version. A flyt under development (a dev version or an
    editable install) rebuilds it here and on every run.

    user_deps: the packages of user_deps.runtime_python_packages, uploaded to user_deps.layer_path; rebuilt
    when the packages or the base layer of the profile have changed.
    """
    _setup_logging()
    _echo_profile_line(ctx)
    cfg, profile_data = _load_flyt_config_from_profile(ctx)
    proxy, _ = _resolve_connection(profile_data, None, None)
    yt_client = make_yt_client(proxy)
    try:
        if "base" in names:
            click.echo(f"base layer: {ensure_base_layer(yt_client, cfg, force_rebuild=force)}")
            click.echo(f"unsquashfs helper: {ensure_unsquashfs_tool_remote(yt_client, cfg)}")
        if "flyt" in names:
            if not cfg.squashfs_layer_dirs.get("flyt"):
                raise click.ClickException("squashfs_layer_dirs.flyt is not set in the profile.")
            rebuild = force or flyt_is_under_development()
            click.echo(f"flyt layer: {ensure_flyt_layer(yt_client, cfg, force_rebuild=rebuild)}")
        if "user_deps" in names:
            if not cfg.user_deps:
                raise click.ClickException("user_deps is not set in the profile.")
            click.echo(f"user_deps layer: {ensure_user_deps_layer(yt_client, cfg, force_rebuild=force)}")
    except ValueError as e:
        raise click.ClickException(str(e)) from e


@cli.command("validate")
@click.pass_context
@click.option("--proxy", default=None)
@click.option("--pool", default=None)
def validate(
    ctx: click.Context,
    proxy: Optional[str],
    pool: Optional[str],
) -> None:
    """Check the profile, the layers on the cluster and the local tools."""
    _setup_logging()
    _echo_profile_line(ctx)
    try:
        cfg, profile_data = _load_flyt_config_from_profile(ctx, proxy)
    except click.ClickException:
        raise
    except Exception as e:  # noqa: BLE001 - an unreachable cluster is a validation result
        click.echo(f"  [!!] cluster environment: {e}")
        ctx.exit(1)
    try:
        px, _ = _resolve_connection(profile_data, proxy, pool)
    except click.ClickException:
        px = None
    yt_client = None
    if px:
        yt_client = make_yt_client(px)
    rows = validate_flyt_config(cfg, proxy=px or None, yt_client=yt_client)
    ok_all = True
    for name, ok, msg in rows:
        ok_all = ok_all and ok is not False
        mark = "WARN" if ok is None else ("OK" if ok else "!!")
        click.echo(f"  [{mark}] {name}: {msg}")
    ctx.exit(0 if ok_all else 1)


def _parse_flink_options(options: Tuple[str, ...]) -> Dict[str, str]:
    parsed: Dict[str, str] = {}
    for option in options:
        key, sep, value = option.partition("=")
        if not sep or not key.strip():
            raise click.BadParameter(f"expected KEY=VALUE, got {option!r}", param_hint="-D")
        parsed[key.strip()] = value.strip()
    return parsed


@cli.command(
    "run",
    context_settings={"allow_interspersed_args": False},
)
@click.pass_context
@click.argument("job_argv", nargs=-1, required=True)
@click.option(
    "--proxy",
    default=None,
    help="YT HTTP proxy (overrides env / profile).",
)
@click.option("--pool", default=None, help="YT pool (overrides env / profile).")
@click.option(
    "--mode",
    "cluster_mode",
    type=click.Choice([mode.value for mode in ClusterMode], case_sensitive=False),
    default=None,
    help="minicluster: one YT job, in-JVM MiniCluster. application: JobManager + TaskManager tasks "
    "(default: cluster_mode from profile, or minicluster).",
)
@click.option(
    "--taskmanagers",
    type=click.IntRange(min=1),
    default=None,
    help=f"TaskManager YT jobs for --mode application: shorthand for -D {FLYT_TM_REPLICAS_KEY}=N.",
)
@click.option(
    "--flink-conf",
    "base_flink_conf_path",
    default=None,
    help="Flink config.yaml (local file or Cypress //path) for this run, in both modes; replaces the profile's "
    "base_flink_conf_path and flink_config_override, flyt defaults still apply underneath.",
)
@click.option(
    "-D",
    "flink_options",
    multiple=True,
    metavar="KEY=VALUE",
    help="Flink option for this run, in both modes, repeatable; applied over every other layer "
    "(flyt defaults, the Flink config file, flink_config_override).",
)
@click.option("--wheel", "wheel_path", default=None)
@click.option("--source-dir", "source_dir", default=None)
@click.option("--cache-wheel", is_flag=True)
@click.option("--sql", "sql", is_flag=True, help="The job's file is a Flink SQL script (implied by *.sql).")
@click.option(
    "-d",
    "--detach",
    is_flag=True,
    help="Submit the operation, wait until it materializes, print the tracking link and exit. "
    "Pass --cache-wheel to reuse a persistent Cypress wheel across runs; otherwise a temporary "
    "wheel is used (safe: YT snapshot-locks file_paths once the operation materializes).",
)
@click.option(
    "--headless",
    is_flag=True,
    default=False,
    help="Do not open Flink Web UI in the browser when it becomes reachable.",
)
def run(
    ctx: click.Context,
    job_argv: Tuple[str, ...],
    proxy: Optional[str],
    pool: Optional[str],
    cluster_mode: Optional[str],
    taskmanagers: Optional[int],
    base_flink_conf_path: Optional[str],
    flink_options: Tuple[str, ...],
    wheel_path: Optional[str],
    source_dir: Optional[str],
    cache_wheel: bool,
    sql: bool,
    detach: bool,
    headless: bool,
) -> None:
    """Launch a PyFlink job, or a Flink SQL script (*.sql). Uses the active profile and auto wheel build."""
    _setup_logging()
    _echo_profile_line(ctx)
    job_command = shlex.join(list(job_argv))
    cfg, profile_data = _load_flyt_config_from_profile(ctx, proxy)
    cluster_overrides: Dict[str, Any] = {"cluster_mode": cluster_mode} if cluster_mode is not None else {}
    if base_flink_conf_path is not None:
        # The file replaces the profile's whole Flink configuration for this run.
        cluster_overrides["base_flink_conf_path"] = base_flink_conf_path
        cluster_overrides["flink_config_override"] = {}
    run_options = _parse_flink_options(flink_options)
    if taskmanagers is not None:
        if FLYT_TM_REPLICAS_KEY in run_options:
            raise click.UsageError(f"--taskmanagers and -D {FLYT_TM_REPLICAS_KEY} set the same option; pass one")
        run_options[FLYT_TM_REPLICAS_KEY] = str(taskmanagers)
    if run_options:
        base = cluster_overrides.get("flink_config_override", cfg.flink_config_override)
        cluster_overrides["flink_config_override"] = {**base, **run_options}
    if cluster_overrides:
        try:
            cfg = dataclasses.replace(cfg, **cluster_overrides)
        except ValueError as e:
            raise click.ClickException(str(e)) from e
    is_sql = sql or job_argv[0].lower().endswith(".sql")
    if is_sql:
        if wheel_path or source_dir or cache_wheel:
            raise click.UsageError("--wheel, --source-dir and --cache-wheel do not apply to a SQL script")
        # the arguments after the script are the runner's: a wrong one fails here, not in the job
        sql_arg_parser().parse_args(list(job_argv))
    if cache_wheel and not cfg.wheel_cache_prefix:
        raise click.ClickException("--cache-wheel needs wheel_cache_prefix in the profile.")
    proxy_f, pool_f = _resolve_connection(profile_data, proxy, pool)
    yt_client = make_yt_client(proxy_f)

    with contextlib.ExitStack() as stack:
        project_root: Optional[str] = None
        if is_sql:
            # flyt's SQL runner becomes the job and the script a file of the operation; the arguments after
            # the script are the runner's own.
            script_path = stack.enter_context(upload_sql_script(yt_client, job_argv[0]))
            cfg = dataclasses.replace(
                cfg,
                extra_file_paths=[*cfg.extra_file_paths, script_path],
                service_name=cfg.service_name or SQL_JOB_SERVICE_NAME,
            )
            job_command = shlex.join([*SQL_JOB_COMMAND, *job_argv[1:]])
        elif not wheel_path and not source_dir:
            # launch_vanilla_job builds the wheel from it, after its checks of the configuration and the layers
            source_dir = find_pyproject_for_job(job_command)
            if not source_dir:
                raise click.ClickException(
                    "Pass --wheel or --source-dir, or add pyproject.toml next to the job script."
                )
        if source_dir:
            project_root = str(Path(source_dir).expanduser().resolve())

        if project_root:
            job_command = job_command_relative_to_project(job_command, project_root)

        from ytsaurus_flyt.ui_tracker import FlinkUIWatcher  # noqa: PLC0415

        gp = ctx.obj.get("profile")
        # Watcher is pointless in detach mode: the process exits right after
        # launch_vanilla_job returns (sync=False), killing the daemon thread
        # before it has a chance to find the job.
        watcher: contextlib.AbstractContextManager = (
            FlinkUIWatcher(proxy=proxy_f, open_in_browser=not headless) if not detach else contextlib.nullcontext()
        )
        failure: Optional[YtOperationFailedError] = None
        with watcher:
            try:
                operation = launch_vanilla_job(
                    config=cfg,
                    yt_client=yt_client,
                    job_command=job_command,
                    pool=pool_f,
                    wheel_path=wheel_path,
                    source_dir=source_dir,
                    cache_wheel=cache_wheel,
                    sync=not detach,
                    profile_name=resolve_effective_profile_name(gp),
                )
            except (FlinkConfigError, LayerNotFoundError) as e:
                raise click.ClickException(str(e)) from e
            except YtOperationFailedError as e:
                if not is_sql:
                    raise
                failure = e
        if is_sql and not detach:
            # a failed script has reported the queries before the failure and the failure itself
            events = read_sql_events(yt_client, failure.attributes["id"] if failure else operation.id)
            if events is None and failure is None:
                click.echo("The script's results have not arrived: see the stderr of its job.", err=True)
            for table in format_results(events or []):
                click.echo("\n" + table)
            if failure is not None:
                error = script_error(events or [])
                if error is None:
                    raise failure
                raise click.ClickException(f"{error}\nOperation: {failure.attributes['url']}")


@cli.command("jobshell")
@click.option(
    "--profile",
    "jobshell_profile",
    default=None,
    help="Profile for proxy and job lookup (overrides flyt --profile / FLYT_PROFILE / active).",
)
@click.pass_context
def jobshell(ctx: click.Context, jobshell_profile: Optional[str]) -> None:
    """Attach to the sandbox of the running ``flyt run`` job for the selected profile."""
    parent = ctx.parent
    global_profile = parent.obj.get("profile") if parent and parent.obj else None
    gp = jobshell_profile or global_profile
    name = resolve_effective_profile_name(gp)
    if name:
        click.echo(f"Profile: {name!r}")
    else:
        click.echo("Profile: (none)")
    if not name:
        raise click.ClickException(
            "No profile selected. Use --profile, set FLYT_PROFILE, or: "
            "flyt profile add <name> --proxy URL && flyt profile select <name>"
        )
    data = load_profile_dict(name)
    proxy, _ = _resolve_connection(data, None, None)
    yt_bin = shutil.which("yt")
    if not yt_bin:
        raise click.ClickException(
            "The 'yt' executable was not found in PATH. Install ytsaurus-client (pip install ytsaurus-client)."
        )
    yt_client = make_yt_client(proxy)
    resolved = resolve_default_jobshell_argv(yt_client, name)
    if not resolved:
        raise click.ClickException(
            "No running job found for this profile's flyt operation "
            f"(title must contain {flyt_profile_marker(name)!r}). "
            "Run `flyt run ...` with this profile while the job is still running."
        )
    extra = resolved
    argv = [yt_bin, "--proxy", proxy, *extra]
    env = os.environ.copy()
    token = env_yt_token()
    if token:
        env["YT_TOKEN"] = token
    os.execve(yt_bin, argv, env)


@cli.command("ui")
@click.pass_context
@click.option("--proxy", default=None, help="YT HTTP proxy (overrides env / profile).")
@click.option(
    "--operation",
    "operation_id",
    default=None,
    help="Operation ID (default: newest running flyt operation for the profile).",
)
@click.option(
    "--wait",
    is_flag=True,
    help="Wait until the Flink Web UI is reachable or the operation reaches a terminal state.",
)
@click.option("--open", "open_browser", is_flag=True, help="Open the URL in the default browser.")
def ui(
    ctx: click.Context,
    proxy: Optional[str],
    operation_id: Optional[str],
    wait: bool,
    open_browser: bool,
) -> None:
    """Find and print the Flink Web UI URL of a running flyt operation."""
    _setup_logging()
    _echo_profile_line(ctx)
    profile_data = _load_profile_dict(ctx)
    proxy_f, _ = _resolve_connection(profile_data, proxy, None)
    yt_client = make_yt_client(proxy_f)

    from ytsaurus_flyt.jobshell_resolve import list_running_flyt_operations  # noqa: PLC0415
    from ytsaurus_flyt.ui_tracker import find_ui_url_for_operation, wait_ui_url_for_operation  # noqa: PLC0415

    op_id = (operation_id or "").strip()
    if not op_id:
        gp = ctx.obj.get("profile")
        name = resolve_effective_profile_name(gp)
        ops = list_running_flyt_operations(yt_client, name) if name else []
        if not ops:
            raise click.ClickException(
                "No running flyt operation found for this profile. "
                "Pass --operation <id>, or start one with `flyt run ...`."
            )
        op_id = str(ops[0]["id"])
        click.echo(f"Operation: {op_id}")

    if wait:
        url, state = wait_ui_url_for_operation(yt_client, op_id)
        if not url:
            raise click.ClickException(f"Operation {op_id} reached state {state!r} before the Flink UI came up.")
    else:
        url = find_ui_url_for_operation(yt_client, op_id)
        if not url:
            raise click.ClickException(
                f"Flink UI not reachable for operation {op_id} (job not running yet, or the Web UI port not open). "
                "Use --wait to block until it comes up."
            )
    click.echo(url)
    if open_browser:
        import webbrowser  # noqa: PLC0415

        webbrowser.open(url)


def main() -> None:
    cli()


if __name__ == "__main__":
    main()

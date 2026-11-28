"""Configuration for ytsaurus-flyt Vanilla operations."""

import re
import warnings
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

import yaml

_VALID_SQUASHFS_COMPRESSION: Tuple[str, ...] = ("gzip", "xz", "zstd", "lz4")
# Layers flyt builds; each key of ``squashfs_layer_dirs`` is the Cypress directory of one of them.
SQUASHFS_LAYER_NAMES: Tuple[str, ...] = ("base", "flyt")
_USER_DEPS_KEYS: Tuple[str, ...] = ("layer_path", "runtime_python_packages")


def package_name(requirement: str) -> str:
    """Normalized distribution name of a requirement such as ``Apache_Flink[x]>=1.20``."""
    name = re.split(r"[^A-Za-z0-9._-]", requirement.strip(), maxsplit=1)[0]
    return re.sub(r"[-_.]+", "-", name).lower()


class ClusterMode(str, Enum):
    """Topology of the Vanilla operation (``cluster_mode`` in the profile, ``flyt run --mode``)."""

    MINICLUSTER = "minicluster"
    """One YT job; PyFlink starts JobManager and TaskManager inside the script's JVM."""
    APPLICATION = "application"
    """A gang JobManager YT job running the script plus ``flyt.taskmanager.replicas`` TaskManager YT jobs."""


def _normalize_jar_basename_list(val: Any) -> List[str]:
    """Coerce YAML values to a list of non-empty basename strings (handles a stray string or list)."""
    if val is None:
        return []
    if isinstance(val, str):
        s = val.strip()
        return [s] if s else []
    if isinstance(val, (list, tuple)):
        out: List[str] = []
        for x in val:
            if isinstance(x, str) and x.strip():
                out.append(x.strip())
        return out
    return []


@dataclass
class FlytConfig:
    """Launcher configuration for PyFlink on YTsaurus Vanilla operations."""

    # --- JAR resolution ---
    jar_scan_folder: str = ""
    """YT path to a folder of JARs for ``flink/lib``, referenced by basename below."""

    runtime_jar_basenames: List[str] = field(default_factory=list)
    """Basenames (no version; optional ``.jar`` suffix) to resolve from :attr:`jar_scan_folder` and deliver as
    operation ``file_paths`` (staged into ``flink/lib``).
    """

    # --- Service ---
    service_name: str = ""
    """Service name (wheel cache paths, logging)."""

    # --- Optional ---
    network_project: Optional[str] = None
    """YT network project for the Vanilla operation (optional)."""

    wheel_cache_prefix: Optional[str] = None
    """YT path prefix for caching service wheels (optional).
    Example: '//home/my-project/wheel_cache'
    """

    yt_ui_base_url: str = ""
    """Base URL for YT Web UI (for operation tracking links).
    Example: 'https://yt.my-cluster.example.com'
    """

    job_yt_proxy: str = ""
    """YT HTTP proxy as reachable from inside the jobs, for ``application`` mode discovery.
    Defaults to the client proxy, or to the cluster's own proxy hosts when the client proxy is a loopback
    address (a tunnel or port-forward); set it when neither is reachable from the jobs.
    """

    extra_file_paths: List[str] = field(default_factory=list)
    """Additional YT file paths to include in the operation (configs, etc.)."""

    flink_version: str = ""
    """Apache Flink version of the base layer (e.g. ``1.20.1``): it holds ``apache-flink==<flink_version>``."""

    runtime_python_version: str = ""
    """Python ``major.minor`` (e.g. ``3.10``). The base layer bundles a CPython of this version, so the jobs do
    not use the exec node's Python. With :attr:`pre_built_layer_paths` the jobs run ``PYTHON_BIN`` of
    :attr:`extra_environment`, else ``/usr/bin/python<version>`` (``/usr/bin/python3`` when unset).
    """

    squashfs_layer_dirs: Dict[str, str] = field(default_factory=dict)
    """Cypress directories of the layers flyt builds with ``flyt build-layer``, by layer name; flyt names the
    files itself. ``base`` (CPython, a JRE and PyFlink) is ``base-v<N>-flink-<flink_version>-py<runtime_python_version>.squashfs``.
    ``flyt`` (flyt's own package, the code it runs inside the jobs) is ``flyt-<flyt version>.squashfs``; a
    development flyt re-uploads it on every run. The layers are shipped as ``file_paths`` and unpacked in the
    sandbox, or mounted over :attr:`pre_built_layer_paths`.
    """

    user_deps: Dict[str, Any] = field(default_factory=dict)
    """The user's Python packages as a layer of their own, between ``base`` and ``flyt``::

        user_deps:
          layer_path: //home/team/layers/analytics.squashfs
          runtime_python_packages: ["orjson==3.10.7"]

    ``flyt build-layer user_deps`` installs the packages for :attr:`runtime_python_version` and uploads the
    layer to ``layer_path``; ``flyt run`` refuses a layer built from other packages or over another base.
    """

    squashfs_compression: str = "gzip"
    """``mksquashfs`` compression: ``gzip``, ``xz``, ``zstd``, or ``lz4`` (if supported)."""

    extra_environment: Dict[str, str] = field(default_factory=dict)
    """Additional environment variables to set in the Vanilla operation."""

    max_failed_job_count: Optional[int] = None
    """Failed YT jobs before the operation fails (``max_failed_job_count``), passed as is when set. Unset:
    10 in ``minicluster`` mode, ``max(10, 5 * flyt.taskmanager.replicas)`` in ``application`` mode."""

    pre_built_layer_paths: List[str] = field(default_factory=list)
    """Pre-built Cypress layer paths (e.g. Porto layers) that replace the ``base`` layer; with them YT mounts
    every layer of the operation (``layer_paths``) instead of the sandbox unpack. Such a base brings its own
    Python and Java (``PYTHON_BIN`` and ``JAVA_HOME`` in :attr:`extra_environment`), and
    flyt's package unless ``squashfs_layer_dirs.flyt`` is set.
    """

    # --- Cluster topology ---
    cluster_mode: ClusterMode = ClusterMode.MINICLUSTER
    """``minicluster``: one YT job runs the PyFlink script with an in-JVM MiniCluster (JobManager and
    TaskManager share a single JVM). ``application``: a Flink application cluster with a
    ``jobmanager`` task (one gang YT job) and a ``taskmanager`` task with ``flyt.taskmanager.replicas`` jobs.
    The cluster's resources are Flink options (``flyt.*`` keys, ``taskmanager.memory.*``), see ``sizing`` and
    ``application``.
    """

    discovery_timeout: int = 300
    """Seconds a TaskManager waits for the JobManager YT job of its incarnation to advertise its RPC
    endpoint (``application`` mode); the default matches Flink's ``taskmanager.registration.timeout``.
    On timeout the TaskManager YT job fails and YT restarts it, so a JobManager that never gets
    scheduled eventually fails the operation via ``max_failed_job_count``.
    """

    sidecar_command: str = ""
    """Shell command started in the background in every ``application``-mode job (JobManager and
    TaskManagers) right before Flink, from the service directory with the job environment and
    ``secure_vault`` keys exported; killed when the job exits. Use it for per-container helpers
    such as a metrics agent that every JVM must reach on ``localhost``. Ignored in ``minicluster``
    mode (the profile may keep it while the mode is chosen per run).
    """

    # --- Flink configuration (both modes) ---
    base_flink_conf_path: str = ""
    """Flink ``config.yaml`` (nested or flat keys): a local file or a Cypress file (``//...``). Merged over
    flyt's defaults and under :attr:`flink_config_override`; the result is written to ``flink/conf/config.yaml``
    of every YT job. The JobManager and TaskManagers read it in ``application`` mode, the MiniCluster gets
    it as the script's context configuration, and options the script sets in code win in both modes.
    """

    flink_config_override: Dict[str, str] = field(default_factory=dict)
    """Flink options applied over :attr:`base_flink_conf_path`; ``flyt run -D KEY=VALUE`` goes over both."""

    def __post_init__(self) -> None:
        c = (self.squashfs_compression or "").strip().lower()
        if c not in _VALID_SQUASHFS_COMPRESSION:
            raise ValueError(f"squashfs_compression must be one of {list(_VALID_SQUASHFS_COMPRESSION)}, got {c!r}")
        self.squashfs_compression = c
        self.squashfs_layer_dirs = {
            str(k): str(v).strip().rstrip("/") for k, v in (self.squashfs_layer_dirs or {}).items()
        }
        unknown_layers = sorted(set(self.squashfs_layer_dirs) - set(SQUASHFS_LAYER_NAMES))
        if unknown_layers:
            raise ValueError(
                f"squashfs_layer_dirs keys must be among {list(SQUASHFS_LAYER_NAMES)}, got {unknown_layers}"
            )
        if self.pre_built_layer_paths and self.squashfs_layer_dirs.get("base"):
            raise ValueError("squashfs_layer_dirs.base and pre_built_layer_paths both set the base layer; keep one")
        if self.user_deps:
            if sorted(self.user_deps) != sorted(_USER_DEPS_KEYS):
                raise ValueError(f"user_deps needs exactly {list(_USER_DEPS_KEYS)}, got {sorted(self.user_deps)}")
            packages = _normalize_jar_basename_list(self.user_deps["runtime_python_packages"])
            if not packages or not str(self.user_deps["layer_path"] or "").strip():
                raise ValueError("user_deps.layer_path and user_deps.runtime_python_packages must not be empty")
            if any(package_name(p) == "apache-flink" for p in packages):
                raise ValueError("user_deps.runtime_python_packages: apache-flink comes with the base layer")
            self.user_deps = {
                "layer_path": str(self.user_deps["layer_path"]).strip().rstrip("/"),
                "runtime_python_packages": packages,
            }
        mode = str(self.cluster_mode.value if isinstance(self.cluster_mode, ClusterMode) else self.cluster_mode or "")
        try:
            self.cluster_mode = ClusterMode(mode.strip().lower())
        except ValueError as e:
            raise ValueError(f"cluster_mode must be one of {[c.value for c in ClusterMode]}, got {mode!r}") from e
        # Positive integers; max_failed_job_count may also be None (resolved later from the mode).
        for name in (
            "discovery_timeout",
            "max_failed_job_count",
        ):
            value = getattr(self, name)
            if value is None and name == "max_failed_job_count":
                continue
            if value is None or int(value) < 1:
                raise ValueError(f"{name} must be >= 1, got {value!r}")
            setattr(self, name, int(value))
        self.flink_config_override = {str(k): str(v) for k, v in (self.flink_config_override or {}).items()}
        self.base_flink_conf_path = (self.base_flink_conf_path or "").strip()
        self.job_yt_proxy = (self.job_yt_proxy or "").strip()
        self.sidecar_command = (self.sidecar_command or "").strip()
        self.runtime_jar_basenames = _normalize_jar_basename_list(self.runtime_jar_basenames)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to a plain dict (dataclass fields only)."""
        data = asdict(self)
        data["cluster_mode"] = self.cluster_mode.value
        return data

    def to_yaml(self) -> str:
        """Serialize to YAML text."""
        return yaml.safe_dump(
            self.to_dict(),
            default_flow_style=False,
            allow_unicode=True,
            sort_keys=False,
        )

    @classmethod
    def from_yaml(cls, path: str) -> "FlytConfig":
        """Load ``FlytConfig`` from a YAML file on disk (e.g. tests)."""
        with open(path, "r") as f:
            data = yaml.safe_load(f) or {}
        unknown = set(data) - set(cls.__dataclass_fields__)
        if unknown:
            warnings.warn(
                f"Ignoring unknown keys in {path}: {sorted(unknown)}",
                UserWarning,
                stacklevel=2,
            )
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})

    @property
    def is_application_cluster(self) -> bool:
        return self.cluster_mode is ClusterMode.APPLICATION


# Messages shared with validate_flyt_config row output
LAYER_CONFIG_FLINK_VERSION_MSG = "required for the base layer (e.g. 1.20.1)"
LAYER_CONFIG_RUNTIME_VERSION_MSG = "required for the base layer (e.g. 3.10)"
LAYER_CONFIG_BASE_DIR_MSG = "squashfs_layer_dirs.base or pre_built_layer_paths is required"
LAYER_CONFIG_FLYT_DIR_MSG = "squashfs_layer_dirs.flyt is required unless pre_built_layer_paths bring flyt"


def require_layer_config(config: FlytConfig) -> None:
    """Raise if the layers of the profile cannot be named."""
    if config.pre_built_layer_paths:
        return
    if not config.squashfs_layer_dirs.get("base"):
        raise ValueError(f"{LAYER_CONFIG_BASE_DIR_MSG}.")
    if not config.squashfs_layer_dirs.get("flyt"):
        raise ValueError(f"{LAYER_CONFIG_FLYT_DIR_MSG}.")
    if not (config.flink_version or "").strip():
        raise ValueError(f"flink_version is {LAYER_CONFIG_FLINK_VERSION_MSG}.")
    if not (config.runtime_python_version or "").strip():
        raise ValueError(f"runtime_python_version is {LAYER_CONFIG_RUNTIME_VERSION_MSG}.")

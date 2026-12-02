"""Configuration of Knative deployments: Docker registry, storage and the func CLI."""
from typing import cast, Optional

from sebs.cache import Cache
from sebs.faas.config import Resources, Config, Credentials
from sebs.storage.resources import SelfHostedResources
from sebs.utils import LoggingHandlers


class KnativeCredentials(Credentials):
    """Credentials of Knative deployments.

    The func CLI and kubectl use the local Kubernetes configuration, so SeBS
    keeps no Knative-specific credentials.
    """

    @staticmethod
    def deserialize(config: dict, cache: Cache, handlers: LoggingHandlers) -> Credentials:
        """Create empty Knative credentials.

        Args:
            config: user-provided configuration (unused)
            cache: cache client (unused)
            handlers: logging handlers (unused)

        Returns:
            KnativeCredentials instance
        """
        return KnativeCredentials()

    def serialize(self) -> dict:
        """Serialize the credentials.

        Returns:
            Empty dictionary
        """
        return {}


class KnativeResources(SelfHostedResources):
    """Docker registry and self-hosted storage resources of Knative deployments."""

    def __init__(
        self,
        registry: Optional[str] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        registry_updated: bool = False,
    ):
        """Initialize the resources.

        Args:
            registry: Docker registry for function images
            username: registry username
            password: registry password
            registry_updated: whether the registry configuration changed
        """
        super().__init__(name="knative")
        self._docker_registry = registry if registry != "" else None
        self._docker_username = username if username != "" else None
        self._docker_password = password if password != "" else None
        self._registry_updated = registry_updated
        self._storage_updated = False

    @staticmethod
    def typename() -> str:
        """Return the type name of Knative resources."""
        return "Knative.Resources"

    @property
    def docker_registry(self) -> Optional[str]:
        """Docker registry for function images, or None for Docker Hub."""
        return self._docker_registry

    @property
    def docker_username(self) -> Optional[str]:
        """Username of the Docker registry."""
        return self._docker_username

    @property
    def docker_password(self) -> Optional[str]:
        """Password of the Docker registry."""
        return self._docker_password

    @property
    def storage_updated(self) -> bool:
        """Whether the storage configuration changed."""
        return self._storage_updated

    @property
    def registry_updated(self) -> bool:
        """Whether the registry configuration changed since the last run."""
        return self._registry_updated

    @staticmethod
    def initialize(res: Resources, dct: dict):
        """Set the Docker registry from a dictionary.

        Args:
            res: resources to initialize
            dct: dictionary with 'registry', 'username' and 'password'
        """
        ret = cast(KnativeResources, res)
        ret._docker_registry = dct.get("registry") or None
        ret._docker_username = dct.get("username") or None
        ret._docker_password = dct.get("password") or None

    @staticmethod
    def deserialize(config: dict, cache: Cache, handlers: LoggingHandlers) -> Resources:
        """Load resources from the user configuration and the cache.

        Args:
            config: user-provided Knative configuration
            cache: cache client
            handlers: logging handlers

        Returns:
            KnativeResources instance
        """
        cached_config = cache.get_config("knative")
        ret = KnativeResources()
        if cached_config:
            super(KnativeResources, KnativeResources).initialize(ret, cached_config["resources"])

        ret._deserialize(ret, config, cached_config or {})

        if "docker_registry" in config:
            KnativeResources.initialize(ret, config["docker_registry"])
            ret.logging.info("Using user-provided Docker registry for Knative.")
            ret.logging_handlers = handlers

            if not (
                cached_config
                and "resources" in cached_config
                and "docker" in cached_config["resources"]
                and cached_config["resources"]["docker"] == config["docker_registry"]
            ):
                ret._registry_updated = True

        elif (
            cached_config
            and "resources" in cached_config
            and "docker" in cached_config["resources"]
        ):
            KnativeResources.initialize(ret, cached_config["resources"]["docker"])
            ret.logging_handlers = handlers
            ret.logging.info("Using cached Docker registry for Knative")
        else:
            ret.logging.info("Using default Docker registry for Knative.")
            ret.logging_handlers = handlers
            ret._registry_updated = True

        return ret

    def update_cache(self, cache: Cache):
        """Store the registry and storage configuration in the cache.

        Args:
            cache: cache client
        """
        super().update_cache(cache)
        cache.update_config(
            val=self.docker_registry,
            keys=["knative", "resources", "docker", "registry"],
        )
        cache.update_config(
            val=self.docker_username,
            keys=["knative", "resources", "docker", "username"],
        )
        cache.update_config(
            val=self.docker_password,
            keys=["knative", "resources", "docker", "password"],
        )

    def serialize(self) -> dict:
        """Serialize the resources.

        Returns:
            Dictionary with the registry and storage configuration
        """
        out: dict = {
            **super().serialize(),
            "docker_registry": self.docker_registry,
            "docker_username": self.docker_username,
            "docker_password": self.docker_password,
        }
        return out


class KnativeConfig(Config):
    """Configuration of a Knative deployment.

    Attributes:
        shutdownStorage: stop the storage after the experiments
        removeCluster: request removal of the cluster (not supported)
        knative_exec: path to the func CLI
        experimentalManifest: check images with 'docker manifest inspect'
    """

    name: str
    cache: Cache
    shutdownStorage: bool
    removeCluster: bool
    knative_exec: str
    experimentalManifest: bool

    def __init__(self, resources: KnativeResources, credentials: KnativeCredentials, cache: Cache):
        """Initialize the configuration.

        Args:
            resources: Knative resources
            credentials: Knative credentials
            cache: cache client
        """
        super().__init__(name="knative")
        self._resources = resources
        self._credentials = credentials
        self.cache = cache

    @property
    def resources(self) -> KnativeResources:
        """Return the Knative resources."""
        return self._resources

    @property
    def credentials(self) -> KnativeCredentials:
        """Return the Knative credentials."""
        return self._credentials

    @staticmethod
    def initialize(cfg: Config, dct: dict):
        """Set the configuration options from a dictionary.

        Args:
            cfg: configuration to initialize
            dct: dictionary with the Knative options
        """
        config = cast(KnativeConfig, cfg)
        config.knative_exec = dct["knativeExec"]
        config.shutdownStorage = dct["shutdownStorage"]
        config.removeCluster = dct["removeCluster"]
        config.experimentalManifest = dct.get("experimentalManifest", False)

    def serialize(self) -> dict:
        """Serialize the configuration.

        Returns:
            Dictionary with the options, resources and credentials
        """
        return {
            "name": "knative",
            "shutdownStorage": self.shutdownStorage,
            "removeCluster": self.removeCluster,
            "knativeExec": self.knative_exec,
            "experimentalManifest": self.experimentalManifest,
            "resources": self._resources.serialize(),
            "credentials": self._credentials.serialize(),
        }

    @staticmethod
    def deserialize(config: dict, cache: Cache, handlers: LoggingHandlers) -> Config:
        """Load the configuration from the user input and the cache.

        Args:
            config: user-provided Knative configuration
            cache: cache client
            handlers: logging handlers

        Returns:
            KnativeConfig instance
        """
        cached_config = cache.get_config("knative")
        resources = cast(KnativeResources, KnativeResources.deserialize(config, cache, handlers))

        res = KnativeConfig(resources, KnativeCredentials(), cache)
        res.logging_handlers = handlers
        KnativeConfig.initialize(res, {**(cached_config or {}), **config})
        return res

    def update_cache(self, cache: Cache):
        """Store the configuration in the cache.

        Args:
            cache: cache client
        """
        cache.update_config(val=self.knative_exec, keys=["knative", "knativeExec"])
        cache.update_config(val=self.shutdownStorage, keys=["knative", "shutdownStorage"])
        cache.update_config(val=self.removeCluster, keys=["knative", "removeCluster"])
        cache.update_config(val=self.experimentalManifest, keys=["knative", "experimentalManifest"])
        self.resources.update_cache(cache)

"""Knative function and its configuration."""
from __future__ import annotations

from typing import cast, Optional
from dataclasses import dataclass

from sebs.benchmark import Benchmark
from sebs.faas.function import Function, FunctionConfig, Runtime
from sebs.storage.config import S3CompatibleConfig
from sebs.storage.resources import OBJECT_STORAGE_IMPLEMENTATIONS


@dataclass
class KnativeFunctionConfig(FunctionConfig):
    """Configuration of a Knative function.

    Attributes:
        docker_image: image of the function
        namespace: Kubernetes namespace
        storage: object storage used by the function
        url: URL of the Knative service
    """

    docker_image: str = ""
    namespace: str = "default"
    storage: Optional[S3CompatibleConfig] = None
    url: str = ""

    @staticmethod
    def deserialize(data: dict) -> KnativeFunctionConfig:
        """Create a configuration from a dictionary.

        Args:
            data: serialized configuration

        Returns:
            KnativeFunctionConfig instance
        """
        keys = list(KnativeFunctionConfig.__dataclass_fields__.keys())
        data = {k: v for k, v in data.items() if k in keys}
        data["runtime"] = Runtime.deserialize(data["runtime"])
        if data.get("storage") is not None:
            storage_type = OBJECT_STORAGE_IMPLEMENTATIONS[data["storage"]["type"]]
            data["storage"] = storage_type.CONFIG_TYPE.deserialize(data["storage"])
        return KnativeFunctionConfig(**data)

    def serialize(self) -> dict:
        """Serialize the configuration.

        Returns:
            Dictionary with all fields
        """
        return self.__dict__

    @staticmethod
    def from_benchmark(benchmark: Benchmark) -> KnativeFunctionConfig:
        """Create a configuration from a benchmark.

        Args:
            benchmark: benchmark to deploy

        Returns:
            KnativeFunctionConfig instance
        """
        return super(KnativeFunctionConfig, KnativeFunctionConfig)._from_benchmark(
            benchmark, KnativeFunctionConfig
        )


class KnativeFunction(Function):
    """A benchmark function deployed as a Knative service."""

    def __init__(
        self,
        name: str,
        benchmark: str,
        code_package_hash: str,
        cfg: KnativeFunctionConfig,
    ):
        """Initialize the function.

        Args:
            name: name of the Knative service
            benchmark: benchmark name
            code_package_hash: hash of the code package
            cfg: function configuration
        """
        super().__init__(benchmark, name, code_package_hash, cfg)

    @property
    def config(self) -> KnativeFunctionConfig:
        """Return the Knative function configuration."""
        return cast(KnativeFunctionConfig, self._cfg)

    @staticmethod
    def typename() -> str:
        """Return the type name of Knative functions."""
        return "Knative.Function"

    def serialize(self) -> dict:
        """Serialize the function and its configuration.

        Returns:
            Dictionary with the function data
        """
        return {**super().serialize(), "config": self._cfg.serialize()}

    @staticmethod
    def deserialize(cached_config: dict) -> KnativeFunction:
        """Create a function from its cached form.

        Args:
            cached_config: serialized function with its triggers

        Returns:
            KnativeFunction instance
        """
        from sebs.faas.function import Trigger
        from sebs.knative.triggers import LibraryTrigger, HTTPTrigger

        cfg = KnativeFunctionConfig.deserialize(cached_config["config"])
        ret = KnativeFunction(
            cached_config["name"],
            cached_config["benchmark"],
            cached_config["hash"],
            cfg,
        )
        for trigger in cached_config["triggers"]:
            trigger_type = cast(
                Trigger,
                {"Library": LibraryTrigger, "HTTP": HTTPTrigger}.get(trigger["type"]),
            )
            assert trigger_type, "Unknown trigger type {}".format(trigger["type"])
            ret.add_trigger(trigger_type.deserialize(trigger))
        return ret

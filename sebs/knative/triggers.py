"""Triggers of Knative functions: the func CLI and HTTP."""
import concurrent.futures
import datetime
import json
import subprocess
from typing import List, Optional

from sebs.faas.function import ExecutionResult, Trigger


class LibraryTrigger(Trigger):
    """Invoke a Knative function with 'func invoke'."""

    def __init__(self, fname: str, func_cmd: Optional[List[str]] = None):
        """Initialize the trigger.

        Args:
            fname: function name
            func_cmd: func CLI command
        """
        super().__init__()
        self.fname = fname
        if func_cmd:
            self._func_cmd = [*func_cmd, ""]

    @staticmethod
    def trigger_type() -> "Trigger.TriggerType":
        """Return the LIBRARY trigger type."""
        return Trigger.TriggerType.LIBRARY

    @property
    def func_cmd(self) -> List[str]:
        """The func CLI command."""
        assert self._func_cmd
        return self._func_cmd

    @func_cmd.setter
    def func_cmd(self, func_cmd: List[str]):
        """The func CLI command."""
        self._func_cmd = func_cmd

    def sync_invoke(self, payload: dict) -> ExecutionResult:
        """Invoke the function and wait for the result.

        Args:
            payload: function input

        Returns:
            ExecutionResult of the invocation
        """
        command = self.func_cmd + [
            "invoke",
            self.fname,
            "--data",
            json.dumps(payload),
        ]
        error = None
        try:
            begin = datetime.datetime.now()
            response = subprocess.run(
                command,
                capture_output=True,
                check=True,
            )
            end = datetime.datetime.now()
            parsed_response = response.stdout.decode("utf-8")
        except (subprocess.CalledProcessError, FileNotFoundError) as e:
            end = datetime.datetime.now()
            error = e

        knative_result = ExecutionResult.from_times(begin, end)
        if error is not None:
            self.logging.error(f"Invocation of {self.fname} failed!")
            knative_result.stats.failure = True
            return knative_result

        return_content = json.loads(parsed_response)
        knative_result.parse_benchmark_output(return_content)
        return knative_result

    def async_invoke(self, payload: dict) -> concurrent.futures.Future:
        """Invoke the function in a background thread.

        Args:
            payload: function input

        Returns:
            Future of the ExecutionResult
        """
        pool = concurrent.futures.ThreadPoolExecutor()
        fut = pool.submit(self.sync_invoke, payload)
        return fut

    def serialize(self) -> dict:
        """Serialize the trigger.

        Returns:
            Dictionary with the type and function name
        """
        return {"type": "Library", "name": self.fname}

    @staticmethod
    def deserialize(obj: dict) -> Trigger:
        """Create a trigger from its serialized form.

        Args:
            obj: serialized trigger

        Returns:
            LibraryTrigger instance
        """
        return LibraryTrigger(obj["name"])

    @staticmethod
    def typename() -> str:
        """Return the type name of the trigger."""
        return "Knative.LibraryTrigger"


class HTTPTrigger(Trigger):
    """Invoke a Knative function through the URL of its service."""

    def __init__(self, fname: str, url: str):
        """Initialize the trigger.

        Args:
            fname: function name
            url: URL of the Knative service
        """
        super().__init__()
        self.fname = fname
        self.url = url

    @staticmethod
    def typename() -> str:
        """Return the type name of the trigger."""
        return "Knative.HTTPTrigger"

    @staticmethod
    def trigger_type() -> Trigger.TriggerType:
        """Return the HTTP trigger type."""
        return Trigger.TriggerType.HTTP

    def sync_invoke(self, payload: dict) -> ExecutionResult:
        """Invoke the function and wait for the result.

        Args:
            payload: function input

        Returns:
            ExecutionResult of the invocation
        """
        self.logging.debug(f"Invoke function {self.url}")
        return self._http_invoke(payload, self.url, False)

    def async_invoke(self, payload: dict) -> concurrent.futures.Future:
        """Invoke the function in a background thread.

        Args:
            payload: function input

        Returns:
            Future of the ExecutionResult
        """
        pool = concurrent.futures.ThreadPoolExecutor()
        fut = pool.submit(self.sync_invoke, payload)
        return fut

    def serialize(self) -> dict:
        """Serialize the trigger.

        Returns:
            Dictionary with the type, function name and URL
        """
        return {"type": "HTTP", "fname": self.fname, "url": self.url}

    @staticmethod
    def deserialize(obj: dict) -> Trigger:
        """Create a trigger from its serialized form.

        Args:
            obj: serialized trigger

        Returns:
            HTTPTrigger instance
        """
        return HTTPTrigger(obj["fname"], obj["url"])

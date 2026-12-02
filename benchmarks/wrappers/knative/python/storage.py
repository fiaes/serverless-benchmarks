"""Object storage for Knative functions through any S3-compatible store.

The store is configured only through MINIO_STORAGE_* environment variables:
CONNECTION_URL (host:port, required), SECURE (HTTPS unless "false"), CA_CERT
(PEM certificates of a private CA, added to the system trust store), REGION,
ACCESS_KEY, SECRET_KEY, TIMEOUT (seconds) and RETRIES.
"""

import contextlib
import logging
import os
import shutil
import ssl
import uuid

import minio
import urllib3


def incr_io_env_file(filepath, key):
    """Add the size of a file to a byte counter in the environment."""
    incr_io_env(os.stat(filepath).st_size, key)


def incr_io_env(val, key):
    """Add val to a byte counter in the environment."""
    os.environ[key] = str(int(os.getenv(key, "0")) + val)


class LoggedRetry(urllib3.Retry):
    """Retry policy that logs every retry, so benchmark results cannot hide it."""

    def increment(self, method=None, url=None, *args, **kwargs):
        """Log the retry that urllib3 is about to make."""
        retry = super().increment(method, url, *args, **kwargs)
        response = kwargs.get("response")
        cause = kwargs.get("error") or (response.status if response is not None else None)
        logging.warning("storage: retrying %s %s after %s", method, url, cause)
        return retry


class storage:
    """S3-compatible object storage used by benchmark functions."""

    instance = None
    client = None

    def __init__(self):
        """Create the client from the MINIO_STORAGE_* environment variables."""
        endpoint = os.getenv("MINIO_STORAGE_CONNECTION_URL")
        if not endpoint:
            raise RuntimeError("MINIO_STORAGE_CONNECTION_URL is required (host:port of the store)")
        secure = os.getenv("MINIO_STORAGE_SECURE", "true").lower() != "false"
        timeout = float(os.getenv("MINIO_STORAGE_TIMEOUT", "300"))
        tls_options = {}
        if secure:
            context = ssl.create_default_context()
            ca_cert = os.getenv("MINIO_STORAGE_CA_CERT")
            if ca_cert:
                context.load_verify_locations(cadata=ca_cert)
            tls_options["ssl_context"] = context
        # minio-py's own pool settings, except that only reads are retried after a
        # request was sent: uploads are never sent twice.
        http_client = urllib3.PoolManager(
            timeout=urllib3.util.Timeout(connect=timeout, read=timeout),
            maxsize=10,
            retries=LoggedRetry(
                total=int(os.getenv("MINIO_STORAGE_RETRIES", "5")),
                other=0,
                allowed_methods=frozenset({"GET", "HEAD"}),
                backoff_factor=0.2,
                status_forcelist=[500, 502, 503, 504],
            ),
            **tls_options,
        )
        self.client = minio.Minio(
            endpoint,
            access_key=os.getenv("MINIO_STORAGE_ACCESS_KEY"),
            secret_key=os.getenv("MINIO_STORAGE_SECRET_KEY"),
            secure=secure,
            region=os.getenv("MINIO_STORAGE_REGION") or None,
            http_client=http_client,
        )

    @staticmethod
    def unique_name(name):
        """Append a random suffix before the extension of a key."""
        name, extension = os.path.splitext(name)
        return "{name}.{random}{extension}".format(
            name=name, extension=extension, random=str(uuid.uuid4()).split("-")[0]
        )

    def upload(self, bucket, file, filepath, unique_name=True):
        """Upload a file, by default under a unique key, and return the key."""
        incr_io_env_file(filepath, "STORAGE_UPLOAD_BYTES")
        key_name = storage.unique_name(file) if unique_name else file
        self.client.fput_object(bucket, key_name, filepath)
        return key_name

    def download(self, bucket, file, filepath):
        """Download an object to a file with one GET, replacing the file only when complete."""
        response = self.client.get_object(bucket, file)
        part = "{}.{}.part".format(filepath, uuid.uuid4().hex)
        try:
            with open(part, "wb") as f:
                shutil.copyfileobj(response, f)
            os.replace(part, filepath)
        finally:
            response.close()
            response.release_conn()
            with contextlib.suppress(FileNotFoundError):
                os.remove(part)
        incr_io_env_file(filepath, "STORAGE_DOWNLOAD_BYTES")

    def download_directory(self, bucket, prefix, path):
        """Download every object under a prefix, creating its subfolders below path."""
        for file_name in self.list_directory(bucket, prefix):
            os.makedirs(os.path.join(path, os.path.dirname(file_name)), exist_ok=True)
            self.download(bucket, file_name, os.path.join(path, file_name))

    def upload_stream(self, bucket, file, data, unique_name=True):
        """Upload a seekable stream, by default under a unique key, and return the key."""
        size = data.seek(0, 2)
        incr_io_env(size, "STORAGE_UPLOAD_BYTES")
        data.seek(0)
        key_name = storage.unique_name(file) if unique_name else file
        self.client.put_object(bucket, key_name, data, size)
        return key_name

    def _read(self, bucket, file, offset=0, length=0):
        """Read an object, or length bytes of it from offset, and count the bytes."""
        response = self.client.get_object(bucket, file, offset=offset, length=length)
        try:
            data = response.read()
        finally:
            response.close()
            response.release_conn()
        incr_io_env(len(data), "STORAGE_DOWNLOAD_BYTES")
        return data

    def download_stream(self, bucket, file):
        """Return the content of an object."""
        return self._read(bucket, file)

    def download_within_range(self, bucket, file, start_byte, stop_byte):
        """Return bytes start_byte to stop_byte (inclusive) of an object as UTF-8 text."""
        return self._read(bucket, file, start_byte, stop_byte - start_byte + 1).decode("utf-8")

    def list_directory(self, bucket, prefix):
        """Yield the key of every object under a prefix, across all listing pages."""
        for obj in self.client.list_objects(bucket, prefix=prefix, recursive=True):
            yield obj.object_name

    @staticmethod
    def get_instance():
        """Return the shared wrapper, creating it on first use."""
        if storage.instance is None:
            storage.instance = storage()
        return storage.instance

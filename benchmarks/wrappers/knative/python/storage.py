"""Object storage for Knative functions through any S3-compatible store.

The store is configured only through MINIO_STORAGE_* environment variables:
CONNECTION_URL (host:port, required), SECURE (HTTPS unless "false"), CA_CERT
(PEM certificates of a private CA, added to the system trust store), REGION,
ACCESS_KEY, SECRET_KEY, TIMEOUT (seconds) and RETRIES.
"""

import logging
import os
import ssl
import uuid

import minio
import urllib3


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

    def upload(self, bucket, file, filepath):
        """Upload a file under a unique key and return the key."""
        key_name = storage.unique_name(file)
        self.client.fput_object(bucket, key_name, filepath)
        return key_name

    def download(self, bucket, file, filepath):
        """Download an object to a file."""
        self.client.fget_object(bucket, file, filepath)

    def download_directory(self, bucket, prefix, path):
        """Download every object under a prefix."""
        objects = self.client.list_objects(bucket, prefix, recursive=True)
        for obj in objects:
            file_name = obj.object_name
            self.download(bucket, file_name, os.path.join(path, file_name))

    def upload_stream(self, bucket, file, bytes_data):
        """Upload an in-memory buffer under a unique key and return the key."""
        key_name = storage.unique_name(file)
        self.client.put_object(bucket, key_name, bytes_data, bytes_data.getbuffer().nbytes)
        return key_name

    def download_stream(self, bucket, file):
        """Return the content of an object."""
        data = self.client.get_object(bucket, file)
        return data.read()

    @staticmethod
    def get_instance():
        """Return the shared wrapper, creating it on first use."""
        if storage.instance is None:
            storage.instance = storage()
        return storage.instance

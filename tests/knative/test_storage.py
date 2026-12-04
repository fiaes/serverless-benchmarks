"""Tests of the Knative Python storage wrapper against a throwaway MinIO.

The wrapper runs with the minio package of the Knative function image, not the
older one SeBS itself depends on, so the module installs that version into a
temporary directory with a dedicated virtual environment's pip and imports it
from there. It then starts one MinIO container serving HTTPS (certificate from
a private CA generated for the run) and removes it afterwards. It uses the
`docker` CLI, so DOCKER_CONTEXT selects the daemon. Plain HTTP and request
observation go through a small recording proxy in front of MinIO. The module is
skipped when Docker or that minio version is unavailable. Run it on its own
from the repository root, since minio cannot be replaced once imported:

    python -m unittest tests.knative.test_storage
"""

import http.client
import http.server
import importlib.util
import io
import json
import os
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

ROOT = os.path.join(os.path.dirname(__file__), *[os.pardir] * 2)
ACCESS_KEY = "synthetic-access"
SECRET_KEY = "synthetic-secret-key"
BUCKET = "sebs-wrapper-test"
WRAPPER = os.path.join(ROOT, "benchmarks/wrappers/knative/python/storage.py")

fixture: dict = {}
minio = None  # the function image's minio module, imported by setUpModule


def config(name):
    """Load a JSON file from configs/."""
    with open(os.path.join(ROOT, "configs", name)) as f:
        return json.load(f)


def load_wrapper():
    """Import a fresh copy of the wrapper module."""
    spec = importlib.util.spec_from_file_location("knative_storage", WRAPPER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def wrapper(**settings):
    """Create a wrapper configured only by the given MINIO_STORAGE_* settings."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("MINIO_STORAGE_")}
    env.update({"MINIO_STORAGE_" + k: v for k, v in settings.items()})
    with mock.patch.dict(os.environ, env, clear=True):
        return load_wrapper().storage()


def http_settings(**settings):
    """Settings for plain HTTP through the recording proxy."""
    base = {
        "CONNECTION_URL": "127.0.0.1:%d" % fixture["proxy"].server_port,
        "SECURE": "false",
        "ACCESS_KEY": ACCESS_KEY,
        "SECRET_KEY": SECRET_KEY,
    }
    base.update(settings)
    return base


class RecordingProxy(http.server.BaseHTTPRequestHandler):
    """Forwards requests to MinIO, records them, and can inject failures."""

    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        """Keep test output quiet."""

    def handle_one(self):
        """Forward one request unless a failure is injected for its method."""
        server = self.server
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        server.requests.append((self.command, self.path, dict(self.headers)))
        time.sleep(server.delay)
        if server.fail.get(self.command, 0) > 0:
            server.fail[self.command] -= 1
            self.send_response(503)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        upstream = http.client.HTTPSConnection(
            "localhost", server.upstream_port, timeout=30, context=server.context
        )
        upstream.request(self.command, self.path, body, dict(self.headers))
        response = upstream.getresponse()
        data = response.read()
        self.send_response(response.status)
        for name, value in response.getheaders():
            if name.lower() not in ("transfer-encoding", "connection", "content-length"):
                self.send_header(name, value)
        length = response.getheader("Content-Length") if self.command == "HEAD" else len(data)
        self.send_header("Content-Length", str(length or 0))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)
        upstream.close()

    do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = handle_one


def docker(*args):
    """Run a docker CLI command and return its output."""
    return subprocess.check_output(("docker",) + args, text=True, timeout=120)


def setUpModule():
    """Start the fixture, removing what was started if that fails."""
    try:
        start_fixture()
    except BaseException:
        tearDownModule()
        raise


def import_function_minio(tmp):
    """Install the function image's minio into tmp and import it, or skip."""
    global minio
    packages = config("systems.json")["knative"]["languages"]["python"]["deployment"]["packages"]
    requirement = next(p for p in packages if p.startswith("minio=="))
    version = requirement.split("==")[1]
    for module in ("minio", "urllib3"):
        if module in sys.modules:
            raise unittest.SkipTest(
                "%s was imported before this module; run it on its own to test minio %s"
                % (module, version)
            )
    venv, site = os.path.join(tmp, "venv"), os.path.join(tmp, "site")
    try:
        subprocess.run(
            (sys.executable, "-m", "venv", venv), check=True, capture_output=True, timeout=120
        )
        subprocess.run(
            (os.path.join(venv, "bin", "python"), "-m", "pip", "install", "--quiet")
            + ("--disable-pip-version-check", "--target", site, requirement),
            check=True,
            capture_output=True,
            timeout=300,
        )
    except (OSError, subprocess.SubprocessError) as e:
        raise unittest.SkipTest("cannot install %s: %s" % (requirement, e))
    sys.path.insert(0, site)
    minio = importlib.import_module("minio")
    if minio.__version__ != version:
        raise unittest.SkipTest("imported minio %s instead of %s" % (minio.__version__, version))


def start_fixture():
    """Install the function's minio, start MinIO with HTTPS, and the recording proxy."""
    try:
        docker("info")
    except (OSError, subprocess.SubprocessError) as e:
        raise unittest.SkipTest("Docker is unavailable: %s" % e)
    tmp = tempfile.mkdtemp(prefix="sebs-knative-storage-")
    fixture["tmp"] = tmp
    import_function_minio(tmp)
    import urllib3

    def openssl(*args):
        """Run openssl in the fixture directory."""
        subprocess.check_call(("openssl",) + args, cwd=tmp, stderr=subprocess.DEVNULL)

    openssl(
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=test-ca",
        "-keyout",
        "ca.key",
        "-out",
        "ca.crt",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        # Python 3.13 verifies strictly and rejects a CA without key usage.
        "-addext",
        "keyUsage=critical,keyCertSign",
    )
    openssl(
        "req",
        "-new",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        "/CN=localhost",
        "-keyout",
        "server.key",
        "-out",
        "server.csr",
    )
    with open(os.path.join(tmp, "server.ext"), "w") as f:
        f.write(
            "basicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\n"
            "subjectAltName=DNS:localhost\n"
        )
    openssl(
        "x509",
        "-req",
        "-in",
        "server.csr",
        "-CA",
        "ca.crt",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-days",
        "1",
        "-extfile",
        "server.ext",
        "-out",
        "server.crt",
    )
    os.mkdir(os.path.join(tmp, "certs"))
    shutil.copy(os.path.join(tmp, "server.crt"), os.path.join(tmp, "certs", "public.crt"))
    shutil.copy(os.path.join(tmp, "server.key"), os.path.join(tmp, "certs", "private.key"))
    for name in os.listdir(os.path.join(tmp, "certs")):
        os.chmod(os.path.join(tmp, "certs", name), 0o644)
    ca_file = os.path.join(tmp, "ca.crt")
    with open(ca_file) as f:
        fixture["ca"] = f.read()

    minio_config = config("storage-minio.json")["object"]["minio"]
    image = "spcleth/serverless-benchmarks:minio-reproducibility-archive-" + minio_config["version"]
    name = "sebs-knative-storage-test-" + uuid.uuid4().hex[:12]
    docker(
        "create",
        "--name",
        name,
        "--memory",
        "1g",
        "-p",
        "127.0.0.1::9000",
        "-e",
        "MINIO_ROOT_USER=" + ACCESS_KEY,
        "-e",
        "MINIO_ROOT_PASSWORD=" + SECRET_KEY,
        image,
        "server",
        "/data",
        "--certs-dir",
        "/certs",
    )
    fixture["container"] = name
    docker("cp", os.path.join(tmp, "certs") + "/.", name + ":/certs")
    docker("start", name)
    port = int(docker("port", name, "9000/tcp").split(":")[-1])
    fixture["https"] = "localhost:%d" % port

    proxy = http.server.ThreadingHTTPServer(("127.0.0.1", 0), RecordingProxy)
    proxy.upstream_port = port
    proxy.context = ssl.create_default_context(cafile=ca_file)
    proxy.requests, proxy.fail, proxy.delay = [], {}, 0
    # A client that timed out leaves the delayed handler writing to a closed socket.
    proxy.handle_error = lambda *args: None
    threading.Thread(target=proxy.serve_forever, daemon=True).start()
    fixture["proxy"] = proxy

    client = minio.Minio(
        fixture["https"],
        ACCESS_KEY,
        SECRET_KEY,
        http_client=urllib3.PoolManager(cert_reqs="CERT_REQUIRED", ca_certs=ca_file),
    )
    deadline = time.monotonic() + 90
    while True:
        try:
            client.make_bucket(BUCKET)
            break
        except Exception:
            if time.monotonic() > deadline or "true" not in docker(
                "inspect", "-f", "{{.State.Running}}", name
            ):
                raise
            time.sleep(1)
    fixture["client"] = client


def tearDownModule():
    """Remove the container, the proxy, the temporary directory and the import path."""
    if "proxy" in fixture:
        fixture["proxy"].shutdown()
    if "container" in fixture:
        docker("rm", "-f", fixture["container"])
    if "tmp" in fixture:
        shutil.rmtree(fixture["tmp"], ignore_errors=True)
        site = os.path.join(fixture["tmp"], "site")
        if site in sys.path:
            sys.path.remove(site)


class StorageTest(unittest.TestCase):
    """Common helpers for wrapper tests."""

    def setUp(self):
        """Reset request records, injected failures and byte counters."""
        proxy = fixture["proxy"]
        proxy.requests.clear()
        proxy.fail.clear()
        proxy.delay = 0
        self.tmp = tempfile.mkdtemp(dir=fixture["tmp"])
        for key in ("STORAGE_UPLOAD_BYTES", "STORAGE_DOWNLOAD_BYTES"):
            os.environ.pop(key, None)

    def put(self, key, data):
        """Store an object directly, bypassing the wrapper."""
        fixture["client"].put_object(BUCKET, key, io.BytesIO(data), len(data))

    def get(self, key):
        """Read an object directly, bypassing the wrapper."""
        response = fixture["client"].get_object(BUCKET, key)
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()

    def methods(self):
        """Methods of the requests the proxy saw."""
        return [request[0] for request in fixture["proxy"].requests]


class Configuration(StorageTest):
    """Configuration only from MINIO_STORAGE_* variables."""

    def test_missing_endpoint_fails_at_start(self):
        """Without MINIO_STORAGE_CONNECTION_URL the wrapper refuses to start."""
        with self.assertRaisesRegex(RuntimeError, "MINIO_STORAGE_CONNECTION_URL"):
            wrapper(ACCESS_KEY=ACCESS_KEY, SECRET_KEY=SECRET_KEY)

    def test_https_with_private_ca(self):
        """HTTPS is the default; MINIO_STORAGE_CA_CERT adds the private CA."""
        client = wrapper(
            CONNECTION_URL=fixture["https"],
            CA_CERT=fixture["ca"],
            ACCESS_KEY=ACCESS_KEY,
            SECRET_KEY=SECRET_KEY,
        )
        self.put("config/https", b"over-tls")
        self.assertEqual(client.download_stream(BUCKET, "config/https"), b"over-tls")

    def test_https_default_uses_system_trust_store(self):
        """Without MINIO_STORAGE_CA_CERT, the system trust store decides."""
        settings = dict(
            CONNECTION_URL=fixture["https"], ACCESS_KEY=ACCESS_KEY, SECRET_KEY=SECRET_KEY
        )
        self.put("config/system", b"trusted")
        with self.assertRaisesRegex(Exception, "CERTIFICATE_VERIFY_FAILED"):
            wrapper(**settings).download_stream(BUCKET, "config/system")
        ca_file = os.path.join(fixture["tmp"], "ca.crt")
        with mock.patch.dict(os.environ, {"SSL_CERT_FILE": ca_file}):
            client = wrapper(**settings)
        self.assertEqual(client.download_stream(BUCKET, "config/system"), b"trusted")

    def test_plain_http_only_when_secure_is_false(self):
        """A plain-HTTP endpoint works only with MINIO_STORAGE_SECURE=false."""
        self.put("config/http", b"plain")
        settings = http_settings()
        del settings["SECURE"]
        with self.assertRaises(Exception):
            wrapper(**settings).download_stream(BUCKET, "config/http")
        self.assertEqual(
            wrapper(**http_settings()).download_stream(BUCKET, "config/http"), b"plain"
        )
        self.assertEqual(
            wrapper(**http_settings(SECURE="False")).download_stream(BUCKET, "config/http"),
            b"plain",
        )

    def test_region_is_honoured(self):
        """With a region, the client signs for it and skips the location lookup."""
        self.put("config/region", b"r")
        wrapper(**http_settings()).download_stream(BUCKET, "config/region")
        self.assertTrue(any("location" in path for _, path, _ in fixture["proxy"].requests))
        fixture["proxy"].requests.clear()
        wrapper(**http_settings(REGION="eu-test-1")).download_stream(BUCKET, "config/region")
        self.assertEqual(self.methods(), ["GET"])
        self.assertIn("/eu-test-1/s3/", fixture["proxy"].requests[0][2]["Authorization"])

    def test_get_is_retried_and_logged(self):
        """A failed GET is retried up to MINIO_STORAGE_RETRIES, and each retry is logged."""
        self.put("config/retry", b"again")
        client = wrapper(**http_settings(REGION="us-east-1", RETRIES="2"))
        fixture["proxy"].fail["GET"] = 2
        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual(client.download_stream(BUCKET, "config/retry"), b"again")
        self.assertEqual(self.methods(), ["GET"] * 3)
        self.assertEqual(len(logs.records), 2)
        self.assertIn("config/retry", logs.output[0])

        fixture["proxy"].requests.clear()
        fixture["proxy"].fail["GET"] = 3
        with self.assertRaises(Exception), self.assertLogs(level="WARNING"):
            client.download_stream(BUCKET, "config/retry")
        self.assertEqual(self.methods(), ["GET"] * 3)

    def test_default_retries_are_minio_defaults(self):
        """Without MINIO_STORAGE_RETRIES, a GET is retried five times."""
        self.put("config/default-retry", b"d")
        client = wrapper(**http_settings(REGION="us-east-1"))
        fixture["proxy"].fail["GET"] = 6
        with self.assertRaises(Exception), self.assertLogs(level="WARNING") as logs:
            client.download_stream(BUCKET, "config/default-retry")
        self.assertEqual(self.methods(), ["GET"] * 6)
        self.assertEqual(len(logs.records), 5)

    def test_upload_is_never_retried(self):
        """A failed PUT surfaces at once instead of being sent again."""
        client = wrapper(**http_settings(REGION="us-east-1"))
        fixture["proxy"].fail["PUT"] = 1
        with self.assertRaises(Exception):
            client.upload_stream(BUCKET, "config/put", io.BytesIO(b"once"))
        self.assertEqual(self.methods(), ["PUT"])

    def test_timeout_is_configurable(self):
        """MINIO_STORAGE_TIMEOUT bounds how long a request waits for the store."""
        self.put("config/slow", b"s")
        client = wrapper(**http_settings(REGION="us-east-1", TIMEOUT="1", RETRIES="0"))
        fixture["proxy"].delay = 3
        start = time.monotonic()
        with self.assertRaisesRegex(Exception, "[Tt]imed? ?out"):
            client.download_stream(BUCKET, "config/slow")
        self.assertLess(time.monotonic() - start, 2.5)
        fixture["proxy"].delay = 1.5
        client = wrapper(**http_settings(REGION="us-east-1"))
        self.assertEqual(client.download_stream(BUCKET, "config/slow"), b"s")


def counter(key):
    """Bytes counted so far in a STORAGE_*_BYTES variable."""
    return int(os.environ.get(key, "0"))


class Api(StorageTest):
    """Storage API of the cloud wrappers."""

    def setUp(self):
        """Use a wrapper that talks to MinIO through the recording proxy."""
        super().setUp()
        self.storage = wrapper(**http_settings(REGION="us-east-1"))

    def write(self, name, data):
        """Create a local file and return its path."""
        path = os.path.join(self.tmp, name)
        with open(path, "wb") as f:
            f.write(data)
        return path

    def test_upload_with_unique_name(self):
        """upload stores the file under a unique key and counts its bytes."""
        data = os.urandom(1234)
        key = self.storage.upload(BUCKET, "api/in.txt", self.write("in.txt", data))
        self.assertRegex(key, r"^api/in\.[0-9a-f]{8}\.txt$")
        self.assertEqual(self.get(key), data)
        self.assertEqual(counter("STORAGE_UPLOAD_BYTES"), 1234)

    def test_upload_keeps_name(self):
        """upload with unique_name=False stores the file under the given key."""
        path = self.write("fixed.txt", b"fixed")
        self.assertEqual(
            self.storage.upload(BUCKET, "api/fixed.txt", path, unique_name=False),
            "api/fixed.txt",
        )
        self.assertEqual(self.get("api/fixed.txt"), b"fixed")

    def test_upload_stream(self):
        """upload_stream stores a buffer, by default under a unique key."""
        key = self.storage.upload_stream(BUCKET, "api/stream.bin", io.BytesIO(b"s" * 100))
        self.assertRegex(key, r"^api/stream\.[0-9a-f]{8}\.bin$")
        self.assertEqual(self.get(key), b"s" * 100)
        self.assertEqual(counter("STORAGE_UPLOAD_BYTES"), 100)
        key = self.storage.upload_stream(
            BUCKET, "api/stream-fixed.bin", io.BytesIO(b"f"), unique_name=False
        )
        self.assertEqual(key, "api/stream-fixed.bin")
        self.assertEqual(self.get(key), b"f")

    def test_download_with_one_get(self):
        """download writes the object with a single GET and no HEAD."""
        data = os.urandom(3000)
        self.put("api/download.bin", data)
        path = os.path.join(self.tmp, "download.bin")
        self.storage.download(BUCKET, "api/download.bin", path)
        with open(path, "rb") as f:
            self.assertEqual(f.read(), data)
        self.assertEqual(self.methods(), ["GET"])
        self.assertEqual(os.listdir(self.tmp), ["download.bin"])
        self.assertEqual(counter("STORAGE_DOWNLOAD_BYTES"), 3000)

    def test_failed_download_leaves_no_file(self):
        """A failed download leaves neither the target nor a temporary file."""
        with self.assertRaises(minio.error.S3Error):
            self.storage.download(BUCKET, "api/missing", os.path.join(self.tmp, "missing"))
        self.assertEqual(os.listdir(self.tmp), [])

    def test_download_stream(self):
        """download_stream returns the object's bytes and counts them."""
        self.put("api/stream", b"streamed")
        self.assertEqual(bytes(self.storage.download_stream(BUCKET, "api/stream")), b"streamed")
        self.assertEqual(counter("STORAGE_DOWNLOAD_BYTES"), 8)

    def test_download_within_range(self):
        """download_within_range returns the inclusive byte range as text."""
        self.put("api/range", b"0123456789")
        self.assertEqual(self.storage.download_within_range(BUCKET, "api/range", 2, 5), "2345")
        self.assertEqual(fixture["proxy"].requests[0][2]["Range"], "bytes=2-5")
        self.assertEqual(counter("STORAGE_DOWNLOAD_BYTES"), 4)

    def test_download_directory(self):
        """download_directory recreates the prefix's subfolders and counts bytes once."""
        objects = {"dir/a.txt": b"a", "dir/sub/b.txt": b"bb", "dir/sub/deep/c.txt": b"ccc"}
        for key, data in objects.items():
            self.put(key, data)
        self.put("other/x.txt", b"x")
        self.storage.download_directory(BUCKET, "dir/", self.tmp)
        for key, data in objects.items():
            with open(os.path.join(self.tmp, key), "rb") as f:
                self.assertEqual(f.read(), data)
        self.assertFalse(os.path.exists(os.path.join(self.tmp, "other")))
        self.assertEqual(counter("STORAGE_DOWNLOAD_BYTES"), 6)

    def test_list_directory_beyond_one_page(self):
        """list_directory returns every key under the prefix, past 1000 objects."""
        keys = ["list/%04d" % i for i in range(1005)]
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(lambda key: self.put(key, b""), keys))
        self.put("listing-elsewhere", b"")
        self.assertEqual(sorted(self.storage.list_directory(BUCKET, "list/")), keys)
        self.assertGreaterEqual(self.methods().count("GET"), 2)

    def test_get_instance_is_shared(self):
        """get_instance creates the wrapper once."""
        module = load_wrapper()
        with mock.patch.dict(os.environ, {"MINIO_STORAGE_CONNECTION_URL": "localhost:1"}):
            self.assertIs(module.storage.get_instance(), module.storage.get_instance())


if __name__ == "__main__":
    unittest.main()

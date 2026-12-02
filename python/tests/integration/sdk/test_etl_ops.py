#
# SPDX-FileCopyrightText: Copyright (c) 2022-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

import os
import subprocess
import signal
import hashlib
import time
import unittest
import pytest
import xxhash

from requests.exceptions import ConnectionError as RequestConnectionError

from aistore.sdk import Bucket
from aistore.sdk.etl import ETLConfig
from aistore.sdk.errors import AISError, ETLDirectPutTransientError
from aistore.sdk.etl.etl_const import (
    ETL_COMM_HPUSH,
    ETL_COMM_HPULL,
    FASTAPI_CMD,
    ETL_STAGE_ABORTED,
)
from aistore.sdk.etl.webserver.fastapi_server import FastAPIServer
from aistore.sdk.types import EnvVar, ETLRuntimeSpec

from tests.integration.sdk import DEFAULT_TEST_CLIENT
from tests.utils import (
    cases,
    create_and_put_object,
    random_string,
    has_targets,
    assert_with_retries,
)
from tests.const import TEST_TIMEOUT


# pylint: disable=unused-variable,too-many-public-methods
class TestETLOps(unittest.TestCase):
    def setUp(self) -> None:
        self.client = DEFAULT_TEST_CLIENT

        self.bucket = self.client.bucket(bck_name=random_string()).create()
        self.obj_name = "temp-obj1.jpg"
        self.obj_size = 128
        _, self.content = create_and_put_object(
            client=self.client,
            bck=self.bucket.as_model(),
            obj_name=self.obj_name,
            obj_size=self.obj_size,
        )
        create_and_put_object(
            client=self.client, bck=self.bucket.as_model(), obj_name="obj2.jpg"
        )

        self.etl_name = "etl-" + random_string(5)

    def tearDown(self) -> None:
        # Try to delete the bucket
        self.bucket.delete(missing_ok=True)

        # Try to delete the initialized ETLs
        try:
            self.client.etl(self.etl_name).stop()
            self.client.etl(self.etl_name).delete()
        except AISError:
            # If the ETL was not initialized, it will raise an error
            pass

    def _calculate_xxhash(self, data, seed):
        hasher = xxhash.xxh64(seed=seed)
        hasher.update(data)
        return hasher.hexdigest()

    def _calculate_md5(self, data):
        return hashlib.md5(data).hexdigest().encode()

    @pytest.mark.etl
    def test_init_etl_class_echo(self):

        etl = self.client.etl(self.etl_name)

        @etl.init_class()
        class EchoServer(FastAPIServer):
            def transform(self, data: bytes, *_args) -> bytes:
                return data

        obj = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=self.etl_name))
            .read_all()
        )
        self.assertEqual(obj, bytes(self.content))

    @pytest.mark.etl
    def test_init_etl_class_md5(self):

        etl = self.client.etl(self.etl_name)

        @etl.init_class()
        class MD5Server(FastAPIServer):
            def transform(self, data: bytes, *_args) -> bytes:
                return hashlib.md5(data).hexdigest().encode()

        obj = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=self.etl_name))
            .read_all()
        )
        self.assertEqual(obj, self._calculate_md5(bytes(self.content)))

    @pytest.mark.etl
    def test_init_etl_class_xxhash(self):

        etl = self.client.etl(self.etl_name)

        @etl.init_class(
            comm_type=ETL_COMM_HPULL, dependencies=["xxhash"], SEED_DEFAULT="500"
        )
        class XXHash(FastAPIServer):
            def __init__(self):
                super().__init__()
                try:
                    self.default_seed = int(os.getenv("SEED_DEFAULT", "0"))
                except ValueError:
                    self.logger.warning(
                        "Invalid SEED_DEFAULT='%s', falling back to 0",
                        os.getenv("SEED_DEFAULT"),
                    )
                    self.default_seed = 0

            def transform(
                self,
                data: bytes,
                _path: str,
                etl_args: str,
            ) -> bytes:
                seed = self.default_seed
                if etl_args:
                    try:
                        seed = int(etl_args)
                    except ValueError:
                        self.logger.warning(
                            "Invalid etl_args seed=%r, using default_seed=%d",
                            etl_args,
                            self.default_seed,
                        )
                hasher = xxhash.xxh64(seed=seed)
                hasher.update(data)
                return hasher.hexdigest().encode("ascii")

        default_hashed_obj = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=self.etl_name))
            .read_all()
        )
        # 500 because of SEED_DEFAULT in the class decorator
        self.assertEqual(
            default_hashed_obj,
            self._calculate_xxhash(bytes(self.content), 500).encode("ascii"),
        )
        etl_args_hashed_obj = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=self.etl_name, args="10000"))
            .read_all()
        )
        self.assertEqual(
            etl_args_hashed_obj,
            self._calculate_xxhash(bytes(self.content), 10000).encode("ascii"),
        )

    @pytest.mark.etl
    def test_init_md5(self):
        spec_etl = self.client.etl(self.etl_name)
        spec_etl.init(image="aistorage/transformer_md5:latest")

        obj = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=spec_etl.name))
            .read_all()
        )

        self.assertEqual(obj, self._calculate_md5(bytes(self.content)))

        self.assertIsNotNone(spec_etl.view())

        temp_bck1 = self.client.bucket(random_string()).create()

        # Transform bucket with MD5
        job_id = self.bucket.transform(etl_name=spec_etl.name, to_bck=temp_bck1)
        result = self.client.job(job_id).wait_for_idle(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)

        starting_obj = self.bucket.list_objects().entries
        transformed_obj = temp_bck1.list_objects().entries

        self.assertEqual(len(starting_obj), len(transformed_obj))

        md5_obj = temp_bck1.object(self.obj_name).get_reader().read_all()
        temp_bck1.delete(missing_ok=True)
        # Verify bucket-level transformation and object-level transformation are the same
        self.assertEqual(obj, md5_obj)

    @pytest.mark.etl
    def test_inspect(self):
        etl = self.client.etl(self.etl_name)

        @etl.init_class()
        class MD5Server(FastAPIServer):
            def transform(self, data: bytes, *_args) -> bytes:
                return hashlib.md5(data).hexdigest().encode()

        original = self.bucket.object(self.obj_name).get_reader().read_all()

        job_id = self.bucket.inspect(etl_name=etl.name)
        result = self.client.job(job_id).wait_for_idle(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)
        self.assertEqual(
            original, self.bucket.object(self.obj_name).get_reader().read_all()
        )

        job_id = self.bucket.objects(obj_names=[self.obj_name]).inspect(
            etl_name=etl.name
        )
        result = self.client.job(job_id).wait_for_idle(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)
        self.assertEqual(
            original, self.bucket.object(self.obj_name).get_reader().read_all()
        )

    @pytest.mark.etl
    def test_inspect_reports_object_errors(self):
        obj_names = [f"inspect-{i}" for i in range(10)]
        for obj_name in obj_names:
            create_and_put_object(
                client=self.client,
                bck=self.bucket.as_model(),
                obj_name=obj_name,
                obj_size=self.obj_size,
            )
        failed_names = set(obj_names[1::2])

        etl = self.client.etl(self.etl_name)

        @etl.init_class()
        class ValidationServer(FastAPIServer):
            def transform(self, data: bytes, path: str, _etl_args: str) -> bytes:
                if path.rsplit("/", 1)[-1] in failed_names:
                    raise ValueError("validation failed")
                return data

        job_id = self.bucket.objects(obj_names=obj_names).inspect(etl_name=etl.name)
        result = self.client.job(job_id).wait_for_idle(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)

        etl_details = etl.view(job_id=job_id)
        self.assertIsNotNone(etl_details.obj_errors)
        error_names = sorted(e.obj_name for e in etl_details.obj_errors)
        expected_errors = sorted(
            f"{self.bucket.provider.value}://{self.bucket.name}/{obj_name}"
            for obj_name in failed_names
        )
        self.assertEqual(error_names, expected_errors)

    @pytest.mark.etl
    def test_init_echo(self):
        echo_spec_etl = self.client.etl(self.etl_name)
        echo_spec_etl.init(image="aistorage/transformer_echo:latest")

        temp_bck2 = self.client.bucket(random_string()).create()

        # Transform bucket with echo
        job_id = self.bucket.transform(
            etl_name=self.etl_name,
            to_bck=temp_bck2,
            ext={"jpg": "txt"},
        )
        result = self.client.job(job_id).wait_for_idle(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)

        # Verify extension rename
        for obj_iter in temp_bck2.list_objects().entries:
            self.assertEqual(obj_iter.name.split(".")[1], "txt")

        echo_obj = temp_bck2.object("temp-obj1.txt").get_reader().read_all()
        original_obj = self.bucket.object(self.obj_name).get_reader().read_all()

        self.assertEqual(echo_obj, original_obj, "Echo transformation failed")

        # Transform w/ non-existent ETL name raises exception
        with self.assertRaises(AISError):
            self.bucket.transform(
                etl_name="faulty-name",
                to_bck=Bucket(random_string(), self.bucket.client),
            )

        temp_bck2.delete(missing_ok=True)

    @pytest.mark.etl
    def test_etl_apis_stress(self):
        num_objs = 200
        content = {}
        for i in range(num_objs):
            obj_name = f"obj{i}"
            _, content[obj_name] = create_and_put_object(
                client=self.client, bck=self.bucket.as_model(), obj_name=obj_name
            )

        md5_hpush_etl = self.client.etl(self.etl_name)

        @md5_hpush_etl.init_class()
        class MD5Server(FastAPIServer):
            def transform(self, data: bytes, *_args) -> bytes:
                return hashlib.md5(data).hexdigest().encode()

        job_id = self.bucket.transform(
            etl_name=md5_hpush_etl.name,
            to_bck=Bucket("transformed-etl-hpush", self.bucket.client),
        )
        result = self.client.job(job_id).wait_for_idle(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)

        for key, value in content.items():
            transformed_obj_hpush = (
                self.bucket.object(key)
                .get_reader(etl=ETLConfig(name=self.etl_name))
                .read_all()
            )
            self.assertEqual(self._calculate_md5(bytes(value)), transformed_obj_hpush)

    @pytest.mark.etl
    def test_etl_with_various_sizes(self):
        obj_sizes = [128, 1024, 1048576]

        for obj_size in obj_sizes:
            obj_name = f"obj-{obj_size}.jpg"
            _, content = create_and_put_object(
                client=self.client,
                bck=self.bucket.as_model(),
                obj_name=obj_name,
                obj_size=obj_size,
            )

            etl = self.client.etl(self.etl_name)

            @etl.init_class()
            class MD5Server(FastAPIServer):
                def transform(self, data: bytes, *_args) -> bytes:
                    return hashlib.md5(data).hexdigest().encode()

            obj = (
                self.bucket.object(obj_name)
                .get_reader(etl=ETLConfig(etl.name))
                .read_all()
            )
            self.assertEqual(obj, self._calculate_md5(bytes(content)))
            try:
                etl.stop()
                etl.delete()
            except AISError:
                # If the ETL was not initialized, it will raise an error
                pass

    @pytest.mark.etl
    @cases(ETL_COMM_HPUSH, ETL_COMM_HPULL)
    def test_etl_args(self, communication_type):
        """
        Test ETL with different communication types: HPUSH, HPULL.
        """
        spec_etl = self.client.etl(self.etl_name)
        spec_etl.init(
            image="aistorage/transformer_hash_with_args:latest",
            comm_type=communication_type,
            SEED_DEFAULT="0",
        )

        # Function to calculate xxhash
        def calculate_xxhash(data, seed):
            hasher = xxhash.xxh64(seed=seed)
            hasher.update(data)
            return hasher.hexdigest()

        # Default hash (seed = 0)
        default_hash = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=spec_etl.name))
            .read_all()
        )
        self.assertEqual(
            default_hash.decode(), calculate_xxhash(bytes(self.content), 0)
        )

        # Hash with seed = 10000
        seed = 10000
        new_hash = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=spec_etl.name, args=seed))
            .read_all()
        )
        self.assertEqual(new_hash.decode(), calculate_xxhash(bytes(self.content), seed))

        # Ensure hashes are different
        self.assertNotEqual(default_hash, new_hash)

        spec_etl_details = spec_etl.view()
        self.assertIsNotNone(spec_etl_details)
        self.assertEqual(spec_etl_details.init_msg.name, self.etl_name)
        self.assertEqual(
            spec_etl_details.init_msg.communication, f"{communication_type}://"
        )
        self.assertEqual(
            spec_etl_details.init_msg.runtime.image,
            "aistorage/transformer_hash_with_args:latest",
        )

        # Need to add this because of @cases decorator
        try:
            spec_etl.stop()
            spec_etl.delete()
        except AISError:
            # If the ETL was not initialized, it will raise an error
            pass

    @pytest.mark.etl
    @unittest.skipIf(not has_targets(2), "Test requires more than one target")
    def test_etl_concurrent_workers(self):
        dst_bck = self.client.bucket(random_string()).create()

        etl = self.client.etl(self.etl_name)

        @etl.init_class()
        class MD5Server(FastAPIServer):
            def __init__(self):
                super().__init__()
                self.md5_hash = hashlib.md5()

            def transform(self, data: bytes, *_args) -> bytes:
                self.md5_hash.update(data)
                return self.md5_hash.digest()

        num_workers = 10
        job_id = self.bucket.transform(
            etl_name=etl.name,
            to_bck=dst_bck,
            num_workers=num_workers,
        )

        job = self.client.job(job_id)
        result = job.wait_for_idle(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)
        self.assertEqual(num_workers, job.get_details().get_num_workers())

        self.assertEqual(2, len(dst_bck.list_all_objects()))

    @pytest.mark.etl
    def test_etl_init_hello_world(self):
        etl = self.client.etl(self.etl_name)

        etl.init(
            image="aistorage/transformer_hello_world:latest",
            command=FASTAPI_CMD,
        )
        obj = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=etl.name))
            .read_all()
        )
        self.assertEqual(
            obj, b"Hello World!", "ETL initialization with image and command failed"
        )
        etl_details = etl.view()
        self.assertIsNotNone(etl_details)
        self.assertEqual(etl_details.init_msg.name, self.etl_name)
        self.assertEqual(
            etl_details.init_msg.runtime.image,
            "aistorage/transformer_hello_world:latest",
        )
        self.assertEqual(etl_details.init_msg.runtime.command, FASTAPI_CMD)

    @pytest.mark.etl
    def test_etl_init_hash_with_args(self):
        etl = self.client.etl(self.etl_name)

        etl.init(
            image="aistorage/transformer_hash_with_args:latest",
            command=FASTAPI_CMD,
            SEED_DEFAULT=500,
        )
        obj = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=etl.name))
            .read_all()
        )

        # Function to calculate xxhash
        def calculate_xxhash(data, seed):
            hasher = xxhash.xxh64(seed=seed)
            hasher.update(data)
            return hasher.hexdigest()

        self.assertEqual(obj.decode(), calculate_xxhash(bytes(self.content), 500))

        # different seed
        seed = 10000
        new_obj = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=etl.name, args=seed))
            .read_all()
        )
        self.assertEqual(new_obj.decode(), calculate_xxhash(bytes(self.content), seed))

        etl_details = etl.view()
        self.assertIsNotNone(etl_details)
        self.assertEqual(etl_details.init_msg.name, self.etl_name)
        runtime = etl_details.init_msg.runtime
        self.assertIsNotNone(runtime)
        self.assertIsInstance(runtime, ETLRuntimeSpec)
        self.assertEqual(
            runtime.image,
            "aistorage/transformer_hash_with_args:latest",
        )
        self.assertEqual(etl_details.init_msg.runtime.command, FASTAPI_CMD)
        self.assertEqual(
            etl_details.init_msg.runtime.env[0],
            EnvVar(name="SEED_DEFAULT", value="500"),
        )

    @pytest.mark.etl
    def test_etl_context_manager_cleanup(self):

        with self.client.etl(self.etl_name) as etl:

            @etl.init_class()
            class EchoServer(FastAPIServer):
                def transform(self, data: bytes, *_args) -> bytes:
                    return data

            # Read the object through the ETL to ensure it's running
            obj = (
                self.bucket.object(self.obj_name)
                .get_reader(etl=ETLConfig(name=etl.name))
                .read_all()
            )
            self.assertEqual(obj, bytes(self.content))

        # After context exit, view() or read should fail
        with self.assertRaises(AISError):
            self.client.etl(self.etl_name).view()

    @pytest.mark.etl
    def test_etl_with_transform_errors(self):
        src_bck = self.client.bucket(random_string()).create()
        for i in range(9):
            src_bck.object(str(i)).get_writer().put_content(b"hello, world!")

        etl = self.client.etl(self.etl_name)

        @etl.init_class()
        class ETLWithTransformErrors(FastAPIServer):
            def transform(self, data: bytes, path: str, etl_args: str) -> bytes:
                if int(path[-1]) > 5:
                    raise ValueError("Skip processing for objects with path > 5")
                return data.upper()

        dst_bck = self.client.bucket(random_string()).create()

        job_id = src_bck.transform(
            etl_name=etl.name,
            to_bck=dst_bck,
            cont_on_err=True,  # Allow continuation despite errors
        )
        job = self.client.job(job_id)
        result = job.wait(timeout=TEST_TIMEOUT)
        self.assertFalse(result.success, "Job should have failed")
        self.assertIsNotNone(result.error)

        etl_details = etl.view(job_id=job_id)
        self.assertIsNotNone(etl_details.obj_errors)
        error_names = sorted(e.obj_name for e in etl_details.obj_errors)
        expected_errors = sorted(
            [f"{src_bck.provider.value}://{src_bck.name}/{i}" for i in range(6, 9)]
        )
        self.assertEqual(error_names, expected_errors)

    def _register_crypto_server(self, etl, os_packages=None):
        """
        Helper that registers and returns a CryptoServer ETL for encrypt/decrypt via openssl.
        """
        decorator_kwargs = {}
        if os_packages is not None:
            decorator_kwargs["os_packages"] = os_packages

        @etl.init_class(**decorator_kwargs)
        class CryptoServer(FastAPIServer):
            """
            ETL Webserver that encrypts/decrypts each object on the fly
            using AES-256-CBC via the `openssl` CLI.
            """

            def transform(self, data: bytes, path: str, etl_args: str) -> bytes:
                if etl_args not in ("encrypt", "decrypt"):
                    raise ValueError("Mode must be 'encrypt' or 'decrypt'")

                cmd = [
                    "openssl",
                    "enc",
                    "-aes-256-cbc",
                    "-salt",
                    "-pbkdf2",
                    "-iter",
                    "100000",
                    "-pass",
                    "pass:12345",
                ]
                if etl_args == "encrypt":
                    cmd.append("-base64")
                else:
                    cmd.extend(["-d", "-base64"])

                proc = subprocess.run(
                    cmd,
                    input=data,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    check=True,
                )
                return proc.stdout

        return CryptoServer

    @pytest.mark.etl
    def test_etl_with_os_packages(self):
        etl = self.client.etl(self.etl_name)
        self._register_crypto_server(etl, os_packages=["openssl"])
        # Read the object through the ETL to ensure it's running
        encrypted_text = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=etl.name, args="encrypt"))
            .read_all()
        )
        self.assertIsNotNone(encrypted_text)
        self.assertNotEqual(encrypted_text, bytes(self.content))

        self.bucket.object("encrypted-" + self.obj_name).get_writer().put_content(
            encrypted_text
        )

        decypted_text = (
            self.bucket.object("encrypted-" + self.obj_name)
            .get_reader(etl=ETLConfig(name=etl.name, args="decrypt"))
            .read_all()
        )
        self.assertEqual(decypted_text, bytes(self.content))

    @pytest.mark.etl
    def test_etl_with_missing_os_packages(self):
        etl = self.client.etl(self.etl_name)
        self._register_crypto_server(etl)

        with self.assertRaises(AISError):
            # Read the object through the ETL to ensure it's running
            self.bucket.object(self.obj_name).get_reader(
                etl=ETLConfig(name=etl.name, args="encrypt")
            ).read_all()

    @pytest.mark.etl
    def test_init_etl_class_direct_file_access(self):
        """
        Verify that direct_file_access=True causes transform() to receive the
        object's local filesystem path as str (not bytes). The transform reads
        the file directly and returns its content; the caller asserts the result
        matches the original object bytes.
        """
        etl = self.client.etl(self.etl_name)

        @etl.init_class(direct_file_access=True)
        class DirectFileAccessServer(FastAPIServer):
            def transform(self, data, _path, _etl_args) -> bytes:
                if not isinstance(data, str):
                    raise TypeError(f"Expected str filepath, got {type(data).__name__}")
                self.logger.info("direct_file_access filepath: %s", data)
                basename = os.path.basename(data)
                if basename != os.path.basename(_path):
                    raise ValueError(
                        f"Filepath basename {basename!r} does not match "
                        f"object name {os.path.basename(_path)!r}"
                    )
                with open(data, "rb") as f:
                    return f.read()

        result = (
            self.bucket.object(self.obj_name)
            .get_reader(etl=ETLConfig(name=self.etl_name))
            .read_all()
        )
        self.assertEqual(result, bytes(self.content))

    @pytest.mark.etl
    def test_etl_503_retry_contract_error_surfaced(self):
        """
        ETL → AIS retry contract: when the ETL webserver bails on a transient
        direct-put failure without trying locally, it surfaces HTTP 503 +
        `Ais-Etl-Retry-Reason: direct-put-transient`. AIS replays the PUT
        against the LOM-backed (replayable) source up to the soft-retry budget
        (see `retryConnSoftErr` in `ext/etl/communicator.go`). Once the budget
        is exhausted, the error must surface to the client.

        Mechanics (per-attempt retry handling) are covered in
        `ext/etl/comm_internal_test.go`; this test validates the contract
        end-to-end with the FastAPI webserver and a real cluster.
        """
        src_bck = self.client.bucket(random_string()).create()
        src_bck.object("obj1").get_writer().put_content(b"payload")

        etl = self.client.etl(self.etl_name)

        @etl.init_class()
        class AlwaysBailServer(FastAPIServer):
            # Every transform raises the transient direct-put error with
            # `bail_without_local_retry=True`, which makes the FastAPI server
            # respond with 503 + `Ais-Etl-Retry-Reason: direct-put-transient`.
            def transform(self, data: bytes, *_args) -> bytes:
                raise ETLDirectPutTransientError(
                    "http://stub",
                    RuntimeError("simulated transient bail"),
                    bail_without_local_retry=True,
                )

        dst_bck = self.client.bucket(random_string()).create()
        try:
            job_id = src_bck.transform(
                etl_name=etl.name,
                to_bck=dst_bck,
                cont_on_err=True,
            )
            result = self.client.job(job_id).wait(timeout=TEST_TIMEOUT)
            self.assertFalse(
                result.success,
                "Transform should fail after the ETL retry budget is exhausted",
            )
            self.assertIsNotNone(result.error)

            etl_details = etl.view(job_id=job_id)
            self.assertIsNotNone(etl_details.obj_errors)
            self.assertGreater(
                len(etl_details.obj_errors),
                0,
                "Expected per-object error surfaced through etl.view()",
            )
        finally:
            src_bck.delete(missing_ok=True)
            dst_bck.delete(missing_ok=True)

    @pytest.mark.etl
    def test_etl_pod_runtime_failure(self):
        etl = self.client.etl(self.etl_name)

        @etl.init_class()
        class PodFailureServer(FastAPIServer):
            def transform(self, data: bytes, *_args):
                os.kill(1, signal.SIGTERM)  # Intentionally terminate the pod

        # Attempt to read the object through the ETL, which should cause the pod to terminate
        # The operation may or may not raise an exception, so we allow both outcomes.
        try:
            self.bucket.object(self.obj_name).get_reader(
                etl=ETLConfig(name=etl.name)
            ).read_all()
        except (RequestConnectionError, AISError):
            pass

        # Assert that the ETL has reached the abort stage
        # Needs to wait and retry for a while for the proxy notification to propagate
        def assertion_fn():
            ls = self.client.cluster().list_etls(stages=[ETL_STAGE_ABORTED])
            self.assertEqual(len(ls), 1, "Expected one ETL in aborted state")
            self.assertEqual(ls[0].id, self.etl_name, "ETL name does not match")

        assert_with_retries(assertion_fn)

    @pytest.mark.etl
    def test_etl_obj_timeout(self):
        """
        Verify obj_timeout behavior with a slow transformer (5-second artificial delay).

        Case 1 — obj_timeout shorter than delay (2s < 5s):
            The target gives up after one attempt; the error message must contain "timeout".

        Case 2 — obj_timeout longer than delay (30s > 5s):
            The transform completes successfully and returns the expected data.
        """
        delay_secs = 5

        class SlowServer(FastAPIServer):
            def transform(self, data: bytes, *_args) -> bytes:
                time.sleep(delay_secs)
                return data

        # --- Case 1: obj_timeout fires before transform finishes ---
        etl = self.client.etl(self.etl_name)

        @etl.init_class(obj_timeout="2s")
        class SlowServerTimeout(SlowServer):
            pass

        with self.assertRaises((AISError, Exception)) as ctx:
            self.bucket.object(self.obj_name).get_reader(
                etl=ETLConfig(name=etl.name)
            ).read_all()

        self.assertIn(
            "timeout",
            str(ctx.exception).lower(),
            f"Expected a timeout error, got: {ctx.exception}",
        )

        self.client.etl(self.etl_name).stop()
        self.client.etl(self.etl_name).delete()

        # --- Case 2: obj_timeout is generous enough — transform completes ---
        etl_name_ok = "etl-" + random_string(5)
        etl_ok = self.client.etl(etl_name_ok)

        @etl_ok.init_class(obj_timeout="30s")
        class SlowServerOK(SlowServer):
            pass

        try:
            result = (
                self.bucket.object(self.obj_name)
                .get_reader(etl=ETLConfig(name=etl_ok.name))
                .read_all()
            )
            self.assertEqual(result, bytes(self.content))
        finally:
            etl_ok.stop()
            etl_ok.delete()

    @pytest.mark.etl
    def test_etl_logs(self):
        """Test that Etl.logs() returns logs from running ETL pods, including init-time logs."""
        init_msg = "EchoServer initialized successfully"
        etl = self.client.etl(self.etl_name)

        @etl.init_class()
        class EchoServer(FastAPIServer):
            def __init__(self):
                super().__init__()
                self.logger.info(init_msg)

            def transform(self, data: bytes, *_args) -> bytes:
                return data

        # Fetch logs from all targets
        logs = etl.logs()
        self.assertIsInstance(logs, list)
        self.assertGreater(len(logs), 0)

        for entry in logs:
            self.assertTrue(entry.target_id)
            self.assertIsInstance(entry.logs, str)

        # Verify init-time log message is captured
        all_logs = "\n".join(entry.logs for entry in logs)
        self.assertIn(init_msg, all_logs)

        # Fetch logs from a specific target
        target_id = logs[0].target_id
        single = etl.logs(target_id=target_id)
        self.assertEqual(len(single), 1)
        self.assertEqual(single[0].target_id, target_id)

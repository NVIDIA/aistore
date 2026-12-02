#
# SPDX-FileCopyrightText: Copyright (c) 2022-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
"""
Test class for AIStore PyTorch Plugin
"""

import os
import unittest
import multiprocessing
from pathlib import Path
from torch.utils.data import DataLoader

from tests.integration import CLUSTER_ENDPOINT
from tests.integration.sdk import DEFAULT_TEST_CLIENT
from tests.utils import (
    create_and_put_object,
    random_string,
    cleanup_local,
    create_archive,
)

from aistore.sdk.dataset.data_shard import DataShard
from aistore.pytorch import (
    AISMapDataset,
    AISIterDataset,
    AISMultiShardStream,
    AISShardReader,
)
from aistore.pytorch.batch_iter_dataset import AISBatchIterDataset
from aistore.sdk.enums import Colocation
from aistore.sdk.errors import ErrObjNotFound


# Module-level subclasses for the multiprocessing dataloader tests. Local
# (test-method-scoped) classes can't be pickled, which fails under Python
# 3.14's `forkserver` default start method on POSIX.
class _PidTrackingIterDataset(AISIterDataset):
    """AISIterDataset that records each worker's PID into a shared proxy list."""

    def __init__(self, *, pid_list, **kwargs):
        super().__init__(**kwargs)
        self._pid_list = pid_list

    def __iter__(self):
        self._pid_list.append(os.getpid())
        return super().__iter__()


class _PidTrackingMapDataset(AISMapDataset):
    """AISMapDataset that records each worker's PID into a shared proxy list."""

    def __init__(self, *, pid_list, **kwargs):
        super().__init__(**kwargs)
        self._pid_list = pid_list

    def __getitem__(self, index):
        self._pid_list.append(os.getpid())
        return super().__getitem__(index)


class TestPytorchPlugin(unittest.TestCase):
    """Integration tests for the PyTorch plugin"""

    def setUp(self) -> None:
        self.client = DEFAULT_TEST_CLIENT
        self.bck = self.client.bucket(random_string())
        self.bck.create()
        self.local_test_files = (
            Path().absolute().joinpath("pytorch-plugin-test-" + random_string(8))
        )

    def tearDown(self) -> None:
        self.bck.delete(missing_ok=True)
        cleanup_local(str(self.local_test_files))

    # ----------------------
    # Shared helper methods
    # ----------------------

    def create_test_objects(self, count: int) -> dict:
        content_dict = {}
        for i in range(count):
            obj_name = f"temp/obj{i}"
            _, content = create_and_put_object(
                self.client, bck=self.bck.as_model(), obj_name=obj_name
            )
            content_dict[obj_name] = content
        return content_dict

    def verify_dataset_output(self, received: dict, expected: dict):
        self.assertEqual(len(received), len(expected))
        for k, v in received.items():
            self.assertEqual(v, expected[k])

    def get_pid_list(self):
        return multiprocessing.Manager().list()

    # ----------------------
    # Core dataset tests
    # ----------------------

    def test_ais_dataset(self):
        content_dict = self.create_test_objects(10)
        dataset = AISMapDataset(ais_source_list=[self.bck])

        self.assertEqual(len(dataset), len(content_dict))
        for obj_name in content_dict:
            name, content = dataset[list(content_dict).index(obj_name)]
            self.assertEqual(name, obj_name)
            self.assertEqual(content, content_dict[obj_name])

    def test_ais_iter_dataset(self):
        content_dict = self.create_test_objects(10)
        dataset = AISIterDataset(ais_source_list=self.bck)

        self.assertEqual(len(dataset), len(content_dict))
        for i, (name, content) in enumerate(dataset):
            self.assertEqual(name, f"temp/obj{i}")
            self.assertEqual(content, content_dict[name])

    # ----------------------
    # Dataloader tests
    # ----------------------

    def test_ais_iter_dataloader(self):
        content_dict = self.create_test_objects(10)
        dataset = AISIterDataset(ais_source_list=self.bck)
        dataloader = DataLoader(dataset, batch_size=1, shuffle=False, num_workers=4)

        received = {}
        for obj_name, content in dataloader:
            received[obj_name[0]] = content[0]

        self.verify_dataset_output(received, content_dict)

    def test_ais_map_dataloader(self):
        content_dict = self.create_test_objects(10)
        dataset = AISMapDataset(ais_source_list=self.bck)
        dataloader = DataLoader(dataset, batch_size=1, shuffle=False, num_workers=4)

        received = {}
        for obj_name, content in dataloader:
            received[obj_name[0]] = content[0]

        self.verify_dataset_output(received, content_dict)

    def test_ais_iter_dataloader_multiprocessing(self):
        content_dict = self.create_test_objects(10)
        pid_list = self.get_pid_list()

        dataset = _PidTrackingIterDataset(pid_list=pid_list, ais_source_list=self.bck)
        dataloader = DataLoader(dataset, batch_size=1, shuffle=False, num_workers=4)

        received = {}
        for obj_name, content in dataloader:
            received[obj_name[0]] = content[0]

        self.verify_dataset_output(received, content_dict)
        self.assertGreater(
            len(set(pid_list)), 1, f"Expected multiple worker PIDs: {pid_list}"
        )

    def test_ais_map_dataloader_multiprocessing(self):
        content_dict = self.create_test_objects(10)
        pid_list = self.get_pid_list()

        dataset = _PidTrackingMapDataset(pid_list=pid_list, ais_source_list=self.bck)
        dataloader = DataLoader(dataset, batch_size=1, shuffle=False, num_workers=4)

        received = {}
        for obj_name, content in dataloader:
            received[obj_name[0]] = content[0]

        self.verify_dataset_output(received, content_dict)
        self.assertGreater(
            len(set(pid_list)), 1, f"Expected multiprocessing, got PIDs: {pid_list}"
        )

    # ----------------------
    # Sharded dataset tests
    # ----------------------

    def test_multishard_stream(self):
        self.local_test_files.mkdir()
        # Create two shards and store them in the bucket
        shard1_content_dict = {
            "file1.txt": b"Content of file one",
            "file2.txt": b"Content of file two",
            "file3.txt": b"Content of file three",
        }
        shard1_archive_name = "test_multishard_shard1.tar"
        shard1_archive_path = self.local_test_files.joinpath(shard1_archive_name)
        create_archive(shard1_archive_path, shard1_content_dict)
        shard1_obj = self.bck.object(obj_name=shard1_archive_name)
        shard1_obj.get_writer().put_file(shard1_archive_path)
        self.bck.object(obj_name=shard1_archive_name + "-1.tar").get_writer().put_file(
            shard1_archive_path
        )

        shard2_content_dict = {
            "file1.cls": b"1",
            "file2.cls": b"2",
            "file3.cls": b"3",
        }
        shard2_archive_name = "test_multishard_shard2.tar"
        shard2_archive_path = self.local_test_files.joinpath(shard2_archive_name)
        create_archive(shard2_archive_path, shard2_content_dict)
        shard2_obj = self.bck.object(obj_name=shard2_archive_name)
        shard2_obj.get_writer().put_file(shard2_archive_path)

        shard1 = DataShard(
            client_url=CLUSTER_ENDPOINT,
            bucket_name=self.bck.name,
            prefix="test_multishard_shard1.tar",
        )
        shard2 = DataShard(
            client_url=CLUSTER_ENDPOINT,
            bucket_name=self.bck.name,
            prefix="test_multishard_shard2.tar",
        )
        dataset = AISMultiShardStream(data_sources=[shard1, shard2])
        combined_content = list(
            zip(shard1_content_dict.values(), shard2_content_dict.values())
        )

        self.assertEqual(list(dataset), combined_content)

    def test_shard_reader(self):
        self.local_test_files.mkdir()

        def prepare_shard(content_dict, name):
            path = self.local_test_files.joinpath(name)
            create_archive(path, content_dict)
            obj = self.bck.object(obj_name=name)
            obj.get_writer().put_file(path)

        shard1_data = {
            "sample_1.cls": b"Class content of sample one",
            "sample_1.jpg": b"Jpg content of sample one",
            "sample_1.png": b"Png content of sample one",
            "sample_2.cls": b"Class content of sample two",
            "sample_2.jpg": b"Jpg content of sample two",
            "sample_2.png": b"Png content of sample two",
        }

        shard2_data = {
            "sample_3.cls": b"Class content of sample three",
            "sample_3.jpg": b"Jpg content of sample three",
            "sample_3.png": b"Png content of sample three",
            "sample_4.cls": b"Class content of sample four",
            "sample_4.jpg": b"Jpg content of sample four",
            "sample_4.png": b"Png content of sample four",
        }

        prepare_shard(shard1_data, "shard1.tar")
        prepare_shard(shard2_data, "shard2.tar")

        expected = [
            {
                "cls": shard1_data["sample_1.cls"],
                "jpg": shard1_data["sample_1.jpg"],
                "png": shard1_data["sample_1.png"],
            },
            {
                "cls": shard1_data["sample_2.cls"],
                "jpg": shard1_data["sample_2.jpg"],
                "png": shard1_data["sample_2.png"],
            },
            {
                "cls": shard2_data["sample_3.cls"],
                "jpg": shard2_data["sample_3.jpg"],
                "png": shard2_data["sample_3.png"],
            },
            {
                "cls": shard2_data["sample_4.cls"],
                "jpg": shard2_data["sample_4.jpg"],
                "png": shard2_data["sample_4.png"],
            },
        ]

        sample_names = ["sample_1", "sample_2", "sample_3", "sample_4"]

        shard_reader = AISShardReader(
            bucket_list=[self.bck], prefix_map={self.bck: "shard1.tar"}
        )
        self.assertEqual(len(shard_reader), 2)
        for i, (basename, sample) in enumerate(shard_reader):
            self.assertEqual(basename, sample_names[i])
            self.assertEqual(sample, expected[i])

        shard_reader = AISShardReader(bucket_list=[self.bck])
        self.assertEqual(len(shard_reader), 4)
        for i, (basename, sample) in enumerate(shard_reader):
            self.assertEqual(basename, sample_names[i])
            self.assertEqual(sample, expected[i])

    def test_ais_batch_iter_dataset(self):
        content_dict = self.create_test_objects(10)
        dataset = AISBatchIterDataset(
            ais_source_list=self.bck,
            client=self.client,
        )

        results = {}
        for name, content in dataset:
            results[name] = content

        self.verify_dataset_output(results, content_dict)

    def test_ais_batch_iter_dataset_errors(self):
        obj = self.bck.object("valid.txt")
        obj.get_writer().put_content(b"valid data")
        objects = [self.bck.object("missing.txt"), obj]
        for output_format in (".tar", ".zip"):
            with self.subTest(output_format=output_format):
                dataset = AISBatchIterDataset(
                    self.bck, self.client, output_format=output_format, streaming=False
                )
                # Missing objects can fail the request or arrive as entry errors.
                with self.assertRaisesRegex(
                    (ErrObjNotFound, RuntimeError), r"missing\.txt.*does not exist"
                ):
                    list(dataset._process_batch(objects))

                dataset.streaming = True
                dataset.cont_on_err = True
                with self.assertLogs(
                    "aistore.pytorch.batch_iter_dataset", level="WARNING"
                ) as logs:
                    self.assertEqual(
                        list(dataset._process_batch(objects)),
                        [(obj.name, b"valid data")],
                    )
                self.assertIn("Skipping missing.txt:", logs.output[0])

    def test_ais_batch_iter_dataset_colocation(self):
        """Implemented colocation levels return correct data; unimplemented raises."""
        content_dict = self.create_test_objects(10)

        for coloc in (Colocation.NONE, Colocation.TARGET_AWARE):
            with self.subTest(colocation=coloc.name):
                dataset = AISBatchIterDataset(
                    ais_source_list=self.bck,
                    client=self.client,
                    colocation=coloc,
                )
                results = {name: data for name, data in dataset}
                self.verify_dataset_output(results, content_dict)

        with self.subTest(colocation="TARGET_AND_SHARD_AWARE"):
            with self.assertRaises(NotImplementedError):
                list(
                    AISBatchIterDataset(
                        ais_source_list=self.bck,
                        client=self.client,
                        colocation=Colocation.TARGET_AND_SHARD_AWARE,
                    )
                )

    def _create_multi_source_objects(self, num_sources: int, objects_per_source: int):
        """Create num_sources extra buckets with objects_per_source objects each.
        Returns (buckets, content_dict). Caller is responsible for cleanup.
        Cleans up any partially-created buckets if setup fails."""
        buckets = []
        content_dict = {}
        try:
            for i in range(num_sources):
                bck = self.client.bucket(f"{self.bck.name}-src{i}")
                bck.create()
                buckets.append(bck)
                for j in range(objects_per_source):
                    obj_name = f"src{i}_obj{j}"
                    _, content = create_and_put_object(
                        self.client, bck=bck.as_model(), obj_name=obj_name
                    )
                    content_dict[obj_name] = content
        except Exception:
            for bck in buckets:
                bck.delete(missing_ok=True)
            raise
        return buckets, content_dict

    def test_ais_iter_dataset_preload_multi_source(self):
        buckets = []
        try:
            buckets, content_dict = self._create_multi_source_objects(
                num_sources=2, objects_per_source=5
            )
            dataset = AISIterDataset(
                ais_source_list=buckets,
                partition_sources_by_worker=True,
            )
            results = {name: data for name, data in dataset}
            self.verify_dataset_output(results, content_dict)
        finally:
            for bck in buckets:
                bck.delete(missing_ok=True)

    def test_ais_batch_iter_dataset_preload_multi_source(self):
        buckets = []
        try:
            buckets, content_dict = self._create_multi_source_objects(
                num_sources=2, objects_per_source=5
            )
            dataset = AISBatchIterDataset(
                ais_source_list=buckets,
                client=self.client,
                partition_sources_by_worker=True,
            )
            results = {name: data for name, data in dataset}
            self.verify_dataset_output(results, content_dict)
        finally:
            for bck in buckets:
                bck.delete(missing_ok=True)

    def test_ais_iter_dataloader_preload_multi_source(self):
        num_workers = 4
        buckets = []
        try:
            buckets, content_dict = self._create_multi_source_objects(
                num_sources=num_workers, objects_per_source=5
            )
            dataset = AISIterDataset(
                ais_source_list=buckets,
                partition_sources_by_worker=True,
            )
            loader = DataLoader(
                dataset,
                num_workers=num_workers,
                batch_size=None,
            )
            samples = list(loader)
            names = [name for name, _ in samples]
            self.assertEqual(
                len(samples), len(content_dict), "wrong total sample count"
            )
            self.assertEqual(len(set(names)), len(names), "duplicate samples emitted")
            self.verify_dataset_output(dict(samples), content_dict)
        finally:
            for bck in buckets:
                bck.delete(missing_ok=True)

    def test_ais_batch_iter_dataloader_preload_multi_source(self):
        num_workers = 4
        buckets = []
        try:
            buckets, content_dict = self._create_multi_source_objects(
                num_sources=num_workers, objects_per_source=5
            )
            dataset = AISBatchIterDataset(
                ais_source_list=buckets,
                client=self.client,
                partition_sources_by_worker=True,
            )
            loader = DataLoader(
                dataset,
                num_workers=num_workers,
                batch_size=None,
            )
            samples = list(loader)
            names = [name for name, _ in samples]
            self.assertEqual(
                len(samples), len(content_dict), "wrong total sample count"
            )
            self.assertEqual(len(set(names)), len(names), "duplicate samples emitted")
            self.verify_dataset_output(dict(samples), content_dict)
        finally:
            for bck in buckets:
                bck.delete(missing_ok=True)


if __name__ == "__main__":
    unittest.main()

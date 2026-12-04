#
# SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
import itertools
import random
import time

from pyaisloader.client_config import client
from pyaisloader.utils.bucket_utils import (
    add_one_object,
    bucket_exists,
    bucket_obj_count,
    bucket_size,
)
from pyaisloader.utils.cli_utils import (
    bold,
    confirm,
    confirm_continue,
    print_caution,
    print_in_progress,
    print_sep,
    print_success,
    terminate,
    underline,
)
from pyaisloader.utils.concurrency_utils import multiworker_deploy
from pyaisloader.utils.parse_utils import format_size, format_time
from pyaisloader.utils.random_utils import generate_bytes, generate_random_str
from pyaisloader.utils.stat_utils import combine_results, print_results

from aistore.sdk.etl.etl_config import ETLConfig
from aistore.sdk.provider import Provider


class BenchmarkStats:
    def __init__(self):
        self.total_op_bytes = 0
        self.total_op_time = 0
        self.total_ops = 0
        self.latencies = []
        self.objs_created = []

    def update(self, size, latency, obj_name=None):
        self.total_ops += 1
        self.total_op_bytes += size
        self.latencies.append(latency)
        self.total_op_time += latency
        if obj_name:
            self.objs_created.append(obj_name)

    def produce_stats(self):
        self.latencies = self.latencies or [0]  # To avoid division by zero
        self.result = {
            "ops": self.total_ops,
            "bytes": self.total_op_bytes,
            "time": self.total_op_time,
            "throughput": (
                self.total_op_bytes / self.total_op_time
                if self.total_op_time != 0
                else 0
            ),
            "latency_min": min(self.latencies),
            "latency_avg": sum(self.latencies) / len(self.latencies),
            "latency_max": max(self.latencies),
        }


class Benchmark:
    """Abstract class for all benchmarks"""

    def __init__(self, bucket_model, workers, cleanup, assume_yes=False):
        self.bucket_model = bucket_model
        self.workers = workers
        self.cleanup = cleanup
        self.assume_yes = assume_yes
        self.objs_created = []
        self.etls_created = []
        # Track for intelligent clean-up (deletes bucket if bucket was created by benchmark, otherwise only deletes objects in bucket created by benchmark)
        self.bck_created = False

        self.setup()

    @property
    def client(self):
        return client

    @property
    def bucket(self):
        return self.client.bucket(
            self.bucket_model.name,
            self.bucket_model.provider,
            self.bucket_model.namespace,
        )

    def run(self, *args, **kwargs):
        raise NotImplementedError("This method should be implemented by subclasses.")

    def setup(self):
        if self.bucket.provider != Provider.AIS:  # Cloud Bucket
            print_caution("You are currently operating on a cloud storage bucket.")
            confirm_continue(assume_yes=self.assume_yes)
            if not bucket_exists(
                self.bucket
            ):  # Cloud buckets that don't exist are not permitted
                terminate(
                    "Cloud bucket "
                    + bold(f"{self.bucket.provider.value}://{self.bucket.name}")
                    + " does not exist and AIStore Python SDK does not yet support cloud bucket creation (re-run with existing cloud bucket)."
                )
        else:
            if bucket_exists(self.bucket):
                print_caution(
                    "The bucket "
                    + bold(f"{self.bucket.provider.value}://{self.bucket.name}")
                    + " already exists."
                )
                confirm_continue(assume_yes=self.assume_yes)
            else:
                print_in_progress(
                    "Creating bucket "
                    + bold(f"{self.bucket.provider.value}://{self.bucket.name}")
                )
                self.bucket.create()
                self.bck_created = True
                print_success(
                    "Created bucket "
                    + bold(f"{self.bucket.provider.value}://{self.bucket.name}")
                )

    def prepopulate(self, type_list=False):
        prefix = (
            "PREPOP-" + generate_random_str() + "-"
        )  # Each worker with unique prefix
        objs_created = []
        prepopulated_bytes = 0

        if type_list:
            for suffix in range(self.target):
                _, objs_created = self.__prepopulate_h(objs_created, prefix, suffix)
        else:
            suffix = 0
            while prepopulated_bytes < self.target:
                size, objs_created = self.__prepopulate_h(objs_created, prefix, suffix)
                prepopulated_bytes += size
                suffix += 1

        return objs_created

    def __prepopulate_h(self, objs_created, prefix, suffix):
        content, size = generate_bytes(self.minsize, self.maxsize)
        obj = self.bucket.object(prefix + (str(suffix)))
        obj.get_writer().put_content(content)
        objs_created.append(obj.name)
        return size, objs_created

    def clean_up(self):
        print_in_progress("Cleaning up", "\U0001f9f9")

        if not self.bck_created and not self.objs_created:
            print_caution("Nothing to delete! Skipping clean-up...")
            return

        if self.bck_created:
            msg = (
                "bucket "
                + bold(f"{self.bucket.provider.value}://{self.bucket.name}")
                + " ? "
            )
        else:
            msg = (
                bold(f"{len(self.objs_created)}")
                + " objects created by the benchmark (and pre-population) in "
                + bold(f"{self.bucket.provider.value}://{self.bucket.name}")
                + " ? "
            )

        if not confirm(
            f"Would you like to proceed w/ deletion of {msg}",
            assume_yes=self.assume_yes,
        ):
            print_caution("Skipping clean-up...")
            return
        if self.bck_created:
            self.bucket.delete()
        else:
            self.bucket.objects(obj_names=self.objs_created).delete()
        print_success("Completed clean-up")


class PutGetMixedBenchmark(Benchmark):
    def __init__(
        self,
        put_pct,
        minsize=None,
        maxsize=None,
        duration=None,
        totalsize=None,
        etl_name=None,
        etl_spec_type=None,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.put_pct = put_pct
        self.duration = duration
        self.totalsize = totalsize
        self.minsize = minsize
        self.maxsize = maxsize
        self.etl_name = etl_name
        self.etl_spec_type = etl_spec_type

    @property
    def etl_config(self):
        return ETLConfig(self.etl_name) if self.etl_name else None

    def _prepare_bucket(self):
        if self.totalsize is not None:
            self._run_prepopulate()
        if bucket_obj_count(self.bucket) == 0:
            add_one_object(self)

    def run(self):
        if self.put_pct == 100:
            return self.__run_put()
        elif self.put_pct == 0:
            self._prepare_bucket()
            return self.__run_get()
        else:
            self._prepare_bucket()
            return self.__run_mixed()

    def __run_put(self):
        totalsize = None if self.totalsize is None else (self.totalsize // self.workers)
        print_in_progress(
            "Performing PUT benchmark"
            + (f" with ETL {self.etl_spec_type}" if self.etl_config else "")
        )
        results = multiworker_deploy(
            self, self.put_benchmark, (self.duration, totalsize)
        )
        print_success(
            "Completed PUT benchmark"
            + (f" with ETL {self.etl_spec_type}" if self.etl_config else "")
        )
        result = []
        for worker_result, worker_objs_created in results:
            result.append(worker_result)
            self.objs_created.extend(worker_objs_created)
        result = combine_results(result)
        if self.cleanup:
            self.clean_up()
        print_sep()
        print_results(
            result,
            title=(
                "Benchmark Results (100%% PUT)"
                + (f" with ETL {self.etl_spec_type}" if self.etl_config else "")
            ),
        )
        return {"put": result}

    def __run_get(self):
        print_in_progress(
            "Performing GET benchmark"
            + (f" with ETL {self.etl_spec_type}" if self.etl_config else "")
        )
        result = multiworker_deploy(self, self.get_benchmark, (self.duration,))
        print_success(
            "Completed GET benchmark"
            + (f" with ETL {self.etl_spec_type}" if self.etl_config else "")
        )
        result = combine_results(result)
        if self.cleanup:
            self.clean_up()
        print_sep()
        print_results(
            result,
            title=(
                "Benchmark Results (100%% GET)"
                + (f" with ETL {self.etl_spec_type}" if self.etl_config else "")
            ),
        )
        return {"get": result}

    def __run_mixed(self):
        print_in_progress(
            "Performing MIXED benchmark"
            + (f" with ETL {self.etl_spec_type}" if self.etl_config else "")
        )
        result = multiworker_deploy(self, self.mixed_benchmark, (self.duration,))
        print_success(
            "Completed MIXED benchmark"
            + (f" with ETL {self.etl_spec_type}" if self.etl_config else "")
        )
        workers_objs_created = [
            obj for worker_result in result for obj in worker_result[2]
        ]
        self.objs_created.extend(workers_objs_created)
        results_put = [res[0] for res in result]
        results_get = [res[1] for res in result]
        result_put = combine_results(results_put)
        result_get = combine_results(results_get)
        if self.cleanup:
            self.clean_up()
        print_sep()
        print_results(
            result_put,
            title=(
                "Benchmark Results for PUT operations"
                + (f" with ETL {self.etl_spec_type}" if self.etl_config else "")
            ),
        )
        print_results(
            result_get,
            title=(
                "Benchmark Results for GET operations"
                + (f" with ETL {self.etl_spec_type}" if self.etl_config else "")
            ),
        )
        return {"put": result_put, "get": result_get}

    def _run_prepopulate(self):
        print_in_progress("Starting Pre-Population")
        curr_bck_size = bucket_size(self.bucket)
        if curr_bck_size < self.totalsize:
            self.target = ((self.totalsize) - curr_bck_size) // self.workers
            result = multiworker_deploy(
                self,
                self.prepopulate,
                (False,),
            )
            self.objs_created.extend(list(itertools.chain(*result)))
            remaining_bytes = ((self.totalsize) - curr_bck_size) % self.workers
            if remaining_bytes != 0:  #
                self.target = remaining_bytes
                objs_created = self.prepopulate(type_list=False)
                self.objs_created.extend(objs_created)
            print_success("Completed Pre-Population")
        else:
            print(
                "\nBucket "
                + bold(f"{self.bucket.provider.value}://{self.bucket.name}")
                + f" currently has a total size of "
                + bold(f"{format_size(curr_bck_size)}")
                + f", which already meets the specified total size of "
                + bold(f"{format_size(self.totalsize)}")
                + ". "
            )
            print_success("Skipped Pre-Population")

    def put_benchmark(self, duration, totalsize):
        prefix = generate_random_str()  # Each worker with unique prefix
        pstats = BenchmarkStats()

        if duration and totalsize:  # Time/Size Based
            while pstats.total_op_time < duration and pstats.total_op_bytes < totalsize:
                self.__put_benchmark_h(pstats, prefix, pstats.total_ops)
        elif duration:  # Time Based
            while pstats.total_op_time < duration:
                self.__put_benchmark_h(pstats, prefix, pstats.total_ops)
        elif totalsize:  # Size Based
            while pstats.total_op_bytes < totalsize:
                self.__put_benchmark_h(pstats, prefix, pstats.total_ops)

        pstats.produce_stats()

        return pstats.result, pstats.objs_created

    def __put_benchmark_h(self, stats, prefix, suffix):
        content, size = generate_bytes(self.minsize, self.maxsize)
        obj = self.bucket.object(prefix + str(suffix))
        op_start = time.time()
        obj.get_writer().put_content(content)
        op_end = time.time()
        latency = op_end - op_start
        stats.update(size, latency, obj.name)

        return obj

    def get_benchmark(self, duration):
        gstats = BenchmarkStats()

        objs = self.bucket.list_all_objects()

        while gstats.total_op_time < duration:
            self.__get_benchmark_h(gstats, objs)

        gstats.produce_stats()

        return gstats.result

    def __get_benchmark_h(self, stats, objs):
        op_start = time.time()
        content = self.bucket.object(random.choice(objs).name).get_reader(
            etl=self.etl_config if self.etl_config else None
        )
        size = len(content.read_all())
        op_end = time.time()
        latency = op_end - op_start
        stats.update(size, latency)

    def mixed_benchmark(self, duration):
        prefix = generate_random_str()  # Each worker with unique prefix

        gstats = BenchmarkStats()
        pstats = BenchmarkStats()

        objs = self.bucket.list_all_objects()

        while pstats.total_op_time + gstats.total_op_time < duration:
            # Choose whether to perform a PUT or a GET operation
            if random.random() < self.put_pct / 100:
                obj = self.__put_benchmark_h(pstats, prefix, pstats.total_ops)
                objs.append(obj)
            else:
                self.__get_benchmark_h(gstats, objs)

        gstats.produce_stats()
        pstats.produce_stats()

        return pstats.result, gstats.result, pstats.objs_created


class ListBenchmark(Benchmark):
    def __init__(self, num_objects=None, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.num_objects = num_objects
        self.minsize = 1000
        self.maxsize = 1000

        # Pre-Population
        if self.num_objects:
            print_in_progress("Pre-Populating Bucket")
            curr_bck_count = bucket_obj_count(self.bucket)
            if self.num_objects > curr_bck_count:
                self.target = (self.num_objects - curr_bck_count) // self.workers
                result = multiworker_deploy(
                    self,
                    self.prepopulate,
                    (True,),
                )
                self.objs_created.extend(list(itertools.chain(*result)))
                if ((self.num_objects - curr_bck_count) % self.workers) != 0:
                    self.target = (self.num_objects - curr_bck_count) % self.workers
                    objs_created = self.prepopulate(type_list=True)
                    self.objs_created.extend(objs_created)
                print_success("Completed Pre-Population")
            else:
                print(
                    "\nBucket "
                    + bold(f"{self.bucket.provider.value}://{self.bucket.name}")
                    + f" currently has "
                    + bold(f"{curr_bck_count}")
                    + f" objects, which already meets the specified total count of "
                    + bold(f"{self.num_objects}")
                    + ". "
                )
                print_success("Skipped Pre-Population")

    def __print_results(self):
        num_listed_objs = len(self.listed_objs)
        if num_listed_objs != 0:
            print_sep()
            print(
                "\n"
                + underline(
                    bold(f"Benchmark Results (LIST {num_listed_objs} Objects):")
                )
            )
            print(
                "\n"
                + "The benchmark took approximately "
                + bold(format_time(self.benchmark_time))
                + " and listed "
                + bold(str(num_listed_objs))
                + " objects.\n"
            )
        else:
            terminate(
                f"The bucket {self.bucket.provider.value}://{self.bucket.name} is empty. Please populate the bucket before running the benchmark or use the option --num-objects (or -n)."
            )

    def run(self):
        self.listed_objs = []

        # Start benchmark
        start_time = time.time()
        print_in_progress("Performing LIST benchmark")
        self.listed_objs = self.bucket.list_all_objects()
        print_success("Completed LIST benchmark")
        end_time = time.time()
        self.benchmark_time = end_time - start_time

        if self.cleanup:
            self.clean_up()

        self.__print_results()
        return {
            "list": {
                "objects": len(self.listed_objs),
                "duration": self.benchmark_time,
            }
        }

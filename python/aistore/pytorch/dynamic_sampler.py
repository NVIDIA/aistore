#
# SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
"""
Dynamic Batch Sampler for Dynamic Batch Sizing

In scenarios where memory is a constraint, the DynamicBatchSampler
can be used to generate mini-batches that fit within a memory constraint
so that there is a guarantee that each batch fits within memory
while attempting to fit the maximum number of samples in each batch.
"""

from logging import getLogger
from typing import Iterator, List
import torch
from aistore.pytorch.base_map_dataset import AISBaseMapDataset

# Default saturation of a batch needed to not be dropped with drop_last=True
SATURATION_FACTOR = 0.8
logger = getLogger(__name__)


# pylint: disable=too-many-instance-attributes, too-many-arguments
class DynamicBatchSampler(torch.utils.data.Sampler):
    """

    Dynamically adds samples to mini-batch up to a maximum batch size.

    This sampler does not implement ``__len__``; calling ``len(sampler)``
    or ``len(DataLoader(..., batch_sampler=sampler))`` raises ``TypeError``.
    Use ``num_samples()`` to get the total number of samples in the source list.

    NOTE: Using this sampler with AISBaseMapDatasets that use ObjectGroups
    in their ais_source_lists will be slower than using it with Buckets as
    ObjectGroups will perform one extra API call per object to get size metadata.

    Args:
        data_source (AISBaseMapDataset): Base AIS map-style dataset to sample from to create dynamic mini-batches.
        max_batch_size (float): Maximum size of mini-batch in bytes.
        drop_last (bool, optional): If `True`, then will drop last batch if the batch is not at least 80% of
            `max_batch_size`. Defaults to `False`.
        allow_oversized_samples (bool, optional): If `True`, then any sample that is larger than the `max_batch_size`
            will be processed in its own min-batch by itself instead of being dropped. Defaults to `False`.
        saturation_factor (float, optional): Saturation of a batch needed to not be dropped with `drop_last=True`.
            Default is `0.8`.
        shuffle (bool, optional): Randomizes order of samples before calculating mini-batches. Default is `False`.
    """

    def __init__(
        self,
        data_source: AISBaseMapDataset,
        max_batch_size: float,
        drop_last: bool = False,
        allow_oversized_samples: bool = False,
        saturation_factor: float = SATURATION_FACTOR,
        shuffle: bool = False,
    ) -> None:
        super().__init__()
        self._data_source = data_source
        self._max_batch_size = max_batch_size
        self._samples_list = data_source.get_obj_list()
        self._drop_last = drop_last
        self._allow_oversized_samples = allow_oversized_samples
        if not 0 <= saturation_factor <= 1:
            raise ValueError("`saturation_factor` must be between 0 and 1")
        self._saturation_factor = saturation_factor
        self._shuffle = shuffle
        self._indices = None

    def __iter__(self) -> Iterator[List[int]]:
        """
        Returns an iterator containing mini-batches (lists of indices).
        """
        total_mem = 0
        batch = []

        if self._shuffle:
            self._indices = torch.randperm(len(self._samples_list)).tolist()

        # Get sample size for each index, check if there is space in the batch, and yield batches whenever full
        # Calculate spaces in batch non-preemptively
        index = self._get_next_index(-1)
        while index < len(self._samples_list):
            sample = self._samples_list[index]
            sample_size = sample.props_cached.size

            if sample_size == 0:
                logger.warning(
                    "Sample %s cannot be processed as it has a size of 0 bytes",
                    sample.name,
                )
                index = self._get_next_index(index)
                continue

            if sample_size > self._max_batch_size:
                if self._allow_oversized_samples is True:
                    yield [index]
                else:
                    logger.warning(
                        "Sample %s cannot be processed as it is larger than the max batch size: %d bytes > %d bytes",
                        sample.name,
                        sample_size,
                        self._max_batch_size,
                    )

                index = self._get_next_index(index)
                continue

            if total_mem + sample_size < self._max_batch_size:
                batch.append(index)
                index = self._get_next_index(index)
                total_mem += sample_size
            else:
                if total_mem + sample_size == self._max_batch_size:
                    batch.append(index)
                    index = self._get_next_index(index)

                yield batch
                batch = []
                total_mem = 0

        # If batch exists and we are not dropping last or if we are dropping last but the batch is saturated
        # then yield the last batch
        if (batch and not self._drop_last) or (
            self._drop_last
            and total_mem / self._max_batch_size > self._saturation_factor
        ):
            yield batch

    def num_samples(self) -> int:
        """
        Returns the total number of samples in the source list, including samples
        that may be skipped or dropped during batching.
        """
        return len(self._samples_list)

    def _get_next_index(self, index) -> int:
        """
        Get next index from indices if shuffling or otherwise return incremented count.

        Returns:
            index (int): Next index to sample from
        """
        if self._shuffle:
            if len(self._indices) == 0:
                return len(self._samples_list)
            return int(self._indices.pop())
        index += 1
        return index

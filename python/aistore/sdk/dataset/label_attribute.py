#
# SPDX-FileCopyrightText: Copyright (c) 2024-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

from typing import Callable, Optional, Tuple, Union
from aistore.sdk.dataset.config_attribute import ConfigAttribute


# pylint: disable=too-few-public-methods
class LabelAttribute(ConfigAttribute):
    """
    Defines the labeling attributes for a dataset, mapping filenames to corresponding labels

    Args:
        name (str): The name of the attribute, used as a reference and identifier in the dataset
        label_identifier (Callable[[str], Optional[Union[str, int]]]): A function that maps a file name
            to a label, or to None if the label is missing. WebDataset encodes integer labels only
            under some names, such as `cls`, and rejects them under `label`
    """

    def __init__(
        self, name: str, label_identifier: Callable[[str], Optional[Union[str, int]]]
    ):
        self.name = name
        self.label_identifier = label_identifier

    def get_data_for_entry(self, filename: str) -> Tuple[str, any]:
        """
        Get the data for a given filename

        Args:
            filename (str): The name of the file to retrieve data for

        Returns:
            Tuple[str, any]: A tuple containing the sample key and the data for the given filename
        """
        data = self.label_identifier(filename)
        key = self.name
        return key, data

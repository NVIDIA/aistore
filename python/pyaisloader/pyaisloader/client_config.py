#
# SPDX-FileCopyrightText: Copyright (c) 2023-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
import os
from aistore import Client

AIS_ENDPOINT = os.environ.get("AIS_ENDPOINT", "http://localhost:8080")
client = Client(AIS_ENDPOINT)

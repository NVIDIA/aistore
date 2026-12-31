#
# SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
import unittest

from aistore.sdk.multiobj import ObjectNames


# pylint: disable=unused-variable
class TestObjectNames(unittest.TestCase):
    def setUp(self):
        self.name_list = ["obj-1", "obj-2"]
        self.obj_names = ObjectNames(self.name_list)

    def test_get_value(self):
        self.assertEqual({"objnames": self.name_list}, self.obj_names.get_value())
        self.assertEqual({"objnames": ["key"]}, ObjectNames(("key",)).get_value())

    def test_string(self):
        self.assertEqual(str(self.obj_names), str(self.name_list))

    def test_invalid_names(self):
        for names in ("key", [], {"key"}, [""], [None], ["key", ""]):
            with self.subTest(names=names), self.assertRaises(ValueError):
                ObjectNames(names)

    def test_iter(self):
        self.assertEqual(self.name_list, list(self.obj_names))

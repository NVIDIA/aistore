#
# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
from unittest import TestCase
from unittest.mock import patch, create_autospec

import msgspec

from aistore.sdk.errors import NoTargetError
from aistore.sdk.types import BucketEntry, Smap, Snode


class TestBucketEntry(TestCase):
    def test_entry_releases_listing_page(self):
        page = bytearray(
            msgspec.msgpack.encode([{"n": "obj", "m": "[k:v]"}, {"n": "other"}])
        )
        entry = msgspec.msgpack.decode(page, type=list[BucketEntry])[0]
        # Resizing the page fails if the retained entry still references its buffer.
        page.clear()
        self.assertEqual(entry.custom_metadata, {"k": "v"})

    def test_non_utf8_metadata(self):
        # Exercise fixstr, str8, str16 and str32 headers.
        for size in (0, 32, 256, 65536):
            with self.subTest(padding=size):
                padding = "x" * size
                wire = msgspec.msgpack.encode(
                    {"n": "obj", "m": f"[:key:lastX%20byte :mixed:%C3Y{padding}]"}
                )
                entry = msgspec.msgpack.decode(
                    wire.replace(b"lastX", b"last\xff").replace(b"%C3Y", b"%C3\xa9"),
                    type=BucketEntry,
                )
                metadata = entry.custom_metadata
                self.assertEqual(metadata["mixed"], "é" + padding)
                self.assertEqual(
                    metadata["key"].encode("utf-8", "surrogateescape"), b"last\xff byte"
                )

    def test_invalid_metadata_wire_value(self):
        for raw in (msgspec.msgpack.encode(42), b"\xd9\x02\xff", b"\xa1\xff\x00"):
            with self.subTest(raw=raw):
                entry = BucketEntry(n="obj", m=msgspec.Raw(raw))
                with self.assertRaises(msgspec.DecodeError):
                    _ = entry.custom_metadata

    def test_custom_metadata(self):
        date = "Fri, 20 Nov 2026 12:34:56 GMT"
        for custom, expected in (
            (None, {}),
            ("[]", {}),
            (
                "[:x%20y%3Az:one%20two%2B%2520 raw:%20+%zz empty:]",
                {
                    "x y:z": "one two+%20",
                    "raw": "%20+%zz",
                    "empty": "",
                    "version": "42",
                },
            ),
            (
                f"[Last-Modified:{date} Content-Type:text/plain; charset=utf-8 note:a,b=c note:later version:7]",
                {
                    "Last-Modified": date,
                    "Content-Type": "text/plain; charset=utf-8",
                    "note": "a,b=c",
                    "version": "7",
                },
            ),
            # Go's legacy date heuristic examines the first 29 bytes.
            (
                "[Last-Modified:Fré 20 Nov 2026 12:34:56 GMT]",
                {"Last-Modified": "Fré 20 Nov 2026 12:34:56 GMT", "version": "42"},
            ),
            ("[ok:a :bad:%zz later:b]", {"ok": "a", "version": "42"}),
        ):
            with self.subTest(custom=custom):
                fields = {"n": "obj", "v": "42"}
                if custom is not None:
                    fields["m"] = custom
                entry = msgspec.msgpack.decode(
                    msgspec.msgpack.encode(fields), type=BucketEntry
                )
                self.assertEqual(entry.custom_metadata, expected)
                self.assertEqual(
                    entry.generate_object_props().custom_metadata, expected
                )


class TestSmap(TestCase):
    def setUp(self):
        """Set up reusable test variables to avoid redundant code."""
        self.mock_proxy = create_autospec(Snode, instance=True)

    def smap_with_nodes(self):
        """Create a sample Smap with active nodes."""
        node1 = Snode(id_digest=1234, flags=0, daemon_id="node1", daemon_type="target")
        node2 = Snode(
            id_digest=3456, flags=0, daemon_id="node2", daemon_type="target"
        )  # Expected selection
        node3 = Snode(id_digest=5678, flags=0, daemon_id="node3", daemon_type="target")

        return Smap(
            tmap={"node1": node1, "node2": node2, "node3": node3},
            pmap={},
            proxy_si=self.mock_proxy,
        )

    def smap_without_nodes(self):
        """Create a sample Smap with no available target nodes."""
        return Smap(
            tmap={},
            pmap={},
            proxy_si=self.mock_proxy,
        )

    @patch("aistore.sdk.types.xoshiro256_hash")
    @patch("aistore.sdk.types.get_digest")
    def test_get_target_for_object(self, mock_get_digest, mock_xoshiro256_hash):
        """Test that `get_target_for_object` correctly selects the node with the highest hash value."""

        mock_get_digest.return_value = 1234
        mock_xoshiro256_hash.side_effect = [100, 200, 50]  # Simulated hash values

        smap = self.smap_with_nodes()
        result = smap.get_target_for_object("test_object")

        # Verify method calls
        mock_get_digest.assert_called_once_with("test_object")
        with self.subTest(msg="Check xoshiro256_hash calls"):
            mock_xoshiro256_hash.assert_any_call(1234 ^ 1234)
            mock_xoshiro256_hash.assert_any_call(3456 ^ 1234)
            mock_xoshiro256_hash.assert_any_call(5678 ^ 1234)

        # Ensure correct node is selected
        self.assertEqual(
            result,
            smap.tmap["node2"],
            msg="Expected node2 to be selected as it has the highest hash value.",
        )

    @patch("aistore.sdk.types.get_digest")
    def test_get_target_for_object_no_nodes(self, mock_get_digest):
        """Test that `get_target_for_object` raises an error when no target nodes are available."""

        mock_get_digest.return_value = 1234
        smap = self.smap_without_nodes()

        with self.assertRaises(NoTargetError) as context:
            smap.get_target_for_object("test_object")

        self.assertEqual(
            str(context.exception),
            "No available targets in the cluster map. Total nodes: 0",
            msg="Expected an error when no nodes are available.",
        )

    @patch("aistore.sdk.types.get_digest")
    def test_get_target_for_object_all_nodes_in_maint(self, mock_get_digest):
        """Test that `get_target_for_object` raises an error when all nodes are in maintenance mode."""

        mock_get_digest.return_value = 1234

        # Mock nodes in maintenance mode
        node1 = create_autospec(Snode, instance=True)
        node1.configure_mock(id_digest=5678, flags=4)
        node1.in_maint_or_decomm.return_value = True

        node2 = create_autospec(Snode, instance=True)
        node2.configure_mock(id_digest=6789, flags=4)
        node2.in_maint_or_decomm.return_value = True

        smap = Smap(
            tmap={"node1": node1, "node2": node2},
            pmap={},
            proxy_si=self.mock_proxy,
        )

        with self.assertRaises(NoTargetError) as context:
            smap.get_target_for_object("test_object")

        self.assertEqual(
            str(context.exception),
            "No available targets in the cluster map. Total nodes: 2",
            msg="Expected an error when all nodes are in maintenance mode.",
        )

# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# Licensed under the Apache License, Version 2.0.

import unittest
from unittest.mock import Mock

from yr.datasystem.kv_client import KVClient


class CommitAndBindTest(unittest.TestCase):
    def setUp(self):
        self.client = KVClient.__new__(KVClient)
        self.client._endpoint = ("worker", 1337)
        self.client._client = Mock(spec=["SetImmutableBatchAndBind", "SetImmutableBatch"])
        self.publish = self.client._client.SetImmutableBatchAndBind
        self.ok = Mock()
        self.ok.is_error.return_value = False
        self.options = dict(grant_set="request", trusted=True)

    def test_per_key_results_never_promote_an_unconfirmed_write(self):
        self.publish.return_value = [(self.ok, True), (self.ok, False)]
        data = bytearray(b"a")
        result = self.client.set_immutable_batch_and_bind([("ka", data), ("kb", b"b")], **self.options)
        self.assertEqual(result, [True, False])
        data[0] = 0
        keys, buffers, host, port, group = self.publish.call_args[0]
        self.assertEqual(keys, ["ka", "kb"])
        self.assertEqual([bytes(view) for view in buffers], [b"a", b"b"])
        self.assertEqual((host, port, group), ("worker", 1337, "request"))
        self.client._client.SetImmutableBatch.assert_not_called()

    def test_single_rejection_preserves_false(self):
        self.publish.return_value = [(self.ok, False)]
        self.assertIs(self.client.set_immutable_and_bind("a", b"x", **self.options), False)

    def test_require_fixed_owner_and_matching_binding(self):
        self.assertTrue(self.client.supports_commit_and_bind)
        self.client._client = Mock(spec=["SetImmutableBatch"])
        self.assertFalse(self.client.supports_commit_and_bind)
        with self.assertRaises(NotImplementedError):
            self.client.set_immutable_and_bind("a", b"x", **self.options)
        self.client._client.SetImmutableBatch.assert_not_called()
        self.client._endpoint = None
        self.client._client = Mock(spec=["SetImmutableBatchAndBind"])
        self.assertFalse(self.client.supports_commit_and_bind)

    def test_reject_unsupported_objects_or_sessions_before_publish(self):
        for override in (dict(durable=True), dict(trusted=False), dict(trusted=1), dict(grant_set=""),
                         dict(grant_set="é" * 65), dict(dependencies=["child"])):
            with self.subTest(override=override), self.assertRaises(ValueError):
                self.client.set_immutable_and_bind("a", b"x", **{**self.options, **override})
        for entries in ([], [("a", b"")], [("a", b"x")] * 2, [(str(i), b"x") for i in range(257)]):
            with self.assertRaises(ValueError):
                self.client.set_immutable_batch_and_bind(entries, **self.options)
        self.publish.assert_not_called()

    def test_partial_errors_and_malformed_acks_are_not_success(self):
        error = Mock()
        error.is_error.return_value = True
        error.to_string.return_value = "lost response"
        for replies, message in (([(self.ok, True)], "incomplete"),
                                 ([(self.ok, True), (self.ok, 1)], "invalid"),
                                 ([(self.ok, True), (error, False)], "index 1: lost response")):
            self.publish.return_value = replies
            with self.assertRaisesRegex(RuntimeError, message):
                self.client.set_immutable_batch_and_bind([("a", b"x"), ("b", b"y")], **self.options)
        self.client._client.SetImmutableBatch.assert_not_called()


class NativeRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.client = KVClient.__new__(KVClient)
        self.client._client = Mock(spec=["NativeReadRecoveryTicket", "RecoverNativeReads"])

    def test_fencing_confirmation_is_mandatory(self):
        for ticket, flag in ((b"", True), ("x", True), (b"secret", 1), (b"secret", False)):
            with self.subTest(ticket=ticket, flag=flag), self.assertRaises(ValueError):
                self.client.recover_native_reads(ticket, dma_fenced=flag)
        self.client._client.RecoverNativeReads.assert_not_called()

    def test_reserve_before_first_bind(self):
        with self.assertRaises(ValueError):
            self.client.native_read_recovery_ticket(anchor_key="not-a-memory-key")
        self.client._client.NativeReadRecoveryTicket.assert_not_called()
        digest = "a" * 64
        key = f"hs1.{digest}.m.data3.{digest}.4096.{digest}"
        self.client._client.NativeReadRecoveryTicket.return_value = b"private"
        self.assertEqual(self.client.native_read_recovery_ticket(anchor_key=key), b"private")
        self.client._client.NativeReadRecoveryTicket.assert_called_once_with(key)

    def test_private_ticket_round_trip_and_server_refusal(self):
        self.client._client.NativeReadRecoveryTicket.return_value = b""
        with self.assertRaises(RuntimeError):
            self.client.native_read_recovery_ticket()
        self.client._client.NativeReadRecoveryTicket.return_value = b"opaque\0ticket"
        ticket = self.client.native_read_recovery_ticket()
        status = self.client._client.RecoverNativeReads.return_value
        status.is_error.return_value = True
        status.to_string.return_value = "session still active"
        with self.assertRaisesRegex(RuntimeError, "still active"):
            self.client.recover_native_reads(ticket, dma_fenced=True)
        status.is_error.return_value = False
        self.client.recover_native_reads(ticket, dma_fenced=True)
        self.client._client.RecoverNativeReads.assert_called_with(b"opaque\0ticket")

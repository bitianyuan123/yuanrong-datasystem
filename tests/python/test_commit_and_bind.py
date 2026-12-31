# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# Licensed under the Apache License, Version 2.0.

import unittest
from unittest.mock import Mock, patch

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


class ConfirmedWritesTest(unittest.TestCase):
    def setUp(self):
        self.client = KVClient.__new__(KVClient)
        self.client._endpoint = ("worker", 1337)
        self.client._client = Mock(spec=["SetImmutableBatchConfirmed"])
        self.publish = self.client._client.SetImmutableBatchConfirmed
        self.ok = Mock()
        self.ok.is_error.return_value = False
        self.batch = [("a", b"data"), ("b", b"more")]

    @patch.dict("os.environ", DS_NATIVE_SEAL_WRITERS="2", DS_NATIVE_SEAL_CPUS="3,4,5,6",
                DS_NATIVE_SEAL_MIN_KEYS="2", DS_NATIVE_SEAL_CHUNK="1")
    def test_writer_cpu_budget_and_explicit_serial_phase(self):
        self.client._client = Mock(spec=["SetImmutableBatchConfirmed", "SetImmutableBatchConfirmedParallel"])
        backend = self.client._client
        expected = [(self.ok, True, False)] * 2
        backend.SetImmutableBatchConfirmed.return_value = expected
        backend.SetImmutableBatchConfirmedParallel.return_value = expected
        with patch("yr.datasystem.kv_client.ds._SealWriters", create=True) as new:
            self.client.set_immutable_batch_confirmed(self.batch, frozen=True)
            self.client.set_immutable_batch_confirmed(self.batch, frozen=True, parallel=False)
            new.assert_called_once_with([3, 4], 1)
            self.assertEqual(backend.SetImmutableBatchConfirmedParallel.call_count, 1)
            self.assertEqual(backend.SetImmutableBatchConfirmed.call_count, 1)

    @patch.dict("os.environ", DS_NATIVE_SEAL_WRITERS="2", DS_NATIVE_SEAL_MIN_KEYS="2")
    def test_insufficient_or_overlapping_writer_cpu_budget_fails_before_submit(self):
        for cpus in ("2", "3,3", "-1,2"):
            with patch.dict("os.environ", DS_NATIVE_SEAL_CPUS=cpus), self.assertRaises(ValueError):
                self.client.set_immutable_batch_confirmed(self.batch, frozen=True)
        self.publish.assert_not_called()

    @patch.dict("os.environ", DS_NATIVE_SEAL_WRITERS="2", DS_NATIVE_SEAL_CPUS="3,4",
                DS_NATIVE_SEAL_MIN_KEYS="2", DS_NATIVE_SEAL_CHUNK="1")
    def test_parallel_frozen_writes_reuse_pool_and_keep_group_order(self):
        self.client._client = Mock(spec=["SetImmutableBatchConfirmed", "SetImmutableBatchConfirmedGroups",
                                         "SetImmutableBatchConfirmedParallel"])
        backend = self.client._client
        batch = self.client.set_immutable_batch_confirmed
        with patch("yr.datasystem.kv_client.ds._SealWriters", create=True) as new:
            backend.SetImmutableBatchConfirmed.return_value = [(self.ok, True, False)] * 2
            batch(self.batch, frozen=False)
            batch(self.batch, durable=True, frozen=True)
            new.assert_not_called()
            send = backend.SetImmutableBatchConfirmedParallel
            send.return_value = [(self.ok, True, True), (self.ok, False, False)]
            flags = dict(frozen=True, trusted=True, grant_set=("aa", "bb"))
            self.assertEqual(batch(self.batch, **flags), [(True, True), (False, False)])
            self.assertEqual(send.call_args[0][-2:], (("aa", "bb"), new.return_value))
            send.return_value = [(self.ok, True, False)] * 2
            batch(self.batch, frozen=True)
            self.assertEqual(send.call_args[0][-2:], (("", ""), new.return_value))
            new.assert_called_once_with([3, 4], 1)
            self.assertIs(self.client.native_seal_stats(), new.return_value.stats.return_value)
            send.return_value = [(self.ok, True, False)]
            with self.assertRaisesRegex(RuntimeError, "incomplete"):
                batch(self.batch, frozen=True)

    def test_create_and_grant_are_independent(self):
        bits = [(True, True), (False, True), (True, False), (False, False)]
        self.publish.return_value = [(self.ok, *entry) for entry in bits]
        entries = [(str(i), b"v") for i in range(len(bits))]
        result = self.client.set_immutable_batch_confirmed(entries, grant_set="decode", trusted=True)
        self.assertEqual(bits, result)
        self.assertEqual(self.publish.call_args[0][-3:], ("worker", 1337, "decode"))

    def test_plain_nx_snapshot_and_borrowed_buffers(self):
        self.publish.return_value = [(self.ok, True, False), (self.ok, False, False)]
        source = bytearray(b"payload!")
        entries = [("a", memoryview(source)[1:-1].toreadonly()), ("b", b"bytes")]
        result = self.client.set_immutable_batch_confirmed(entries)
        self.assertEqual(result, [(True, False), (False, False)])
        self.assertEqual(self.publish.call_args[0][-1], "")
        snapshot, literal = self.publish.call_args[0][1]
        self.assertIsNot(snapshot.obj, source)
        self.assertIs(literal.obj, entries[1][1])
        self.client.set_immutable_batch_confirmed(entries, frozen=True)
        borrowed = self.publish.call_args[0][1][0]
        self.assertTrue(borrowed.readonly)
        self.assertIs(borrowed.obj, source)
        self.assertEqual(bytes(borrowed), b"ayload")
        source[1] = 0
        self.assertEqual(bytes(snapshot), b"ayload")

    def test_no_write_with_bad_inputs_or_missing_binding(self):
        for flags in (dict(grant_set="request"), dict(grant_set="request", trusted=True, durable=True),
                      dict(grant_set="", trusted=True), dict(frozen=1), dict(trusted=1), dict(durable=None)):
            with self.subTest(flags=flags), self.assertRaises((ValueError, TypeError)):
                self.client.set_immutable_batch_confirmed(self.batch, **flags)
        with self.assertRaisesRegex(ValueError, "read-only"):
            self.client.set_immutable_batch_confirmed([("a", bytearray(b"live"))], frozen=True)
        with self.assertRaises(ValueError):
            self.client.set_immutable_batch_confirmed([("a", b"x"), ("a", b"y")])
        self.publish.assert_not_called()
        self.client._endpoint = None
        self.assertFalse(self.client.supports_immutable_confirmed)
        self.client._endpoint = ("worker", 1337)
        self.client._client = Mock(spec=["SetImmutableBatch"])
        self.assertFalse(self.client.supports_immutable_confirmed)
        with self.assertRaises(NotImplementedError):
            self.client.set_immutable_batch_confirmed(self.batch)
        self.client._client.SetImmutableBatch.assert_not_called()

    def test_malformed_or_partial_response_is_not_a_confirmation(self):
        error = Mock()
        error.is_error.return_value = True
        error.to_string.return_value = "lost response"
        fresh = (self.ok, True, False)
        for replies, pattern in (([fresh], "incomplete"), ([fresh, (self.ok, True)], "invalid"),
                                 ([fresh, (self.ok, 1, False)], "invalid"),
                                 ([fresh, (self.ok, False, True)], "invalid"),
                                 ([fresh, (error, True, False)], "index 1: lost response")):
            self.publish.return_value = replies
            with self.assertRaisesRegex(RuntimeError, pattern):
                self.client.set_immutable_batch_confirmed(self.batch)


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

    def test_private_decode_anchor_requires_a_complete_nonce(self):
        token = "c" * 64
        key = f"hs1.{token}.m.data4.{token}.37440.{token}"
        ticket = self.client._client.NativeReadRecoveryTicket
        ticket.return_value = b"private"
        self.assertEqual(self.client.native_read_recovery_ticket(anchor_key=key), b"private")
        for bad in (key[:-1], key.replace(".m.", ".p."), key.replace(".data4.", ".data5.")):
            with self.assertRaises(ValueError):
                self.client.native_read_recovery_ticket(anchor_key=bad)
        ticket.assert_called_once_with(key)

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


class SealBindingTest(unittest.TestCase):
    def test_native_reply_and_legacy_binding(self):

        kv = KVClient.__new__(KVClient)
        kv._endpoint = ("worker", 1337)
        kv._client = Mock(spec=["SetImmutableBatchConfirmed"])
        data, records = [("data1", b"abc"), ("data2", b"def")], [("r1", b"a"), ("r2", b"b")]
        self.assertIs(kv._seal_pairs(data, records, None), NotImplemented)
        kv._client = Mock(spec=["SetImmutableBatchConfirmed", "SetImmutableSealPairs"])
        backend = kv._client.SetImmutableSealPairs
        status = Mock()
        status.is_error.return_value = False
        outcome = (True, False, True, 10, 4)
        with patch.object(kv, "_parallel_seals", return_value=object()):
            backend.return_value = [(status, *outcome)] * 2
            self.assertEqual(kv._seal_pairs(data, records, None), [outcome] * 2)
            self.assertTrue(all(v.readonly for v in backend.call_args[0][1]))
            for wrong in ([], [(status, False, False, True, 0, 0)] * 2,
                          [(status, True, True, True, 0, 0)] * 2):
                backend.return_value = wrong
                with self.assertRaises(RuntimeError):
                    kv._seal_pairs(data, records, None)
            with self.assertRaises(ValueError):
                kv._seal_pairs(data, data, None)

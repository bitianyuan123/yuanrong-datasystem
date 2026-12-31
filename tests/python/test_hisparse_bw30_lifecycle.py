"""P/D metadata fast paths retain the exclusive gate, object graph and read lifetime."""

import os
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from unittest.mock import patch

from test_hisparse_creation import ConfirmedKV
from yr.datasystem.hisparse import CommitConflict, HiSparseStore, _checked_group


class AtomicKV(ConfirmedKV):
    def __init__(self):
        super().__init__()
        self.lock = threading.RLock()

    def set_immutable_batch_confirmed(self, entries, **kwargs):
        with self.lock:
            return super().set_immutable_batch_confirmed(entries, **kwargs)


@patch.dict(os.environ, DS_NATIVE_PD_CONFIRM="1", DS_NATIVE_PD_BATCH="1", DS_NATIVE_PD_BITMAP="1",
            DS_NATIVE_PD_INDEX="1", DS_NATIVE_PD_PROFILE="1", HISPARSE_CONFIRM_CREATED="1")
class LifecycleTest(unittest.TestCase):
    def setUp(self):
        self.kv = AtomicKV()

    def store(self, **overrides):
        opts = dict(integrity_mode="standard", profile=True, native_read_mode="client",
                    native_read_trusted=True, native_read_prebind="all", extent_pages=1024)
        return HiSparseStore(self.kv, 1 << 20, **dict(opts, **overrides))

    def publish(self):
        self.p = self.store()
        self.owner = self.p.private_request()
        self.refs = self.owner.put_extent("pages", [i.to_bytes(8, "little") for i in range(1024)])
        entries = {str(i): (self.owner.store, ref) for i, ref in enumerate(self.refs) if i % 2}
        entries["alias"] = entries["1"]
        self.offer = self.p.publish_request("request", entries, {"generation": 7})
        self.owner.close()

    def test_holes_aliases_wrong_stride_and_high_bit(self):
        self.publish()
        d = self.store()
        claim = d.claim_request("request", "D")
        allowed = claim.shards.allowed
        self.assertTrue(allowed.bitmap)
        self.assertEqual(len(allowed.parents), 1)
        for i, ref in enumerate(self.refs):
            self.assertEqual(ref in allowed, bool(i % 2))
        self.assertIn(claim.shards["alias"], allowed)
        self.assertNotIn(replace(self.refs[1], digest="a" * 64), allowed)
        self.assertNotIn(replace(self.refs[3], size=16, offset=16), allowed)
        reader = claim.adopt()
        self.assertEqual(reader.prepare_native_reads(), 1)
        claim.ack()
        self.p.finish_request("request")
        with self.assertRaises(ValueError):
            reader.acquire_read(self.refs[2])
        lease = reader.acquire_read(self.refs[-1])
        self.assertEqual(bytes(lease.view), (1023).to_bytes(8, "little"))
        with self.assertRaises(BufferError):
            reader.close()
        self.assertTrue(self.kv.groups)
        lease.release()
        reader.close()
        self.assertFalse(self.kv.groups)
        self.assertNotIn(self.refs[0].parent.key, self.kv.values)
        self.assertEqual(self.p.profile_snapshot()["pd_inventory_batches"], 1)
        self.assertEqual(d.profile_snapshot()["pd_inventory_batches"], 1)
        self.assertGreater(d.profile_snapshot()["pd_lookup_calls"], 0)
        self.assertEqual(d.profile_snapshot()["pd_control_reconciled"], 0)
        self.assertIn(self.offer.root, self.kv.gets)
        self.assertIn(self.offer._part(0), self.kv.gets)
        self.assertIn(self.offer.live, self.kv.gets)
        self.assertEqual(self.kv.dependencies[self.offer.root], {self.offer._part(0)})

    def test_unknown_partial_retry_missing_and_corruption(self):
        p = self.store()
        self.kv.values["old"] = b"v"
        _checked_group(p, [("old", b"v"), ("new", b"v")])
        self.assertEqual(self.kv.gets, ["old"])
        self.kv.unknown = True
        _checked_group(p, [("fresh", b"v")])
        self.assertEqual(self.kv.gets, ["old", "fresh"])
        with self.assertRaises(CommitConflict):
            _checked_group(p, [("old", b"conflict")])
        with patch.object(self.kv, "get", return_value=[None]), self.assertRaises(RuntimeError):
            _checked_group(p, [("old", b"v")])
        self.kv.bad = [(1, False)]
        with self.assertRaisesRegex(RuntimeError, "invalid immutable"):
            _checked_group(p, [("old", b"v")])

    def test_reconcile_lost_ack_then_release(self):
        self.publish()
        claim = self.store().claim_request("request", "D")
        reader = claim.adopt()
        reader.prepare_native_reads()
        self.kv.fail_write = ".pd-end."
        with self.assertRaises(TimeoutError):
            claim.ack()
        claim.ack()
        self.assertIn(self.offer.end, self.kv.gets)
        reader.close()
        self.assertIn(self.refs[0].parent.key, self.kv.values)
        self.p.finish_request("request")
        self.p.finish_request("request")
        self.assertNotIn(self.refs[0].parent.key, self.kv.values)

    def test_competing_decoders_and_cancel(self):
        self.publish()
        rendezvous = threading.Barrier(3)
        def compete(i):
            d = self.store()
            rendezvous.wait(timeout=5)
            if i == 2:
                return d.cancel_request("request")
            try:
                return d.claim_request("request", f"D{i}")
            except CommitConflict:
                return False

        with ThreadPoolExecutor(3) as pool:
            winners = list(filter(bool, pool.map(compete, range(3))))
        self.assertEqual(len(winners), 1)
        if winners[0] is not True:
            winners[0].abort()
        self.p.finish_request("request")
        self.assertNotIn(self.refs[0].parent.key, self.kv.values)

    def test_disabled_confirm_on_unavailable_endpoint(self):
        self.kv.supports_immutable_confirmed = False
        self.publish()
        self.assertFalse(self.p._pd_confirm)
        self.assertIn(self.offer.intent, self.kv.gets)
        self.assertTrue(self.p.cancel_request("request"))
        with self.assertRaises(CommitConflict):
            self.store().claim_request("request", "late")
        self.p.finish_request("request")

    def test_wrong_reservation_cannot_claim(self):
        self.publish()
        self.kv.values[self.offer.intent] = b"{}"
        with self.assertRaises(CommitConflict):
            self.store().claim_request("request", "D")
        self.assertNotIn(self.offer.gate, self.kv.values)

    def test_canonical_role_axes_and_legacy_digests(self):
        for fmt in ("compact", "hsp3"):
            for pattern in ("source/0/{}", "{}/kv4", "{}"):
                self.kv = AtomicKV()
                p = self.store(request_index_format=fmt)
                owner = p.private_request()
                refs = owner.put_extent("a", [bytes([i]) * 16 for i in range(64)])
                entries = {pattern.format(i): (owner.store, ref) for i, ref in enumerate(refs) if i != 31}
                p.publish_request("job", entries, {})
                owner.close()
                claim = self.store().claim_request("job", "D")
                self.assertEqual(claim.shards._fast_index, fmt == "compact")
                self.assertEqual(claim.shards.allowed.bitmap, fmt == "compact")
                for name, (_, ref) in entries.items():
                    self.assertEqual(claim.shards[name], ref)
                    self.assertIn(ref, claim.shards.allowed)
                for bad in ("31", "00", "1.0", "+1", "-1", " 1", "1 ", "١", "64", ""):
                    self.assertNotIn(pattern.format(bad), claim.shards)
                    with self.assertRaises(KeyError):
                        claim.shards[pattern.format(bad)]
                claim.abort()
                p.finish_request("job")

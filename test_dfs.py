#!/usr/bin/env python3
"""Tests for Lab 12: DFS (NFS/HDFS) simulator over real TCP sockets."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import dfs_simulator as dfs

dfs.QUIET = True
CONTENT = b"Distributed file system content!!"  # 33 bytes -> 5 chunks of 8 B


class Base(unittest.TestCase):
    def setUp(self):
        self.t = [0.0]
        self.server = dfs.DFSServer(replication=2, chunk_size=8)
        self.port = self.server.start(0)
        self.clients = [dfs.DFSClient(f"CLIENT_{i}", self.port, ttl=3.0, clock=lambda: self.t[0]) for i in (1, 2, 3)]
        self.c1, self.c2, self.c3 = self.clients

    def tearDown(self):
        for c in self.clients:
            c.close_connection()
        self.server.stop()


class TestNFS(Base):
    def test_file_handle_and_vfs_lookup(self):
        fh = self.c1.lookup("/docs/file.txt", create=True, data=CONTENT)
        self.assertEqual(dfs.fmt_fh(fh), "0x8F92A1")                      # Slide 39 handle
        self.assertEqual(self.c2.lookup("/docs/file.txt"), fh)            # same VFS entry for all clients
        fh2 = self.c1.lookup("/docs/other.txt", create=True)
        self.assertEqual(dfs.fmt_fh(fh2), "0x8F92A2")
        with self.assertRaises(dfs.DFSError) as ctx:
            self.c1.lookup("/missing")
        self.assertEqual(ctx.exception.code, "ENOENT")

    def test_slide39_close_to_open_trace_semantics(self):
        self.c1.lookup("/docs/file.txt", create=True, data=CONTENT)
        fd1 = self.c1.open("/docs/file.txt")
        self.assertEqual(self.c1.cache[self.c1.handles["/docs/file.txt"][0]]["mtime"], 17000000)
        self.c2.lookup("/docs/file.txt")
        fd2 = self.c2.open("/docs/file.txt")
        self.c2.write(fd2, 0, b"UPDATED!")
        # write-behind: nothing visible on the server until close
        self.assertEqual(self.c3.lookup("/docs/file.txt") and self.c3.read(self.c3.open("/docs/file.txt")), CONTENT)
        self.c2.close(fd2)
        # within TTL: c1 still serves STALE cached data (NFS trade-off, Slide 07)
        self.assertEqual(self.c1.read(fd1), CONTENT)
        # TTL expires -> revalidate -> 17000050 != 17000000 -> invalidate -> fresh data
        self.t[0] += 5
        data = self.c1.read(fd1)
        self.assertTrue(data.startswith(b"UPDATED!"))
        self.assertEqual(self.c1.stats["invalidations"], 1)
        fh = self.c1.handles["/docs/file.txt"][0]
        self.assertEqual(self.c1.cache[fh]["mtime"], 17000050)

    def test_open_always_revalidates(self):
        """Close-to-Open: a fresh open() sees the latest close() even inside the TTL window."""
        self.c1.lookup("/f", create=True, data=b"v1")
        fd1 = self.c1.open("/f")
        self.c1.close(fd1)
        self.c2.lookup("/f")
        fd2 = self.c2.open("/f")
        self.c2.write(fd2, 0, b"v2")
        self.c2.close(fd2)
        fd1b = self.c1.open("/f")                      # t unchanged -> TTL not expired, yet must be fresh
        self.assertEqual(self.c1.read(fd1b), b"v2")

    def test_stale_file_handle_after_delete_recreate(self):
        self.c1.lookup("/tmp.txt", create=True, data=b"old")
        self.c2.lookup("/tmp.txt")
        self.c1.remove("/tmp.txt")
        with self.assertRaises(dfs.DFSError) as ctx:
            self.c2.open("/tmp.txt")                   # c2 still holds the old handle
        self.assertEqual(ctx.exception.code, "ESTALE")
        self.c1.lookup("/tmp.txt", create=True, data=b"new")   # inode recycled, generation differs
        self.c2.lookup("/tmp.txt")
        self.assertEqual(self.c2.read(self.c2.open("/tmp.txt")), b"new")

    def test_cache_reduces_rpcs(self):
        self.c1.lookup("/f", create=True, data=CONTENT)
        fd = self.c1.open("/f")
        before = self.c1.rpcs
        for _ in range(100):
            self.c1.read(fd)                           # all within TTL -> zero RPCs
        self.assertEqual(self.c1.rpcs, before)
        self.assertEqual(self.c1.stats["cache_hits"], 100)


class TestHDFS(Base):
    def test_chunking_and_replication(self):
        self.c1.lookup("/docs/file.txt", create=True, data=CONTENT)
        bm = self.server.blocks
        self.assertEqual(sorted(bm.blocks), [100, 101, 102, 103, 104])
        for cid, meta in bm.blocks.items():
            self.assertEqual(len(set(meta["replicas"])), 2)     # 2x replication on distinct nodes
            for r in meta["replicas"]:
                self.assertTrue(os.path.exists(bm.datanodes[r]._file(cid)))
        self.assertEqual(bm.blocks[104]["replicas"], [1, 2])    # chunk 104 on DN1+DN2 (Slide 39 scenario)
        self.assertEqual(bm.blocks[104]["length"], 1)           # 33 B = 4*8 + 1

    def test_rereplication_after_datanode_failure(self):
        self.c1.lookup("/docs/file.txt", create=True, data=CONTENT)
        bm = self.server.blocks
        res = dict(bm.fail_datanode(2))
        self.assertEqual(res[104], "DataNode_3")                # exact Slide 39 line
        self.assertEqual(sorted(bm.blocks[104]["replicas"]), [1, 3])
        self.assertEqual(bm.under_replicated(), [])             # 2x restored everywhere
        for meta in bm.blocks.values():
            self.assertNotIn(2, meta["replicas"])
        fd = self.c3.open("/docs/file.txt") if self.c3.lookup("/docs/file.txt") else 0
        self.assertEqual(self.c3.read(fd), CONTENT)             # data intact

    def test_second_failure_leaves_under_replication_not_loss(self):
        self.c1.lookup("/f", create=True, data=CONTENT)
        bm = self.server.blocks
        bm.fail_datanode(2)
        bm.fail_datanode(3)                                      # only DN1 left
        self.assertEqual(len(bm.under_replicated()), 5)
        self.assertEqual(self.c1.read(self.c1.open("/f")), CONTENT)

    def test_checksum_failover_on_corrupt_replica(self):
        self.c1.lookup("/f", create=True, data=CONTENT)
        bm = self.server.blocks
        first = bm.blocks[100]["replicas"][0]
        with open(bm.datanodes[first]._file(100), "wb") as fh:
            fh.write(b"CORRUPT!")
        self.assertEqual(bm.read(100), CONTENT[:8])              # served from healthy replica

    def test_partial_write_touches_only_affected_chunks(self):
        self.c1.lookup("/f", create=True, data=CONTENT)
        bm = self.server.blocks
        before = {c: m["sha256"] for c, m in bm.blocks.items()}
        fd = self.c1.open("/f")
        self.c1.write(fd, 0, b"UPDATED!")
        self.c1.close(fd)
        after = {c: m["sha256"] for c, m in bm.blocks.items()}
        self.assertNotEqual(before[100], after[100])
        for cid in (101, 102, 103, 104):
            self.assertEqual(before[cid], after[cid])
        # append grows with a new chunk
        fd = self.c1.open("/f")
        self.c1.write(fd, 33, b"MORE-DATA")
        self.c1.close(fd)
        self.assertGreater(len(bm.blocks), 5)
        self.assertEqual(self.c2.read(self.c2.open("/f") if self.c2.lookup("/f") else 0)[33:], b"MORE-DATA")


class TestMath(unittest.TestCase):
    def test_slide36_rtt(self):
        r = dfs.solve_slide36_rtt()
        self.assertEqual((r["nfs_ms"], r["nfs_seconds"], r["afs_ms"], r["speedup"]), (10000, 10, 10, 1000))

    def test_slide36_hdfs(self):
        r = dfs.solve_slide36_hdfs()
        self.assertEqual(r["blocks"], 7813)
        self.assertEqual(r["actual_stored_mb"], 3_000_000)
        self.assertEqual(r["nominal_stored_mb"], 7813 * 128 * 3)
        self.assertEqual(r["approx_tb"], 3.0)


class TestCodaDisconnectedOperation(Base):
    def test_hoard_emulate_reintegrate_and_asr(self):
        """Slides 11-13 & 37 Q2: Coda Hoarding -> Emulation -> Reintegration with ASR & fallback."""
        # Line-set union ASR for .cal (calendar/log entries)
        def line_union_asr(base: bytes, local: bytes, remote: bytes):
            lines = []
            for blob in (base, remote, local):
                for ln in blob.decode().splitlines():
                    if ln and ln not in lines:
                        lines.append(ln)
            return ("\n".join(lines) + "\n").encode()

        self.c1.lookup("/agenda.cal", create=True, data=b"09:00 Standup\n")
        self.c1.lookup("/binary.bin", create=True, data=b"BIN_V1")

        venus = dfs.CodaVenusClient("MOBILE_1", self.c1)
        venus.register_asr(".cal", line_union_asr)
        venus.hoard("/agenda.cal")
        venus.hoard("/binary.bin")

        # Disconnect mobile client -> Emulation state
        venus.disconnect()
        venus.offline_write("/agenda.cal", b"09:00 Standup\n14:00 Lab12 Demo\n")
        venus.offline_write("/binary.bin", b"BIN_MOBILE")

        # Concurrent writes by CLIENT_2 on the server while MOBILE_1 is offline
        self.c2.lookup("/agenda.cal")
        fd = self.c2.open("/agenda.cal")
        self.c2.write(fd, 0, b"09:00 Standup\n11:00 SOA Review\n")
        self.c2.close(fd)

        self.c2.lookup("/binary.bin")
        fd_b = self.c2.open("/binary.bin")
        self.c2.write(fd_b, 0, b"BIN_SERVER")
        self.c2.close(fd_b)

        # Reconnect & Reintegrate
        outcomes = venus.reintegrate()
        self.assertEqual(outcomes["/agenda.cal"], "RESOLVED_BY_ASR")
        self.assertEqual(outcomes["/binary.bin"], "CONFLICT_MANUAL_REPAIR")
        self.assertIn("/binary.bin", venus.conflicts)

        # Verify merged calendar contains BOTH concurrent appointments
        self.c3.lookup("/agenda.cal")
        merged = self.c3.read(self.c3.open("/agenda.cal")).decode()
        self.assertIn("11:00 SOA Review", merged)
        self.assertIn("14:00 Lab12 Demo", merged)


if __name__ == "__main__":
    unittest.main()

#!/usr/bin/env python3
"""
Lab 12: Distributed File System (NFS / HDFS Protocol) Simulator
Course: INT1405 - Distributed Systems (Lecture 12: Distributed File Systems)

Implements Slide 38-39 requirements over real TCP sockets (zero external deps):
  Architecture : 1 socket Server (VFS / Metadata Manager) + 3 Client processes/objects.
  Feature 1    : NFS-style opaque File Handles (volume | inode | generation) + VFS lookup table,
                 stale-handle detection (ESTALE) via generation counter (Slide 05).
  Feature 2    : Close-to-Open consistency client caching with mtime/TTL attribute validation
                 (GETATTR) and flush-on-close (Slides 07-08).
  Feature 3    : HDFS-style chunking with N-way replication across simulated DataNode
                 storage directories, checksum verification, replica failover on read,
                 and NameNode-style re-replication after a DataNode failure (Slide 38 #3).
  Feature 4    : RPC trace log printed to the console (Slide 39 format).
Plus Slide 36 numerical solvers (NFS-vs-AFS RTT, HDFS block sizing).

Usage:
    python dfs_simulator.py          # Slide 39 trace demo
    python dfs_simulator.py --math   # Slide 36 numerical problems
"""

import base64
import hashlib
import json
import math
import os
import shutil
import socket
import socketserver
import sys
import tempfile
import threading
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

print_lock = threading.Lock()
QUIET = False


def trace_log(msg: str) -> None:
    if QUIET:
        return
    with print_lock:
        print(msg)
        sys.stdout.flush()


VOLUME_ID = 0x8F92          # volume component of every file handle
FIRST_INODE = 0xA1          # first allocated inode -> first handle prints as 0x8F92A1 (Slide 39)
INITIAL_MTIME = 17000000    # logical mtime of the first mutation (Slide 39)
MTIME_STEP = 50             # logical clock increment per mutation (17000000 -> 17000050)
FIRST_CHUNK_ID = 100


def fmt_fh(fh: int) -> str:
    return f"0x{fh:06X}"


def b64e(raw: bytes) -> str:
    return base64.b64encode(raw).decode()


def b64d(txt: str) -> bytes:
    return base64.b64decode(txt.encode())


# =====================================================================
# HDFS-style storage layer: DataNodes + NameNode block map
# =====================================================================

class DataNode:
    """Simulated DataNode = one storage directory on local disk."""

    def __init__(self, node_id: int, root: str) -> None:
        self.node_id = node_id
        self.name = f"DataNode_{node_id}"
        self.path = os.path.join(root, self.name)
        os.makedirs(self.path, exist_ok=True)
        self.alive = True

    def _file(self, chunk_id: int) -> str:
        return os.path.join(self.path, f"chunk_{chunk_id}.blk")

    def store(self, chunk_id: int, data: bytes) -> None:
        with open(self._file(chunk_id), "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())

    def load(self, chunk_id: int) -> bytes:
        if not self.alive:
            raise ConnectionError(f"{self.name} is down")
        with open(self._file(chunk_id), "rb") as fh:
            return fh.read()

    def delete(self, chunk_id: int) -> None:
        try:
            os.remove(self._file(chunk_id))
        except FileNotFoundError:
            pass

    def chunk_count(self) -> int:
        return len([f for f in os.listdir(self.path) if f.endswith(".blk")])


class BlockManager:
    """NameNode-side block map: chunk_id -> {replicas:[node ids], sha256, length}."""

    def __init__(self, root: str, num_datanodes: int = 3, replication: int = 2, chunk_size: int = 8) -> None:
        self.replication = replication
        self.chunk_size = chunk_size
        self.datanodes: Dict[int, DataNode] = {i: DataNode(i, root) for i in range(1, num_datanodes + 1)}
        self.blocks: Dict[int, Dict[str, Any]] = {}
        self.next_chunk = FIRST_CHUNK_ID

    def live_nodes(self) -> List[DataNode]:
        return [n for n in self.datanodes.values() if n.alive]

    def _place(self, chunk_id: int, count: int, exclude: Tuple[int, ...] = ()) -> List[DataNode]:
        """Rotating placement across live nodes (balances load; deterministic)."""
        live = [n for n in sorted(self.live_nodes(), key=lambda n: n.node_id) if n.node_id not in exclude]
        if not live:
            return []
        start = (chunk_id + 1) % len(live)
        ordered = live[start:] + live[:start]
        return ordered[:count]

    def allocate(self, data: bytes) -> int:
        cid = self.next_chunk
        self.next_chunk += 1
        targets = self._place(cid, self.replication)
        if not targets:
            raise IOError("No live DataNodes available")
        for n in targets:
            n.store(cid, data)
        self.blocks[cid] = {"replicas": [n.node_id for n in targets], "sha256": hashlib.sha256(data).hexdigest(),
                            "length": len(data)}
        return cid

    def rewrite(self, cid: int, data: bytes) -> None:
        """Update a chunk in place on all live replicas (stale dead replicas are dropped)."""
        meta = self.blocks[cid]
        meta["replicas"] = [r for r in meta["replicas"] if self.datanodes[r].alive]
        if not meta["replicas"]:
            meta["replicas"] = [n.node_id for n in self._place(cid, self.replication)]
        for r in meta["replicas"]:
            self.datanodes[r].store(cid, data)
        meta["sha256"] = hashlib.sha256(data).hexdigest()
        meta["length"] = len(data)

    def read(self, cid: int) -> bytes:
        """Read with replica failover + checksum verification."""
        meta = self.blocks[cid]
        last_err: Optional[Exception] = None
        for r in meta["replicas"]:
            node = self.datanodes[r]
            try:
                data = node.load(cid)
            except (ConnectionError, OSError) as exc:
                last_err = exc
                continue
            if hashlib.sha256(data).hexdigest() == meta["sha256"]:
                return data
            trace_log(f"[HDFS_MASTER] Checksum mismatch for Chunk {cid} on {node.name}; trying next replica.")
            last_err = IOError("corrupt replica")
        raise IOError(f"Chunk {cid} unavailable: {last_err}")

    def release(self, cid: int) -> None:
        meta = self.blocks.pop(cid, None)
        if meta:
            for r in meta["replicas"]:
                self.datanodes[r].delete(cid)

    def fail_datanode(self, node_id: int) -> List[Tuple[int, Optional[str]]]:
        """Marks a DataNode dead (missed heartbeats) and re-replicates under-replicated chunks.
        Returns [(chunk_id, target DataNode name or None)]."""
        node = self.datanodes[node_id]
        node.alive = False
        results: List[Tuple[int, Optional[str]]] = []
        for cid in sorted(self.blocks):
            meta = self.blocks[cid]
            if node_id not in meta["replicas"]:
                continue
            meta["replicas"] = [r for r in meta["replicas"] if r != node_id]
            target = self._re_replicate(cid)
            results.append((cid, target))
            if target:
                trace_log(f"[HDFS_MASTER] {node.name} failed! Re-replicating Chunk {cid} to {target} "
                          f"({self.replication}x restored).")
            else:
                trace_log(f"[HDFS_MASTER] {node.name} failed! Chunk {cid} remains under-replicated "
                          f"({len(meta['replicas'])}/{self.replication}): no spare DataNode.")
        return results

    def _re_replicate(self, cid: int) -> Optional[str]:
        meta = self.blocks[cid]
        if len(meta["replicas"]) >= self.replication:
            return None
        if not meta["replicas"]:
            trace_log(f"[HDFS_MASTER] Chunk {cid} LOST: no surviving replica.")
            return None
        data = self.read(cid)  # from a surviving verified replica
        candidates = sorted((n for n in self.live_nodes() if n.node_id not in meta["replicas"]),
                            key=lambda n: (n.chunk_count(), n.node_id))
        if not candidates:
            return None
        target = candidates[0]
        target.store(cid, data)
        meta["replicas"].append(target.node_id)
        return target.name

    def under_replicated(self) -> List[int]:
        return [c for c, m in self.blocks.items() if len(m["replicas"]) < self.replication]


# =====================================================================
# NFS-style server: VFS / metadata manager over TCP (JSON lines)
# =====================================================================

class DFSServer:
    """Stateless-style file server: every RPC carries the file handle (Slide 05)."""

    def __init__(self, work_dir: Optional[str] = None, num_datanodes: int = 3,
                 replication: int = 2, chunk_size: int = 8) -> None:
        self._own_dir = work_dir is None
        self.work_dir = work_dir or tempfile.mkdtemp(prefix="dfs_lab12_")
        self.blocks = BlockManager(self.work_dir, num_datanodes, replication, chunk_size)
        self.lock = threading.RLock()
        self.clock = INITIAL_MTIME - MTIME_STEP
        self.next_inode = FIRST_INODE
        self.vfs: Dict[str, int] = {}                 # path -> handle (VFS lookup table)
        self.inodes: Dict[int, Dict[str, Any]] = {}   # handle -> {gen, mtime, size, chunks, path}
        self.generation = 1
        self.rpc_count = 0
        self._srv: Optional[socketserver.ThreadingTCPServer] = None
        self.port = 0

    # ---- lifecycle ----
    def start(self, port: int = 0) -> int:
        server = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self) -> None:
                for line in self.rfile:
                    try:
                        req = json.loads(line.decode())
                        resp = server.dispatch(req)
                    except Exception as exc:  # protocol-level failure
                        resp = {"ok": False, "err": "EIO", "msg": str(exc)}
                    self.wfile.write((json.dumps(resp) + "\n").encode())
                    self.wfile.flush()

        socketserver.ThreadingTCPServer.allow_reuse_address = True
        socketserver.ThreadingTCPServer.daemon_threads = True
        self._srv = socketserver.ThreadingTCPServer(("127.0.0.1", port), Handler)
        self.port = self._srv.server_address[1]
        threading.Thread(target=self._srv.serve_forever, daemon=True).start()
        return self.port

    def stop(self) -> None:
        if self._srv:
            self._srv.shutdown()
            self._srv.server_close()
        if self._own_dir:
            shutil.rmtree(self.work_dir, ignore_errors=True)

    # ---- helpers ----
    def _tick(self) -> int:
        self.clock += MTIME_STEP
        return self.clock

    def _make_handle(self) -> int:
        fh = (VOLUME_ID << 8) | (self.next_inode & 0xFF)
        self.next_inode += 1
        return fh

    def _content(self, ino: Dict[str, Any]) -> bytes:
        return b"".join(self.blocks.read(c) for c in ino["chunks"])

    def _store_content(self, ino: Dict[str, Any], content: bytes) -> None:
        """Re-slice into chunks; rewrite only chunks whose bytes changed (others untouched)."""
        cs = self.blocks.chunk_size
        pieces = [content[i:i + cs] for i in range(0, len(content), cs)]
        old = ino["chunks"]
        new_ids: List[int] = []
        for idx, piece in enumerate(pieces):
            if idx < len(old):
                cid = old[idx]
                if hashlib.sha256(piece).hexdigest() != self.blocks.blocks[cid]["sha256"]:
                    self.blocks.rewrite(cid, piece)
                new_ids.append(cid)
            else:
                new_ids.append(self.blocks.allocate(piece))
        for cid in old[len(pieces):]:
            self.blocks.release(cid)
        ino["chunks"] = new_ids
        ino["size"] = len(content)

    def _resolve(self, req: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
        fh = req.get("fh")
        ino = self.inodes.get(fh)
        if ino is None or ino["gen"] != req.get("gen"):
            return None, {"ok": False, "err": "ESTALE", "msg": f"Stale file handle {fmt_fh(fh) if isinstance(fh, int) else fh}"}
        return ino, None

    # ---- RPC dispatch ----
    def dispatch(self, req: Dict[str, Any]) -> Dict[str, Any]:
        with self.lock:
            self.rpc_count += 1
            op = req.get("op")
            if op == "LOOKUP":
                path = req["path"]
                fh = self.vfs.get(path)
                if fh is None:
                    if not req.get("create"):
                        return {"ok": False, "err": "ENOENT", "msg": f"No such file: {path}"}
                    fh = self._make_handle()
                    ino = {"gen": self.generation, "mtime": self._tick(), "size": 0, "chunks": [], "path": path}
                    self.generation += 1
                    self.inodes[fh] = ino
                    self.vfs[path] = fh
                    self._store_content(ino, b64d(req.get("data", "")))
                ino = self.inodes[fh]
                return {"ok": True, "fh": fh, "gen": ino["gen"], "mtime": ino["mtime"], "size": ino["size"]}
            ino, err = self._resolve(req)
            if err:
                return err
            if op == "GETATTR":
                return {"ok": True, "mtime": ino["mtime"], "size": ino["size"]}
            if op == "READ":
                return {"ok": True, "data": b64e(self._content(ino)), "mtime": ino["mtime"]}
            if op == "WRITE":
                content = bytearray(self._content(ino))
                off, data = req["offset"], b64d(req["data"])
                if off > len(content):
                    content.extend(b"\x00" * (off - len(content)))
                content[off:off + len(data)] = data
                self._store_content(ino, bytes(content))
                ino["mtime"] = self._tick()
                return {"ok": True, "mtime": ino["mtime"], "size": ino["size"]}
            if op == "REMOVE":
                for cid in ino["chunks"]:
                    self.blocks.release(cid)
                self.vfs.pop(ino["path"], None)
                self.inodes.pop(req["fh"], None)
                return {"ok": True}
            return {"ok": False, "err": "ENOSYS", "msg": f"Unknown op {op}"}


# =====================================================================
# Client with Close-to-Open caching
# =====================================================================

class DFSError(Exception):
    def __init__(self, code: str, msg: str) -> None:
        super().__init__(f"{code}: {msg}")
        self.code = code


class DFSClient:
    def __init__(self, name: str, port: int, ttl: float = 3.0,
                 clock: Optional[Callable[[], float]] = None) -> None:
        self.name = name
        self.ttl = ttl
        self.clock = clock or (lambda: 0.0)
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.rfile = self.sock.makefile("rb")
        self.handles: Dict[str, Tuple[int, int]] = {}            # path -> (fh, gen)
        self.cache: Dict[int, Dict[str, Any]] = {}               # fh -> {mtime, data, checked_at, dirty}
        self.open_files: Dict[int, int] = {}                     # fd -> fh
        self._next_fd = 3
        self.rpcs = 0
        self.stats = {"cache_hits": 0, "revalidations": 0, "invalidations": 0}

    def close_connection(self) -> None:
        try:
            self.rfile.close()
            self.sock.close()
        except OSError:
            pass

    def _rpc(self, req: Dict[str, Any]) -> Dict[str, Any]:
        self.rpcs += 1
        self.sock.sendall((json.dumps(req) + "\n").encode())
        line = self.rfile.readline()
        if not line:
            raise DFSError("EIO", "connection closed")
        resp = json.loads(line.decode())
        if not resp.get("ok"):
            if resp.get("err") == "ESTALE":
                self.cache = {k: v for k, v in self.cache.items() if k != req.get("fh")}
                self.handles = {p: h for p, h in self.handles.items() if h[0] != req.get("fh")}
            raise DFSError(resp.get("err", "EIO"), resp.get("msg", ""))
        return resp

    def _hreq(self, op: str, fh: int, **kw: Any) -> Dict[str, Any]:
        gen = next(g for (f, g) in self.handles.values() if f == fh)
        return self._rpc({"op": op, "fh": fh, "gen": gen, **kw})

    # ---- file API ----
    def lookup(self, path: str, create: bool = False, data: bytes = b"") -> int:
        r = self._rpc({"op": "LOOKUP", "path": path, "create": create, "data": b64e(data)})
        self.handles[path] = (r["fh"], r["gen"])
        trace_log(f"[{self.name}] LOOKUP path='{path}' -> Obtained FileHandle {fmt_fh(r['fh'])}.")
        return r["fh"]

    def open(self, path: str) -> int:
        """Close-to-Open: ALWAYS revalidate attributes on open; invalidate cache if mtime changed."""
        fh = self.handles[path][0] if path in self.handles else self.lookup(path)
        attrs = self._hreq("GETATTR", fh)
        self.stats["revalidations"] += 1
        entry = self.cache.get(fh)
        if entry and entry["mtime"] != attrs["mtime"]:
            trace_log(f"[{self.name}] OPEN -> mtime changed ({entry['mtime']} -> {attrs['mtime']}); cache invalidated.")
            self.stats["invalidations"] += 1
            entry = None
        if entry is None:
            data = b64d(self._hreq("READ", fh)["data"])
            self.cache[fh] = {"mtime": attrs["mtime"], "data": data, "checked_at": self.clock(), "dirty": []}
            trace_log(f"[{self.name}] OPEN -> Fetched Attributes (mtime={attrs['mtime']}). Cached locally.")
        else:
            entry["checked_at"] = self.clock()
            trace_log(f"[{self.name}] OPEN -> Attributes unchanged (mtime={attrs['mtime']}). Cache still valid.")
        fd = self._next_fd
        self._next_fd += 1
        self.open_files[fd] = fh
        return fd

    def read(self, fd: int, offset: int = 0, length: int = -1) -> bytes:
        fh = self.open_files[fd]
        entry = self.cache[fh]
        if self.clock() - entry["checked_at"] >= self.ttl:
            attrs = self._hreq("GETATTR", fh)
            self.stats["revalidations"] += 1
            if attrs["mtime"] != entry["mtime"]:
                trace_log(f"[{self.name}] READ -> TTL expired. Re-validated mtime ({attrs['mtime']} != "
                          f"{entry['mtime']}). Local cache invalidated!")
                self.stats["invalidations"] += 1
                data = b64d(self._hreq("READ", fh)["data"])
                entry = self.cache[fh] = {"mtime": attrs["mtime"], "data": data,
                                          "checked_at": self.clock(), "dirty": []}
            else:
                trace_log(f"[{self.name}] READ -> TTL expired. Re-validated mtime ({attrs['mtime']} == "
                          f"{entry['mtime']}). Cache retained.")
                entry["checked_at"] = self.clock()
        else:
            self.stats["cache_hits"] += 1
            trace_log(f"[{self.name}] READ -> Served from local cache (TTL valid; may be stale).")
        data = entry["data"]
        return data[offset:] if length < 0 else data[offset:offset + length]

    def write(self, fd: int, offset: int, data: bytes) -> None:
        """Buffered locally (write-behind); flushed to the server on close()."""
        fh = self.open_files[fd]
        entry = self.cache[fh]
        buf = bytearray(entry["data"])
        if offset > len(buf):
            buf.extend(b"\x00" * (offset - len(buf)))
        buf[offset:offset + len(data)] = data
        entry["data"] = bytes(buf)
        entry["dirty"].append((offset, data))

    def close(self, fd: int) -> None:
        """Close-to-Open: flush all dirty buffers to the server before close completes."""
        fh = self.open_files.pop(fd)
        entry = self.cache[fh]
        for offset, data in entry["dirty"]:
            r = self._hreq("WRITE", fh, offset=offset, data=b64e(data))
            entry["mtime"] = r["mtime"]
            trace_log(f"[{self.name}] WRITE FileHandle {fmt_fh(fh)} -> Modified server file (mtime={r['mtime']}).")
        entry["dirty"] = []
        entry["checked_at"] = self.clock()

    def remove(self, path: str) -> None:
        fh = self.handles[path][0]
        self._hreq("REMOVE", fh)
        self.handles.pop(path, None)
        self.cache.pop(fh, None)


# =====================================================================
# Coda Disconnected Operation & ASR Conflict Resolution (Slides 11-13, 37)
# =====================================================================

class CodaVenusClient:
    """
    Simulates Coda Venus Cache Manager with 3 disconnected operation states:
    1. HOARDING      : Connected; pre-fetches critical files + records baseline mtime.
    2. EMULATION     : Disconnected; serves reads/writes locally, appends to Replay Log.
    3. REINTEGRATION : Reconnects; replays log or invokes Application-Specific Resolver (ASR)
                       on concurrent write-write conflict (or flags manual repair if ASR fails).
    """

    def __init__(self, name: str, dfs_client: DFSClient) -> None:
        self.name = name
        self.client = dfs_client
        self.state = "HOARDING"
        self.hoard_db: Dict[str, Dict[str, Any]] = {}   # path -> {fh, base_mtime, data}
        self.replay_log: List[Tuple[str, bytes]] = []   # [(path, new_full_bytes)]
        self.conflicts: Set[str] = set()
        self.asrs: Dict[str, Callable[[bytes, bytes, bytes], Optional[bytes]]] = {}

    def register_asr(self, ext: str, resolver: Callable[[bytes, bytes, bytes], Optional[bytes]]) -> None:
        """Registers an Application-Specific Resolver: fn(base, local_ver, server_ver) -> merged | None."""
        self.asrs[ext] = resolver

    def hoard(self, path: str) -> None:
        fh = self.client.lookup(path)
        fd = self.client.open(path)
        data = self.client.read(fd)
        base_mtime = self.client.cache[fh]["mtime"]
        self.client.close(fd)
        self.hoard_db[path] = {"fh": fh, "base_mtime": base_mtime, "base_data": data, "data": data}
        trace_log(f"[{self.name}/CODA] HOARDING '{path}' (base mtime={base_mtime}, {len(data)}B).")

    def disconnect(self) -> None:
        self.state = "EMULATION"
        trace_log(f"[{self.name}/CODA] Network disconnected -> Entering EMULATION state.")

    def offline_write(self, path: str, new_data: bytes) -> None:
        if self.state != "EMULATION":
            raise RuntimeError("offline_write requires EMULATION state")
        if path not in self.hoard_db:
            raise DFSError("ENOENT", f"{path} not in Hoard DB")
        self.hoard_db[path]["data"] = new_data
        self.replay_log.append((path, new_data))
        trace_log(f"[{self.name}/CODA] EMULATION write logged to Coda Replay Log for '{path}'.")

    def reintegrate(self) -> Dict[str, str]:
        """Replays offline log against server; detects write-write conflicts & invokes ASRs."""
        self.state = "REINTEGRATION"
        outcomes: Dict[str, str] = {}
        for path, local_data in list(self.replay_log):
            rec = self.hoard_db[path]
            fd = self.client.open(path)
            srv_data = self.client.read(fd)
            srv_mtime = self.client.cache[rec["fh"]]["mtime"]
            if srv_mtime == rec["base_mtime"]:
                # Clean replay: no concurrent server modification
                self.client.write(fd, 0, local_data)
                self.client.close(fd)
                outcomes[path] = "REPLAYED_CLEAN"
                trace_log(f"[{self.name}/CODA] REINTEGRATION '{path}' -> Clean replay committed.")
            else:
                # Concurrent write-write conflict detected!
                _, ext = os.path.splitext(path)
                asr = self.asrs.get(ext)
                merged = asr(rec["base_data"], local_data, srv_data) if asr else None
                if merged is not None:
                    self.client.write(fd, 0, merged)
                    self.client.close(fd)
                    outcomes[path] = "RESOLVED_BY_ASR"
                    trace_log(f"[{self.name}/CODA] REINTEGRATION conflict on '{path}' -> Resolved automatically by ASR!")
                else:
                    self.client.close(fd)
                    self.conflicts.add(path)
                    outcomes[path] = "CONFLICT_MANUAL_REPAIR"
                    trace_log(f"[{self.name}/CODA] REINTEGRATION conflict on '{path}' -> ASR failed; flagged for manual repair.")
        self.replay_log.clear()
        self.state = "HOARDING"
        return outcomes


# =====================================================================
# Slide 36 numerical solvers
# =====================================================================

def solve_slide36_rtt(reads: int = 1000, rtt_ms: float = 10.0) -> Dict[str, Any]:
    nfs_ms = reads * rtt_ms          # one READ RPC per small read
    afs_ms = 1 * rtt_ms              # one whole-file FETCH, then local reads
    return {"nfs_ms": nfs_ms, "nfs_seconds": nfs_ms / 1000, "afs_ms": afs_ms, "speedup": nfs_ms / afs_ms}


def solve_slide36_hdfs(file_mb: int = 1_000_000, block_mb: int = 128, replication: int = 3) -> Dict[str, Any]:
    blocks = math.ceil(file_mb / block_mb)
    last_block_mb = file_mb - (blocks - 1) * block_mb
    actual_mb = file_mb * replication                      # HDFS does not pad the final block
    nominal_mb = blocks * block_mb * replication           # slide's formula (pads last block)
    return {"blocks": blocks, "last_block_mb": last_block_mb, "actual_stored_mb": actual_mb,
            "nominal_stored_mb": nominal_mb, "approx_tb": round(actual_mb / 1_000_000, 3)}


# =====================================================================
# Demo (Slide 39 trace)
# =====================================================================

def run_demo() -> None:
    server = DFSServer(replication=2, chunk_size=8)
    port = server.start(0)
    fake_time = [0.0]
    now = lambda: fake_time[0]
    clients = [DFSClient(f"CLIENT_{i}", port, ttl=3.0, clock=now) for i in (1, 2, 3)]
    c1, c2, c3 = clients
    try:
        c1.lookup("/docs/file.txt", create=True, data=b"Distributed file system content!!")  # 33 B -> 5 chunks (100-104)
        fd1 = c1.open("/docs/file.txt")
        c2.lookup("/docs/file.txt")
        fd2 = c2.open("/docs/file.txt")
        c2.write(fd2, 0, b"UPDATED!")
        c2.close(fd2)
        c1.read(fd1)                       # within TTL -> stale cached read (documented NFS weakness)
        fake_time[0] += 5                  # TTL expires
        data = c1.read(fd1)
        assert data.startswith(b"UPDATED!"), data
        c1.close(fd1)
        server.blocks.fail_datanode(2)     # HDFS failure + re-replication
        c3.lookup("/docs/file.txt")
        fd3 = c3.open("/docs/file.txt")
        trace_log(f"[CLIENT_3] READ after DataNode_2 failure -> {c3.read(fd3)!r} (replica failover OK).")
        c3.close(fd3)
    finally:
        for c in clients:
            c.close_connection()
        server.stop()


def main() -> None:
    if "--math" in sys.argv:
        print("Slide 36 Problem 1:", solve_slide36_rtt())
        print("Slide 36 Problem 2:", solve_slide36_hdfs())
        return
    run_demo()


if __name__ == "__main__":
    main()

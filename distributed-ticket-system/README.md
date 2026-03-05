# Distributed Ticket Booking System

A distributed ticket reservation platform written in Go that demonstrates four
classical distributed-systems algorithms across a cluster of networked nodes.
Designed for a university Distributed Systems course demo.

---

## Table of Contents

1. [System Overview](#system-overview)
2. [Project Structure](#project-structure)
3. [How It Works — Architecture](#how-it-works--architecture)
4. [Algorithm Deep-Dives](#algorithm-deep-dives)
   - [Bully Algorithm](#1-bully-algorithm--leader-election)
   - [Ricart-Agrawala](#2-ricart-agrawala--distributed-mutual-exclusion)
   - [Chandy-Lamport](#3-chandy-lamport--global-snapshot)
   - [Checkpointing](#4-checkpointing)
5. [Prerequisites & Setup](#prerequisites--setup)
6. [Running the Cluster](#running-the-cluster)
7. [CLI Command Reference](#cli-command-reference)
8. [Demo Script (Professor Walkthrough)](#demo-script-professor-walkthrough)
9. [Edge Cases & How They Are Handled](#edge-cases--how-they-are-handled)
10. [Design Decisions & Known Limitations](#design-decisions--known-limitations)

---

## System Overview

| Property | Value |
|---|---|
| Language | Go 1.21+ |
| Communication | gRPC over LAN (insecure transport) |
| Wire format | JSON (custom gRPC codec — no `protoc` needed) |
| Nodes | 4 (one per laptop) |
| Seats | 5 (`seat1` – `seat5`) |
| Seat states | `available` · `booked_by_nodeX` |

Each node is both a **gRPC server** (receives RPCs from peers) and a **gRPC
client** (sends RPCs to peers).  All four nodes run identical binaries; only
the `--id` and `--peers` flags differ.

---

## Project Structure

```
distributed-ticket-system/
├── proto/
│   ├── booking.proto        — canonical interface definition (documentation)
│   ├── codec.go             — JSON gRPC codec (replaces binary protobuf)
│   ├── types.go             — Go message structs (used instead of generated code)
│   └── booking_grpc.go      — hand-written gRPC service stubs
├── node/
│   └── node.go              — Node struct · gRPC server · NodeFacade impl
├── algorithms/
│   ├── bully.go             — Bully leader election + NodeFacade interface
│   ├── ricart_agrawala.go   — Ricart-Agrawala mutual exclusion
│   ├── snapshot.go          — Chandy-Lamport global snapshot
│   └── checkpoint.go        — Checkpointing (save / restore)
├── storage/
│   └── seats.go             — Thread-safe seat store
├── cli/
│   └── commands.go          — Interactive terminal CLI
├── main.go                  — Entry point · flag parsing · startup sequence
├── go.mod
└── README.md
```

### Import graph (no cycles)

```
storage  ←────────────────────────────┐
proto    ←────────────────────────────┤
algorithms  (imports proto, storage)  │
node        (imports algorithms, proto, storage)
cli         (imports node, algorithms)
main        (imports node, cli)
```

The `algorithms` package defines a `NodeFacade` interface.  `node.Node`
implements it.  This prevents an import cycle while keeping each package
independently testable.

---

## How It Works — Architecture

### Startup sequence

```
main.go
  │
  ├─ parse --id, --port, --peers flags
  ├─ validate: own ID not in peers, no duplicate peer IDs
  ├─ node.NewNode(id, port, peers)
  ├─ node.Start()           — launches gRPC server goroutine
  ├─ node.WaitForPeers()    — parallel ping loop until all peers respond
  ├─ bully.StartHeartbeatChecker()  — background heartbeat goroutine
  ├─ sleep(staggered delay) — higher IDs delay less → win election faster
  ├─ bully.StartElection()  — initial startup election
  └─ cli.StartCLI()         — blocks, reading stdin
```

### gRPC service (BookingService)

| RPC | Direction | Used by |
|---|---|---|
| `SendElection` | peer → peer | Bully (ELECTION / OK / COORDINATOR) |
| `SendHeartbeat` | follower → leader | Bully liveness check |
| `RequestCS` | requester → all peers | Ricart-Agrawala REQUEST (may block) |
| `ReleaseCS` | — | Protocol placeholder (handled implicitly) |
| `SendMarker` | initiator → all (flood) | Chandy-Lamport MARKER |
| `GetClusterState` | initiator → peer | Snapshot state collection |
| `UpdateSeat` | booking node → all | Seat synchronisation after CS |

### Lamport logical clock

Every node maintains an atomic `int64` clock.

- **Send event** — `TickClock()` increments and returns the new value.  The
  value is embedded in every outgoing message that needs ordering (currently
  `CSRequest`).
- **Receive event** — `UpdateClock(remote)` applies the rule
  `clock = max(clock, remote) + 1`.

---

## Algorithm Deep-Dives

### 1. Bully Algorithm — Leader Election

**Goal:** The node with the highest ID becomes the unique leader.

**Implementation file:** `algorithms/bully.go`

#### Normal flow

```
Node 1 detects heartbeat failure from Node 4 (leader)
  │
  └─ StartElection()
       │
       ├─ sends ELECTION to Node 2 (higher) → Node 2 replies OK, starts its own election
       ├─ sends ELECTION to Node 3 (higher) → Node 3 replies OK, starts its own election
       └─ sends ELECTION to Node 4 (higher) → timeout (Node 4 is dead)
             │
Node 3 gets ELECTION from Node 1 & 2 → starts own election
  └─ sends ELECTION to Node 4 → timeout
  └─ no higher node replies → becomeCoordinator()
       ├─ sets leaderID = 3
       └─ broadcasts COORDINATOR to Node 1, 2 (and 4 if reachable)

[Node3] *** elected as leader ***
[Node1] acknowledges Node3 as new leader
[Node2] acknowledges Node3 as new leader
```

#### Key timing constants

| Constant | Value | Purpose |
|---|---|---|
| Heartbeat interval | 5 s | How often followers ping the leader |
| Heartbeat timeout | 2 s | Time before a ping is considered failed |
| Election OK wait | 3 s | How long a node waits for any OK reply |
| COORDINATOR wait | 5 s | How long to wait for COORDINATOR after receiving OK |

#### `simulate leader failure`

When the current leader types this command:

1. The node sets `simulatingFailure = true`.
2. **Both** `SendHeartbeat` **and** `SendElection` RPCs return errors — so the
   node appears completely dead (not just unresponsive to heartbeats).
3. The node sets its local `leaderID = -1`.
4. After 15 s `simulatingFailure` is reset.  If another leader was elected in
   the meantime (it sent a COORDINATOR which this node recorded), the node
   rejoins quietly.  If no leader was elected, it starts a fresh election.

> **Important:** type `simulate leader failure` on the **leader node** to
> trigger a visible re-election.  Typing it on a follower causes a brief
> spurious election that Node 4 quickly wins back.

---

### 2. Ricart-Agrawala — Distributed Mutual Exclusion

**Goal:** At most one node may book or cancel a seat at any given time.

**Implementation file:** `algorithms/ricart_agrawala.go`

#### Critical-section lifecycle

```
bookSeat("seat3")  [on Node 2]
  │
  └─ RA.RequestCS("seat3")
       │
       ├─ csLock.Lock()        ← serialises concurrent CS requests from THIS node
       ├─ TickClock() → ts=5
       ├─ set requesting=true, requestTS=5
       │
       ├─ goroutine → RequestCS RPC to Node 1 ─────────────┐
       ├─ goroutine → RequestCS RPC to Node 3 ─────────────┤  (parallel)
       └─ goroutine → RequestCS RPC to Node 4 ─────────────┘
                                                            │
                                    each peer's HandleRequest() fires:
                                      if peer NOT requesting → reply immediately
                                      if peer requesting AND has priority → block until peer releases
                                                            │
       ← waits for 3 replies on replyChan ─────────────────┘
       │
       (all replies received)
       │
  [Node2] entering critical section for seat3
       │
  re-check seat3 == "available"  ← double-check inside CS
  n.Seats.Set("seat3", "booked_by_node2")
  BroadcastSeatUpdate("seat3", "booked_by_node2")
       │
  RA.ReleaseCS()
       ├─ requesting = false
       ├─ close all deferred channels  ← unblocks any waiting HandleRequest goroutines
       └─ csLock.Unlock()              ← allows next queued RequestCS on this node
```

#### Deferral rule

Peer B defers its reply to peer A if:

```
B.requesting == true
AND (
    A.timestamp < B.timestamp       // A's request is older → A has priority
    OR
    (A.timestamp == B.timestamp AND A.nodeID < B.nodeID)  // lower ID wins tie
)
```

#### Blocking-gRPC deferred-reply model

Instead of sending a separate RELEASE message, deferred replies are implemented
by **blocking the gRPC handler goroutine** until the CS holder calls
`ReleaseCS()`.  This maps cleanly onto gRPC's synchronous request/reply model:

```
Node B (in CS)              Node A (waiting for reply from B)
     │                               │
     │ HandleRequest() called        │ RequestCS RPC goroutine blocks
     │ → shouldDefer = true          │   waiting for response
     │ → ch := make(chan struct{})    │
     │ → append ch to deferred       │
     │ → <-ch  [blocks]              │
     │                               │
     │ ReleaseCS() called            │
     │ → close(ch)  [unblocks]  ─────┤
     │ → return CSReply{Granted}     │ RPC returns → token sent to replyChan
     │                               │ → Node A's replyChan fills up → enters CS
```

#### Seat ownership on cancel

`cancel seat <id>` acquires the same RA critical section as a booking.  Inside
the CS, the node checks that the seat is owned by itself:

```
status == "booked_by_nodeX"  where X == this node's ID
```

If not, it releases CS without making any change and prints an error.

---

### 3. Chandy-Lamport — Global Snapshot

**Goal:** Capture a consistent global state of all seats without pausing the
system.

**Implementation file:** `algorithms/snapshot.go`

#### Protocol

```
Initiator (any node that types "snapshot")
  │
  ├─ record own seat state → s.localState  (captured RIGHT NOW)
  ├─ store in snapshotStates[snapID]
  │
  ├─ send MARKER(snapID) to Node 1  ─────────────────────────────────┐
  ├─ send MARKER(snapID) to Node 2  ─────────────────────────────────┤ parallel
  └─ send MARKER(snapID) to Node 3  ─────────────────────────────────┘
                                                                      │
                             Each peer's HandleMarker() fires:
                               if first MARKER for this snapID:
                                 → record seat state → snapshotStates[snapID]
                                 → forward MARKER to all OTHER peers (flood)
                               else:
                                 → note the channel as done
                                                                      │
  wait for all MARKER RPCs to return
  │
  finalizeSnapshot(snapID)
    │
    ├─ own entry: s.localState  (point-in-time, NOT current state)
    └─ for each peer:
         GetClusterState(snapshotId=snapID)  ← peer returns its snapshotStates[snapID]
         (falls back to current state if the peer never saw the MARKER)
    │
    write  snapshot_<snapID>.json
    delete snapshotStates[snapID]  ← prevent memory leak
```

#### Snapshot JSON format

```json
{
  "snapshot_id": 1741276800123456789,
  "leader": 4,
  "timestamp": "2026-03-06T10:00:00Z",
  "nodes": [
    {
      "node_id": 1,
      "seats": {
        "seat1": "available",
        "seat2": "booked_by_node2",
        "seat3": "available",
        "seat4": "available",
        "seat5": "available"
      }
    },
    { "node_id": 2, "seats": { ... } },
    { "node_id": 3, "seats": { ... } },
    { "node_id": 4, "seats": { ... } }
  ]
}
```

> Filenames use the **nanosecond** snapshot ID (e.g.
> `snapshot_1741276800123456789.json`), so two snapshots taken within the same
> second never overwrite each other.

---

### 4. Checkpointing

**Goal:** Persist and restore seat state for fault recovery.

**Implementation file:** `algorithms/checkpoint.go`

#### Save

```
> checkpoint   (on Node 1)

SaveCheckpoint():
  → read SeatStore
  → marshal to JSON
  → write checkpoint_node1.json
```

#### Restore

```
> restore checkpoint   (on Node 1)

RestoreCheckpoint():
  → AcquireCS("__restore__")   ← RA critical section (blocks other bookings)
  → LoadFromMap(cf.Seats)       ← update local SeatStore
  → for each seat:
      goroutines → UpdateSeat RPC to all peers  ← sync cluster
  → FreeCS()                    ← release critical section
```

The restore acquires the RA critical section using the special sentinel seat ID
`"__restore__"`.  This ensures no booking or cancellation is in progress on any
node while the restore broadcast is happening.

#### Checkpoint JSON format

```json
{
  "node_id": 1,
  "timestamp": "2026-03-06T10:00:00Z",
  "seats": {
    "seat1": "available",
    "seat2": "booked_by_node2",
    "seat3": "available",
    "seat4": "available",
    "seat5": "available"
  }
}
```

> Each node saves its own checkpoint file (`checkpoint_node1.json`,
> `checkpoint_node2.json`, …).  A node can only restore its own checkpoint.

---

## Prerequisites & Setup

### Requirements

- **Go 1.21+** — `go version`
- **LAN connectivity** between all laptops (or use `localhost` for single-machine testing)
- **Open firewall ports** 5001–5004 (or whichever ports you choose)

### One-time setup

```bash
cd distributed-ticket-system
go mod tidy        # resolves and downloads grpc dependency, writes go.sum
go build ./...     # confirms everything compiles
```

No code generation is needed.  The `proto/codec.go` file registers a JSON
codec that replaces gRPC's default binary-protobuf encoder, so the project runs
without `protoc` or any generated `.pb.go` files.

---

## Running the Cluster

### On four separate laptops (LAN)

Replace the IP addresses with your actual LAN addresses.

| Node | Laptop IP | Port |
|---|---|---|
| Node 1 | 192.168.1.10 | 5001 |
| Node 2 | 192.168.1.11 | 5002 |
| Node 3 | 192.168.1.12 | 5003 |
| Node 4 | 192.168.1.13 | 5004 |

**Laptop 1**
```bash
go run main.go --id=1 --port=5001 \
  --peers="2=192.168.1.11:5002,3=192.168.1.12:5003,4=192.168.1.13:5004"
```

**Laptop 2**
```bash
go run main.go --id=2 --port=5002 \
  --peers="1=192.168.1.10:5001,3=192.168.1.12:5003,4=192.168.1.13:5004"
```

**Laptop 3**
```bash
go run main.go --id=3 --port=5003 \
  --peers="1=192.168.1.10:5001,2=192.168.1.11:5002,4=192.168.1.13:5004"
```

**Laptop 4**
```bash
go run main.go --id=4 --port=5004 \
  --peers="1=192.168.1.10:5001,2=192.168.1.11:5002,3=192.168.1.12:5003"
```

> Start all four within 60 seconds.  Each node waits up to 60 s for all peers
> to become reachable before starting the election.

### Single-machine testing (four terminals)

```bash
# Terminal 1
go run main.go --id=1 --port=5001 \
  --peers="2=localhost:5002,3=localhost:5003,4=localhost:5004"

# Terminal 2
go run main.go --id=2 --port=5002 \
  --peers="1=localhost:5001,3=localhost:5003,4=localhost:5004"

# Terminal 3
go run main.go --id=3 --port=5003 \
  --peers="1=localhost:5001,2=localhost:5002,4=localhost:5004"

# Terminal 4
go run main.go --id=4 --port=5004 \
  --peers="1=localhost:5001,2=localhost:5002,3=localhost:5003"
```

### Flag reference

| Flag | Required | Default | Description |
|---|---|---|---|
| `--id` | Yes | — | Unique integer node ID (≥ 1) |
| `--port` | No | 5000 | gRPC listen port |
| `--peers` | No | `""` | Comma-separated `id=host:port` pairs for all OTHER nodes |

**Startup validation** — the program exits immediately with a clear error if:
- `--id` is missing or zero
- the own node ID appears in `--peers`
- any peer ID is duplicated in `--peers`

---

## CLI Command Reference

All commands are typed at the `> ` prompt on each node's terminal.

| Command | Description |
|---|---|
| `show leader` | Print the current leader node ID |
| `show nodes` | List this node and all known peers with their addresses |
| `show seats` | Print all seat IDs and their current status |
| `book seat <id>` | Book a seat — e.g. `book seat seat3` |
| `cancel seat <id>` | Cancel your own booking on a seat |
| `snapshot` | Initiate a Chandy-Lamport global snapshot |
| `checkpoint` | Save this node's seat state to `checkpoint_nodeX.json` |
| `restore checkpoint` | Restore and broadcast from `checkpoint_nodeX.json` |
| `simulate leader failure` | Make this node appear dead for 15 s (triggers re-election) |
| `help` | Show all commands |

### Notes on specific commands

- **`book seat`** — rejected immediately (before RA runs) if the seat is
  already taken locally.  If somehow entered inside the CS, a second check
  prevents double-booking.
- **`cancel seat`** — only the node that booked the seat can cancel it.
  Attempting to cancel another node's booking prints an ownership error.
- **`simulate leader failure`** — type this on the **leader** for maximum
  demo impact.  The command blocks both heartbeat and election RPCs, so the
  node truly appears dead to all peers.
- **`restore checkpoint`** — acquires the RA CS before making any changes, so
  it cannot race with an in-progress booking on another node.

---

## Demo Script (Professor Walkthrough)

### Step 1 — Start all nodes

Start all four terminals.  Within a few seconds the Bully algorithm runs
automatically.

Expected logs (across all terminals):
```
[Node1] election started
[Node2] election started
[Node3] election started
[Node4] election started
[Node4] *** elected as leader ***
[Node1] acknowledges Node4 as new leader
[Node2] acknowledges Node4 as new leader
[Node3] acknowledges Node4 as new leader
```

### Step 2 — Show seats (any node)

```
> show seats
  seat1      available
  seat2      available
  seat3      available
  seat4      available
  seat5      available
```

### Step 3 — Single booking

On Node 2:
```
> book seat seat1
```

Expected logs:
```
[Node2] REQUEST critical section for seat1 (timestamp=3)
[Node1] REPLY OK to Node2
[Node3] REPLY OK to Node2
[Node4] REPLY OK to Node2
[Node2] entering critical section for seat1
[Node2] *** seat1 booked by Node2 ***
[Node2] leaving critical section, releasing 0 deferred replies
[Node1] seat seat1 updated to "booked_by_node2" (by Node2)
[Node3] seat seat1 updated to "booked_by_node2" (by Node2)
[Node4] seat seat1 updated to "booked_by_node2" (by Node2)
```

### Step 4 — Simultaneous booking (demonstrate mutual exclusion)

On **Node 2** and **Node 3** at the same time, type:
```
> book seat seat3
```

Expected outcome — one node wins, the other is blocked then aborts:
```
[Node2] REQUEST critical section for seat3 (timestamp=5)
[Node3] REQUEST critical section for seat3 (timestamp=5)
[Node3] deferring reply to Node2 (our TS=5, theirs=5)   ← Node2 wins tie (lower ID)
[Node2] entering critical section for seat3
[Node2] *** seat3 booked by Node2 ***
[Node2] leaving critical section, releasing 1 deferred replies
[Node3] sending deferred REPLY to Node2
[Node3] entering critical section for seat3
[Node3] seat3 was already taken (booked_by_node2) — aborting
```

### Step 5 — Attempt cancelled by wrong owner

On Node 3:
```
> cancel seat seat3
```

Expected:
```
[Node3] ERROR: cannot cancel seat3 — it is booked_by_node2 (not yours)
```

On Node 2 (the actual owner):
```
> cancel seat seat3
[Node2] *** seat3 cancelled — now available ***
```

### Step 6 — Checkpoint

On Node 1 (save current state):
```
> checkpoint
[Node1] checkpoint saved → checkpoint_node1.json
```

### Step 7 — Global snapshot

On any node:
```
> snapshot
```

Expected logs:
```
[Node4] *** snapshot initiated (id=1741276800123456789) ***
[Node4] sending MARKER to Node1
[Node4] sending MARKER to Node2
[Node4] sending MARKER to Node3
[Node1] received first MARKER from Node4 — state recorded
[Node2] received first MARKER from Node4 — state recorded
[Node3] received first MARKER from Node4 — state recorded
[Node4] collecting cluster state...
[Node4] *** snapshot completed → snapshot_1741276800123456789.json ***
```

Inspect the generated file:
```json
{
  "snapshot_id": 1741276800123456789,
  "leader": 4,
  "timestamp": "2026-03-06T10:00:00Z",
  "nodes": [
    {"node_id": 4, "seats": {"seat1":"booked_by_node2","seat2":"available","seat3":"available","seat4":"available","seat5":"available"}},
    {"node_id": 1, "seats": {"seat1":"booked_by_node2","seat2":"available","seat3":"available","seat4":"available","seat5":"available"}},
    {"node_id": 2, "seats": {"seat1":"booked_by_node2","seat2":"available","seat3":"available","seat4":"available","seat5":"available"}},
    {"node_id": 3, "seats": {"seat1":"booked_by_node2","seat2":"available","seat3":"available","seat4":"available","seat5":"available"}}
  ]
}
```

### Step 8 — Simulate leader failure and re-election

On **Node 4** (the current leader):
```
> simulate leader failure
[Node4] *** simulating leader failure — unavailable for 15 s ***
```

Within 5–10 seconds, other nodes detect the heartbeat failure:
```
[Node1] leader Node4 heartbeat failed — starting election
[Node2] leader Node4 heartbeat failed — starting election
[Node3] leader Node4 heartbeat failed — starting election
[Node3] *** elected as leader ***
[Node1] acknowledges Node3 as new leader
[Node2] acknowledges Node3 as new leader
```

After 15 s, Node 4 recovers:
```
[Node4] recovered from simulated failure
[Node4] rejoining cluster, current leader is Node3
```

### Step 9 — Restore checkpoint

On Node 1:
```
> restore checkpoint
[Node1] REQUEST critical section for __restore__ (timestamp=12)
...
[Node1] entering critical section for __restore__
[Node1] checkpoint restored from checkpoint_node1.json (saved at 2026-03-06T10:00:00Z)
[Node1] broadcast restored seat state to all peers
[Node1] leaving critical section, releasing 0 deferred replies
```

Verify on any node:
```
> show seats
  seat1      booked_by_node2
  seat2      available
  ...
```

---

## Edge Cases & How They Are Handled

This section documents every correctness issue that was identified during review
and the exact fix applied.

---

### EC-1 — Concurrent `book seat` from the same node corrupts RA state

**Problem:**  The CLI runs `go bookSeat(...)` in a goroutine and returns the
prompt immediately.  If a user types `book seat seat1` and then `book seat
seat2` before the first booking's RA completes, two goroutines call
`RequestCS()` simultaneously on the same `RAState`.  The second goroutine
overwrites `requestTS`, `requestSeat`, and `replyChan`, breaking the mutual-
exclusion guarantee.

**Fix:**  A `csLock sync.Mutex` in `RAState` is acquired at the very start of
`RequestCS()` and released at the very end of `ReleaseCS()`.  Any second call
to `RequestCS()` blocks on `csLock` until the first CS lifecycle completes.

**Files changed:** `algorithms/ricart_agrawala.go`

---

### EC-2 — Snapshot file silently overwrites itself

**Problem:**  The snapshot filename used `time.Now().Unix()` (second
precision).  Two snapshots initiated within the same second produced identical
filenames; the second file silently overwrote the first.

**Fix:**  The filename now uses the snapshot ID, which is
`time.Now().UnixNano()` (nanosecond precision).  Two snapshots taken within the
same second produce different filenames.

```
Before:  snapshot_1741276800.json          (second precision)
After:   snapshot_1741276800123456789.json (nanosecond precision)
```

**Files changed:** `algorithms/snapshot.go`

---

### EC-3 — Snapshot captured current state, not point-in-time state

**Problem:**  The initiator's own entry in `finalizeSnapshot()` called
`s.node.GetSeats().GetAll()` at collection time (after all MARKERs had
returned), not at initiation time.  Peers' states were also fetched at
collection time via `GetClusterState`, not when they received the MARKER.
Any bookings that completed between initiation and collection appeared in the
snapshot inconsistently.

**Fix:**
- Each node stores `snapshotStates[snapID] = localState` the moment it records
  its state (initiator at `InitiateSnapshot()`; peers in `HandleMarker()` on
  first MARKER).
- `finalizeSnapshot()` uses `s.localState` (captured at initiation) for the
  initiator's own entry.
- `GetClusterState` accepts a `SnapshotId` field; when non-zero it returns
  `snapshotStates[snapID]` instead of the current seat map.
- Recorded snapshot states are deleted after finalization to prevent unbounded
  memory growth.

**Files changed:** `algorithms/snapshot.go`, `proto/types.go`, `node/node.go`

---

### EC-4 — `restore checkpoint` bypassed Ricart-Agrawala

**Problem:**  `RestoreCheckpoint()` called `LoadFromMap()` and broadcasted
`UpdateSeat` RPCs without holding the RA critical section.  If another node was
actively inside a booking CS at the same time, that node's `BroadcastSeatUpdate`
could arrive after the restore broadcast and silently overwrite the restored
values.

**Fix:**  `RestoreCheckpoint()` now calls `n.AcquireCS("__restore__")` before
touching seat state.  The special sentinel seat ID `"__restore__"` triggers the
standard RA protocol, which blocks until no other node holds the CS.  After the
broadcast is complete, `n.FreeCS()` releases the section.

`AcquireCS` and `FreeCS` are new methods on `NodeFacade` (delegated to
`n.RA.RequestCS` / `n.RA.ReleaseCS` in `node.go`), so `checkpoint.go` can use
them without importing the `node` package.

**Files changed:** `algorithms/checkpoint.go`, `algorithms/bully.go`
(NodeFacade), `node/node.go`

---

### EC-5 — `simulate leader failure` typed on a non-leader caused a spurious election

**Problem:**  If typed on a follower (say Node 2), the command set Node 2's
local `leaderID = -1` and started an election.  Node 4 (the real leader) was
still alive and responding to heartbeats from Node 1 and Node 3.  Node 2 would
start and quickly lose the election; Node 4 would re-broadcast COORDINATOR.
No lasting damage, but the unnecessary election logs were confusing during a
demo.

**Status:**  This is a UX issue, not a correctness bug.  The documentation now
explicitly states to type `simulate leader failure` on the **leader node** for
correct demo behaviour.  The code is unchanged for this specific case.

---

### EC-6 — Recovered "failed" node immediately re-bullied the new leader

**Problem:**  After `simulate leader failure`, the simulated-dead node set its
own `leaderID = -1`.  When the 15-second recovery timer fired, `leaderID` was
still -1 (it had missed the COORDINATOR broadcast from the new leader).  The
heartbeat checker saw `leaderID == -1` on the next tick, started a fresh
election, and Node 4 won — silently displacing the newly elected Node 3 without
anyone typing a command.

This happened because `simulatingFailure` only blocked heartbeat RPCs; the node
still received and processed ELECTION and COORDINATOR messages.  When Node 3
started an election and sent ELECTION to Node 4, Node 4 replied OK and started
its own election, winning immediately.

**Fix — two parts:**

1. `SendElection` in `node.go` now checks `n.Bully.IsSimulatingFailure()` and
   returns an error if set.  A simulating node rejects **all** election traffic,
   not just heartbeats.  Other nodes' ELECTION messages time out, so they never
   receive an OK from Node 4 and correctly elect the next-highest node.

2. In `SimulateLeaderFailure`'s recovery goroutine, after clearing
   `simulatingFailure`, the node checks `leaderID`:
   - If `leaderID != -1` — another node was elected while we were "down";
     log "rejoining" and do nothing (no fresh election).
   - If `leaderID == -1` — nobody managed to elect a leader; start a fresh
     election.

**Files changed:** `algorithms/bully.go`, `node/node.go`

---

### EC-7 — Failed `BroadcastSeatUpdate` was silently dropped

**Problem:**  `BroadcastSeatUpdate()` ignored errors from `UpdateSeat` RPCs
(`//nolint:errcheck`).  If a peer was temporarily unreachable when a booking
was broadcast, that peer missed the update permanently.  Its seat state
diverged from the cluster with no warning.

**Fix:**  Each goroutine now retries up to **3 times** with exponential
back-off (1 s, 2 s).  If all three attempts fail, a prominent error message is
printed so the operator is aware:

```
[Node2] ERROR: UpdateSeat to Node3 failed after 3 attempts — Node3 seat state may be stale
```

**Files changed:** `node/node.go`

---

### EC-8 — `seatKey()` generated garbage names for seat numbers ≥ 10

**Problem:**  `seatKey(n)` was implemented as:
```go
return "seat" + string(rune('0'+n))
```
For `n = 10`, `'0' + 10 = ':'`, producing `"seat:"` instead of `"seat10"`.
The system only uses 5 seats so this was silent, but would break silently if
the seat count was ever increased.

**Fix:**
```go
return fmt.Sprintf("seat%d", n)
```

**Files changed:** `storage/seats.go`

---

### EC-9 — `GetClient()` panicked instead of returning an error

**Problem:**  If an unknown peer ID was somehow passed to `GetClient()`, the
entire node process crashed with `panic("unknown peer X")`.  Even though this
path requires a programming bug, a crash is always worse than a recoverable
error.

**Fix:**  `GetClient()` now returns an `errBookingClient` — a struct that
implements `BookingServiceClient` but returns a descriptive error for every RPC
method call.  The node process continues running, and any algorithm that calls
the erroneous client receives a clear error it can log and handle.

```go
type errBookingClient struct{ err error }
// all 7 BookingServiceClient methods return (nil, e.err)
```

**Files changed:** `node/node.go`

---

### EC-10 — `WaitForPeers()` shared a deadline across peers sequentially

**Problem:**  The original implementation checked peers one at a time in a
loop, sharing a single 60-second overall deadline.  If Node 2 was slow to
start and consumed 55 seconds, Node 3 was only given 5 seconds to become
reachable.  In the worst case, the last peer in the list could fail to connect
even though it started well within the 60-second window.

**Fix:**  `WaitForPeers()` now launches one goroutine per peer.  All goroutines
run concurrently against the same deadline and are waited on with a
`sync.WaitGroup`.  Every peer gets the full 60-second budget independently.

```
Before:  Node1→Node2→Node3 (sequential, shared 60 s)
After:   Node1 ┐
         Node2 ├── parallel, all share the same 60 s deadline
         Node3 ┘
```

**Files changed:** `node/node.go`

---

### EC-11 — Duplicate or self node IDs were not validated at startup

**Problem:**  If two nodes were started with the same `--id`, the Bully
tie-breaking logic (`lower ID wins`) and RA priority comparisons became
ambiguous.  If a node accidentally included its own ID in `--peers`, it would
try to connect to itself and send RPCs to its own gRPC server.

**Fix:**  `main.go` validates the parsed peer map before creating the node:
- Exits with an error if the own node ID appears in `--peers`.
- Exits with an error if any peer ID is duplicated in `--peers`.

```
ERROR: own node ID 2 appears in --peers; remove it
ERROR: duplicate peer ID 3 in --peers
```

**Files changed:** `main.go`

---

## Design Decisions & Known Limitations

### Wire format: JSON instead of binary protobuf

The `proto/codec.go` file registers a JSON codec under the name `"proto"`,
overriding gRPC's default binary-protobuf encoder.  This means:

- **No `protoc` tool-chain required** — the project builds with `go mod tidy`
  and `go build ./...` only.
- **Human-readable wire traffic** — you can inspect messages with a network
  sniffer.
- **`booking.proto`** is provided as the canonical interface definition; if you
  later want binary protobuf on the wire, run:
  ```bash
  protoc --go_out=. --go-grpc_out=. proto/booking.proto
  ```
  and delete `codec.go`, `types.go`, and `booking_grpc.go`.

### One RA critical section per node

There is a single `RAState` per node covering **all** seat operations.  Two
concurrent bookings on **different** seats from the same node are serialised by
`csLock`.  In a production system you would maintain one `RAState` per seat
for finer-grained concurrency; for this demo the simpler model is sufficient
and easier to trace in logs.

### Channel state in Chandy-Lamport is always empty

Because all gRPC calls in this implementation are synchronous (caller blocks
until the callee responds), there are never any messages in-flight between two
nodes at the moment a MARKER is processed.  The Chandy-Lamport channel-state
recording is therefore always empty.  This is a simplification that is
explicitly documented in `algorithms/snapshot.go`.

### No TLS / authentication

All gRPC connections use `insecure.NewCredentials()`.  This is appropriate for
a local demo on a trusted LAN.  For a production deployment, replace with
mutual TLS.

### Checkpoint is per-node

Each node saves its own checkpoint file (`checkpoint_nodeX.json`) and can only
restore from that file.  There is no cross-node checkpoint sharing.  If you
want Node 2 to have Node 1's checkpoint, copy the file manually.

### Seat state divergence on persistent peer failure

`BroadcastSeatUpdate` retries 3 times with back-off.  If a peer is permanently
down and misses all three attempts, its seat state diverges from the rest of the
cluster.  Recovery options: (a) bring the peer back online and run
`restore checkpoint` from a node with the correct state, or (b) restart the
peer — it will initialise all seats as "available" and will receive subsequent
broadcasts correctly.

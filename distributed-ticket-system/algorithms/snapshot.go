package algorithms

// Chandy-Lamport Global Snapshot Algorithm
//
// Since this implementation uses synchronous gRPC calls (not truly asynchronous
// message passing), in-flight channel messages are always empty at the moment
// the marker is processed.  The algorithm still faithfully records every node's
// local state and writes a combined snapshot file.
//
// Fix — point-in-time state:
//   Each node stores its seat state at the moment it receives its first MARKER
//   in a snapshotStates map keyed by snapshotID.  The initiator uses its own
//   s.localState (captured at initiation) for its own entry.  When collecting
//   peer states, it passes the snapshotID so each peer returns its recorded
//   state rather than its current state.
//
// Fix — unique filenames:
//   The filename now uses the snapshotID (a nanosecond timestamp) instead of
//   time.Now().Unix() (second precision), so two snapshots within the same
//   second no longer overwrite each other.
//
// Protocol:
//  1. The initiating node records its own state and sends MARKER on every
//     outgoing channel (one per peer).
//  2. When a node receives the first MARKER for a given snapshot:
//       a. Records its local state into snapshotStates.
//       b. Forwards MARKER to all other peers (flood).
//  3. The initiator collects each peer's snapshot state via GetClusterState
//     (passing snapshotID) and writes snapshot_<snapshotID>.json.
//  4. Recorded state is cleaned up after finalization to prevent memory leaks.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	pb "distributed-ticket-system/proto"
)

// SnapshotState holds mutable state for the Chandy-Lamport algorithm.
type SnapshotState struct {
	node NodeFacade

	mu          sync.Mutex
	snapshotID  int64
	recording   bool              // true after we received the first marker
	localState  map[string]string // our seat state at snapshot time

	// snapshotStates maps snapshotID → recorded seat state for that snapshot.
	// Allows peers to serve the correct point-in-time state when the initiator
	// calls GetClusterState with a specific snapshotID.
	snapshotStates map[int64]map[string]string

	markerRecvd map[int32]bool // peers from whom we have received a marker
}

// NewSnapshotState creates a SnapshotState attached to the given node.
func NewSnapshotState(n NodeFacade) *SnapshotState {
	return &SnapshotState{
		node:           n,
		snapshotStates: make(map[int64]map[string]string),
	}
}

// GetSnapshotState returns the point-in-time seat state recorded for the given
// snapshotID, if any.  node.go calls this from the GetClusterState RPC handler.
func (s *SnapshotState) GetSnapshotState(snapID int64) (map[string]string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, ok := s.snapshotStates[snapID]
	return state, ok
}

// InitiateSnapshot is called by whichever node types the `snapshot` command.
// It acts as the Chandy-Lamport initiator.
func (s *SnapshotState) InitiateSnapshot() {
	myID := s.node.GetID()
	snapID := time.Now().UnixNano()

	fmt.Printf("\n[Node%d] *** snapshot initiated (id=%d) ***\n", myID, snapID)

	s.mu.Lock()
	s.snapshotID = snapID
	s.recording = true
	s.localState = s.node.GetSeats().GetAll() // capture own state NOW
	s.snapshotStates[snapID] = s.localState   // also register as a peer would
	s.markerRecvd = make(map[int32]bool)
	s.mu.Unlock()

	peers := s.node.GetPeerIDs()

	// Send MARKER to all peers concurrently.
	var wg sync.WaitGroup
	for _, pid := range peers {
		wg.Add(1)
		go func(pid int32) {
			defer wg.Done()
			client := s.node.GetClient(pid)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			fmt.Printf("[Node%d] sending MARKER to Node%d\n", myID, pid)
			_, err := client.SendMarker(ctx, &pb.MarkerMsg{
				SenderId:   myID,
				SnapshotId: snapID,
			})
			if err != nil {
				fmt.Printf("[Node%d] WARNING: MARKER to Node%d failed: %v\n", myID, pid, err)
			}
		}(pid)
	}
	wg.Wait()

	// Collect each peer's snapshot-time state.
	fmt.Printf("[Node%d] collecting cluster state...\n", myID)
	s.finalizeSnapshot(snapID, peers)
}

// HandleMarker is called when a MARKER message arrives.
func (s *SnapshotState) HandleMarker(msg *pb.MarkerMsg) {
	myID := s.node.GetID()

	s.mu.Lock()

	firstMarker := !s.recording || s.snapshotID != msg.SnapshotId

	if firstMarker {
		// First marker: record local state at this exact moment.
		s.snapshotID = msg.SnapshotId
		s.recording = true
		s.localState = s.node.GetSeats().GetAll()
		// Store so the initiator can fetch this point-in-time state later.
		s.snapshotStates[msg.SnapshotId] = s.localState
		s.markerRecvd = make(map[int32]bool)
		fmt.Printf("[Node%d] received first MARKER from Node%d — state recorded\n",
			myID, msg.SenderId)
	}

	s.markerRecvd[msg.SenderId] = true
	peers := s.node.GetPeerIDs()
	s.mu.Unlock()

	if firstMarker {
		// Forward MARKER to all peers except the one we received it from.
		for _, pid := range peers {
			if pid == msg.SenderId {
				continue
			}
			go func(pid int32) {
				client := s.node.GetClient(pid)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				fmt.Printf("[Node%d] forwarding MARKER to Node%d\n", myID, pid)
				client.SendMarker(ctx, &pb.MarkerMsg{ //nolint:errcheck
					SenderId:   myID,
					SnapshotId: msg.SnapshotId,
				})
			}(pid)
		}
	} else {
		fmt.Printf("[Node%d] received MARKER from Node%d (snapshot %d)\n",
			myID, msg.SenderId, msg.SnapshotId)
	}
}

// finalizeSnapshot collects each peer's snapshot-time state and writes the
// JSON file.  It uses s.localState for the initiator's own entry (captured at
// initiation time, not collection time) and requests snapshot-time state from
// peers by passing the snapshotID in the GetClusterState RPC.
func (s *SnapshotState) finalizeSnapshot(snapID int64, peers []int32) {
	myID := s.node.GetID()

	type nodeSnapshot struct {
		NodeID int32             `json:"node_id"`
		Seats  map[string]string `json:"seats"`
	}

	type snapshotFile struct {
		SnapshotID int64          `json:"snapshot_id"`
		Leader     int32          `json:"leader"`
		Timestamp  string         `json:"timestamp"`
		Nodes      []nodeSnapshot `json:"nodes"`
	}

	// Use the state captured at initiation time, not the current state.
	s.mu.Lock()
	ownState := s.localState
	s.mu.Unlock()

	nodes := []nodeSnapshot{
		{NodeID: myID, Seats: ownState},
	}

	for _, pid := range peers {
		client := s.node.GetClient(pid)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		// Pass snapshotID so the peer returns its recorded snapshot state.
		reply, err := client.GetClusterState(ctx, &pb.ClusterStateReq{
			RequesterId: myID,
			SnapshotId:  snapID,
		})
		cancel()
		if err != nil {
			fmt.Printf("[Node%d] WARNING: could not get state from Node%d: %v\n",
				myID, pid, err)
			continue
		}
		seats := make(map[string]string, len(reply.Seats))
		for _, ss := range reply.Seats {
			seats[ss.SeatId] = ss.Status
		}
		nodes = append(nodes, nodeSnapshot{NodeID: reply.NodeId, Seats: seats})
	}

	sf := snapshotFile{
		SnapshotID: snapID,
		Leader:     s.node.GetLeaderID(),
		Timestamp:  time.Now().UTC().Format(time.RFC3339),
		Nodes:      nodes,
	}

	// Use nanosecond snapshotID for the filename — unique even for sub-second
	// snapshots, unlike time.Now().Unix() which has one-second granularity.
	filename := fmt.Sprintf("snapshot_%d.json", snapID)
	data, _ := json.MarshalIndent(sf, "", "  ")
	if err := os.WriteFile(filename, data, 0644); err != nil {
		fmt.Printf("[Node%d] ERROR writing snapshot: %v\n", myID, err)
		return
	}

	// Clean up recorded state to prevent unbounded memory growth.
	s.mu.Lock()
	delete(s.snapshotStates, snapID)
	s.recording = false
	s.mu.Unlock()

	fmt.Printf("[Node%d] *** snapshot completed → %s ***\n\n", myID, filename)
}

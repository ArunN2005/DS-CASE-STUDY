package algorithms

// Checkpointing
//
// SaveCheckpoint writes the node's current seat state to checkpoint_nodeX.json.
// RestoreCheckpoint reads that file back, acquires the Ricart-Agrawala critical
// section (via NodeFacade.AcquireCS / FreeCS) before making any changes, then
// broadcasts the restored state to all peers.
//
// Fix — restore races with active bookings:
//   Previously RestoreCheckpoint modified seats and broadcast UpdateSeat without
//   holding the RA critical section.  An in-flight booking on another node could
//   overwrite the restored values.  Now the restore itself is treated as a CS
//   operation using the special seat ID "__restore__", which blocks until no
//   other node is in CS and prevents any new CS from starting elsewhere until
//   the restore broadcast is complete.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	pb "distributed-ticket-system/proto"
	"distributed-ticket-system/storage"
)

type checkpointFile struct {
	NodeID    int32             `json:"node_id"`
	Timestamp string            `json:"timestamp"`
	Seats     map[string]string `json:"seats"`
}

func checkpointFilename(nodeID int32) string {
	return fmt.Sprintf("checkpoint_node%d.json", nodeID)
}

// SaveCheckpoint persists the current seat state to disk.
func SaveCheckpoint(seats *storage.SeatStore, nodeID int32) error {
	cf := checkpointFile{
		NodeID:    nodeID,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Seats:     seats.GetAll(),
	}
	data, err := json.MarshalIndent(cf, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	filename := checkpointFilename(nodeID)
	if err := os.WriteFile(filename, data, 0644); err != nil {
		return fmt.Errorf("write %s: %w", filename, err)
	}
	fmt.Printf("[Node%d] checkpoint saved → %s\n", nodeID, filename)
	return nil
}

// RestoreCheckpoint loads seat state from disk, acquires the RA critical
// section so no booking can race with the restore, updates local state,
// broadcasts to all peers, then releases the CS.
func RestoreCheckpoint(n NodeFacade) error {
	nodeID := n.GetID()
	filename := checkpointFilename(nodeID)

	data, err := os.ReadFile(filename)
	if err != nil {
		return fmt.Errorf("read %s: %w", filename, err)
	}
	var cf checkpointFile
	if err := json.Unmarshal(data, &cf); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}

	// Acquire the RA critical section before touching any seat state.
	// "__restore__" is a sentinel seat ID that prevents any concurrent
	// booking CS from overlapping with the restore broadcast.
	if err := n.AcquireCS("__restore__"); err != nil {
		return fmt.Errorf("acquire CS for restore: %w", err)
	}

	n.GetSeats().LoadFromMap(cf.Seats)
	fmt.Printf("[Node%d] checkpoint restored from %s (saved at %s)\n",
		nodeID, filename, cf.Timestamp)

	// Broadcast every seat's restored state to all peers while still holding CS.
	for seatID, status := range cf.Seats {
		for _, pid := range n.GetPeerIDs() {
			go func(pid int32, sid, st string) {
				client := n.GetClient(pid)
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				client.UpdateSeat(ctx, &pb.SeatUpdateMsg{ //nolint:errcheck
					SeatId:    sid,
					Status:    st,
					UpdatedBy: nodeID,
				})
			}(pid, seatID, status)
		}
	}
	fmt.Printf("[Node%d] broadcast restored seat state to all peers\n", nodeID)

	n.FreeCS()
	return nil
}

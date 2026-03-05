// Package algorithms implements the distributed algorithms used by each node.
// The NodeFacade interface decouples the algorithms from the concrete node
// implementation, preventing an import cycle between the node and algorithms
// packages.
package algorithms

import (
	"context"
	"fmt"
	"sync"
	"time"

	pb "distributed-ticket-system/proto"
	"distributed-ticket-system/storage"
)

// NodeFacade is the interface that the algorithms package uses to interact with
// the host node.  The *node.Node type in the node package implements this.
type NodeFacade interface {
	GetID() int32
	GetPeerIDs() []int32
	GetClient(peerID int32) pb.BookingServiceClient
	TickClock() int64
	UpdateClock(remote int64)
	GetSeats() *storage.SeatStore
	GetLeaderID() int32
	SetLeaderID(id int32)
	BroadcastSeatUpdate(seatID, status string)
	GetPeers() map[int32]string
	// AcquireCS and FreeCS allow non-CLI code (e.g. checkpoint restore) to use
	// the Ricart-Agrawala critical section without importing the node package.
	AcquireCS(seatID string) error
	FreeCS()
}

// ── Bully Algorithm ──────────────────────────────────────────────────────────

// BullyState holds all mutable state for the Bully leader-election algorithm.
type BullyState struct {
	node NodeFacade

	mu         sync.Mutex
	inElection bool
	okChan     chan struct{} // buffered; receives a token when any OK arrives

	// simulatingFailure, when true, makes this node reject heartbeat AND
	// election messages so that other nodes behave as if this node is dead.
	simulatingFailure bool
}

// NewBullyState creates a BullyState attached to the given node.
func NewBullyState(n NodeFacade) *BullyState {
	return &BullyState{node: n}
}

// IsSimulatingFailure reports whether this node is currently pretending to be
// dead.  node.go checks this before responding to any gRPC call.
func (b *BullyState) IsSimulatingFailure() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.simulatingFailure
}

// StartElection runs the full Bully election protocol.
//
// Flow:
//  1. Collect all peers with a higher ID.
//  2. If none exist → this node is the highest → declare self coordinator.
//  3. Send ELECTION to every higher peer; start a 3-second timer.
//  4. If any peer replies OK within 3 s → wait up to 5 more s for COORDINATOR.
//  5. If COORDINATOR is not received → restart election.
//  6. If no OK at all → declare self coordinator.
func (b *BullyState) StartElection() {
	b.mu.Lock()
	if b.inElection || b.simulatingFailure {
		b.mu.Unlock()
		return
	}
	b.inElection = true
	b.okChan = make(chan struct{}, 10)
	b.mu.Unlock()

	myID := b.node.GetID()
	fmt.Printf("[Node%d] election started\n", myID)

	// Collect higher-ID peers.
	var higherPeers []int32
	for _, pid := range b.node.GetPeerIDs() {
		if pid > myID {
			higherPeers = append(higherPeers, pid)
		}
	}

	if len(higherPeers) == 0 {
		b.becomeCoordinator()
		return
	}

	// Send ELECTION to all higher peers concurrently.
	for _, pid := range higherPeers {
		go func(pid int32) {
			client := b.node.GetClient(pid)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			reply, err := client.SendElection(ctx, &pb.ElectionMsg{
				Type: "ELECTION", SenderId: myID,
			})
			if err == nil && reply.Status == "OK" {
				fmt.Printf("[Node%d] received OK from Node%d\n", myID, pid)
				select {
				case b.okChan <- struct{}{}:
				default:
				}
			}
		}(pid)
	}

	// Wait up to 3 s for an OK.
	select {
	case <-b.okChan:
		// A higher node is alive.  Give it 5 s to send COORDINATOR.
		fmt.Printf("[Node%d] waiting for coordinator announcement\n", myID)
		time.Sleep(5 * time.Second)
		b.mu.Lock()
		still := b.inElection
		b.mu.Unlock()
		if still {
			// No COORDINATOR received — the higher node may have also failed.
			b.mu.Lock()
			b.inElection = false
			b.mu.Unlock()
			go b.StartElection()
		}
	case <-time.After(3 * time.Second):
		// No higher node responded → we are the coordinator.
		b.becomeCoordinator()
	}
}

// becomeCoordinator sets this node as leader and broadcasts COORDINATOR.
// It is a no-op while simulatingFailure is active.
func (b *BullyState) becomeCoordinator() {
	b.mu.Lock()
	if b.simulatingFailure {
		b.inElection = false
		b.mu.Unlock()
		return
	}
	b.inElection = false
	b.mu.Unlock()

	myID := b.node.GetID()
	b.node.SetLeaderID(myID)

	fmt.Printf("\n[Node%d] *** elected as leader ***\n\n", myID)

	for _, pid := range b.node.GetPeerIDs() {
		go func(pid int32) {
			client := b.node.GetClient(pid)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			client.SendElection(ctx, &pb.ElectionMsg{ //nolint:errcheck
				Type: "COORDINATOR", SenderId: myID,
			})
		}(pid)
	}
}

// HandleElection is called when an ELECTION message arrives from senderID.
// While simulating failure we do NOT respond or start an election, so the
// sender gets a timeout and treats this node as dead (correct behaviour).
func (b *BullyState) HandleElection(senderID int32) {
	b.mu.Lock()
	simulating := b.simulatingFailure
	already := b.inElection
	b.mu.Unlock()

	if simulating {
		// Pretend we are dead — node.go will return an error for this RPC.
		return
	}

	fmt.Printf("[Node%d] received ELECTION from Node%d — responding OK\n",
		b.node.GetID(), senderID)
	if !already {
		go b.StartElection()
	}
}

// HandleOK is called when we receive an OK reply to our own ELECTION message.
func (b *BullyState) HandleOK() {
	select {
	case b.okChan <- struct{}{}:
	default:
	}
}

// HandleCoordinator is called when a COORDINATOR message arrives.
func (b *BullyState) HandleCoordinator(leaderID int32) {
	b.node.SetLeaderID(leaderID)
	b.mu.Lock()
	b.inElection = false
	b.mu.Unlock()
	fmt.Printf("[Node%d] acknowledges Node%d as new leader\n",
		b.node.GetID(), leaderID)
}

// StartHeartbeatChecker starts a background goroutine that pings the leader
// every 5 seconds.  If the ping fails, a new election is started.
func (b *BullyState) StartHeartbeatChecker() {
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			leaderID := b.node.GetLeaderID()
			myID := b.node.GetID()

			if leaderID == myID {
				// We are the leader; nothing to check.
				continue
			}
			if leaderID == -1 {
				// No known leader yet.
				go b.StartElection()
				continue
			}

			client := b.node.GetClient(leaderID)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err := client.SendHeartbeat(ctx, &pb.HeartbeatMsg{SenderId: myID})
			cancel()
			if err != nil {
				fmt.Printf("[Node%d] leader Node%d heartbeat failed (%v) — starting election\n",
					myID, leaderID, err)
				go b.StartElection()
			}
		}
	}()
}

// HandleHeartbeat returns true unless this node is simulating failure.
func (b *BullyState) HandleHeartbeat() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.simulatingFailure
}

// SimulateLeaderFailure makes this node appear dead for 15 seconds.
//
// While active:
//   - Heartbeat RPCs return an error → other nodes detect failure.
//   - Incoming ELECTION RPCs are also rejected → this node never wins an
//     election it did not initiate, so it cannot "bully back" while failing.
//
// After 15 s the node recovers.  If another leader was elected in the
// meantime it rejoins quietly; otherwise it starts a fresh election.
func (b *BullyState) SimulateLeaderFailure() {
	myID := b.node.GetID()
	fmt.Printf("\n[Node%d] *** simulating leader failure — unavailable for 15 s ***\n\n", myID)

	b.mu.Lock()
	b.simulatingFailure = true
	b.inElection = false
	b.mu.Unlock()

	b.node.SetLeaderID(-1)

	go func() {
		time.Sleep(15 * time.Second)
		b.mu.Lock()
		b.simulatingFailure = false
		b.mu.Unlock()
		fmt.Printf("[Node%d] recovered from simulated failure\n", myID)

		// If another node was elected while we were "down" (it would have sent
		// us a COORDINATOR which we ignored), we do NOT trigger a new election
		// — that would bully the newly elected leader off its throne.
		// Only start an election if no leader has been established yet.
		if b.node.GetLeaderID() == -1 {
			fmt.Printf("[Node%d] no leader found after recovery — starting election\n", myID)
			go b.StartElection()
		} else {
			fmt.Printf("[Node%d] rejoining cluster, current leader is Node%d\n",
				myID, b.node.GetLeaderID())
		}
	}()
}

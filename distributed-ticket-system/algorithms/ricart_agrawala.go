package algorithms

// Ricart-Agrawala Distributed Mutual Exclusion
//
// Each seat booking / cancellation / checkpoint-restore is a critical section
// (CS).  The algorithm guarantees at most one node holds the CS at a time.
//
// Fix — concurrent RequestCS from the same node:
//   A coarse-grained csLock mutex is held for the entire CS lifecycle (from
//   RequestCS until ReleaseCS).  Any second goroutine that calls RequestCS
//   while another CS is in progress blocks on csLock until the first one
//   finishes.  This prevents two goroutines from corrupting the shared
//   requesting/requestTS/replyChan state.
//
// Fix — deferred replies via blocking gRPC (unchanged):
//   When node B needs to defer its reply to node A, B simply does NOT return
//   from the RequestCS RPC handler until it is safe to reply.  Node A's
//   goroutine that called RequestCS blocks naturally.  When B calls ReleaseCS,
//   it closes the deferred channels, which unblocks all pending handlers and
//   lets them return the reply concurrently.
//
// Lamport clock tie-break: lower node ID wins (standard RA).

import (
	"context"
	"fmt"
	"sync"

	pb "distributed-ticket-system/proto"
)

// RAState holds all mutable state for the Ricart-Agrawala algorithm.
type RAState struct {
	node       NodeFacade
	totalPeers int

	// csLock serialises RequestCS calls from this node.  It is acquired at
	// the top of RequestCS and released at the bottom of ReleaseCS, ensuring
	// only one CS operation (book / cancel / restore) is active at a time.
	csLock sync.Mutex

	mu          sync.Mutex
	requesting  bool
	requestTS   int64  // Lamport timestamp of our pending REQUEST
	requestSeat string // seat (or operation) we are requesting CS for

	// deferred holds channels (one per deferred request) that we will close
	// when we call ReleaseCS, unblocking those gRPC handlers.
	deferred []chan struct{}

	// replyChan receives one token per peer that grants our REQUEST.
	// RequestCS blocks until it has received totalPeers tokens.
	replyChan chan struct{}
}

// NewRAState creates an RAState attached to the given node.
func NewRAState(n NodeFacade) *RAState {
	return &RAState{node: n}
}

// RequestCS requests entry into the critical section for the given seat (or
// operation name).  It blocks until ALL peers have granted the request.
//
// Only one RequestCS may be in progress per node at a time — any concurrent
// call blocks on csLock until the current CS is released.
func (r *RAState) RequestCS(seatID string) error {
	// Serialise concurrent CS requests from this node.
	r.csLock.Lock()

	myID := r.node.GetID()
	ts := r.node.TickClock()

	r.mu.Lock()
	r.requesting = true
	r.requestTS = ts
	r.requestSeat = seatID
	peers := r.node.GetPeerIDs()
	r.totalPeers = len(peers)
	r.replyChan = make(chan struct{}, len(peers)+1)
	r.mu.Unlock()

	fmt.Printf("[Node%d] REQUEST critical section for %s (timestamp=%d)\n",
		myID, seatID, ts)

	// Send REQUEST to all peers in parallel.  Each call may block if the peer
	// decides to defer its reply (i.e. the peer has higher priority).
	for _, pid := range peers {
		go func(pid int32) {
			client := r.node.GetClient(pid)
			// No timeout: a deferred reply can be arbitrarily delayed until the
			// peer exits its own critical section.
			_, err := client.RequestCS(context.Background(), &pb.CSRequest{
				NodeId:    myID,
				Timestamp: ts,
				SeatId:    seatID,
			})
			if err != nil {
				fmt.Printf("[Node%d] WARNING: RequestCS RPC to Node%d failed: %v\n",
					myID, pid, err)
			}
			// Count this peer as replied even on error to avoid deadlock.
			// A dead peer cannot be in CS, so its implicit "grant" is safe.
			r.replyChan <- struct{}{}
		}(pid)
	}

	// Wait until every peer has replied (or failed).
	for i := 0; i < r.totalPeers; i++ {
		<-r.replyChan
	}

	fmt.Printf("[Node%d] entering critical section for %s\n", myID, seatID)
	return nil
}

// HandleRequest is called when a CSRequest arrives from another node.
// It either replies immediately OR blocks until this node releases its CS.
//
// RA rule — defer if ALL of the following are true:
//  1. We are currently requesting CS.
//  2. Our request has higher priority than the incoming one:
//     • our timestamp is strictly less  (older request → higher priority), OR
//     • timestamps are equal AND our node ID is smaller  (lower ID wins tie).
func (r *RAState) HandleRequest(ctx context.Context, req *pb.CSRequest) *pb.CSReply {
	r.mu.Lock()

	shouldDefer := r.requesting && (
	// Incoming request is newer → we have priority (lower TS).
	req.Timestamp > r.requestTS ||
		// Same timestamp → lower ID wins.
		(req.Timestamp == r.requestTS && req.NodeId > r.node.GetID()))

	if shouldDefer {
		ch := make(chan struct{})
		r.deferred = append(r.deferred, ch)
		r.mu.Unlock()

		fmt.Printf("[Node%d] deferring reply to Node%d (our TS=%d, theirs=%d)\n",
			r.node.GetID(), req.NodeId, r.requestTS, req.Timestamp)

		// Block until ReleaseCS closes this channel.
		<-ch

		fmt.Printf("[Node%d] sending deferred REPLY to Node%d\n",
			r.node.GetID(), req.NodeId)
		return &pb.CSReply{Granted: true}
	}

	r.mu.Unlock()
	fmt.Printf("[Node%d] REPLY OK to Node%d\n", r.node.GetID(), req.NodeId)
	return &pb.CSReply{Granted: true}
}

// ReleaseCS exits the critical section.  It closes all deferred reply channels
// (unblocking the gRPC handlers that were waiting to reply to other nodes) and
// then releases csLock so the next queued RequestCS on this node can proceed.
func (r *RAState) ReleaseCS() {
	r.mu.Lock()
	r.requesting = false
	deferred := r.deferred
	r.deferred = nil
	r.mu.Unlock()

	fmt.Printf("[Node%d] leaving critical section, releasing %d deferred replies\n",
		r.node.GetID(), len(deferred))

	for _, ch := range deferred {
		close(ch)
	}

	// Allow the next queued RequestCS call on this node to proceed.
	r.csLock.Unlock()
}

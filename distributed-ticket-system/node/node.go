// Package node wires together the gRPC server, the seat store, and all
// algorithm state into a single Node struct that every other package uses.
package node

import (
	"context"
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"distributed-ticket-system/algorithms"
	pb "distributed-ticket-system/proto"
	"distributed-ticket-system/storage"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Node represents a single participant in the distributed system.
type Node struct {
	ID    int32
	Port  int
	Peers map[int32]string // peerID → "ip:port"

	Seats    *storage.SeatStore
	leaderID int32 // accessed atomically; -1 means no leader

	// Lamport logical clock (atomic for lock-free increment).
	clock int64

	// Algorithm sub-components.
	Bully *algorithms.BullyState
	RA    *algorithms.RAState
	Snap  *algorithms.SnapshotState

	grpcServer *grpc.Server

	clientsMu sync.RWMutex
	clients   map[int32]pb.BookingServiceClient
}

// NewNode creates a Node with the given identity and peer table.
// Call Start() to begin serving gRPC requests.
func NewNode(id int32, port int, peers map[int32]string) *Node {
	n := &Node{
		ID:      id,
		Port:    port,
		Peers:   peers,
		Seats:   storage.NewSeatStore(),
		clients: make(map[int32]pb.BookingServiceClient),
	}
	atomic.StoreInt32(&n.leaderID, -1)
	n.Bully = algorithms.NewBullyState(n)
	n.RA = algorithms.NewRAState(n)
	n.Snap = algorithms.NewSnapshotState(n)
	return n
}

// Start launches the gRPC server in a background goroutine.
func (n *Node) Start() error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", n.Port))
	if err != nil {
		return fmt.Errorf("listen :%d: %w", n.Port, err)
	}
	n.grpcServer = grpc.NewServer()
	pb.RegisterBookingServiceServer(n.grpcServer, n)
	go func() {
		if err := n.grpcServer.Serve(lis); err != nil {
			fmt.Printf("[Node%d] gRPC server error: %v\n", n.ID, err)
		}
	}()
	fmt.Printf("[Node%d] gRPC server listening on :%d\n", n.ID, n.Port)
	return nil
}

// WaitForPeers pings all peers in parallel and waits until every peer responds
// or the overall deadline expires.
//
// Fix: the original implementation checked peers sequentially, sharing a single
// deadline.  A slow peer starved all subsequent peers of time.  The new version
// launches one goroutine per peer and uses a shared WaitGroup so all peers are
// waited on concurrently within the same timeout budget.
func (n *Node) WaitForPeers(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	var wg sync.WaitGroup
	for _, pid := range n.GetPeerIDs() {
		wg.Add(1)
		go func(pid int32) {
			defer wg.Done()
			for time.Now().Before(deadline) {
				client := n.GetClient(pid)
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				_, err := client.SendHeartbeat(ctx, &pb.HeartbeatMsg{SenderId: n.ID})
				cancel()
				if err == nil {
					fmt.Printf("[Node%d] connected to Node%d\n", n.ID, pid)
					return
				}
				fmt.Printf("[Node%d] waiting for Node%d (%v)…\n", n.ID, pid, err)
				time.Sleep(2 * time.Second)
			}
			fmt.Printf("[Node%d] WARNING: could not connect to Node%d within timeout\n", n.ID, pid)
		}(pid)
	}
	wg.Wait()
}

// GetClient returns (and lazily creates) the gRPC client for the given peer.
//
// Fix: the original implementation called panic() for an unknown peer ID.
// The new version returns an errBookingClient that surfaces a clear error on
// every RPC call, preventing a process crash from a programming mistake while
// keeping callers' error handling paths exercised.
func (n *Node) GetClient(peerID int32) pb.BookingServiceClient {
	n.clientsMu.RLock()
	if c, ok := n.clients[peerID]; ok {
		n.clientsMu.RUnlock()
		return c
	}
	n.clientsMu.RUnlock()

	addr, ok := n.Peers[peerID]
	if !ok {
		// Return a no-op client that always returns a descriptive error rather
		// than crashing the entire process.
		return errBookingClient{fmt.Errorf("unknown peer %d", peerID)}
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return errBookingClient{fmt.Errorf("dial %s: %v", addr, err)}
	}
	c := pb.NewBookingServiceClient(conn)

	n.clientsMu.Lock()
	n.clients[peerID] = c
	n.clientsMu.Unlock()
	return c
}

// BroadcastSeatUpdate sends an UpdateSeat RPC to every peer.
//
// Fix: previously errors were silently discarded.  Now each goroutine retries
// up to 3 times with exponential back-off and logs a clear warning if all
// attempts fail, making state divergence visible rather than silent.
func (n *Node) BroadcastSeatUpdate(seatID, status string) {
	msg := &pb.SeatUpdateMsg{SeatId: seatID, Status: status, UpdatedBy: n.ID}
	for _, pid := range n.GetPeerIDs() {
		go func(pid int32) {
			for attempt := 1; attempt <= 3; attempt++ {
				client := n.GetClient(pid)
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_, err := client.UpdateSeat(ctx, msg)
				cancel()
				if err == nil {
					return
				}
				fmt.Printf("[Node%d] WARNING: UpdateSeat to Node%d failed (attempt %d/3): %v\n",
					n.ID, pid, attempt, err)
				if attempt < 3 {
					time.Sleep(time.Duration(attempt) * time.Second)
				}
			}
			fmt.Printf("[Node%d] ERROR: UpdateSeat to Node%d failed after 3 attempts"+
				" — Node%d seat state may be stale\n", n.ID, pid, pid)
		}(pid)
	}
}

// ── NodeFacade implementation ─────────────────────────────────────────────────

func (n *Node) GetID() int32 { return n.ID }

func (n *Node) GetPeerIDs() []int32 {
	ids := make([]int32, 0, len(n.Peers))
	for id := range n.Peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (n *Node) GetPeers() map[int32]string { return n.Peers }

func (n *Node) GetSeats() *storage.SeatStore { return n.Seats }

func (n *Node) GetLeaderID() int32 { return atomic.LoadInt32(&n.leaderID) }

func (n *Node) SetLeaderID(id int32) { atomic.StoreInt32(&n.leaderID, id) }

func (n *Node) TickClock() int64 {
	return atomic.AddInt64(&n.clock, 1)
}

func (n *Node) UpdateClock(remote int64) {
	for {
		cur := atomic.LoadInt64(&n.clock)
		next := cur + 1
		if remote+1 > next {
			next = remote + 1
		}
		if atomic.CompareAndSwapInt64(&n.clock, cur, next) {
			break
		}
	}
}

// AcquireCS and FreeCS expose the Ricart-Agrawala CS to non-CLI code
// (currently used by checkpoint.RestoreCheckpoint) without requiring those
// packages to import the node package directly.
func (n *Node) AcquireCS(seatID string) error { return n.RA.RequestCS(seatID) }
func (n *Node) FreeCS()                        { n.RA.ReleaseCS() }

// ── BookingServiceServer implementation ──────────────────────────────────────

// SendElection handles Bully algorithm messages.
//
// Fix: when this node is simulating failure, ELECTION messages are rejected
// with an error (same as heartbeats).  Without this fix the simulating node
// would still respond OK to ELECTION messages, win the re-election immediately,
// and bully the newly elected leader off its position.
func (n *Node) SendElection(_ context.Context, req *pb.ElectionMsg) (*pb.ElectionReply, error) {
	n.TickClock()
	// Reject all election traffic while simulating failure so other nodes
	// treat this node as genuinely dead.
	if n.Bully.IsSimulatingFailure() {
		return nil, fmt.Errorf("node %d is simulating failure", n.ID)
	}
	switch req.Type {
	case "ELECTION":
		n.Bully.HandleElection(req.SenderId)
		return &pb.ElectionReply{Status: "OK"}, nil
	case "OK":
		n.Bully.HandleOK()
		return &pb.ElectionReply{Status: "ACK"}, nil
	case "COORDINATOR":
		n.Bully.HandleCoordinator(req.SenderId)
		return &pb.ElectionReply{Status: "ACK"}, nil
	default:
		return &pb.ElectionReply{Status: "UNKNOWN"}, nil
	}
}

// SendHeartbeat responds to leader liveness pings.
// Returns an error when simulatingFailure is active.
func (n *Node) SendHeartbeat(_ context.Context, _ *pb.HeartbeatMsg) (*pb.HeartbeatReply, error) {
	if !n.Bully.HandleHeartbeat() {
		return nil, fmt.Errorf("node %d is simulating failure", n.ID)
	}
	return &pb.HeartbeatReply{Alive: true}, nil
}

// RequestCS is the Ricart-Agrawala REQUEST handler.
// May block for an extended period if this node currently holds the CS.
func (n *Node) RequestCS(ctx context.Context, req *pb.CSRequest) (*pb.CSReply, error) {
	n.UpdateClock(req.Timestamp)
	reply := n.RA.HandleRequest(ctx, req)
	return reply, nil
}

// ReleaseCS is kept for protocol completeness; the blocking-gRPC model handles
// release implicitly.
func (n *Node) ReleaseCS(_ context.Context, _ *pb.CSRelease) (*pb.CSReleaseReply, error) {
	return &pb.CSReleaseReply{Ok: true}, nil
}

// SendMarker handles a Chandy-Lamport MARKER message.
func (n *Node) SendMarker(_ context.Context, req *pb.MarkerMsg) (*pb.MarkerReply, error) {
	n.TickClock()
	n.Snap.HandleMarker(req)
	return &pb.MarkerReply{Ok: true}, nil
}

// GetClusterState returns this node's seat state.
//
// Fix: when req.SnapshotId is non-zero the handler looks up the point-in-time
// state that was recorded when this node first received the MARKER for that
// snapshot, returning that instead of the current (post-snapshot) state.
func (n *Node) GetClusterState(_ context.Context, req *pb.ClusterStateReq) (*pb.ClusterStateReply, error) {
	var seatMap map[string]string

	if req.SnapshotId != 0 {
		if state, ok := n.Snap.GetSnapshotState(req.SnapshotId); ok {
			seatMap = state
		} else {
			// Snapshot state already cleaned up or never recorded; fall back.
			seatMap = n.Seats.GetAll()
		}
	} else {
		seatMap = n.Seats.GetAll()
	}

	seats := make([]pb.SeatState, 0, len(seatMap))
	for id, status := range seatMap {
		seats = append(seats, pb.SeatState{SeatId: id, Status: status})
	}
	return &pb.ClusterStateReply{NodeId: n.ID, Seats: seats}, nil
}

// UpdateSeat applies a remote seat update to local state.
func (n *Node) UpdateSeat(_ context.Context, req *pb.SeatUpdateMsg) (*pb.SeatUpdateReply, error) {
	n.Seats.Set(req.SeatId, req.Status)
	fmt.Printf("[Node%d] seat %s updated to \"%s\" (by Node%d)\n",
		n.ID, req.SeatId, req.Status, req.UpdatedBy)
	return &pb.SeatUpdateReply{Ok: true}, nil
}

// ── errBookingClient ──────────────────────────────────────────────────────────

// errBookingClient is a BookingServiceClient whose every method returns the
// stored error.  GetClient returns one of these instead of panicking when the
// requested peer ID is not in the Peers map.
type errBookingClient struct{ err error }

func (e errBookingClient) SendElection(_ context.Context, _ *pb.ElectionMsg, _ ...grpc.CallOption) (*pb.ElectionReply, error) {
	return nil, e.err
}
func (e errBookingClient) SendHeartbeat(_ context.Context, _ *pb.HeartbeatMsg, _ ...grpc.CallOption) (*pb.HeartbeatReply, error) {
	return nil, e.err
}
func (e errBookingClient) RequestCS(_ context.Context, _ *pb.CSRequest, _ ...grpc.CallOption) (*pb.CSReply, error) {
	return nil, e.err
}
func (e errBookingClient) ReleaseCS(_ context.Context, _ *pb.CSRelease, _ ...grpc.CallOption) (*pb.CSReleaseReply, error) {
	return nil, e.err
}
func (e errBookingClient) SendMarker(_ context.Context, _ *pb.MarkerMsg, _ ...grpc.CallOption) (*pb.MarkerReply, error) {
	return nil, e.err
}
func (e errBookingClient) GetClusterState(_ context.Context, _ *pb.ClusterStateReq, _ ...grpc.CallOption) (*pb.ClusterStateReply, error) {
	return nil, e.err
}
func (e errBookingClient) UpdateSeat(_ context.Context, _ *pb.SeatUpdateMsg, _ ...grpc.CallOption) (*pb.SeatUpdateReply, error) {
	return nil, e.err
}

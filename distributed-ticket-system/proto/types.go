package proto

// ── Bully Algorithm ──────────────────────────────────────────────────────────

// ElectionMsg carries Bully algorithm messages.
// Type is one of: "ELECTION", "OK", "COORDINATOR".
type ElectionMsg struct {
	Type     string `json:"type"`
	SenderId int32  `json:"sender_id"`
}

type ElectionReply struct {
	Status string `json:"status"` // "OK" | "ACK" | "UNKNOWN"
}

// ── Heartbeat ────────────────────────────────────────────────────────────────

type HeartbeatMsg struct {
	SenderId int32 `json:"sender_id"`
}

type HeartbeatReply struct {
	Alive bool `json:"alive"`
}

// ── Ricart-Agrawala ──────────────────────────────────────────────────────────

// CSRequest is the Ricart-Agrawala REQUEST message.
type CSRequest struct {
	NodeId    int32  `json:"node_id"`
	Timestamp int64  `json:"timestamp"`
	SeatId    string `json:"seat_id"`
}

// CSReply is the Ricart-Agrawala REPLY message.
type CSReply struct {
	Granted bool `json:"granted"`
}

// CSRelease is kept in the proto for completeness; the blocking-gRPC model
// handles release implicitly by unblocking deferred replies.
type CSRelease struct {
	NodeId int32  `json:"node_id"`
	SeatId string `json:"seat_id"`
}

type CSReleaseReply struct {
	Ok bool `json:"ok"`
}

// ── Chandy-Lamport ───────────────────────────────────────────────────────────

// MarkerMsg is the Chandy-Lamport MARKER message.
type MarkerMsg struct {
	SenderId   int32 `json:"sender_id"`
	SnapshotId int64 `json:"snapshot_id"`
}

type MarkerReply struct {
	Ok bool `json:"ok"`
}

// ── Cluster state / seat sync ─────────────────────────────────────────────────

type ClusterStateReq struct {
	RequesterId int32 `json:"requester_id"`
	// SnapshotId, when non-zero, asks the receiver to return its recorded
	// point-in-time state for that snapshot rather than its current state.
	SnapshotId int64 `json:"snapshot_id,omitempty"`
}

// SeatState represents one seat's status at a point in time.
type SeatState struct {
	SeatId string `json:"seat_id"`
	Status string `json:"status"` // "available" | "booked_by_nodeX"
}

type ClusterStateReply struct {
	NodeId int32       `json:"node_id"`
	Seats  []SeatState `json:"seats"`
}

type SeatUpdateMsg struct {
	SeatId    string `json:"seat_id"`
	Status    string `json:"status"`
	UpdatedBy int32  `json:"updated_by"`
}

type SeatUpdateReply struct {
	Ok bool `json:"ok"`
}

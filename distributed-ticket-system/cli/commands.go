// Package cli provides the interactive command-line interface for each node.
package cli

import (
	"bufio"
	"fmt"
	"os"
	"sort"
	"strings"

	"distributed-ticket-system/algorithms"
	"distributed-ticket-system/node"
)

const helpText = `
Available commands:
  show leader              — display the current leader node
  show nodes               — list all known peers
  show seats               — display seat availability
  book seat <id>           — book a seat (e.g. "book seat seat3")
  cancel seat <id>         — cancel a booking
  snapshot                 — initiate a global Chandy-Lamport snapshot
  checkpoint               — save local seat state to disk
  restore checkpoint       — restore seat state from last checkpoint
  simulate leader failure  — make this node appear dead (triggers re-election)
  help                     — show this help text
`

// StartCLI reads commands from stdin and dispatches them to the node.
// This function blocks until stdin is closed.
func StartCLI(n *node.Node) {
	scanner := bufio.NewScanner(os.Stdin)
	fmt.Printf("\n[Node%d] CLI ready.  Type 'help' for commands.\n> ", n.ID)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			fmt.Print("> ")
			continue
		}
		handleCommand(n, line)
		fmt.Print("> ")
	}
}

func handleCommand(n *node.Node, line string) {
	parts := strings.Fields(line)
	if len(parts) == 0 {
		return
	}

	switch {
	// ── show leader ──────────────────────────────────────────────────────────
	case line == "show leader":
		lid := n.GetLeaderID()
		if lid == -1 {
			fmt.Println("  No leader elected yet.")
		} else {
			fmt.Printf("  Current leader: Node%d\n", lid)
		}

	// ── show nodes ───────────────────────────────────────────────────────────
	case line == "show nodes":
		fmt.Printf("  This node: Node%d (port %d)\n", n.ID, n.Port)
		peers := n.GetPeerIDs()
		for _, pid := range peers {
			fmt.Printf("  Peer Node%d → %s\n", pid, n.Peers[pid])
		}

	// ── show seats ───────────────────────────────────────────────────────────
	case line == "show seats":
		all := n.Seats.GetAll()
		keys := make([]string, 0, len(all))
		for k := range all {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Printf("  %-10s %s\n", k, all[k])
		}

	// ── book seat <id> ────────────────────────────────────────────────────────
	case len(parts) == 3 && parts[0] == "book" && parts[1] == "seat":
		seatID := parts[2]
		status, ok := n.Seats.Get(seatID)
		if !ok {
			fmt.Printf("  Unknown seat: %s\n", seatID)
			return
		}
		if status != "available" {
			fmt.Printf("  Seat %s is already %s\n", seatID, status)
			return
		}
		go bookSeat(n, seatID)

	// ── cancel seat <id> ──────────────────────────────────────────────────────
	case len(parts) == 3 && parts[0] == "cancel" && parts[1] == "seat":
		seatID := parts[2]
		_, ok := n.Seats.Get(seatID)
		if !ok {
			fmt.Printf("  Unknown seat: %s\n", seatID)
			return
		}
		go cancelSeat(n, seatID)

	// ── snapshot ──────────────────────────────────────────────────────────────
	case line == "snapshot":
		go n.Snap.InitiateSnapshot()

	// ── checkpoint ────────────────────────────────────────────────────────────
	case line == "checkpoint":
		if err := algorithms.SaveCheckpoint(n.Seats, n.ID); err != nil {
			fmt.Printf("  ERROR: %v\n", err)
		}

	// ── restore checkpoint ────────────────────────────────────────────────────
	case line == "restore checkpoint":
		if err := algorithms.RestoreCheckpoint(n); err != nil {
			fmt.Printf("  ERROR: %v\n", err)
		}

	// ── simulate leader failure ────────────────────────────────────────────────
	case line == "simulate leader failure":
		n.Bully.SimulateLeaderFailure()

	// ── help ──────────────────────────────────────────────────────────────────
	case line == "help":
		fmt.Println(helpText)

	default:
		fmt.Printf("  Unknown command: %q  (type 'help')\n", line)
	}
}

// bookSeat acquires mutual exclusion via Ricart-Agrawala, books the seat, then
// broadcasts the new state and releases the critical section.
func bookSeat(n *node.Node, seatID string) {
	myID := n.ID
	newStatus := fmt.Sprintf("booked_by_node%d", myID)

	if err := n.RA.RequestCS(seatID); err != nil {
		fmt.Printf("[Node%d] ERROR acquiring CS: %v\n", myID, err)
		return
	}

	// Re-check availability inside the critical section.
	status, _ := n.Seats.Get(seatID)
	if status != "available" {
		fmt.Printf("[Node%d] %s was already taken (%s) — aborting\n", myID, seatID, status)
		n.RA.ReleaseCS()
		return
	}

	n.Seats.Set(seatID, newStatus)
	fmt.Printf("[Node%d] *** %s booked by Node%d ***\n", myID, seatID, myID)

	n.BroadcastSeatUpdate(seatID, newStatus)
	n.RA.ReleaseCS()
}

// cancelSeat acquires mutual exclusion, resets the seat to "available", then
// broadcasts the change and releases the critical section.
func cancelSeat(n *node.Node, seatID string) {
	myID := n.ID

	if err := n.RA.RequestCS(seatID); err != nil {
		fmt.Printf("[Node%d] ERROR acquiring CS: %v\n", myID, err)
		return
	}

	// Ownership check inside the critical section.
	status, _ := n.Seats.Get(seatID)
	expectedOwner := fmt.Sprintf("booked_by_node%d", myID)
	if status != expectedOwner {
		if status == "available" {
			fmt.Printf("[Node%d] %s is already available — nothing to cancel\n", myID, seatID)
		} else {
			fmt.Printf("[Node%d] ERROR: cannot cancel %s — it is %s (not yours)\n", myID, seatID, status)
		}
		n.RA.ReleaseCS()
		return
	}

	n.Seats.Set(seatID, "available")
	fmt.Printf("[Node%d] *** %s cancelled — now available ***\n", myID, seatID)

	n.BroadcastSeatUpdate(seatID, "available")
	n.RA.ReleaseCS()
}

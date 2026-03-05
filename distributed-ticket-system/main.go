// main.go — entry point for the Distributed Ticket Booking System.
//
// Usage:
//
//	go run main.go --id=1 --port=5001 \
//	    --peers="2=192.168.1.11:5002,3=192.168.1.12:5003,4=192.168.1.13:5004"
package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"distributed-ticket-system/cli"
	"distributed-ticket-system/node"

	// Side-effect import: registers the JSON gRPC codec so plain Go structs
	// can be used as request/response types (no protoc required).
	_ "distributed-ticket-system/proto"
)

func main() {
	idFlag := flag.Int("id", 0, "unique node ID (required, integer ≥ 1)")
	portFlag := flag.Int("port", 5000, "gRPC listen port")
	peersFlag := flag.String("peers", "",
		`comma-separated list of peer addresses: "2=192.168.1.11:5002,3=..."`)
	flag.Parse()

	if *idFlag == 0 {
		fmt.Fprintln(os.Stderr, "ERROR: --id is required and must be ≥ 1")
		flag.Usage()
		os.Exit(1)
	}

	peers, err := parsePeers(*peersFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "ERROR parsing --peers: %v\n", err)
		os.Exit(1)
	}

	// Validate peer list: own ID must not appear in peers, and no duplicates.
	ownID := int32(*idFlag)
	seen := make(map[int32]bool)
	for pid := range peers {
		if pid == ownID {
			fmt.Fprintf(os.Stderr,
				"ERROR: own node ID %d appears in --peers; remove it\n", ownID)
			os.Exit(1)
		}
		if seen[pid] {
			fmt.Fprintf(os.Stderr,
				"ERROR: duplicate peer ID %d in --peers\n", pid)
			os.Exit(1)
		}
		seen[pid] = true
	}

	// ── Create and start the node ─────────────────────────────────────────────
	n := node.NewNode(int32(*idFlag), *portFlag, peers)
	if err := n.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "ERROR starting gRPC server: %v\n", err)
		os.Exit(1)
	}

	// ── Wait for all peers to become reachable (up to 60 s) ──────────────────
	if len(peers) > 0 {
		fmt.Printf("[Node%d] waiting for %d peer(s) to come online…\n",
			n.ID, len(peers))
		n.WaitForPeers(60 * time.Second)
	}

	// ── Start background services ─────────────────────────────────────────────
	n.Bully.StartHeartbeatChecker()

	// Stagger election start: higher-ID nodes wait a bit less so they are more
	// likely to declare themselves coordinator first (matches Bully expectations).
	delay := time.Duration(5-(*idFlag%5)) * time.Second
	fmt.Printf("[Node%d] starting election in %s\n", *idFlag, delay)
	time.Sleep(delay)
	go n.Bully.StartElection()

	// ── Interactive CLI (blocks until stdin is closed) ────────────────────────
	cli.StartCLI(n)
}

// parsePeers converts "2=192.168.1.11:5002,3=192.168.1.12:5003" into a map.
func parsePeers(raw string) (map[int32]string, error) {
	peers := make(map[int32]string)
	if raw == "" {
		return peers, nil
	}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		kv := strings.SplitN(entry, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("invalid entry %q (expected id=host:port)", entry)
		}
		id64, err := strconv.ParseInt(strings.TrimSpace(kv[0]), 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid peer id %q: %w", kv[0], err)
		}
		peers[int32(id64)] = strings.TrimSpace(kv[1])
	}
	return peers, nil
}

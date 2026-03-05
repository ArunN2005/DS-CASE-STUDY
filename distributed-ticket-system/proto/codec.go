// Package proto provides message types, the gRPC service interface/client/server
// stubs, and a JSON wire codec so the project compiles and runs without needing
// the protoc code-generator tool-chain.
//
// The booking.proto file in this directory is the canonical interface definition.
// If you later want binary protobuf on the wire, run:
//
//   protoc --go_out=. --go-grpc_out=. proto/booking.proto
//
// and delete codec.go / types.go / booking_grpc.go.
package proto

import (
	"encoding/json"

	"google.golang.org/grpc/encoding"
)

func init() {
	// Replace the default binary-protobuf codec with JSON so that plain Go
	// structs (defined in types.go) can be used as gRPC request/response types.
	// Both server and client import this package, so both sides agree on the
	// encoding automatically.
	encoding.RegisterCodec(JSONCodec{})
}

// JSONCodec serialises gRPC messages as JSON instead of binary protobuf.
type JSONCodec struct{}

func (JSONCodec) Marshal(v interface{}) ([]byte, error) {
	return json.Marshal(v)
}

func (JSONCodec) Unmarshal(data []byte, v interface{}) error {
	return json.Unmarshal(data, v)
}

// Name returns "proto" so this codec is selected for the default
// "application/grpc+proto" content-type.
func (JSONCodec) Name() string { return "proto" }

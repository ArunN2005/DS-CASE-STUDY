// Hand-written gRPC service stubs that replace protoc-gen-go-grpc output.
// This file is intentionally NOT generated; see codec.go for the rationale.
package proto

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ── Client interface ──────────────────────────────────────────────────────────

// BookingServiceClient is the client API for BookingService.
type BookingServiceClient interface {
	SendElection(ctx context.Context, in *ElectionMsg, opts ...grpc.CallOption) (*ElectionReply, error)
	SendHeartbeat(ctx context.Context, in *HeartbeatMsg, opts ...grpc.CallOption) (*HeartbeatReply, error)
	RequestCS(ctx context.Context, in *CSRequest, opts ...grpc.CallOption) (*CSReply, error)
	ReleaseCS(ctx context.Context, in *CSRelease, opts ...grpc.CallOption) (*CSReleaseReply, error)
	SendMarker(ctx context.Context, in *MarkerMsg, opts ...grpc.CallOption) (*MarkerReply, error)
	GetClusterState(ctx context.Context, in *ClusterStateReq, opts ...grpc.CallOption) (*ClusterStateReply, error)
	UpdateSeat(ctx context.Context, in *SeatUpdateMsg, opts ...grpc.CallOption) (*SeatUpdateReply, error)
}

type bookingServiceClient struct{ cc grpc.ClientConnInterface }

// NewBookingServiceClient creates a new BookingServiceClient backed by cc.
func NewBookingServiceClient(cc grpc.ClientConnInterface) BookingServiceClient {
	return &bookingServiceClient{cc}
}

func (c *bookingServiceClient) SendElection(ctx context.Context, in *ElectionMsg, opts ...grpc.CallOption) (*ElectionReply, error) {
	out := new(ElectionReply)
	return out, c.cc.Invoke(ctx, "/booking.BookingService/SendElection", in, out, opts...)
}

func (c *bookingServiceClient) SendHeartbeat(ctx context.Context, in *HeartbeatMsg, opts ...grpc.CallOption) (*HeartbeatReply, error) {
	out := new(HeartbeatReply)
	return out, c.cc.Invoke(ctx, "/booking.BookingService/SendHeartbeat", in, out, opts...)
}

func (c *bookingServiceClient) RequestCS(ctx context.Context, in *CSRequest, opts ...grpc.CallOption) (*CSReply, error) {
	out := new(CSReply)
	return out, c.cc.Invoke(ctx, "/booking.BookingService/RequestCS", in, out, opts...)
}

func (c *bookingServiceClient) ReleaseCS(ctx context.Context, in *CSRelease, opts ...grpc.CallOption) (*CSReleaseReply, error) {
	out := new(CSReleaseReply)
	return out, c.cc.Invoke(ctx, "/booking.BookingService/ReleaseCS", in, out, opts...)
}

func (c *bookingServiceClient) SendMarker(ctx context.Context, in *MarkerMsg, opts ...grpc.CallOption) (*MarkerReply, error) {
	out := new(MarkerReply)
	return out, c.cc.Invoke(ctx, "/booking.BookingService/SendMarker", in, out, opts...)
}

func (c *bookingServiceClient) GetClusterState(ctx context.Context, in *ClusterStateReq, opts ...grpc.CallOption) (*ClusterStateReply, error) {
	out := new(ClusterStateReply)
	return out, c.cc.Invoke(ctx, "/booking.BookingService/GetClusterState", in, out, opts...)
}

func (c *bookingServiceClient) UpdateSeat(ctx context.Context, in *SeatUpdateMsg, opts ...grpc.CallOption) (*SeatUpdateReply, error) {
	out := new(SeatUpdateReply)
	return out, c.cc.Invoke(ctx, "/booking.BookingService/UpdateSeat", in, out, opts...)
}

// ── Server interface ──────────────────────────────────────────────────────────

// BookingServiceServer is the server API for BookingService.
type BookingServiceServer interface {
	SendElection(context.Context, *ElectionMsg) (*ElectionReply, error)
	SendHeartbeat(context.Context, *HeartbeatMsg) (*HeartbeatReply, error)
	RequestCS(context.Context, *CSRequest) (*CSReply, error)
	ReleaseCS(context.Context, *CSRelease) (*CSReleaseReply, error)
	SendMarker(context.Context, *MarkerMsg) (*MarkerReply, error)
	GetClusterState(context.Context, *ClusterStateReq) (*ClusterStateReply, error)
	UpdateSeat(context.Context, *SeatUpdateMsg) (*SeatUpdateReply, error)
}

// UnimplementedBookingServiceServer can be embedded to satisfy the interface
// with default "unimplemented" responses.
type UnimplementedBookingServiceServer struct{}

func (UnimplementedBookingServiceServer) SendElection(_ context.Context, _ *ElectionMsg) (*ElectionReply, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (UnimplementedBookingServiceServer) SendHeartbeat(_ context.Context, _ *HeartbeatMsg) (*HeartbeatReply, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (UnimplementedBookingServiceServer) RequestCS(_ context.Context, _ *CSRequest) (*CSReply, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (UnimplementedBookingServiceServer) ReleaseCS(_ context.Context, _ *CSRelease) (*CSReleaseReply, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (UnimplementedBookingServiceServer) SendMarker(_ context.Context, _ *MarkerMsg) (*MarkerReply, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (UnimplementedBookingServiceServer) GetClusterState(_ context.Context, _ *ClusterStateReq) (*ClusterStateReply, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (UnimplementedBookingServiceServer) UpdateSeat(_ context.Context, _ *SeatUpdateMsg) (*SeatUpdateReply, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}

// RegisterBookingServiceServer registers srv with the gRPC server s.
func RegisterBookingServiceServer(s grpc.ServiceRegistrar, srv BookingServiceServer) {
	s.RegisterService(&BookingService_ServiceDesc, srv)
}

// ── Unary handlers ────────────────────────────────────────────────────────────

func _BookingService_SendElection_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ElectionMsg)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(BookingServiceServer).SendElection(ctx, in)
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/booking.BookingService/SendElection"},
		func(ctx context.Context, req interface{}) (interface{}, error) {
			return srv.(BookingServiceServer).SendElection(ctx, req.(*ElectionMsg))
		})
}

func _BookingService_SendHeartbeat_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HeartbeatMsg)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(BookingServiceServer).SendHeartbeat(ctx, in)
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/booking.BookingService/SendHeartbeat"},
		func(ctx context.Context, req interface{}) (interface{}, error) {
			return srv.(BookingServiceServer).SendHeartbeat(ctx, req.(*HeartbeatMsg))
		})
}

func _BookingService_RequestCS_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CSRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(BookingServiceServer).RequestCS(ctx, in)
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/booking.BookingService/RequestCS"},
		func(ctx context.Context, req interface{}) (interface{}, error) {
			return srv.(BookingServiceServer).RequestCS(ctx, req.(*CSRequest))
		})
}

func _BookingService_ReleaseCS_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CSRelease)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(BookingServiceServer).ReleaseCS(ctx, in)
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/booking.BookingService/ReleaseCS"},
		func(ctx context.Context, req interface{}) (interface{}, error) {
			return srv.(BookingServiceServer).ReleaseCS(ctx, req.(*CSRelease))
		})
}

func _BookingService_SendMarker_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(MarkerMsg)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(BookingServiceServer).SendMarker(ctx, in)
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/booking.BookingService/SendMarker"},
		func(ctx context.Context, req interface{}) (interface{}, error) {
			return srv.(BookingServiceServer).SendMarker(ctx, req.(*MarkerMsg))
		})
}

func _BookingService_GetClusterState_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ClusterStateReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(BookingServiceServer).GetClusterState(ctx, in)
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/booking.BookingService/GetClusterState"},
		func(ctx context.Context, req interface{}) (interface{}, error) {
			return srv.(BookingServiceServer).GetClusterState(ctx, req.(*ClusterStateReq))
		})
}

func _BookingService_UpdateSeat_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SeatUpdateMsg)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(BookingServiceServer).UpdateSeat(ctx, in)
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/booking.BookingService/UpdateSeat"},
		func(ctx context.Context, req interface{}) (interface{}, error) {
			return srv.(BookingServiceServer).UpdateSeat(ctx, req.(*SeatUpdateMsg))
		})
}

// ── Service descriptor ────────────────────────────────────────────────────────

// BookingService_ServiceDesc is the grpc.ServiceDesc for BookingService.
var BookingService_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "booking.BookingService",
	HandlerType: (*BookingServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "SendElection", Handler: _BookingService_SendElection_Handler},
		{MethodName: "SendHeartbeat", Handler: _BookingService_SendHeartbeat_Handler},
		{MethodName: "RequestCS", Handler: _BookingService_RequestCS_Handler},
		{MethodName: "ReleaseCS", Handler: _BookingService_ReleaseCS_Handler},
		{MethodName: "SendMarker", Handler: _BookingService_SendMarker_Handler},
		{MethodName: "GetClusterState", Handler: _BookingService_GetClusterState_Handler},
		{MethodName: "UpdateSeat", Handler: _BookingService_UpdateSeat_Handler},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "proto/booking.proto",
}

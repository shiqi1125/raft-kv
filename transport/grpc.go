// Package transport carries the same RPC handlers used in tests over gRPC, so a
// cluster can run as separate processes. Messages are gob-encoded with a custom codec,
// which keeps Raft's interface-typed log entries intact without protobuf schemas.
package transport

import (
	"bytes"
	"context"
	"encoding/gob"
	"net"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/shiqi1125/raft-kv/internal/rpc"
)

const serviceName = "raftkv.Node"

type gobCodec struct{}

func (gobCodec) Marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	err := gob.NewEncoder(&buf).Encode(v)
	return buf.Bytes(), err
}

func (gobCodec) Unmarshal(data []byte, v any) error {
	return gob.NewDecoder(bytes.NewReader(data)).Decode(v)
}

func (gobCodec) Name() string { return "gob" }

func grpcMethod(m string) string { return strings.ReplaceAll(m, ".", "_") }

// Serve registers every handler on srv as a unary gRPC method and starts listening.
func Serve(addr string, srv *rpc.Server) (*grpc.Server, error) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	gs := grpc.NewServer(grpc.ForceServerCodec(gobCodec{}))
	desc := grpc.ServiceDesc{ServiceName: serviceName, HandlerType: (*interface{})(nil)}
	for _, m := range srv.Methods() {
		h, _ := srv.Lookup(m)
		desc.Methods = append(desc.Methods, grpc.MethodDesc{
			MethodName: grpcMethod(m),
			Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				args := h.NewArgs()
				if err := dec(args); err != nil {
					return nil, err
				}
				reply := h.NewReply()
				h.Fn(args, reply)
				return reply, nil
			},
		})
	}
	gs.RegisterService(&desc, struct{}{})
	go func() { _ = gs.Serve(lis) }()
	return gs, nil
}

// End is a lazily dialed client end for one peer address.
type End struct {
	addr    string
	timeout time.Duration
	once    sync.Once
	conn    *grpc.ClientConn
	err     error
}

func Dial(addr string) *End {
	return &End{addr: addr, timeout: time.Second}
}

func (e *End) Call(method string, args, reply any) bool {
	e.once.Do(func() {
		e.conn, e.err = grpc.NewClient(e.addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.ForceCodec(gobCodec{})))
	})
	if e.err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), e.timeout)
	defer cancel()
	return e.conn.Invoke(ctx, "/"+serviceName+"/"+grpcMethod(method), args, reply) == nil
}

func (e *End) Close() error {
	if e.conn != nil {
		return e.conn.Close()
	}
	return nil
}

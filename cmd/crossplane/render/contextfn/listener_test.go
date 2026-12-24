/*
Copyright 2026 The Crossplane Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package contextfn

import (
	"context"
	"net"
	"testing"
	"time"

	fnv1 "github.com/crossplane/function-sdk-go/proto/v1"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/testing/protocmp"

	"github.com/crossplane/crossplane-runtime/v2/pkg/logging"
)

func TestListenerRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	data := map[string]any{"k": "v"}
	h, err := Start(ctx, logging.NewNopLogger(), data)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	defer h.Stop()

	conn, err := grpc.NewClient(h.target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	client := fnv1.NewFunctionRunnerServiceClient(conn)
	rsp, err := client.RunFunction(ctx, &fnv1.RunFunctionRequest{
		Meta:  &fnv1.RequestMeta{Tag: "tag"},
		Input: inputStruct(t, modeSeed),
	})
	if err != nil {
		t.Fatalf("RunFunction: %v", err)
	}

	if diff := cmp.Diff(mustStruct(t, data), rsp.GetContext(), protocmp.Transform()); diff != "" {
		t.Errorf("context (-want +got):\n%s", diff)
	}
}

// TestStartClaimsTarget checks that no one else can listen on the target we
// advertise. Without that guarantee the kernel may hand connections meant for
// the context function to another process. This can only fail on platforms such
// as macOS, where a wildcard listener doesn't reserve the loopback address.
func TestStartClaimsTarget(t *testing.T) {
	h, err := Start(t.Context(), logging.NewNopLogger(), nil)
	if err != nil {
		t.Fatalf("Start(...): %v", err)
	}
	defer h.Stop()

	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", h.target)
	if err == nil {
		_ = lis.Close()
		t.Errorf("Listen(%q): want error because the context function holds the address, got none", h.target)
	}
}

func TestAcceptsLoopback(t *testing.T) {
	var lc net.ListenConfig

	ours, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen(...): %v", err)
	}
	defer ours.Close()

	theirs, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen(...): %v", err)
	}
	defer theirs.Close()

	cases := map[string]struct {
		reason string
		addr   net.Addr
		want   bool
	}{
		"OurListener": {
			reason: "We should return true when our listener accepts the connection.",
			addr:   ours.Addr(),
			want:   true,
		},
		"AnotherListener": {
			reason: "We should return false when another listener accepts the connection.",
			addr:   theirs.Addr(),
			want:   false,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := acceptsLoopback(t.Context(), ours, tc.addr.(*net.TCPAddr).Port)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("\n%s\nacceptsLoopback(...): -want, +got:\n%s", tc.reason, diff)
			}
		})
	}
}

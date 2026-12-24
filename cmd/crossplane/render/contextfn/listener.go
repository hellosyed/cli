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
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"time"

	fnv1 "github.com/crossplane/function-sdk-go/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/structpb"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/crossplane/crossplane-runtime/v2/pkg/errors"
	"github.com/crossplane/crossplane-runtime/v2/pkg/logging"
)

// maxListenAttempts bounds how many ports we try before giving up on finding one
// whose loopback address isn't held by another process.
const maxListenAttempts = 10

// Handle is the owner of a running in-process context function.
type Handle struct {
	target       string
	srv          *grpc.Server
	fn           *server
	stop         sync.Once
	seedInput    *runtime.RawExtension
	captureInput *runtime.RawExtension
}

// Captured returns the context observed by the capture step, or nil if
// capture did not run.
func (h *Handle) Captured() *structpb.Struct {
	return h.fn.capturedContext()
}

// Start starts an in-process gRPC server that implements the composition
// function RunFunction RPC for context seeding and capture. Callers must call
// Handle.Stop when done.
func Start(ctx context.Context, log logging.Logger, contextData map[string]any) (*Handle, error) {
	si, err := json.Marshal(input{Mode: modeSeed})
	if err != nil {
		return nil, errors.Wrap(err, "cannot create seed context function input")
	}
	ci, err := json.Marshal(input{Mode: modeCapture})
	if err != nil {
		return nil, errors.Wrap(err, "cannot create capture context function input")
	}

	lis, port, err := listen(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "cannot create listener for context function")
	}

	srv := grpc.NewServer(grpc.Creds(insecure.NewCredentials()))
	fn := newServer(contextData)
	fnv1.RegisterFunctionRunnerServiceServer(srv, fn)

	h := &Handle{
		// Report the target as 127.0.0.1:PORT since the render machinery knows
		// how to handle functions listening on loopback.
		target:       loopbackAddress(port),
		srv:          srv,
		fn:           fn,
		seedInput:    &runtime.RawExtension{Raw: si},
		captureInput: &runtime.RawExtension{Raw: ci},
	}

	for _, l := range lis {
		go func() {
			if err := srv.Serve(l); err != nil {
				log.Debug("Context function gRPC server stopped", "error", err)
			}
		}()
	}

	return h, nil
}

// listen returns the listeners the context function must serve, which all share
// the returned port. They accept connections on all interfaces, so that the
// render engine can reach us from a container, and they're guaranteed to receive
// connections to the loopback address we advertise.
//
// Listening on all interfaces doesn't guarantee the latter. On some platforms,
// including macOS, another process can listen on 127.0.0.1 on the same port, and
// receives the connections to that address because its listener is more
// specific. We prevent that by listening on 127.0.0.1 too. On Linux we can't,
// but don't need to, because the first listener already reserves the address.
func listen(ctx context.Context) ([]net.Listener, int, error) {
	var lc net.ListenConfig
	var lastErr error

	for range maxListenAttempts {
		all, err := lc.Listen(ctx, "tcp", ":0")
		if err != nil {
			return nil, 0, err
		}
		port := all.Addr().(*net.TCPAddr).Port //nolint:forcetypeassert // We specified "tcp" above.

		loopback, err := lc.Listen(ctx, "tcp", loopbackAddress(port))
		if err == nil {
			return []net.Listener{all, loopback}, port, nil
		}

		// Either our first listener or another process holds the address. The
		// error doesn't tell us which, so connect to it and find out.
		if acceptsLoopback(ctx, all, port) {
			return []net.Listener{all}, port, nil
		}

		lastErr = err
		_ = all.Close()
	}

	return nil, 0, errors.Wrapf(lastErr, "cannot claim a loopback address after %d attempts", maxListenAttempts)
}

// acceptsLoopback returns true if lis accepts connections to 127.0.0.1 on the
// supplied port. It must be called before lis is served.
func acceptsLoopback(ctx context.Context, lis net.Listener, port int) bool {
	d := net.Dialer{Timeout: time.Second}
	client, err := d.DialContext(ctx, "tcp", loopbackAddress(port))
	if err != nil {
		return false
	}
	defer client.Close() //nolint:errcheck // We only opened this connection to see who accepts it.

	tl := lis.(*net.TCPListener) //nolint:forcetypeassert // We only listen on TCP.
	if err := tl.SetDeadline(time.Now().Add(time.Second)); err != nil {
		return false
	}

	conn, err := tl.Accept()
	if err != nil {
		return false
	}
	defer conn.Close() //nolint:errcheck // We only accepted this connection to see who opened it.

	// Clear the deadline so it doesn't affect serving.
	if err := tl.SetDeadline(time.Time{}); err != nil {
		return false
	}

	// Make sure we accepted our own connection, not someone else's.
	return conn.RemoteAddr().String() == client.LocalAddr().String()
}

// loopbackAddress returns the IPv4 loopback address for the supplied port.
func loopbackAddress(port int) string {
	return fmt.Sprintf("127.0.0.1:%d", port)
}

// Stop gracefully stops the function server, which closes its listeners. Safe
// to call multiple times.
func (h *Handle) Stop() {
	h.stop.Do(func() {
		done := make(chan struct{})
		go func() {
			h.srv.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			h.srv.Stop()
		}
	})
}

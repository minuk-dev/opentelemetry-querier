// Package otqpacceptor implements the default acceptor: the OpenTelemetry Query Protocol
// (OTQP), served over both gRPC and HTTP. It is the query-side analogue of an
// OTLP receiver. A single QueryRequest carries a qdata Query; the acceptor runs
// it through the pipeline Handler and returns a QueryResponse carrying the qdata
// Result (with its feedback side channel).
package otqpacceptor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/minuk-dev/opentelemetry-querier/acceptor"
	"github.com/minuk-dev/opentelemetry-querier/component"
	otqpv1 "github.com/minuk-dev/opentelemetry-querier/gen/otqp/v1"
	"github.com/minuk-dev/opentelemetry-querier/pipeline"
	"github.com/minuk-dev/opentelemetry-querier/qdata"
	"github.com/minuk-dev/opentelemetry-querier/qerror"
)

// Default OTQP endpoints, mirroring OTLP's 4317 (gRPC) / 4318 (HTTP) with a "27"
// query twist.
const (
	DefaultGRPCEndpoint = "0.0.0.0:4327"
	DefaultHTTPEndpoint = "0.0.0.0:4328"
	// HTTPQueryPath is the OTQP/HTTP unary query endpoint.
	HTTPQueryPath = "/v1/query"
)

// readHeaderTimeout bounds how long the HTTP server waits for request headers
// (mitigates Slowloris).
const (
	readHeaderTimeout  = 10 * time.Second
	readRequestTimeout = 20 * time.Second
	maxRequestBytes    = 4 << 20
)

// Config configures the OTQP acceptor. An empty endpoint disables that transport.
type Config struct {
	GRPCEndpoint string `mapstructure:"grpc_endpoint"`
	HTTPEndpoint string `mapstructure:"http_endpoint"`
}

// Acceptor serves OTQP over gRPC and/or HTTP.
type Acceptor struct {
	cfg     Config
	handler pipeline.Handler

	grpcServer *grpc.Server
	httpServer *http.Server

	// grpcAddr and httpAddr record the actually-bound listen addresses, resolved
	// after Start so a ":0" (ephemeral-port) config is discoverable by callers.
	grpcAddr string
	httpAddr string
}

// New builds an OTQP acceptor bound to the given pipeline Handler.
func New(cfg Config, handler pipeline.Handler) *Acceptor {
	if cfg.GRPCEndpoint == "" && cfg.HTTPEndpoint == "" {
		cfg.GRPCEndpoint = DefaultGRPCEndpoint
		cfg.HTTPEndpoint = DefaultHTTPEndpoint
	}

	return &Acceptor{cfg: cfg, handler: handler, grpcServer: nil, httpServer: nil, grpcAddr: "", httpAddr: ""}
}

// GRPCListenAddr returns the address the gRPC transport is bound to after Start,
// resolving a ":0" config to the concrete host:port. It is empty before Start or
// when gRPC is disabled. Read it only after Start returns: the field is written
// during Start without synchronization, so a concurrent read would race.
func (a *Acceptor) GRPCListenAddr() string { return a.grpcAddr }

// HTTPListenAddr returns the address the HTTP transport is bound to after Start,
// resolving a ":0" config to the concrete host:port. It is empty before Start or
// when HTTP is disabled. Read it only after Start returns: the field is written
// during Start without synchronization, so a concurrent read would race.
func (a *Acceptor) HTTPListenAddr() string { return a.httpAddr }

// Start binds the configured listeners and serves in the background.
func (a *Acceptor) Start(ctx context.Context, _ component.Host) error {
	var (
		listenConfig               net.ListenConfig
		grpcListener, httpListener net.Listener
		err                        error
	)

	if a.cfg.GRPCEndpoint != "" {
		grpcListener, err = listenConfig.Listen(ctx, "tcp", a.cfg.GRPCEndpoint)
		if err != nil {
			return fmt.Errorf("otqp: listen grpc %s: %w", a.cfg.GRPCEndpoint, err)
		}
	}

	if a.cfg.HTTPEndpoint != "" {
		httpListener, err = listenConfig.Listen(ctx, "tcp", a.cfg.HTTPEndpoint)
		if err != nil {
			if grpcListener != nil {
				err = errors.Join(err, grpcListener.Close())
			}

			return fmt.Errorf("otqp: listen http %s: %w", a.cfg.HTTPEndpoint, err)
		}
	}
	// Publish addresses and start serving only once every bind succeeded.
	if grpcListener != nil {
		a.grpcAddr = grpcListener.Addr().String()
		a.grpcServer = grpc.NewServer()
		otqpv1.RegisterQueryServiceServer(a.grpcServer, &grpcService{
			UnimplementedQueryServiceServer: otqpv1.UnimplementedQueryServiceServer{}, handler: a.handler,
		})

		go func() { _ = a.grpcServer.Serve(grpcListener) }()
	}

	if httpListener != nil {
		a.httpServer = a.newHTTPServer()
		a.httpAddr = httpListener.Addr().String()

		go func() { _ = a.httpServer.Serve(httpListener) }()
	}

	return nil
}

// Shutdown drains both transports until the context expires.
func (a *Acceptor) Shutdown(ctx context.Context) error {
	var grpcDone <-chan struct{}

	if a.grpcServer != nil {
		done := make(chan struct{})
		grpcDone = done

		go func() {
			defer close(done)

			a.grpcServer.GracefulStop()
		}()
	}

	var httpErr error

	if a.httpServer != nil {
		httpErr = a.httpServer.Shutdown(ctx)
		if httpErr != nil {
			httpErr = errors.Join(httpErr, a.httpServer.Close())
		}
	}

	if grpcDone == nil {
		return httpErr
	}

	select {
	case <-grpcDone:
		return httpErr
	case <-ctx.Done():
		// An RPC handler that ignores cancellation must not delay Shutdown.
		go a.grpcServer.Stop()

		return errors.Join(httpErr, ctx.Err())
	}
}

func (a *Acceptor) newHTTPServer() *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc(HTTPQueryPath, a.handleHTTPQuery)
	mux.HandleFunc("/healthz", func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
	})

	return &http.Server{
		Addr:              a.cfg.HTTPEndpoint,
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readRequestTimeout,
	}
}

// ---- gRPC transport ----

type grpcService struct {
	otqpv1.UnimplementedQueryServiceServer

	handler pipeline.Handler
}

func (s *grpcService) Query(ctx context.Context, req *otqpv1.QueryRequest) (*otqpv1.QueryResponse, error) {
	prepareIngress(ctx, req.GetQuery())

	result, err := s.handler.Handle(ctx, req.GetQuery())
	if err != nil {
		return nil, status.Error(grpcCode(err), err.Error())
	}

	return &otqpv1.QueryResponse{Result: result}, nil
}

// QueryStream evaluates a streaming-context query. The single-window MVP emits
// one response; a future streaming dispatcher would emit one per flushed window.
func (s *grpcService) QueryStream(
	req *otqpv1.QueryRequest,
	stream grpc.ServerStreamingServer[otqpv1.QueryResponse],
) error {
	prepareIngress(stream.Context(), req.GetQuery())

	result, err := s.handler.Handle(stream.Context(), req.GetQuery())
	if err != nil {
		return status.Error(grpcCode(err), err.Error())
	}

	sendErr := stream.Send(&otqpv1.QueryResponse{Result: result})
	if sendErr != nil {
		return fmt.Errorf("otqp: send response: %w", sendErr)
	}

	return nil
}

func grpcCode(err error) codes.Code {
	code, ok := map[qerror.Code]codes.Code{
		qerror.CodeInternal:          codes.Internal,
		qerror.CodeInvalidArgument:   codes.InvalidArgument,
		qerror.CodeUnauthenticated:   codes.Unauthenticated,
		qerror.CodePermissionDenied:  codes.PermissionDenied,
		qerror.CodeResourceExhausted: codes.ResourceExhausted,
		qerror.CodeUnavailable:       codes.Unavailable,
		qerror.CodeDeadlineExceeded:  codes.DeadlineExceeded,
		qerror.CodeCanceled:          codes.Canceled,
		qerror.CodeQueryExecution:    codes.FailedPrecondition,
	}[qerror.CodeOf(err)]
	if !ok {
		return codes.Internal
	}

	return code
}

// ---- HTTP transport ----

// handleHTTPQuery serves OTQP/HTTP: POST HTTPQueryPath with a QueryRequest body
// encoded as protobuf (application/x-protobuf) or JSON (application/json).
func (a *Acceptor) handleHTTPQuery(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		http.Error(writer, "method not allowed", http.StatusMethodNotAllowed)

		return
	}

	request.Body = http.MaxBytesReader(writer, request.Body, maxRequestBytes)

	body, err := io.ReadAll(request.Body)
	if err != nil {
		writeBodyReadError(writer, err)

		return
	}

	useJSON := isJSON(request.Header.Get("Content-Type"))

	req := &otqpv1.QueryRequest{}
	if useJSON {
		err = protojson.Unmarshal(body, req)
	} else {
		err = proto.Unmarshal(body, req)
	}

	if err != nil {
		http.Error(writer, "decode request: "+err.Error(), http.StatusBadRequest)

		return
	}

	// Admit the decoded query: drop the pipeline-owned fields the client may have
	// set on it and carry the inbound HTTP headers onto it, so downstream
	// processors (auth, tenant) read the transport's values. prepareIngress is
	// the gRPC analogue.
	acceptor.PrepareIngress(req.GetQuery(), request.Header)

	result, err := a.handler.Handle(request.Context(), req.GetQuery())
	if err != nil {
		writeHTTPError(writer, err)

		return
	}

	writeResponse(writer, useJSON, &otqpv1.QueryResponse{Result: result})
}

func writeBodyReadError(writer http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError

	switch {
	case errors.As(err, &tooLarge):
		http.Error(writer, "request body too large", http.StatusRequestEntityTooLarge)
	case errors.Is(err, os.ErrDeadlineExceeded):
		http.Error(writer, "request body read timed out", http.StatusRequestTimeout)
	default:
		http.Error(writer, "read body: "+err.Error(), http.StatusBadRequest)
	}
}

func writeResponse(writer http.ResponseWriter, useJSON bool, resp *otqpv1.QueryResponse) {
	var (
		out         []byte
		err         error
		contentType string
	)

	if useJSON {
		contentType = "application/json"
		out, err = protojson.Marshal(resp)
	} else {
		contentType = "application/x-protobuf"
		out, err = proto.Marshal(resp)
	}

	if err != nil {
		http.Error(writer, "encode response: "+err.Error(), http.StatusInternalServerError)

		return
	}

	writer.Header().Set("Content-Type", contentType)
	_, _ = writer.Write(out)
}

func writeHTTPError(writer http.ResponseWriter, err error) {
	qerror.SetAuthenticationChallenge(writer.Header(), err)

	var codedErr *qerror.Error
	if errors.As(err, &codedErr) {
		http.Error(writer, codedErr.Msg, codedErr.HTTPStatus())

		return
	}

	http.Error(writer, err.Error(), http.StatusInternalServerError)
}

func isJSON(contentType string) bool {
	// Treat anything that isn't explicitly protobuf as JSON, matching OTLP/HTTP's
	// lenient content negotiation.
	mediaType, _, _ := strings.Cut(contentType, ";")

	return mediaType != "application/x-protobuf" && mediaType != "application/protobuf"
}

// prepareIngress admits a query that arrived over gRPC, the analogue of the
// acceptor.PrepareIngress call on the HTTP path: inbound gRPC metadata stands in
// for the transport headers, since a gRPC client sends credentials as metadata
// rather than in the request body. It runs even when the RPC carries no metadata
// so the query is still sanitized.
func prepareIngress(ctx context.Context, query *qdata.Query) {
	acceptor.PrepareIngress(query, metadataHeaders(ctx))
}

// metadataHeaders renders the inbound gRPC metadata as transport headers.
// metadata.MD and http.Header share the map[string][]string underlying type, so
// the header injector applies unchanged; downstream lookups are case-insensitive,
// so gRPC's lower-cased keys still match canonical header names. Reserved
// gRPC/HTTP2 metadata (content-type, user-agent, grpc-*, te, :pseudo) is dropped
// so only application metadata reaches the query.
func metadataHeaders(ctx context.Context) http.Header {
	incoming, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil
	}

	app := make(http.Header, len(incoming))

	for key, values := range incoming {
		if isReservedMetadata(key) {
			continue
		}

		app[key] = values
	}

	return app
}

// isReservedMetadata reports whether a gRPC metadata key is transport-reserved
// rather than an application header, per the gRPC HTTP/2 wire protocol. Copying
// these onto the query would pollute it with transport internals.
func isReservedMetadata(key string) bool {
	switch key {
	case "content-type", "user-agent", "te":
		return true
	}

	// grpc- covers the reserved grpc-* family (grpc-timeout, grpc-encoding, …);
	// : covers HTTP/2 pseudo-headers.
	return strings.HasPrefix(key, "grpc-") || strings.HasPrefix(key, ":")
}

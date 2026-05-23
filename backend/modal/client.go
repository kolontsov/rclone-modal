package modal

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/modal-labs/modal-client/go/proto/modal_proto"
	"github.com/rclone/rclone/fs"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func translateError(err error) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.NotFound:
			return fs.ErrorObjectNotFound
		}
	}
	return err
}

func isRetriableGRPCError(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.Internal, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return true
	default:
		return false
	}
}

type client struct {
	conn    *grpc.ClientConn
	stub    pb.ModalClientClient
	profile profile
	tokenMu sync.Mutex
	token   string
	expiry  int64
}

func newClient(ctx context.Context, environment, profileName string) (*client, error) {
	prof, err := loadProfile(environment, profileName)
	if err != nil {
		return nil, err
	}
	c := &client{profile: prof}
	var target string
	var creds credentials.TransportCredentials
	if after, ok := strings.CutPrefix(prof.ServerURL, "https://"); ok {
		target = after
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	} else if after, ok := strings.CutPrefix(prof.ServerURL, "http://"); ok {
		target = after
		creds = insecure.NewCredentials()
	} else {
		return nil, fmt.Errorf("invalid Modal server URL %q", prof.ServerURL)
	}
	dialOptions := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithInitialWindowSize(windowSize),
		grpc.WithInitialConnWindowSize(windowSize),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageSize), grpc.MaxCallSendMsgSize(maxMessageSize)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 10 * time.Second, PermitWithoutStream: true}),
		grpc.WithChainUnaryInterceptor(c.unaryInterceptor()),
		grpc.WithChainStreamInterceptor(c.streamInterceptor()),
	}
	conn, err := grpc.NewClient(target, dialOptions...)
	if err != nil {
		return nil, err
	}
	c.conn = conn
	c.stub = pb.NewModalClientClient(conn)
	return c, nil
}

func (c *client) volumeID(ctx context.Context, name string, create bool) (string, error) {
	creationType := pb.ObjectCreationType_OBJECT_CREATION_TYPE_UNSPECIFIED
	if create {
		creationType = pb.ObjectCreationType_OBJECT_CREATION_TYPE_CREATE_IF_MISSING
	}
	resp, err := c.stub.VolumeGetOrCreate(ctx, pb.VolumeGetOrCreateRequest_builder{
		DeploymentName:     name,
		EnvironmentName:    c.profile.Environment,
		ObjectCreationType: creationType,
	}.Build())
	if err != nil {
		return "", translateError(err)
	}
	return resp.GetVolumeId(), nil
}

func (c *client) lookupVolumeID(ctx context.Context, name, environment string) (string, error) {
	volumes, err := c.listVolumes(ctx, environment)
	if err != nil {
		return "", err
	}
	for _, item := range volumes {
		if item.GetLabel() == name {
			return item.GetVolumeId(), nil
		}
	}
	return "", fs.ErrorDirNotFound
}

func (c *client) listVolumes(ctx context.Context, environment string) ([]*pb.VolumeListItem, error) {
	resp, err := c.stub.VolumeList(ctx, pb.VolumeListRequest_builder{EnvironmentName: firstNonEmpty(environment, c.profile.Environment)}.Build())
	if err != nil {
		return nil, translateError(err)
	}
	return resp.GetItems(), nil
}

func (c *client) unaryInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, err := c.withHeaders(ctx)
		if err != nil {
			return err
		}
		if method != pb.ModalClient_AuthTokenGet_FullMethodName {
			token, err := c.authToken(ctx)
			if err != nil {
				return err
			}
			ctx = metadata.AppendToOutgoingContext(ctx, "x-modal-auth-token", token)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func (c *client) streamInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		ctx, err := c.withHeaders(ctx)
		if err != nil {
			return nil, err
		}
		if method != pb.ModalClient_AuthTokenGet_FullMethodName {
			token, err := c.authToken(ctx)
			if err != nil {
				return nil, err
			}
			ctx = metadata.AppendToOutgoingContext(ctx, "x-modal-auth-token", token)
		}
		return streamer(ctx, desc, cc, method, opts...)
	}
}

func (c *client) withHeaders(ctx context.Context) (context.Context, error) {
	return metadata.AppendToOutgoingContext(
		ctx,
		"x-modal-client-type", strconv.Itoa(int(pb.ClientType_CLIENT_TYPE_LIBMODAL_GO)),
		"x-modal-client-version", "1.0.0",
		"x-modal-libmodal-version", "modal-go/"+sdkVersion(),
		"x-modal-token-id", c.profile.TokenID,
		"x-modal-token-secret", c.profile.TokenSecret,
	), nil
}

func (c *client) authToken(ctx context.Context) (string, error) {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	if c.token != "" && time.Now().Unix() < c.expiry-300 {
		return c.token, nil
	}
	resp, err := c.stub.AuthTokenGet(ctx, &pb.AuthTokenGetRequest{})
	if err != nil {
		return "", fmt.Errorf("AuthTokenGet: %w", err)
	}
	c.token = resp.GetToken()
	c.expiry = jwtExpiry(c.token)
	if c.expiry == 0 {
		c.expiry = time.Now().Add(20 * time.Minute).Unix()
	}
	return c.token, nil
}

func jwtExpiry(token string) int64 {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return 0
	}
	payload := parts[1]
	for len(payload)%4 != 0 {
		payload += "="
	}
	decoded, err := base64.URLEncoding.DecodeString(payload)
	if err != nil {
		return 0
	}
	var claims map[string]any
	if err := json.Unmarshal(decoded, &claims); err != nil {
		return 0
	}
	if exp, ok := claims["exp"].(float64); ok {
		return int64(exp)
	}
	return 0
}

func sdkVersion() string {
	const mod = "github.com/modal-labs/modal-client/go"
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == mod {
				return dep.Version
			}
		}
	}
	return "v0.0.0"
}

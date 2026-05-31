package modal

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/modal-labs/modal-client/go/proto/modal_proto"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type testModalServer struct {
	pb.UnimplementedModalClientServer
	entries          []*pb.FileEntry
	getURLs          []string
	volumes          []*pb.VolumeListItem
	volumeListErr    error
	listFilesErr     error
	listFilesStarted chan *pb.VolumeListFiles2Request
	releaseListFiles chan struct{}
	removeMu         sync.Mutex
	removeRequests   []*pb.VolumeRemoveFile2Request
	listMu           sync.Mutex
	listPaths        []string
	getOrCreateCalls atomic.Int64
	putFilesCalls    atomic.Int64
}

func (s *testModalServer) AuthTokenGet(context.Context, *pb.AuthTokenGetRequest) (*pb.AuthTokenGetResponse, error) {
	return pb.AuthTokenGetResponse_builder{Token: "test.token"}.Build(), nil
}

func (s *testModalServer) VolumeGetOrCreate(context.Context, *pb.VolumeGetOrCreateRequest) (*pb.VolumeGetOrCreateResponse, error) {
	s.getOrCreateCalls.Add(1)
	return pb.VolumeGetOrCreateResponse_builder{VolumeId: "volume-id"}.Build(), nil
}

func (s *testModalServer) VolumeList(context.Context, *pb.VolumeListRequest) (*pb.VolumeListResponse, error) {
	if s.volumeListErr != nil {
		return nil, s.volumeListErr
	}
	return pb.VolumeListResponse_builder{Items: s.volumes}.Build(), nil
}

func (s *testModalServer) VolumeListFiles2(req *pb.VolumeListFiles2Request, stream grpc.ServerStreamingServer[pb.VolumeListFiles2Response]) error {
	s.listMu.Lock()
	s.listPaths = append(s.listPaths, req.GetPath())
	s.listMu.Unlock()
	if s.listFilesStarted != nil {
		s.listFilesStarted <- req
		select {
		case <-s.releaseListFiles:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
	if s.listFilesErr != nil {
		return s.listFilesErr
	}
	return stream.Send(pb.VolumeListFiles2Response_builder{Entries: s.entries}.Build())
}

func (s *testModalServer) VolumeGetFile2(context.Context, *pb.VolumeGetFile2Request) (*pb.VolumeGetFile2Response, error) {
	return pb.VolumeGetFile2Response_builder{GetUrls: s.getURLs}.Build(), nil
}

func (s *testModalServer) VolumePutFiles2(context.Context, *pb.VolumePutFiles2Request) (*pb.VolumePutFiles2Response, error) {
	s.putFilesCalls.Add(1)
	return pb.VolumePutFiles2Response_builder{}.Build(), nil
}

func (s *testModalServer) VolumeRemoveFile2(_ context.Context, req *pb.VolumeRemoveFile2Request) (*emptypb.Empty, error) {
	s.removeMu.Lock()
	defer s.removeMu.Unlock()
	s.removeRequests = append(s.removeRequests, req)
	return &emptypb.Empty{}, nil
}

func TestNewFsRootFileReturnsErrorIsFile(t *testing.T) {
	serverURL := startTestModalServer(t, &testModalServer{
		volumes: []*pb.VolumeListItem{
			pb.VolumeListItem_builder{Label: "vol", VolumeId: "volume-id"}.Build(),
		},
		entries: []*pb.FileEntry{
			pb.FileEntry_builder{
				Path:  "path/file",
				Type:  pb.FileEntry_FILE,
				Mtime: 123,
				Size:  456,
			}.Build(),
		},
	})

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "vol/path/file", configmap.Simple{})
	if !errors.Is(err, fs.ErrorIsFile) {
		t.Fatalf("NewFs error = %v, want %v", err, fs.ErrorIsFile)
	}
	if f == nil {
		t.Fatal("NewFs returned nil Fs")
	}
	modalFs := f.(*Fs)
	defer func() {
		if err := modalFs.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	if modalFs.root != "vol/path" {
		t.Fatalf("root = %q, want %q", modalFs.root, "vol/path")
	}
}

func TestNewObjectQueriesExactPath(t *testing.T) {
	server := &testModalServer{
		volumes: []*pb.VolumeListItem{
			pb.VolumeListItem_builder{Label: "vol", VolumeId: "volume-id"}.Build(),
		},
		entries: []*pb.FileEntry{
			pb.FileEntry_builder{Path: "dir/file.txt", Type: pb.FileEntry_FILE, Mtime: 100, Size: 7}.Build(),
		},
	}
	serverURL := startTestModalServer(t, server)

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "vol", configmap.Simple{"sidecar_metadata": "false"})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)
	defer func() { _ = modalFs.Shutdown(ctx) }()

	obj, err := f.NewObject(ctx, "dir/file.txt")
	if err != nil {
		t.Fatalf("NewObject: %v", err)
	}
	if obj.Size() != 7 {
		t.Fatalf("Size = %d, want 7", obj.Size())
	}

	server.listMu.Lock()
	paths := append([]string(nil), server.listPaths...)
	server.listMu.Unlock()
	for _, p := range paths {
		if p == "dir/file.txt" {
			return
		}
	}
	t.Fatalf("expected a VolumeListFiles2 request for exact path %q, got %v", "dir/file.txt", paths)
}

func TestObjectOpenDownloadsURLsLazily(t *testing.T) {
	var firstGets, secondGets atomic.Int64
	blockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/first":
			firstGets.Add(1)
			_, _ = w.Write([]byte("abc"))
		case "/second":
			secondGets.Add(1)
			_, _ = w.Write([]byte("def"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer blockServer.Close()

	serverURL := startTestModalServer(t, &testModalServer{
		volumes: []*pb.VolumeListItem{
			pb.VolumeListItem_builder{Label: "vol", VolumeId: "volume-id"}.Build(),
		},
		getURLs: []string{
			blockServer.URL + "/first",
			blockServer.URL + "/second",
		},
	})

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "vol", configmap.Simple{})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)
	defer func() {
		if err := modalFs.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	reader, err := (&Object{fs: modalFs, remote: "file", size: 6}).Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	if firstGets.Load() != 0 || secondGets.Load() != 0 {
		t.Fatalf("Open fetched blocks: first=%d second=%d, want none", firstGets.Load(), secondGets.Load())
	}

	buf := make([]byte, 3)
	if _, err := io.ReadFull(reader, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "abc" {
		t.Fatalf("first read = %q, want %q", buf, "abc")
	}
	if firstGets.Load() != 1 || secondGets.Load() != 0 {
		t.Fatalf("first read fetched blocks: first=%d second=%d, want first only", firstGets.Load(), secondGets.Load())
	}

	if _, err := io.ReadFull(reader, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "def" {
		t.Fatalf("second read = %q, want %q", buf, "def")
	}
	if firstGets.Load() != 1 || secondGets.Load() != 1 {
		t.Fatalf("second read fetched blocks: first=%d second=%d, want both once", firstGets.Load(), secondGets.Load())
	}
}

func TestListRDoesNotMutateReceiverVolume(t *testing.T) {
	listFilesStarted := make(chan *pb.VolumeListFiles2Request, 1)
	releaseListFiles := make(chan struct{})
	releasedListFiles := false
	releaseListFilesOnce := func() {
		if !releasedListFiles {
			close(releaseListFiles)
			releasedListFiles = true
		}
	}
	defer releaseListFilesOnce()
	server := &testModalServer{
		volumes: []*pb.VolumeListItem{
			pb.VolumeListItem_builder{Label: "listed-vol", VolumeId: "listed-volume-id"}.Build(),
		},
		entries: []*pb.FileEntry{
			pb.FileEntry_builder{
				Path:  "dir/file",
				Type:  pb.FileEntry_FILE,
				Mtime: 123,
				Size:  456,
			}.Build(),
		},
		listFilesStarted: listFilesStarted,
		releaseListFiles: releaseListFiles,
	}
	serverURL := startTestModalServer(t, server)

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "", configmap.Simple{"sidecar_metadata": "true"})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)
	defer func() {
		if err := modalFs.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	errs := make(chan error, 1)
	go func() {
		errs <- modalFs.ListR(ctx, "", func(fs.DirEntries) error { return nil })
	}()

	var req *pb.VolumeListFiles2Request
	select {
	case req = <-listFilesStarted:
	case err := <-errs:
		t.Fatalf("ListR returned before listing volume files: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if req.GetVolumeId() != "listed-volume-id" {
		t.Fatalf("VolumeListFiles2 volume ID = %q, want %q", req.GetVolumeId(), "listed-volume-id")
	}
	if calls := server.getOrCreateCalls.Load(); calls != 0 {
		t.Fatalf("VolumeGetOrCreate calls = %d, want 0", calls)
	}
	if modalFs.volumeName != "" || modalFs.volumeID != "" {
		t.Fatalf("ListR mutated Fs volume state to name=%q id=%q", modalFs.volumeName, modalFs.volumeID)
	}

	releaseListFilesOnce()
	select {
	case err := <-errs:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestListRHidesMetadataSidecarAtTopLevel(t *testing.T) {
	serverURL := startTestModalServer(t, &testModalServer{
		volumes: []*pb.VolumeListItem{
			pb.VolumeListItem_builder{Label: "listed-vol", VolumeId: "listed-volume-id"}.Build(),
		},
		entries: []*pb.FileEntry{
			pb.FileEntry_builder{
				Path:  metadataPath,
				Type:  pb.FileEntry_FILE,
				Mtime: 123,
				Size:  456,
			}.Build(),
			pb.FileEntry_builder{
				Path:  "dir/file",
				Type:  pb.FileEntry_FILE,
				Mtime: 123,
				Size:  456,
			}.Build(),
		},
	})

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "", configmap.Simple{"sidecar_metadata": "true"})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)
	defer func() {
		if err := modalFs.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	remotes := map[string]bool{}
	err = modalFs.ListR(ctx, "", func(entries fs.DirEntries) error {
		for _, entry := range entries {
			remotes[entry.Remote()] = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if remotes["listed-vol/"+metadataPath] {
		t.Fatalf("ListR included metadata sidecar remote %q", "listed-vol/"+metadataPath)
	}
	if !remotes["listed-vol/dir/file"] {
		t.Fatalf("ListR did not include ordinary file, remotes=%v", remotes)
	}
}

func TestMetadataWritesDebouncedUntilShutdown(t *testing.T) {
	server := &testModalServer{
		volumes: []*pb.VolumeListItem{
			pb.VolumeListItem_builder{Label: "vol", VolumeId: "volume-id"}.Build(),
		},
	}
	serverURL := startTestModalServer(t, server)

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "vol", configmap.Simple{"sidecar_metadata": "true"})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)

	modalFs.setMetadataEntry(ctx, "first", metadataEntry{Size: 1})
	modalFs.setMetadataEntry(ctx, "second", metadataEntry{Size: 2})
	if calls := server.putFilesCalls.Load(); calls != 0 {
		t.Fatalf("VolumePutFiles2 calls before debounce flush = %d, want 0", calls)
	}

	if err := modalFs.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if calls := server.putFilesCalls.Load(); calls != 1 {
		t.Fatalf("VolumePutFiles2 calls after Shutdown = %d, want 1", calls)
	}
}

func TestMetadataReadFailureDoesNotClobber(t *testing.T) {
	blockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer blockServer.Close()

	server := &testModalServer{
		volumes: []*pb.VolumeListItem{
			pb.VolumeListItem_builder{Label: "vol", VolumeId: "volume-id"}.Build(),
		},
		getURLs: []string{blockServer.URL + "/block"},
	}
	serverURL := startTestModalServer(t, server)

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "vol", configmap.Simple{"sidecar_metadata": "true"})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)

	// The existing sidecar cannot be downloaded (block server returns 500). The
	// backend must not flush a partial index over it.
	modalFs.setMetadataEntry(ctx, "file", metadataEntry{Size: 1})
	if err := modalFs.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if calls := server.putFilesCalls.Load(); calls != 0 {
		t.Fatalf("VolumePutFiles2 calls = %d, want 0 (must not clobber unreadable sidecar)", calls)
	}
}

func TestPutBlockRetriesTransientFailures(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if atomic.AddInt32(&calls, 1) <= 2 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	body, err := putBlock(context.Background(), srv.URL, []byte("data"))
	if err != nil {
		t.Fatalf("putBlock: %v", err)
	}
	if string(body) != "ok" {
		t.Fatalf("body = %q, want %q", body, "ok")
	}
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("PUT attempts = %d, want 3 (2 transient failures then success)", got)
	}
}

func TestPutBlockDoesNotRetryClientErrors(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	if _, err := putBlock(context.Background(), srv.URL, []byte("data")); err == nil {
		t.Fatal("expected error on 400")
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("PUT attempts = %d, want 1 (4xx is not retried)", got)
	}
}

func TestPruneMetadataRemovesMissingEntries(t *testing.T) {
	blockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{
			"version": 1,
			"files": {
				"dir/live": {"size": 1},
				"dir/missing": {"size": 2},
				"outside/missing": {"size": 3}
			}
		}`))
	}))
	defer blockServer.Close()

	server := &testModalServer{
		volumes: []*pb.VolumeListItem{
			pb.VolumeListItem_builder{Label: "vol", VolumeId: "volume-id"}.Build(),
		},
		entries: []*pb.FileEntry{
			pb.FileEntry_builder{
				Path:  "dir/live",
				Type:  pb.FileEntry_FILE,
				Mtime: 123,
				Size:  1,
			}.Build(),
		},
		getURLs: []string{blockServer.URL},
	}
	serverURL := startTestModalServer(t, server)

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "vol/dir", configmap.Simple{"sidecar_metadata": "true"})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)
	defer func() {
		if err := modalFs.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	out, err := modalFs.Command(ctx, "prune-metadata", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, ok := out.(metadataPruneResult)
	if !ok {
		t.Fatalf("Command result type = %T, want metadataPruneResult", out)
	}

	if result.ScannedFiles != 1 || result.MetadataEntries != 3 || result.Removed != 1 || result.Remaining != 2 {
		t.Fatalf("Command result = %+v, want scanned=1 entries=3 removed=1 remaining=2", result)
	}
	if len(result.RemovedEntries) != 1 || result.RemovedEntries[0] != "dir/missing" {
		t.Fatalf("removed entries = %v, want [dir/missing]", result.RemovedEntries)
	}
	if _, ok := modalFs.meta.Files["dir/missing"]; ok {
		t.Fatal("stale entry under selected path was not removed")
	}
	if _, ok := modalFs.meta.Files["dir/live"]; !ok {
		t.Fatal("live entry under selected path was removed")
	}
	if _, ok := modalFs.meta.Files["outside/missing"]; !ok {
		t.Fatal("entry outside selected path was removed")
	}
	if calls := server.putFilesCalls.Load(); calls != 1 {
		t.Fatalf("VolumePutFiles2 calls = %d, want 1", calls)
	}
}

func TestPruneMetadataTreatsMissingSelectedPathAsEmpty(t *testing.T) {
	blockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{
			"version": 1,
			"files": {
				"dir/missing": {"size": 1},
				"outside/missing": {"size": 2}
			}
		}`))
	}))
	defer blockServer.Close()

	server := &testModalServer{
		volumes: []*pb.VolumeListItem{
			pb.VolumeListItem_builder{Label: "vol", VolumeId: "volume-id"}.Build(),
		},
		getURLs:      []string{blockServer.URL},
		listFilesErr: status.Error(codes.NotFound, "missing path"),
	}
	serverURL := startTestModalServer(t, server)

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "vol/dir", configmap.Simple{"sidecar_metadata": "true"})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)
	defer func() {
		if err := modalFs.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	out, err := modalFs.Command(ctx, "prune-metadata", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	result := out.(metadataPruneResult)

	if result.ScannedFiles != 0 || result.Removed != 1 || result.Remaining != 1 {
		t.Fatalf("Command result = %+v, want scanned=0 removed=1 remaining=1", result)
	}
	if _, ok := modalFs.meta.Files["dir/missing"]; ok {
		t.Fatal("stale entry under missing selected path was not removed")
	}
	if _, ok := modalFs.meta.Files["outside/missing"]; !ok {
		t.Fatal("entry outside selected path was removed")
	}
}

func TestListMissingVolumeDoesNotCreate(t *testing.T) {
	server := &testModalServer{}
	serverURL := startTestModalServer(t, server)

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "missing-vol", configmap.Simple{})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)
	defer func() {
		if err := modalFs.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	_, err = modalFs.List(ctx, "")
	if !errors.Is(err, fs.ErrorDirNotFound) {
		t.Fatalf("List error = %v, want %v", err, fs.ErrorDirNotFound)
	}
	if calls := server.getOrCreateCalls.Load(); calls != 0 {
		t.Fatalf("VolumeGetOrCreate calls = %d, want 0", calls)
	}
}

func TestMkdirCreatesVolume(t *testing.T) {
	server := &testModalServer{}
	serverURL := startTestModalServer(t, server)

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "new-vol", configmap.Simple{"create_volumes": "true"})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)
	defer func() {
		if err := modalFs.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	if err := modalFs.Mkdir(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if calls := server.getOrCreateCalls.Load(); calls != 1 {
		t.Fatalf("VolumeGetOrCreate calls = %d, want 1", calls)
	}
}

func TestPurgeVolumeRootRemovesTopLevelEntries(t *testing.T) {
	server := &testModalServer{
		volumes: []*pb.VolumeListItem{
			pb.VolumeListItem_builder{Label: "vol", VolumeId: "volume-id"}.Build(),
		},
		entries: []*pb.FileEntry{
			pb.FileEntry_builder{
				Path: "test22",
				Type: pb.FileEntry_DIRECTORY,
			}.Build(),
			pb.FileEntry_builder{
				Path: "file.txt",
				Type: pb.FileEntry_FILE,
			}.Build(),
		},
	}
	serverURL := startTestModalServer(t, server)

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "vol", configmap.Simple{"sidecar_metadata": "false"})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)
	defer func() {
		if err := modalFs.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	if err := modalFs.Purge(ctx, ""); err != nil {
		t.Fatal(err)
	}

	server.removeMu.Lock()
	reqs := append([]*pb.VolumeRemoveFile2Request(nil), server.removeRequests...)
	server.removeMu.Unlock()

	want := map[string]bool{"test22": true, "file.txt": true}
	if len(reqs) != len(want) {
		t.Fatalf("VolumeRemoveFile2 calls = %d, want %d", len(reqs), len(want))
	}
	for _, req := range reqs {
		if req.GetVolumeId() != "volume-id" {
			t.Fatalf("VolumeRemoveFile2 volume ID = %q, want volume-id", req.GetVolumeId())
		}
		if !req.GetRecursive() {
			t.Fatalf("VolumeRemoveFile2 path %q was not recursive", req.GetPath())
		}
		if !want[req.GetPath()] {
			t.Fatalf("VolumeRemoveFile2 path = %q, want one of test22 or file.txt", req.GetPath())
		}
		delete(want, req.GetPath())
	}
	if len(want) != 0 {
		t.Fatalf("missing remove requests for %v", want)
	}
}

func TestListVolumesTranslatesNotFound(t *testing.T) {
	serverURL := startTestModalServer(t, &testModalServer{
		volumeListErr: status.Error(codes.NotFound, "missing environment"),
	})

	t.Setenv("MODAL_CONFIG_PATH", filepath.Join(t.TempDir(), "modal.toml"))
	t.Setenv("MODAL_SERVER_URL", serverURL)
	t.Setenv("MODAL_TOKEN_ID", "token-id")
	t.Setenv("MODAL_TOKEN_SECRET", "token-secret")
	t.Setenv("MODAL_ENVIRONMENT", "main")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	f, err := NewFs(ctx, "modal", "", configmap.Simple{})
	if err != nil {
		t.Fatal(err)
	}
	modalFs := f.(*Fs)
	defer func() {
		if err := modalFs.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	_, err = modalFs.List(ctx, "")
	if !errors.Is(err, fs.ErrorObjectNotFound) {
		t.Fatalf("List error = %v, want %v", err, fs.ErrorObjectNotFound)
	}
}

func startTestModalServer(t *testing.T, testServer *testModalServer) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	server := grpc.NewServer()
	pb.RegisterModalClientServer(server, testServer)
	t.Cleanup(server.Stop)

	go func() {
		_ = server.Serve(listener)
	}()

	return "http://" + listener.Addr().String()
}

package modal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	pb "github.com/modal-labs/modal-client/go/proto/modal_proto"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
	"golang.org/x/sync/errgroup"
)

// blockUploadConcurrency bounds parallel block uploads within a single file.
// rclone already parallelizes across files via --transfers, so this stays
// modest to avoid transfers*concurrency request fan-out.
const blockUploadConcurrency = 8

type Object struct {
	fs           *Fs
	remote       string
	size         int64
	modTime      time.Time
	physicalTime time.Time
}

func (o *Object) Fs() fs.Info { return o.fs }

// String returns the object path.
func (o *Object) String() string {
	if o == nil {
		return "<nil>"
	}
	return o.remote
}

// Remote returns the remote path.
func (o *Object) Remote() string { return o.remote }

// Hash returns no hashes.
func (o *Object) Hash(ctx context.Context, t hash.Type) (string, error) {
	return "", hash.ErrUnsupported
}

// Size returns the size in bytes.
func (o *Object) Size() int64 { return o.size }

// ModTime returns the modification time.
func (o *Object) ModTime(ctx context.Context) time.Time { return o.modTime }

// SetModTime is not supported by Modal's Volume API.
func (o *Object) SetModTime(ctx context.Context, modTime time.Time) error {
	return fs.ErrorCantSetModTime
}

// Storable returns if this object is storable.
func (o *Object) Storable() bool { return true }

// Open opens an object for read.
func (o *Object) Open(ctx context.Context, options ...fs.OpenOption) (io.ReadCloser, error) {
	if err := o.fs.ensureVolume(ctx, false); err != nil {
		return nil, err
	}
	offset, limit := int64(0), int64(-1)
	for _, option := range options {
		switch x := option.(type) {
		case *fs.RangeOption:
			offset, limit = x.Decode(o.size)
		case *fs.SeekOption:
			offset = x.Offset
		default:
			if option.Mandatory() {
				fs.Logf(o, "Unsupported mandatory option: %v", option)
			}
		}
	}
	if offset < 0 {
		offset = 0
	}
	if offset > o.size {
		offset = o.size
	}
	length := o.size - offset
	if limit >= 0 && limit < length {
		length = limit
	}
	if length == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	resp, err := o.fs.client.stub.VolumeGetFile2(ctx, pb.VolumeGetFile2Request_builder{
		VolumeId: o.fs.volumeID,
		Path:     o.fs.volumePath(o.remote),
		Start:    uint64(offset),
		Len:      uint64(length),
	}.Build())
	if err != nil {
		return nil, translateError(err)
	}
	return &volumeDownloadReader{ctx: ctx, urls: resp.GetGetUrls()}, nil
}

type volumeDownloadReader struct {
	ctx     context.Context
	urls    []string
	index   int
	current io.ReadCloser
	closed  bool
}

func (r *volumeDownloadReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	for {
		if r.current == nil {
			if r.index >= len(r.urls) {
				return 0, io.EOF
			}
			if err := r.openNext(); err != nil {
				return 0, err
			}
		}
		n, err := r.current.Read(p)
		if errors.Is(err, io.EOF) {
			closeErr := r.current.Close()
			r.current = nil
			if closeErr != nil {
				return n, closeErr
			}
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, err
	}
}

func (r *volumeDownloadReader) openNext() error {
	getURL := r.urls[r.index]
	r.index++
	req, err := http.NewRequestWithContext(r.ctx, http.MethodGet, getURL, nil)
	if err != nil {
		return err
	}
	httpResp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		_ = httpResp.Body.Close()
		return fmt.Errorf("download block: %s", httpResp.Status)
	}
	r.current = httpResp.Body
	return nil
}

func (r *volumeDownloadReader) Close() error {
	r.closed = true
	if r.current == nil {
		return nil
	}
	err := r.current.Close()
	r.current = nil
	return err
}

// Update updates an object.
func (o *Object) Update(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	tmp, err := os.CreateTemp("", "rclone-modal-*")
	if err != nil {
		return err
	}
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
	}()

	var size int64
	var blockSizes []int
	var blockReqs []*pb.VolumePutFiles2Request_Block
	buf := make([]byte, blockSize)
	for {
		n, readErr := io.ReadFull(in, buf)
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return readErr
		}
		if n > 0 {
			block := buf[:n]
			if _, err := tmp.Write(block); err != nil {
				return err
			}
			sum := sha256.Sum256(block)
			size += int64(n)
			blockSizes = append(blockSizes, n)
			blockReqs = append(blockReqs, pb.VolumePutFiles2Request_Block_builder{ContentsSha256: sum[:]}.Build())
		}
		if readErr != nil {
			break
		}
	}
	mode := uint32(0o666)
	file := pb.VolumePutFiles2Request_File_builder{
		Path:   o.fs.volumePath(o.remote),
		Size:   uint64(size),
		Blocks: blockReqs,
		Mode:   &mode,
	}.Build()
	// This loop completes Modal's missing-block handshake; volumePutFiles has its own retry loop for transient gRPC failures.
	for attempt := 0; attempt < 3; attempt++ {
		resp, err := o.fs.volumePutFiles(ctx, []*pb.VolumePutFiles2Request_File{file})
		if err != nil {
			return err
		}
		missing := resp.GetMissingBlocks()
		if len(missing) == 0 {
			if raw, err := o.fs.statRaw(ctx, o.remote); err == nil {
				o.size = raw.size
				o.physicalTime = raw.physicalTime
			} else {
				// Without Modal's physical mtime, this sidecar entry is best effort and may not match later listings.
				o.size = size
				o.physicalTime = time.Now().Truncate(time.Second)
			}
			o.modTime = src.ModTime(ctx)
			o.fs.setMetadataEntry(ctx, o.remote, metadataEntry{
				Size:            size,
				PhysicalModTime: o.physicalTime.UTC().Format(time.RFC3339Nano),
				SourceModTime:   o.modTime.UTC().Format(time.RFC3339Nano),
			})
			return nil
		}
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(blockUploadConcurrency)
		for _, missingBlock := range missing {
			blockIndex := int(missingBlock.GetBlockIndex())
			if missingBlock.GetFileIndex() != 0 || blockIndex < 0 || blockIndex >= len(blockSizes) {
				return fmt.Errorf("modal requested invalid block file=%d block=%d", missingBlock.GetFileIndex(), missingBlock.GetBlockIndex())
			}
			putURL := missingBlock.GetPutUrl()
			g.Go(func() error {
				// Each goroutine writes a distinct blockReqs index, so no lock is needed.
				block, err := readBlock(tmp, blockIndex, blockSizes[blockIndex])
				if err != nil {
					return err
				}
				putResponse, err := putBlock(gctx, putURL, block)
				if err != nil {
					return err
				}
				blockReqs[blockIndex].SetPutResponse(putResponse)
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			return err
		}
	}
	return fmt.Errorf("modal upload did not converge after block uploads")
}

func readBlock(tmp *os.File, blockIndex int, size int) ([]byte, error) {
	block := make([]byte, size)
	_, err := tmp.ReadAt(block, int64(blockIndex*blockSize))
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return block, nil
}

func putBlock(ctx context.Context, putURL string, block []byte) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		body, status, err := putBlockOnce(ctx, putURL, block)
		if err == nil && status >= 200 && status < 300 {
			return body, nil
		}
		if err != nil {
			lastErr = err // network/timeout: retriable
		} else if status == 429 || status >= 500 {
			lastErr = fmt.Errorf("upload block: %d: %s", status, string(body)) // transient server: retriable
		} else {
			return nil, fmt.Errorf("upload block: %d: %s", status, string(body)) // 4xx: not retriable
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		timer := time.NewTimer(time.Duration(attempt+1) * 300 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return nil, lastErr
}

func putBlockOnce(ctx context.Context, putURL string, block []byte) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, putURL, bytes.NewReader(block))
	if err != nil {
		return nil, 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return body, resp.StatusCode, nil
}

func (f *Fs) volumePutFiles(ctx context.Context, files []*pb.VolumePutFiles2Request_File) (*pb.VolumePutFiles2Response, error) {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		resp, err := f.client.stub.VolumePutFiles2(ctx, pb.VolumePutFiles2Request_builder{
			VolumeId: f.volumeID,
			Files:    files,
		}.Build())
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if !isRetriableGRPCError(err) || ctx.Err() != nil {
			return nil, translateError(err)
		}
		timer := time.NewTimer(time.Duration(attempt+1) * 200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return nil, translateError(lastErr)
}

// Remove removes an object.
func (o *Object) Remove(ctx context.Context) error {
	if err := o.fs.ensureVolume(ctx, false); err != nil {
		return err
	}
	_, err := o.fs.client.stub.VolumeRemoveFile2(ctx, pb.VolumeRemoveFile2Request_builder{
		VolumeId:  o.fs.volumeID,
		Path:      o.fs.volumePath(o.remote),
		Recursive: false,
	}.Build())
	if err != nil {
		return translateError(err)
	}
	o.fs.removeMetadataEntry(ctx, o.remote)
	return nil
}

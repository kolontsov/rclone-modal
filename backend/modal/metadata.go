package modal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	pb "github.com/modal-labs/modal-client/go/proto/modal_proto"
	"github.com/rclone/rclone/fs"
)

type metadataIndex struct {
	Version int                      `json:"version"`
	Files   map[string]metadataEntry `json:"files"`
}

type metadataEntry struct {
	Size            int64  `json:"size"`
	PhysicalModTime string `json:"physical_mod_time"`
	SourceModTime   string `json:"source_mod_time"`
}

type metadataPruneResult struct {
	ScannedFiles    int      `json:"scanned_files"`
	MetadataEntries int      `json:"metadata_entries"`
	Removed         int      `json:"removed"`
	Remaining       int      `json:"remaining"`
	RemovedEntries  []string `json:"removed_entries,omitempty"`
}

func cloneMetadataIndex(meta *metadataIndex) metadataIndex {
	if meta == nil {
		return metadataIndex{Version: 1, Files: map[string]metadataEntry{}}
	}
	clone := metadataIndex{Version: meta.Version, Files: map[string]metadataEntry{}}
	if clone.Version == 0 {
		clone.Version = 1
	}
	for remote, entry := range meta.Files {
		clone.Files[remote] = entry
	}
	return clone
}

func (f *Fs) applyMetadata(ctx context.Context, o *Object) *Object {
	if o == nil {
		return o
	}
	return f.applyMetadataForVolumePath(ctx, o, f.volumePath(o.remote))
}

func (f *Fs) applyMetadataForVolumePath(ctx context.Context, o *Object, volumePath string) *Object {
	if o == nil || !f.opt.SidecarMetadata || clean(volumePath) == metadataPath {
		return o
	}
	meta, ok := f.metadataEntryForVolumePath(ctx, volumePath)
	if !ok || meta.Size != o.size {
		return o
	}
	physicalTime, err := time.Parse(time.RFC3339Nano, meta.PhysicalModTime)
	if err != nil || !physicalTime.Equal(o.physicalTime) {
		return o
	}
	sourceTime, err := time.Parse(time.RFC3339Nano, meta.SourceModTime)
	if err == nil {
		o.modTime = sourceTime
	}
	return o
}

func (f *Fs) metadataEntryForVolumePath(ctx context.Context, volumePath string) (metadataEntry, bool) {
	if !f.opt.SidecarMetadata {
		return metadataEntry{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.metaLoaded {
		f.loadMetadataLocked(ctx)
	}
	if f.meta == nil || f.meta.Files == nil {
		return metadataEntry{}, false
	}
	entry, ok := f.meta.Files[clean(volumePath)]
	return entry, ok
}

func (f *Fs) loadMetadataLocked(ctx context.Context) {
	f.metaLoaded = true
	f.meta = &metadataIndex{Version: 1, Files: map[string]metadataEntry{}}
	if f.volumeID == "" {
		f.metaReadOK = true
		return
	}
	meta, err := f.readMetadata(ctx)
	if err == nil {
		f.meta = meta
		f.metaReadOK = true
		return
	}
	if errors.Is(err, fs.ErrorObjectNotFound) {
		f.metaReadOK = true // no sidecar yet; writing a fresh one is safe
		return
	}
	// The existing sidecar could not be read (transient Modal error, partial
	// download, or corruption). Fall back to native mtime for reads, but refuse
	// to write so we never overwrite a real sidecar with a partial index.
	f.metaReadOK = false
	fs.Errorf(f, "Could not read sidecar metadata (%v); leaving it unchanged this session", err)
}

// readMetadata fetches and parses the sidecar, retrying the whole read on
// transient errors. Returns fs.ErrorObjectNotFound when the sidecar is absent.
func (f *Fs) readMetadata(ctx context.Context) (*metadataIndex, error) {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		resp, err := f.client.stub.VolumeGetFile2(ctx, pb.VolumeGetFile2Request_builder{
			VolumeId: f.volumeID,
			Path:     metadataPath,
		}.Build())
		if err != nil {
			if errors.Is(translateError(err), fs.ErrorObjectNotFound) {
				return nil, fs.ErrorObjectNotFound
			}
			lastErr = err
			if !isRetriableGRPCError(err) || ctx.Err() != nil {
				return nil, translateError(err)
			}
		} else {
			data, derr := readVolumeURLs(ctx, resp.GetGetUrls())
			if derr == nil {
				if len(data) == 0 {
					return &metadataIndex{Version: 1, Files: map[string]metadataEntry{}}, nil
				}
				var meta metadataIndex
				if uerr := json.Unmarshal(data, &meta); uerr != nil {
					// Successfully downloaded but unparseable: real corruption, not
					// transient. Return the error so we don't clobber it.
					return nil, fmt.Errorf("parse sidecar metadata: %w", uerr)
				}
				if meta.Files == nil {
					meta.Files = map[string]metadataEntry{}
				}
				if meta.Version == 0 {
					meta.Version = 1
				}
				return &meta, nil
			}
			lastErr = derr
			if ctx.Err() != nil {
				return nil, derr
			}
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

func readVolumeURLs(ctx context.Context, urls []string) ([]byte, error) {
	var data bytes.Buffer
	for _, getURL := range urls {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, getURL, nil)
		if err != nil {
			return nil, err
		}
		httpResp, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, err
		}
		if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
			_ = httpResp.Body.Close()
			return nil, fmt.Errorf("read block: %s", httpResp.Status)
		}
		_, err = io.Copy(&data, httpResp.Body)
		closeErr := httpResp.Body.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
	}
	return data.Bytes(), nil
}

func (f *Fs) setMetadataEntry(ctx context.Context, remote string, entry metadataEntry) {
	if !f.opt.SidecarMetadata {
		return
	}
	if f.isMetadataRemote(remote) {
		return
	}
	f.mu.Lock()
	if !f.metaLoaded {
		f.loadMetadataLocked(ctx)
	}
	if f.meta == nil {
		f.meta = &metadataIndex{Version: 1, Files: map[string]metadataEntry{}}
	}
	if f.meta.Files == nil {
		f.meta.Files = map[string]metadataEntry{}
	}
	f.meta.Files[f.volumePath(remote)] = entry
	f.markMetadataDirtyLocked()
	f.mu.Unlock()
}

func (f *Fs) removeMetadataEntry(ctx context.Context, remote string) {
	if !f.opt.SidecarMetadata {
		return
	}
	f.mu.Lock()
	if !f.metaLoaded {
		f.loadMetadataLocked(ctx)
	}
	if f.meta != nil && f.meta.Files != nil {
		delete(f.meta.Files, f.volumePath(remote))
	}
	f.markMetadataDirtyLocked()
	f.mu.Unlock()
}

func (f *Fs) removeMetadataPrefix(ctx context.Context, dir string) {
	if !f.opt.SidecarMetadata {
		return
	}
	dir = f.volumePath(dir)
	f.mu.Lock()
	if !f.metaLoaded {
		f.loadMetadataLocked(ctx)
	}
	if f.meta != nil && f.meta.Files != nil {
		for remote := range f.meta.Files {
			if dir == "" || remote == dir || strings.HasPrefix(remote, dir+"/") {
				delete(f.meta.Files, remote)
			}
		}
	}
	f.markMetadataDirtyLocked()
	f.mu.Unlock()
}

func (f *Fs) pruneMissingMetadata(ctx context.Context) (metadataPruneResult, error) {
	var result metadataPruneResult
	if err := f.ensureVolume(ctx, false); err != nil {
		return result, err
	}

	existing, scanned, err := f.listExistingVolumeFiles(ctx)
	if err != nil {
		return result, err
	}
	result.ScannedFiles = scanned

	rootDir := clean(f.rootDir)
	f.mu.Lock()
	if !f.metaLoaded {
		f.loadMetadataLocked(ctx)
	}
	if f.meta == nil {
		f.meta = &metadataIndex{Version: 1, Files: map[string]metadataEntry{}}
	}
	if f.meta.Files == nil {
		f.meta.Files = map[string]metadataEntry{}
	}
	result.MetadataEntries = len(f.meta.Files)
	for volumePath := range f.meta.Files {
		cleanVolumePath := clean(volumePath)
		if !metadataPathInScope(rootDir, cleanVolumePath) {
			continue
		}
		if existing[cleanVolumePath] {
			continue
		}
		delete(f.meta.Files, volumePath)
		result.RemovedEntries = append(result.RemovedEntries, cleanVolumePath)
	}
	result.Removed = len(result.RemovedEntries)
	result.Remaining = len(f.meta.Files)
	sort.Strings(result.RemovedEntries)
	if result.Removed != 0 {
		f.markMetadataDirtyLocked()
	}
	f.mu.Unlock()

	if result.Removed == 0 {
		return result, nil
	}
	return result, f.flushMetadata(ctx)
}

func (f *Fs) listExistingVolumeFiles(ctx context.Context) (map[string]bool, int, error) {
	entries, err := f.listFiles(ctx, f.volumeID, clean(f.rootDir), true)
	if err != nil {
		if f.rootDir != "" && errors.Is(err, fs.ErrorObjectNotFound) {
			return map[string]bool{}, 0, nil
		}
		return nil, 0, err
	}

	existing := map[string]bool{}
	for _, item := range entries {
		volumePath := clean(item.GetPath())
		if item.GetType() != pb.FileEntry_FILE || volumePath == "" || volumePath == metadataPath {
			continue
		}
		existing[volumePath] = true
	}
	return existing, len(existing), nil
}

func metadataPathInScope(rootDir, volumePath string) bool {
	if rootDir == "" {
		return true
	}
	return volumePath == rootDir || strings.HasPrefix(volumePath, rootDir+"/")
}

func (f *Fs) markMetadataDirtyLocked() {
	if !f.opt.SidecarMetadata || f.volumeID == "" || !f.metaReadOK {
		return
	}
	wasDirty := f.metaDirty
	f.metaDirty = true
	if !wasDirty {
		f.metaDirtySince = time.Now()
	}
	// If uploads have kept resetting the debounce timer past the cap, flush now
	// so a long sync persists incrementally instead of only at Shutdown.
	if time.Since(f.metaDirtySince) >= metadataMaxFlushWait {
		f.metaDirtySince = time.Now()
		if f.metaTimer != nil {
			f.metaTimer.Stop()
			f.metaTimer = nil
		}
		go f.flushMetadataAsync()
		return
	}
	if f.metaTimer == nil {
		f.metaTimer = time.AfterFunc(metadataWriteDelay, f.flushMetadataAsync)
		return
	}
	f.metaTimer.Reset(metadataWriteDelay)
}

func (f *Fs) flushMetadataAsync() {
	if err := f.flushMetadata(context.Background()); err != nil {
		fs.Errorf(f, "Failed to write metadata sidecar: %v", err)
	}
}

func (f *Fs) flushMetadata(ctx context.Context) error {
	f.mu.Lock()
	if !f.metaDirty {
		if f.metaTimer != nil {
			f.metaTimer.Stop()
			f.metaTimer = nil
		}
		f.mu.Unlock()
		f.metaWriteMu.Lock()
		f.metaWriteMu.Unlock()
		return nil
	}
	f.metaDirty = false
	if f.metaTimer != nil {
		f.metaTimer.Stop()
		f.metaTimer = nil
	}
	f.mu.Unlock()

	if err := f.writeMetadata(ctx); err != nil {
		f.mu.Lock()
		if !f.metaDirty {
			f.metaDirty = true
		}
		f.mu.Unlock()
		return err
	}
	return nil
}

func (f *Fs) writeMetadata(ctx context.Context) error {
	if !f.opt.SidecarMetadata || f.volumeID == "" {
		return nil
	}
	f.metaWriteMu.Lock()
	defer f.metaWriteMu.Unlock()

	f.mu.Lock()
	readOK := f.metaReadOK
	meta := cloneMetadataIndex(f.meta)
	f.mu.Unlock()
	if !readOK {
		return nil // never overwrite a sidecar we could not read
	}

	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return f.putVolumeBytes(ctx, metadataPath, data)
}

func (f *Fs) putVolumeBytes(ctx context.Context, volumePath string, data []byte) error {
	blockReqs := make([]*pb.VolumePutFiles2Request_Block, 0, (len(data)+blockSize-1)/blockSize)
	blocks := make([][]byte, 0, cap(blockReqs))
	for start := 0; start < len(data); start += blockSize {
		end := start + blockSize
		if end > len(data) {
			end = len(data)
		}
		block := data[start:end]
		sum := sha256.Sum256(block)
		blocks = append(blocks, block)
		blockReqs = append(blockReqs, pb.VolumePutFiles2Request_Block_builder{ContentsSha256: sum[:]}.Build())
	}
	mode := uint32(0o666)
	file := pb.VolumePutFiles2Request_File_builder{
		Path:   clean(volumePath),
		Size:   uint64(len(data)),
		Blocks: blockReqs,
		Mode:   &mode,
	}.Build()
	// This loop completes Modal's missing-block handshake; volumePutFiles has its own retry loop for transient gRPC failures.
	for attempt := 0; attempt < 3; attempt++ {
		resp, err := f.volumePutFiles(ctx, []*pb.VolumePutFiles2Request_File{file})
		if err != nil {
			return err
		}
		if len(resp.GetMissingBlocks()) == 0 {
			return nil
		}
		for _, missingBlock := range resp.GetMissingBlocks() {
			blockIndex := int(missingBlock.GetBlockIndex())
			if missingBlock.GetFileIndex() != 0 || blockIndex < 0 || blockIndex >= len(blocks) {
				return fmt.Errorf("modal requested invalid metadata block file=%d block=%d", missingBlock.GetFileIndex(), missingBlock.GetBlockIndex())
			}
			putResponse, err := putBlock(ctx, missingBlock.GetPutUrl(), blocks[blockIndex])
			if err != nil {
				return err
			}
			blockReqs[blockIndex].SetPutResponse(putResponse)
		}
	}
	return fmt.Errorf("modal metadata upload did not converge after block uploads")
}

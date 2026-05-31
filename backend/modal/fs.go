// Package modal provides an rclone backend for Modal Volumes.
package modal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"sync"
	"time"

	pb "github.com/modal-labs/modal-client/go/proto/modal_proto"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/config/configstruct"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/walk"
)

const (
	blockSize          = 8 * 1024 * 1024
	maxMessageSize     = 100 * 1024 * 1024
	windowSize         = 64 * 1024 * 1024
	defaultEndpoint    = "https://api.modal.com:443"
	metadataPath       = ".rclone-modal-metadata.json"
	metadataWriteDelay = 2 * time.Second
	// metadataMaxFlushWait caps how long dirty metadata may sit unwritten while
	// uploads keep resetting the debounce timer, so a crash during a long sync
	// doesn't lose the whole accumulated index.
	metadataMaxFlushWait = 30 * time.Second
)

func init() {
	fs.Register(&fs.RegInfo{
		Name:        "modal",
		Description: "Modal Volume storage",
		NewFs:       NewFs,
		CommandHelp: commandHelp,
		Options: []fs.Option{{
			Name: "environment",
			Help: "Modal environment name. Leave blank to use MODAL_ENVIRONMENT or the active ~/.modal.toml profile.",
		}, {
			Name: "profile",
			Help: "Modal profile name from ~/.modal.toml. Leave blank to use MODAL_PROFILE or the active profile.",
		}, {
			Name:    "sidecar_metadata",
			Default: true,
			Help:    "Store rclone metadata in a sidecar file to preserve source modification times for files written through this backend.",
		}, {
			Name:    "create_volumes",
			Default: false,
			Help:    "Create missing Modal Volumes on write or mkdir. Disabled by default to avoid creating Volumes from typos.",
		}},
	})
}

// Options defines the configuration for this backend.
type Options struct {
	Environment     string `config:"environment"`
	Profile         string `config:"profile"`
	SidecarMetadata bool   `config:"sidecar_metadata"`
	CreateVolumes   bool   `config:"create_volumes"`
}

// Fs represents a Modal Volume remote.
type Fs struct {
	name           string
	root           string
	opt            Options
	client         *client
	volumeName     string
	rootDir        string
	volumeID       string
	volumeMu       sync.Mutex
	features       *fs.Features
	mu             sync.Mutex
	metaWriteMu    sync.Mutex
	metaTimer      *time.Timer
	metaDirty      bool
	metaDirtySince time.Time
	meta           *metadataIndex
	metaLoaded     bool
	metaReadOK     bool
}

func (f *Fs) Name() string { return f.name }

// Root of the remote.
func (f *Fs) Root() string { return f.root }

// String converts this Fs to a string.
func (f *Fs) String() string {
	if f.volumeName == "" {
		return "Modal Volumes"
	}
	return fmt.Sprintf("Modal Volume %q root %q", f.volumeName, f.rootDir)
}

// Features returns optional features.
func (f *Fs) Features() *fs.Features { return f.features }

// Precision of the remote.
func (f *Fs) Precision() time.Duration { return time.Second }

// Hashes returns the supported hash set.
func (f *Fs) Hashes() hash.Set { return hash.NewHashSet() }

// NewFs constructs an Fs from a path like volume-name/dir.
func NewFs(ctx context.Context, name, root string, m configmap.Mapper) (fs.Fs, error) {
	opt := new(Options)
	if err := configstruct.Set(m, opt); err != nil {
		return nil, err
	}
	c, err := newClient(ctx, opt.Environment, opt.Profile)
	if err != nil {
		return nil, err
	}
	f := &Fs{name: name, root: clean(root), opt: *opt, client: c}
	f.volumeName, f.rootDir = split(f.root)
	if f.volumeName != "" {
		if err := f.ensureVolume(ctx, false); err != nil && !errors.Is(err, fs.ErrorDirNotFound) {
			return nil, err
		}
	}
	f.features = (&fs.Features{
		BucketBased:       true,
		BucketBasedRootOK: true,
	}).Fill(ctx, f)
	if f.volumeName != "" && f.rootDir != "" && f.volumeID != "" {
		if obj, err := f.statRaw(ctx, ""); err == nil && obj != nil {
			newRoot := path.Dir(f.root)
			if newRoot == "." {
				newRoot = ""
			}
			f.root = newRoot
			f.volumeName, f.rootDir = split(f.root)
			return f, fs.ErrorIsFile
		}
	}
	return f, nil
}

// Shutdown closes the Modal client connection before the Fs is discarded.
func (f *Fs) Shutdown(ctx context.Context) error {
	flushErr := f.flushMetadata(ctx)
	if f.client != nil && f.client.conn != nil {
		if err := f.client.conn.Close(); err != nil && flushErr == nil {
			return err
		}
	}
	return flushErr
}

func split(s string) (head, tail string) {
	s = clean(s)
	if s == "" {
		return "", ""
	}
	head, tail, _ = strings.Cut(s, "/")
	return head, tail
}

func clean(s string) string {
	s = strings.Trim(s, "/")
	if s == "" || s == "." {
		return ""
	}
	return path.Clean(s)
}

func join(base, leaf string) string {
	return clean(path.Join(base, leaf))
}

func (f *Fs) volumePath(remote string) string {
	return join(f.rootDir, remote)
}

func (f *Fs) ensureVolume(ctx context.Context, create bool) error {
	if f.volumeName == "" {
		return fs.ErrorListBucketRequired
	}
	if f.volumeID != "" {
		return nil
	}
	f.volumeMu.Lock()
	defer f.volumeMu.Unlock()
	if f.volumeID != "" {
		return nil
	}
	var (
		volumeID string
		err      error
	)
	if create && f.opt.CreateVolumes {
		volumeID, err = f.client.volumeID(ctx, f.volumeName, true)
	} else {
		volumeID, err = f.client.lookupVolumeID(ctx, f.volumeName, f.opt.Environment)
	}
	if err != nil {
		return err
	}
	f.volumeID = volumeID
	return nil
}

func (f *Fs) remoteFromVolumePathFor(volumeName, volumePath string, addVolume bool) string {
	remote := clean(volumePath)
	if f.rootDir != "" {
		remote = strings.TrimPrefix(remote, f.rootDir+"/")
		if remote == f.rootDir {
			remote = ""
		}
	}
	if addVolume {
		remote = join(volumeName, remote)
	}
	return remote
}

func (f *Fs) isMetadataRemote(remote string) bool {
	return f.opt.SidecarMetadata && clean(remote) == metadataPath
}

func (f *Fs) isListedMetadataRemote(remote string, addVolume bool) bool {
	if f.isMetadataRemote(remote) {
		return true
	}
	if !addVolume || !f.opt.SidecarMetadata {
		return false
	}
	_, volumeRemote := split(remote)
	return clean(volumeRemote) == metadataPath
}

// listFiles streams VolumeListFiles2, buffering all entries and restarting the
// whole listing on transient gRPC errors. Modal occasionally drops large
// recursive list streams mid-flight with codes.Internal; entries are returned
// only after a complete successful listing, so retries never double-report.
func (f *Fs) listFiles(ctx context.Context, volumeID, dir string, recurse bool) ([]*pb.FileEntry, error) {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		stream, err := f.client.stub.VolumeListFiles2(ctx, pb.VolumeListFiles2Request_builder{
			VolumeId:  volumeID,
			Path:      dir,
			Recursive: recurse,
		}.Build())
		if err == nil {
			var entries []*pb.FileEntry
			for {
				resp, recvErr := stream.Recv()
				if errors.Is(recvErr, io.EOF) {
					return entries, nil
				}
				if recvErr != nil {
					err = recvErr
					break
				}
				entries = append(entries, resp.GetEntries()...)
			}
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

func (f *Fs) statRaw(ctx context.Context, remote string) (*Object, error) {
	want := f.volumePath(remote)
	// Modal's VolumeListFiles2 returns just the single file's description when
	// Path points at a file, so we query the exact path rather than listing the
	// whole parent directory and filtering (which is O(N) per stat).
	entries, err := f.listFiles(ctx, f.volumeID, want, false)
	if err != nil {
		return nil, err
	}
	for _, item := range entries {
		if clean(item.GetPath()) == want && item.GetType() == pb.FileEntry_FILE {
			mtime := time.Unix(int64(item.GetMtime()), 0)
			return &Object{fs: f, remote: remote, size: int64(item.GetSize()), modTime: mtime, physicalTime: mtime}, nil
		}
	}
	return nil, fs.ErrorObjectNotFound
}

func (f *Fs) listVolumes(ctx context.Context) (fs.DirEntries, error) {
	volumes, err := f.client.listVolumes(ctx, f.opt.Environment)
	if err != nil {
		return nil, err
	}
	entries := make(fs.DirEntries, 0, len(volumes))
	for _, item := range volumes {
		entries = append(entries, fs.NewDir(item.GetLabel(), time.Unix(int64(item.GetCreatedAt()), 0)))
	}
	return entries, nil
}

func (f *Fs) listVolume(ctx context.Context, volumeName, volumeID, dir string, recurse bool, addVolume bool, fn func(fs.DirEntry) error) error {
	metaFs := f
	if addVolume && f.opt.SidecarMetadata {
		metaFs = &Fs{name: f.name, root: volumeName, opt: f.opt, client: f.client, volumeName: volumeName, volumeID: volumeID}
	}
	entries, err := f.listFiles(ctx, volumeID, clean(dir), recurse)
	if err != nil {
		return err
	}
	for _, item := range entries {
		remote := f.remoteFromVolumePathFor(volumeName, item.GetPath(), addVolume)
		if remote == "" || f.isListedMetadataRemote(remote, addVolume) {
			continue
		}
		mtime := time.Unix(int64(item.GetMtime()), 0)
		switch item.GetType() {
		case pb.FileEntry_DIRECTORY:
			if err := fn(fs.NewDir(remote, mtime)); err != nil {
				return err
			}
		case pb.FileEntry_FILE:
			obj := metaFs.applyMetadataForVolumePath(ctx, &Object{fs: f, remote: remote, size: int64(item.GetSize()), modTime: mtime, physicalTime: mtime}, item.GetPath())
			if err := fn(obj); err != nil {
				return err
			}
		}
	}
	return nil
}

// List the objects and directories in dir into entries.
func (f *Fs) List(ctx context.Context, dir string) (fs.DirEntries, error) {
	dir = clean(dir)
	if f.volumeName == "" {
		if dir != "" {
			return nil, fs.ErrorListBucketRequired
		}
		return f.listVolumes(ctx)
	}
	if err := f.ensureVolume(ctx, false); err != nil {
		if errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorDirNotFound) {
			return nil, fs.ErrorDirNotFound
		}
		return nil, err
	}
	var entries fs.DirEntries
	err := f.listVolume(ctx, f.volumeName, f.volumeID, f.volumePath(dir), false, false, func(entry fs.DirEntry) error {
		entries = append(entries, entry)
		return nil
	})
	if errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorDirNotFound) {
		return nil, fs.ErrorDirNotFound
	}
	return entries, err
}

// ListR lists recursively.
func (f *Fs) ListR(ctx context.Context, dir string, callback fs.ListRCallback) error {
	list := walk.NewListRHelper(callback)
	add := func(entry fs.DirEntry) error { return list.Add(entry) }
	if f.volumeName == "" {
		volumes, err := f.client.listVolumes(ctx, f.opt.Environment)
		if err != nil {
			return err
		}
		for _, item := range volumes {
			entry := fs.NewDir(item.GetLabel(), time.Unix(int64(item.GetCreatedAt()), 0))
			if err := list.Add(entry); err != nil {
				return err
			}
			volumeName := item.GetLabel()
			err = f.listVolume(ctx, volumeName, item.GetVolumeId(), "", true, true, add)
			if err != nil {
				return err
			}
		}
	} else if err := f.ensureVolume(ctx, false); err != nil {
		if errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorDirNotFound) {
			return fs.ErrorDirNotFound
		}
		return err
	} else if err := f.listVolume(ctx, f.volumeName, f.volumeID, f.volumePath(dir), true, false, add); err != nil {
		if errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorDirNotFound) {
			return fs.ErrorDirNotFound
		}
		return err
	}
	return list.Flush()
}

// NewObject finds the Object at remote.
func (f *Fs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	if f.volumeName == "" {
		return nil, fs.ErrorObjectNotFound
	}
	if err := f.ensureVolume(ctx, false); err != nil {
		if errors.Is(err, fs.ErrorDirNotFound) {
			return nil, fs.ErrorObjectNotFound
		}
		return nil, err
	}
	obj, err := f.statRaw(ctx, remote)
	if err != nil {
		return nil, err
	}
	return f.applyMetadata(ctx, obj), nil
}

// Put uploads an object.
func (f *Fs) Put(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	if err := f.ensureVolume(ctx, true); err != nil {
		return nil, err
	}
	o := &Object{fs: f, remote: src.Remote()}
	return o, o.Update(ctx, in, src, options...)
}

// PutStream uploads an object of indeterminate size.
func (f *Fs) PutStream(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) (fs.Object, error) {
	return f.Put(ctx, in, src, options...)
}

// Mkdir verifies the target volume, or creates it when create_volumes is enabled.
// Modal creates parent directories implicitly during upload.
func (f *Fs) Mkdir(ctx context.Context, dir string) error {
	if f.volumeName == "" && clean(dir) != "" {
		volumeName, _ := split(dir)
		var err error
		if f.opt.CreateVolumes {
			_, err = f.client.volumeID(ctx, volumeName, true)
		} else {
			_, err = f.client.lookupVolumeID(ctx, volumeName, f.opt.Environment)
		}
		return err
	}
	if f.volumeName != "" {
		return f.ensureVolume(ctx, true)
	}
	return nil
}

// Rmdir removes an empty directory inside a volume.
func (f *Fs) Rmdir(ctx context.Context, dir string) error {
	if f.volumeName == "" {
		return nil
	}
	if err := f.ensureVolume(ctx, false); err != nil {
		return err
	}
	remoteDir := clean(dir)
	volumeDir := f.volumePath(remoteDir)
	if volumeDir == "" {
		return nil
	}
	_, err := f.client.stub.VolumeRemoveFile2(ctx, pb.VolumeRemoveFile2Request_builder{
		VolumeId:  f.volumeID,
		Path:      volumeDir,
		Recursive: false,
	}.Build())
	if err != nil {
		return translateError(err)
	}
	f.removeMetadataEntry(ctx, remoteDir)
	return nil
}

// Purge removes a directory tree inside a volume.
func (f *Fs) Purge(ctx context.Context, dir string) error {
	if f.volumeName == "" {
		return fs.ErrorListBucketRequired
	}
	if err := f.ensureVolume(ctx, false); err != nil {
		return err
	}
	remoteDir := clean(dir)
	volumeDir := f.volumePath(remoteDir)
	if volumeDir == "" {
		if err := f.purgeVolumeRoot(ctx); err != nil {
			return err
		}
		f.removeMetadataPrefix(ctx, remoteDir)
		return nil
	}
	_, err := f.client.stub.VolumeRemoveFile2(ctx, pb.VolumeRemoveFile2Request_builder{
		VolumeId:  f.volumeID,
		Path:      volumeDir,
		Recursive: true,
	}.Build())
	if err != nil {
		return translateError(err)
	}
	f.removeMetadataPrefix(ctx, remoteDir)
	return nil
}

func (f *Fs) purgeVolumeRoot(ctx context.Context) error {
	var paths []string
	err := f.listVolume(ctx, f.volumeName, f.volumeID, "", false, false, func(entry fs.DirEntry) error {
		if remote := clean(entry.Remote()); remote != "" {
			paths = append(paths, remote)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, volumePath := range paths {
		_, err := f.client.stub.VolumeRemoveFile2(ctx, pb.VolumeRemoveFile2Request_builder{
			VolumeId:  f.volumeID,
			Path:      volumePath,
			Recursive: true,
		}.Build())
		if err != nil {
			return translateError(err)
		}
	}
	return nil
}

var (
	_ fs.Fs          = &Fs{}
	_ fs.PutStreamer = &Fs{}
	_ fs.ListRer     = &Fs{}
	_ fs.Commander   = &Fs{}
)

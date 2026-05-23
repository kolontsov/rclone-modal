package modal

import (
	"context"
	"fmt"

	"github.com/rclone/rclone/fs"
)

var commandHelp = []fs.CommandHelp{{
	Name:  "prune-metadata",
	Short: "Remove sidecar metadata entries for files that no longer exist.",
	Long: `Scans the selected Modal Volume path and removes sidecar metadata entries
whose files no longer exist.

Usage Examples:

    rclone backend prune-metadata :modal:my-volume
    rclone backend prune-metadata :modal:my-volume/path
    rclone rc backend/command command=prune-metadata fs=:modal:my-volume

When the remote points at a subdirectory, only sidecar entries under that
subdirectory are pruned. Other entries in the same Volume are preserved.
`,
}}

// Command the backend to run a named command.
func (f *Fs) Command(ctx context.Context, name string, arg []string, opt map[string]string) (interface{}, error) {
	switch name {
	case "prune-metadata":
		if len(arg) != 0 {
			return nil, fmt.Errorf("prune-metadata takes no arguments")
		}
		if len(opt) != 0 {
			return nil, fmt.Errorf("prune-metadata takes no options")
		}
		if !f.opt.SidecarMetadata {
			return nil, fmt.Errorf("sidecar metadata is disabled")
		}
		if f.volumeName == "" {
			return nil, fs.ErrorListBucketRequired
		}
		return f.pruneMissingMetadata(ctx)
	default:
		return nil, fs.ErrorCommandNotFound
	}
}

package rpc

import (
	"bufio"
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/AgentsHarness/capri-host/internal/protocol"
)

// A fork refers to an immutable prefix of a specific rollout. The parent's
// current database view may already include later turns or a rollback.
type historyBase struct {
	ThreadID  string `json:"thread_id"`
	RolloutID string `json:"rollout_id"`
	End       int64  `json:"end_byte_offset"`
}

type rolloutHeader struct {
	Type    string
	Payload struct {
		ID, Cwd string
		Base    *historyBase `json:"history_base"`
	}
}

func codexHeader(thread object) (rolloutHeader, error) {
	var header rolloutHeader
	file, closeFile, err := codexRollout(thread)
	if err != nil {
		return header, err
	}
	defer closeFile()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(nil, 64<<20)
	if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &header) != nil || header.Type != "session_meta" || header.Payload.ID != thread["id"] {
		return header, protocol.ErrConflict
	}
	return header, nil
}

func (base *historyBase) prefix(ctx context.Context, home, owner string, depth int) ([]object, error) {
	if base == nil || base.End == 0 {
		return nil, nil
	}
	if depth >= 64 || base.ThreadID == "" || base.End < 0 {
		return nil, protocol.ErrConflict
	}
	root, err := os.OpenRoot(home)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	suffix := "-" + base.ThreadID
	if base.RolloutID != "" && base.RolloutID != base.ThreadID {
		suffix += "_" + base.RolloutID
	}
	// After repeated rewinds Codex can put the previous rollout ID in
	// thread_id. Only try that spelling within the current logical thread,
	// and prefer an exact parent (including an archived one) for forks.
	var rewindSuffix, rewindPath, path string
	if base.RolloutID == "" && base.ThreadID != owner {
		rewindSuffix = "-" + owner + "_" + base.ThreadID + ".jsonl"
	}
	for _, folder := range []string{"sessions", "archived_sessions"} {
		err := fs.WalkDir(root.FS(), folder, func(name string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !entry.Type().IsRegular() || !strings.HasPrefix(entry.Name(), "rollout-") {
				return nil
			}
			file := strings.TrimSuffix(entry.Name(), ".zst")
			if strings.HasSuffix(file, suffix+".jsonl") {
				path = filepath.Join(home, filepath.FromSlash(strings.TrimSuffix(name, ".zst")))
				return fs.SkipAll
			}
			if rewindSuffix != "" && rewindPath == "" && strings.HasSuffix(file, rewindSuffix) {
				rewindPath = filepath.Join(home, filepath.FromSlash(strings.TrimSuffix(name, ".zst")))
			}
			return nil
		})
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		if path != "" {
			break
		}
	}
	id, rollout := base.ThreadID, base.RolloutID
	if path == "" && rewindPath != "" {
		path, id, rollout = rewindPath, owner, base.ThreadID
	}
	thread := object{"archiveHome": home, "path": path, "id": id, "historyBase": true, "rolloutID": rollout, "endOffset": base.End}
	header, err := codexHeader(thread)
	if err != nil {
		return nil, err
	}
	thread["cwd"] = header.Payload.Cwd
	inherited, err := header.Payload.Base.prefix(ctx, home, id, depth+1)
	if err != nil {
		return nil, err
	}
	return codexRolloutTurns(ctx, thread, inherited)
}

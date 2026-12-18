package rpc

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestCodexReplayRepeatedRewind(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, "sessions", "2026", "01", "01")
	path := func(id string) string { return filepath.Join(dir, "rollout-2026-01-01T00-00-00-"+id+".jsonl") }
	header := func(base string) string {
		return fmt.Sprintf(`{"type":"session_meta","payload":{"id":"main","cwd":%q,"source":"cli"%s}}`+"\n", home, base)
	}
	turn := func(msg string) string {
		return fmt.Sprintf(`{"type":"event_msg","payload":{"type":"task_started","turn_id":%q}}
{"type":"event_msg","payload":{"type":"user_message","message":%q}}
{"type":"event_msg","payload":{"type":"task_complete"}}
`, msg, msg)
	}
	original := header("") + turn("original message")
	archiveFile(t, path("main"), []byte(original+turn("discarded original")))
	previous := header(fmt.Sprintf(`,"history_base":{"thread_id":"main","end_byte_offset":%d}`, len(original))) + turn("previous message")
	archiveFile(t, filepath.Join(home, "archived_sessions", filepath.Base(path("main_first"))+".zst"), compressedFixture(t, previous+turn("discarded previous")))
	d := &Driver{Kind: "codex", Env: []string{"CODEX_HOME=" + home, "CODEX_SQLITE_HOME=" + home}}
	for _, ref := range []string{`"thread_id":"first"`, `"thread_id":"main","rollout_id":"first"`} {
		current := header(fmt.Sprintf(`,"history_base":{%s,"end_byte_offset":%d}`, ref, len(previous))) + turn("latest message")
		archiveFile(t, path("main_second"), []byte(current))
		raw := readFixture(t, d, "latest message")
		last := -1
		for _, msg := range []string{"original message", "previous message", "latest message"} {
			if strings.Count(raw, `"text":"`+msg+`"`) != 1 || strings.Index(raw, msg) <= last || strings.Contains(raw, "discarded") {
				t.Fatalf("unexpected history for %s: %s", ref, raw)
			}
			last = strings.Index(raw, msg)
		}
	}
}

func TestCodexHistoryBasePrefersExactParent(t *testing.T) {
	home := t.TempDir()
	write := func(folder, file, id string) int64 {
		data := fmt.Sprintf(`{"type":"session_meta","payload":{"id":%q,"cwd":%q}}
{"type":"event_msg","payload":{"type":"task_started","turn_id":%q}}
`, id, home, id)
		archiveFile(t, filepath.Join(home, folder, "rollout-2026-01-01T00-00-00-"+file+".jsonl"), []byte(data))
		return int64(len(data))
	}
	base := historyBase{ThreadID: "older", End: write("sessions", "other_older", "other")}
	if _, err := base.prefix(t.Context(), home, "child", 0); err == nil {
		t.Fatal("accepted a different thread's rollout")
	}
	write("sessions", "child_older", "child")
	base.End = write("archived_sessions", "older", "older")
	turns, err := base.prefix(t.Context(), home, "child", 0)
	if err != nil || len(turns) != 1 || turns[0]["id"] != "older" {
		t.Fatal("expected archived parent", turns, err)
	}
	base.RolloutID = "missing"
	if _, err := base.prefix(t.Context(), home, "child", 0); err == nil {
		t.Fatal("ignored explicit rollout ID")
	}
}

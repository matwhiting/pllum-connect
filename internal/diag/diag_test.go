package diag

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Every ID, chat and text here is invented.

// at is an invented local moment on day d of March 2026.
func at(d, hour int) time.Time { return time.Date(2026, time.March, d, hour, 0, 0, 0, time.Local) }

func readLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func TestAFileIsPrivateAndStaysSmall(t *testing.T) {
	dir := t.TempDir()
	f := For(dir, "whatsapp")
	if For(dir, "whatsapp") != f {
		t.Fatalf("two writers of one path got two Files")
	}
	f.Line(at(1, 9), "a line")
	info, err := os.Stat(filepath.Join(dir, "whatsapp", FileName))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("the file is %v, want 0600", info.Mode().Perm())
	}
	if d, _ := os.Stat(filepath.Join(dir, "whatsapp")); d.Mode().Perm() != 0o700 {
		t.Errorf("the folder is %v, want 0700", d.Mode().Perm())
	}
	if got := readLines(t, f.Path()); len(got) != 1 || got[0] != at(1, 9).UTC().Format(time.RFC3339)+" a line" {
		t.Fatalf("the file reads %q", got)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 250; j++ {
				For(dir, "whatsapp").Line(at(1, 9), "an invented line long enough to fill the file before long")
			}
		}()
	}
	wg.Wait()
	info, err = os.Stat(f.Path())
	if err != nil || info.Size() > Limit {
		t.Fatalf("the file is %d bytes, want at most %d", info.Size(), Limit)
	}
	for _, l := range readLines(t, f.Path()) {
		if !strings.HasSuffix(l, " an invented line long enough to fill the file before long") {
			t.Fatalf("a line was torn: %q", l)
		}
	}
}

// A file past its limit keeps its newest half, whole lines only, so a
// write that keeps failing can't wipe the other lines in the file at once.
func TestAFullFileKeepsItsNewestHalf(t *testing.T) {
	dir := t.TempDir()
	f := For(dir, "instagram")
	f.Line(at(1, 9), "beeper copies merged on 2026-02-28: 0, matched news: 0")
	n := 0
	for {
		n++
		f.Line(at(1, 9), fmt.Sprintf("instagram send failed at route as refused: invented cause %05d", n))
		if info, err := os.Stat(f.Path()); err != nil || info.Size() > Limit-1024 {
			break
		}
	}
	before := readLines(t, f.Path())
	f.Line(at(1, 10), "history queue on 2026-02-28: pages 0")
	got := readLines(t, f.Path())
	info, err := os.Stat(f.Path())
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() > Limit/2+1024 || info.Size() < Limit/2-1024 {
		t.Fatalf("the file is %d bytes after its trim, want about %d", info.Size(), Limit/2)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("the trimmed file is %v, want 0600", info.Mode().Perm())
	}
	if got[len(got)-1] != at(1, 10).UTC().Format(time.RFC3339)+" history queue on 2026-02-28: pages 0" {
		t.Fatalf("the newest line is %q", got[len(got)-1])
	}
	// the lines kept are the newest of the ones before, whole and in order
	kept := got[:len(got)-1]
	if len(kept) < len(before)/3 || len(kept) > len(before)*2/3 {
		t.Fatalf("kept %d of %d lines, want about half", len(kept), len(before))
	}
	if strings.Join(kept, "\n") != strings.Join(before[len(before)-len(kept):], "\n") {
		t.Fatalf("the kept lines are not the newest, whole: first kept %q", kept[0])
	}
}

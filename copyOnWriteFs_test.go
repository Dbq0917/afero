package afero

import (
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
)

func TestCopyOnWrite(t *testing.T) {
	osFs := NewOsFs()
	writeDir, err := TempDir(osFs, "", "copy-on-write-test")
	if err != nil {
		t.Fatal("error creating tempDir", err)
	}
	defer osFs.RemoveAll(writeDir)

	compositeFs := NewCopyOnWriteFs(NewReadOnlyFs(NewOsFs()), osFs)

	dir := filepath.Join(writeDir, "some/path")

	err = compositeFs.MkdirAll(dir, 0o744)
	if err != nil {
		t.Fatal(err)
	}
	_, err = compositeFs.Create(filepath.Join(dir, "newfile"))
	if err != nil {
		t.Fatal(err)
	}

	// https://github.com/spf13/afero/issues/189
	// We want the composite file system to behave like the OS file system
	// on Mkdir and MkdirAll
	for _, fs := range []Fs{osFs, compositeFs} {
		err = fs.Mkdir(dir, 0o744)
		if err == nil || !os.IsExist(err) {
			t.Errorf("Mkdir: Got %q for %T", err, fs)
		}

		// MkdirAll does not return an error when the directory already exists
		err = fs.MkdirAll(dir, 0o744)
		if err != nil {
			t.Errorf("MkdirAll:  Got %q for %T", err, fs)
		}

	}
}

func TestCopyOnWriteFileInMemMapBase(t *testing.T) {
	base := &MemMapFs{}
	layer := &MemMapFs{}

	if err := WriteFile(base, "base.txt", []byte("base"), 0o755); err != nil {
		t.Fatalf("Failed to write file: %s", err)
	}

	ufs := NewCopyOnWriteFs(base, layer)

	_, err := ufs.Stat("base.txt")
	if err != nil {
		t.Fatal(err)
	}
}

func newWhiteoutTestFs(t *testing.T) (*MemMapFs, *MemMapFs, Fs) {
	t.Helper()
	base := &MemMapFs{}
	layer := &MemMapFs{}

	if err := base.MkdirAll("/home/test", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(base, "/home/test/a.txt", []byte("a-base"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(base, "/home/test/b.txt", []byte("b-base"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(base, "/home/test/c.txt", []byte("c-base"), 0o644); err != nil {
		t.Fatal(err)
	}

	return base, layer, NewCopyOnWriteFs(base, layer)
}

func readAllFromFs(t *testing.T, fs Fs, name string) string {
	t.Helper()
	f, err := fs.Open(name)
	if err != nil {
		t.Fatalf("open %q: %v", name, err)
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("read %q: %v", name, err)
	}
	return string(data)
}

func listNames(t *testing.T, fs Fs, dir string) []string {
	t.Helper()
	f, err := fs.Open(dir)
	if err != nil {
		t.Fatalf("open dir %q: %v", dir, err)
	}
	defer f.Close()
	names, err := f.Readdirnames(-1)
	if err != nil {
		t.Fatalf("readdir %q: %v", dir, err)
	}
	sort.Strings(names)
	return names
}

// Removing a file that only exists in the read only base must hide it via a
// whiteout instead of copying the whole file into the overlay first.
func TestCopyOnWriteRemoveBaseFileWhiteout(t *testing.T) {
	base, layer, ufs := newWhiteoutTestFs(t)

	if err := ufs.Remove("/home/test/a.txt"); err != nil {
		t.Fatalf("remove base-only file: %v", err)
	}

	if _, err := ufs.Stat("/home/test/a.txt"); !os.IsNotExist(err) {
		t.Fatalf("Stat after remove: expected not-exist, got %v", err)
	}
	if _, err := ufs.Open("/home/test/a.txt"); !os.IsNotExist(err) {
		t.Fatalf("Open after remove: expected not-exist, got %v", err)
	}

	// The base layer is untouched and still serves the file on its own.
	if got := readAllFromFs(t, base, "/home/test/a.txt"); got != "a-base" {
		t.Fatalf("base file changed after whiteout: %q", got)
	}

	// Nothing was copied into the overlay just to delete it.
	if _, err := layer.Stat("/home/test/a.txt"); !os.IsNotExist(err) {
		t.Fatalf("overlay should not contain a copy of the removed file, got %v", err)
	}
	if exists, err := Exists(layer, "/home/test"); err != nil || exists {
		t.Fatalf("overlay should not materialize base directories on remove, exists=%v err=%v", exists, err)
	}
}

// A whited-out name must not appear in the merged directory listing, and no
// duplicate entry for the same name may show up.
func TestCopyOnWriteWhiteoutDirectoryListing(t *testing.T) {
	_, _, ufs := newWhiteoutTestFs(t)

	if err := ufs.Remove("/home/test/b.txt"); err != nil {
		t.Fatal(err)
	}

	names := listNames(t, ufs, "/home/test")
	want := []string{"a.txt", "c.txt"}
	if len(names) != len(want) {
		t.Fatalf("listing after remove: got %v, want %v", names, want)
	}
	for i, name := range want {
		if names[i] != name {
			t.Fatalf("listing after remove: got %v, want %v", names, want)
		}
	}

	// Readdir via the io/fs adapter must apply the same filtering.
	entries, err := NewIOFS(ufs).ReadDir("home/test")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(want) {
		t.Fatalf("io/fs ReadDir: got %d entries, want %d", len(entries), len(want))
	}
}

// Creating a file at a whited-out path clears the marker and exposes the new
// overlay content while the base remains unchanged.
func TestCopyOnWriteRecreateClearsWhiteout(t *testing.T) {
	base, _, ufs := newWhiteoutTestFs(t)

	if err := ufs.Remove("/home/test/a.txt"); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(ufs, "/home/test/a.txt", []byte("new-content"), 0o644); err != nil {
		t.Fatalf("recreate removed file: %v", err)
	}

	if _, err := ufs.Stat("/home/test/a.txt"); err != nil {
		t.Fatalf("Stat after recreate: %v", err)
	}
	if got := readAllFromFs(t, ufs, "/home/test/a.txt"); got != "new-content" {
		t.Fatalf("recreated file content: got %q", got)
	}

	names := listNames(t, ufs, "/home/test")
	if len(names) != 3 {
		t.Fatalf("listing after recreate: got %v", names)
	}

	// Recreating only affects the overlay; the base byte content is preserved.
	if got := readAllFromFs(t, base, "/home/test/a.txt"); got != "a-base" {
		t.Fatalf("base file changed after recreate: %q", got)
	}
}

func TestCopyOnWriteRemoveMissingAndRepeated(t *testing.T) {
	_, _, ufs := newWhiteoutTestFs(t)

	if err := ufs.Remove("/home/test/missing.txt"); !os.IsNotExist(err) {
		t.Fatalf("remove missing file: expected not-exist, got %v", err)
	}

	if err := ufs.Remove("/home/test/a.txt"); err != nil {
		t.Fatal(err)
	}
	if err := ufs.Remove("/home/test/a.txt"); !os.IsNotExist(err) {
		t.Fatalf("second remove: expected not-exist, got %v", err)
	}
}

// RemoveAll covers the directory itself and its base-only descendants with
// whiteouts, without materializing them in the overlay.
func TestCopyOnWriteRemoveAllWhiteout(t *testing.T) {
	base, layer, ufs := newWhiteoutTestFs(t)
	if err := WriteFile(base, "/home/test/sub/d.txt", []byte("d-base"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := ufs.RemoveAll("/home/test"); err != nil {
		t.Fatalf("RemoveAll base directory: %v", err)
	}

	for _, name := range []string{"/home/test", "/home/test/a.txt", "/home/test/sub/d.txt"} {
		if _, err := ufs.Stat(name); !os.IsNotExist(err) {
			t.Fatalf("Stat %q after RemoveAll: expected not-exist, got %v", name, err)
		}
	}

	// Base is untouched, overlay never received copies of the removed tree.
	if exists, err := Exists(base, "/home/test/sub/d.txt"); err != nil || !exists {
		t.Fatalf("base must keep removed tree, exists=%v err=%v", exists, err)
	}
	if exists, err := Exists(layer, "/home/test"); err != nil || exists {
		t.Fatalf("overlay must not copy the removed tree, exists=%v err=%v", exists, err)
	}
}

// Renaming a base-only file moves a copy to the overlay and whites out the
// old name without modifying the base.
func TestCopyOnWriteRenameBaseFile(t *testing.T) {
	base, layer, ufs := newWhiteoutTestFs(t)

	if err := ufs.Rename("/home/test/a.txt", "/home/test/a-renamed.txt"); err != nil {
		t.Fatalf("rename base-only file: %v", err)
	}

	if _, err := ufs.Stat("/home/test/a.txt"); !os.IsNotExist(err) {
		t.Fatalf("old name after rename: expected not-exist, got %v", err)
	}
	if got := readAllFromFs(t, ufs, "/home/test/a-renamed.txt"); got != "a-base" {
		t.Fatalf("renamed file content: got %q", got)
	}
	if got := readAllFromFs(t, base, "/home/test/a.txt"); got != "a-base" {
		t.Fatalf("base file changed after rename: %q", got)
	}

	names := listNames(t, ufs, "/home/test")
	want := []string{"a-renamed.txt", "b.txt", "c.txt"}
	if len(names) != len(want) {
		t.Fatalf("listing after rename: got %v, want %v", names, want)
	}

	// The new name lives in the overlay; recreating the old name works.
	if err := WriteFile(ufs, "/home/test/a.txt", []byte("reborn"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := readAllFromFs(t, ufs, "/home/test/a.txt"); got != "reborn" {
		t.Fatalf("recreated old name: got %q", got)
	}
	if _, err := layer.Stat("/home/test/a-renamed.txt"); err != nil {
		t.Fatalf("renamed file should be stored in the overlay: %v", err)
	}
}

// A file present in both layers keeps the original semantics: Remove only
// deletes the overlay copy and whites out the remaining base entry.
func TestCopyOnWriteRemoveLayerFileAlsoHidesBase(t *testing.T) {
	base, layer, ufs := newWhiteoutTestFs(t)
	if err := WriteFile(layer, "/home/test/a.txt", []byte("a-layer"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := ufs.Remove("/home/test/a.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := ufs.Stat("/home/test/a.txt"); !os.IsNotExist(err) {
		t.Fatalf("Stat after remove: expected not-exist, got %v", err)
	}
	if exists, err := Exists(layer, "/home/test/a.txt"); err != nil || exists {
		t.Fatalf("overlay copy must be removed, exists=%v err=%v", exists, err)
	}
	if got := readAllFromFs(t, base, "/home/test/a.txt"); got != "a-base" {
		t.Fatalf("base file changed: %q", got)
	}
}

// Whiteout markers normalize relative and rooted paths to the same key.
func TestCopyOnWriteWhiteoutRelativePath(t *testing.T) {
	_, _, ufs := newWhiteoutTestFs(t)

	if err := ufs.Remove("home/test/a.txt"); err != nil {
		t.Fatalf("remove with relative path: %v", err)
	}
	if _, err := ufs.Stat("/home/test/a.txt"); !os.IsNotExist(err) {
		t.Fatalf("rooted Stat after relative remove: got %v", err)
	}

	if err := WriteFile(ufs, "home/test/a.txt", []byte("reborn"), 0o644); err != nil {
		t.Fatalf("recreate with relative path: %v", err)
	}
	if got := readAllFromFs(t, ufs, "/home/test/a.txt"); got != "reborn" {
		t.Fatalf("recreated content: got %q", got)
	}
}

// When a directory exists in both layers, a whiteout on a base-only child
// must filter exactly that child from the merged UnionFile listing.
func TestCopyOnWriteWhiteoutMergedDirectory(t *testing.T) {
	_, layer, ufs := newWhiteoutTestFs(t)
	if err := layer.MkdirAll("/home/test", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(layer, "/home/test/overlay.txt", []byte("overlay"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := ufs.Remove("/home/test/b.txt"); err != nil {
		t.Fatal(err)
	}

	names := listNames(t, ufs, "/home/test")
	want := []string{"a.txt", "c.txt", "overlay.txt"}
	if len(names) != len(want) {
		t.Fatalf("merged listing: got %v, want %v", names, want)
	}
	for i, name := range want {
		if names[i] != name {
			t.Fatalf("merged listing: got %v, want %v", names, want)
		}
	}

	// Repeated reads of the same directory handle stay consistent.
	f, err := ufs.Open("/home/test")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	again, err := f.Readdirnames(-1)
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != len(want) {
		t.Fatalf("second listing: got %v, want %v", again, want)
	}
}

// Whiteouts work with a real OS filesystem as the writable layer as well.
func TestCopyOnWriteWhiteoutWithOsLayer(t *testing.T) {
	base := &MemMapFs{}
	if err := WriteFile(base, "/data/base.txt", []byte("base"), 0o644); err != nil {
		t.Fatal(err)
	}

	osFs := NewOsFs()
	workDir, err := TempDir(osFs, "", "cow-whiteout-*")
	if err != nil {
		t.Fatal(err)
	}
	defer osFs.RemoveAll(workDir)

	layer := NewBasePathFs(osFs, workDir)
	ufs := NewCopyOnWriteFs(NewReadOnlyFs(base), layer)

	if err := ufs.Remove("/data/base.txt"); err != nil {
		t.Fatalf("remove through OS layer: %v", err)
	}
	if _, err := ufs.Stat("/data/base.txt"); !os.IsNotExist(err) {
		t.Fatalf("Stat after remove: got %v", err)
	}
	if err := WriteFile(ufs, "/data/base.txt", []byte("reborn"), 0o644); err != nil {
		t.Fatalf("recreate through OS layer: %v", err)
	}
	if got := readAllFromFs(t, ufs, "/data/base.txt"); got != "reborn" {
		t.Fatalf("recreated content: got %q", got)
	}
	if got := readAllFromFs(t, base, "/data/base.txt"); got != "base" {
		t.Fatalf("base changed: %q", got)
	}
}

// Recreating a whited-out directory (Mkdir/MkdirAll) clears the marker and
// makes the new overlay directory visible again.
func TestCopyOnWriteWhiteoutRecreateDirectory(t *testing.T) {
	base, layer, ufs := newWhiteoutTestFs(t)

	if err := ufs.RemoveAll("/home/test"); err != nil {
		t.Fatal(err)
	}
	if _, err := ufs.Stat("/home/test"); !os.IsNotExist(err) {
		t.Fatalf("Stat after RemoveAll: got %v", err)
	}

	if err := ufs.MkdirAll("/home/test", 0o755); err != nil {
		t.Fatalf("MkdirAll after remove: %v", err)
	}
	if _, err := ufs.Stat("/home/test"); err != nil {
		t.Fatalf("Stat recreated directory: %v", err)
	}

	// The overlay directory shadows the base tree, so base children stay
	// hidden until explicitly recreated in the overlay.
	if err := WriteFile(ufs, "/home/test/new.txt", []byte("new"), 0o644); err != nil {
		t.Fatal(err)
	}
	names := listNames(t, ufs, "/home/test")
	if len(names) != 1 || names[0] != "new.txt" {
		t.Fatalf("listing of recreated directory: got %v", names)
	}

	// Mkdir on a previously whited-out single directory works as well.
	if err := base.MkdirAll("/old", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := ufs.Remove("/old"); err != nil {
		t.Fatal(err)
	}
	if err := ufs.Mkdir("/old", 0o755); err != nil {
		t.Fatalf("Mkdir after remove: %v", err)
	}
	if exists, err := Exists(ufs, "/old"); err != nil || !exists {
		t.Fatalf("recreated directory missing: exists=%v err=%v", exists, err)
	}
	if _, err := layer.Stat("/old"); err != nil {
		t.Fatalf("recreated directory must live in the layer: %v", err)
	}
}

// Creating a deep path under a whited-out directory builds the overlay tree
// and leaves the base bytes untouched.
func TestCopyOnWriteWhiteoutDeepRecreate(t *testing.T) {
	base, _, ufs := newWhiteoutTestFs(t)

	if err := ufs.RemoveAll("/home/test"); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(ufs, "/home/test/sub/new.txt", []byte("deep"), 0o644); err != nil {
		t.Fatalf("deep recreate: %v", err)
	}
	if got := readAllFromFs(t, ufs, "/home/test/sub/new.txt"); got != "deep" {
		t.Fatalf("deep recreated content: got %q", got)
	}
	if got := readAllFromFs(t, base, "/home/test/a.txt"); got != "a-base" {
		t.Fatalf("base content changed: %q", got)
	}
}

// Whiteout bookkeeping must stay consistent under concurrent deletes and
// recreates (run with -race to exercise the locking).
func TestCopyOnWriteWhiteoutConcurrent(t *testing.T) {
	base, _, ufs := newWhiteoutTestFs(t)

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = ufs.Remove("/home/test/a.txt")
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = WriteFile(ufs, "/home/test/a.txt", []byte("x"), 0o644)
			}
		}()
	}
	wg.Wait()

	// After the storm the union stays self-consistent: any visible content
	// comes from the overlay, while the base bytes are untouched.
	if got := readAllFromFs(t, base, "/home/test/a.txt"); got != "a-base" {
		t.Fatalf("base content changed: %q", got)
	}
	if exists, err := Exists(ufs, "/home/test/a.txt"); err != nil {
		t.Fatalf("unexpected error after concurrent run: %v", err)
	} else if exists {
		if got := readAllFromFs(t, ufs, "/home/test/a.txt"); got != "x" {
			t.Fatalf("unexpected overlay content: %q", got)
		}
	}
}

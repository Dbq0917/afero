package afero

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type gatedWriteFs struct {
	Fs
	writeStarted chan struct{}
	writeRelease chan struct{}
}

func (f *gatedWriteFs) Create(name string) (File, error) {
	file, err := f.Fs.Create(name)
	if err != nil {
		return nil, err
	}
	return &gatedWriteFile{
		File:    file,
		started: f.writeStarted,
		release: f.writeRelease,
	}, nil
}

type gatedWriteFile struct {
	File
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *gatedWriteFile) Write(p []byte) (int, error) {
	f.once.Do(func() {
		close(f.started)
		<-f.release
	})
	return f.File.Write(p)
}

type openCountingFs struct {
	Fs
	opens atomic.Int64
}

func (f *openCountingFs) Open(name string) (File, error) {
	f.opens.Add(1)
	return f.Fs.Open(name)
}

func TestCacheOnReadFsConcurrentReadsWaitForCompleteFill(t *testing.T) {
	base := NewMemMapFs()
	content := make([]byte, 2<<20)
	for i := range content {
		content[i] = byte(i % 251)
	}
	if err := WriteFile(base, "file.bin", content, 0o644); err != nil {
		t.Fatal(err)
	}

	countedBase := &openCountingFs{Fs: base}
	writeStarted := make(chan struct{})
	writeRelease := make(chan struct{})
	layer := &gatedWriteFs{
		Fs:           NewMemMapFs(),
		writeStarted: writeStarted,
		writeRelease: writeRelease,
	}
	fs := NewCacheOnReadFs(countedBase, layer, 0)

	const readers = 8
	var wg sync.WaitGroup
	errs := make(chan error, readers)
	read := func() {
		defer wg.Done()
		f, err := fs.Open("file.bin")
		if err != nil {
			errs <- err
			return
		}
		defer f.Close()
		got, err := io.ReadAll(f)
		if err != nil {
			errs <- err
			return
		}
		if !bytes.Equal(got, content) {
			errs <- fmt.Errorf("read %d bytes, want %d", len(got), len(content))
		}
	}

	wg.Add(1)
	go read()

	select {
	case <-writeStarted:
	case <-time.After(5 * time.Second):
		close(writeRelease)
		wg.Wait()
		t.Fatal("cache fill did not start")
	}

	if _, err := layer.Stat("file.bin"); !os.IsNotExist(err) {
		close(writeRelease)
		wg.Wait()
		t.Fatalf("cache file became visible before the fill completed: %v", err)
	}

	for i := 1; i < readers; i++ {
		wg.Add(1)
		go read()
	}
	close(writeRelease)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
	if got := countedBase.opens.Load(); got != 1 {
		t.Fatalf("source opened %d times, want 1", got)
	}

	got, err := ReadFile(layer, "file.bin")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("cached file has %d bytes, want %d", len(got), len(content))
	}
}

func TestCacheOnReadFsFailedFillIsNotVisible(t *testing.T) {
	base := NewMemMapFs()
	content := []byte("complete source content")
	if err := WriteFile(base, "file.txt", content, 0o644); err != nil {
		t.Fatal(err)
	}

	layer := &failAfterWriteFs{Fs: NewMemMapFs()}
	fs := NewCacheOnReadFs(base, layer, 0)

	if _, err := fs.Open("file.txt"); err == nil {
		t.Fatal("Open() succeeded while the cache fill failed")
	}
	if _, err := layer.Stat("file.txt"); !os.IsNotExist(err) {
		t.Fatalf("partial cache file is visible after failed fill: %v", err)
	}
}

func TestCacheOnReadFsZeroCacheTimeDoesNotRefill(t *testing.T) {
	base := NewMemMapFs()
	first := []byte("first source version")
	if err := WriteFile(base, "file.txt", first, 0o644); err != nil {
		t.Fatal(err)
	}

	countedBase := &openCountingFs{Fs: base}
	fs := NewCacheOnReadFs(countedBase, NewMemMapFs(), 0)

	got, err := ReadFile(fs, "file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, first) {
		t.Fatalf("first read = %q, want %q", got, first)
	}
	if err := WriteFile(base, "file.txt", []byte("second source version"), 0o644); err != nil {
		t.Fatal(err)
	}

	got, err = ReadFile(fs, "file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, first) {
		t.Fatalf("cached read = %q, want %q", got, first)
	}
	if got := countedBase.opens.Load(); got != 1 {
		t.Fatalf("source opened %d times, want 1", got)
	}
}

func TestCacheOnReadFsIgnoresInterruptedFillTemp(t *testing.T) {
	base := NewMemMapFs()
	content := []byte("complete source content")
	if err := WriteFile(base, "file.txt", content, 0o644); err != nil {
		t.Fatal(err)
	}

	layer := NewMemMapFs()
	if err := WriteFile(layer, cacheTempName("file.txt"), []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	fs := NewCacheOnReadFs(base, layer, 0)

	got, err := ReadFile(fs, "file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("cached read = %q, want %q", got, content)
	}
}

type failAfterWriteFs struct {
	Fs
}

func (f *failAfterWriteFs) Create(name string) (File, error) {
	file, err := f.Fs.Create(name)
	if err != nil {
		return nil, err
	}
	return &failAfterWriteFile{File: file}, nil
}

type failAfterWriteFile struct {
	File
	failed bool
}

func (f *failAfterWriteFile) Write(p []byte) (int, error) {
	n, err := f.File.Write(p)
	if err != nil || f.failed {
		return n, err
	}
	f.failed = true
	return n, fmt.Errorf("simulated interrupted write")
}

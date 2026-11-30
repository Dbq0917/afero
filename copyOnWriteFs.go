package afero

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

var _ Lstater = (*CopyOnWriteFs)(nil)

// The CopyOnWriteFs is a union filesystem: a read only base file system with
// a possibly writeable layer on top. Changes to the file system will only
// be made in the overlay: Changing an existing file in the base layer which
// is not present in the overlay will copy the file to the overlay ("changing"
// includes also calls to e.g. Chtimes(), Chmod() and Chown()).
//
// Files that only exist in the read only base layer can be deleted without
// touching the base: a whiteout entry is recorded in the overlay. A
// whited-out file is invisible through Stat(), Open() and directory
// listings, and creating a new file at the same path removes the whiteout
// again. The base layer is never modified.
//
// Reading directories is currently only supported via Open(), not OpenFile().
type CopyOnWriteFs struct {
	base      Fs
	layer     Fs
	whiteMu   sync.RWMutex
	whiteouts map[string]whiteoutKind
}

type whiteoutKind int

const (
	// whiteoutHidden hides the path itself, as if it never existed.
	whiteoutHidden whiteoutKind = iota
	// whiteoutReplaced marks a directory that has been recreated in the
	// overlay: the directory itself stays visible, but every base child is
	// hidden until explicitly recreated in the overlay.
	whiteoutReplaced
)

func NewCopyOnWriteFs(base Fs, layer Fs) Fs {
	return &CopyOnWriteFs{base: base, layer: layer, whiteouts: make(map[string]whiteoutKind)}
}

// normalizeName turns a file name into the canonical, rooted form used as
// whiteout key. It mirrors the path handling of the in-memory backends.
func normalizeName(name string) string {
	name = filepath.Clean(name)
	if name == "." || name == ".." {
		return FilePathSeparator
	}
	if !strings.HasPrefix(name, FilePathSeparator) {
		name = FilePathSeparator + name
	}
	return name
}

// markWhiteout records that the given path has been deleted from the union.
// A later creation of the same path clears the marker again.
func (u *CopyOnWriteFs) markWhiteout(name string) {
	name = normalizeName(name)
	u.whiteMu.Lock()
	if u.whiteouts == nil {
		u.whiteouts = make(map[string]whiteoutKind)
	}
	u.whiteouts[name] = whiteoutHidden
	u.whiteMu.Unlock()
}

// markReplaced records that a whited-out directory has been recreated in the
// overlay: base children stay hidden, but the directory itself is visible.
func (u *CopyOnWriteFs) markReplaced(name string) {
	name = normalizeName(name)
	u.whiteMu.Lock()
	if u.whiteouts == nil {
		u.whiteouts = make(map[string]whiteoutKind)
	}
	u.whiteouts[name] = whiteoutReplaced
	u.whiteMu.Unlock()
}

func (u *CopyOnWriteFs) clearWhiteout(name string) {
	name = normalizeName(name)
	u.whiteMu.Lock()
	delete(u.whiteouts, name)
	u.whiteMu.Unlock()
}

// ensureAncestorDirs materializes the ancestor directories of name in the
// overlay. A hidden ancestor is upgraded to whiteoutReplaced, so it stays
// openable while its base children remain suppressed.
func (u *CopyOnWriteFs) ensureAncestorDirs(name string) error {
	dir := filepath.Dir(normalizeName(name))
	u.whiteMu.Lock()
	for path := dir; ; path = filepath.Dir(path) {
		if _, marked := u.whiteouts[path]; marked {
			u.whiteouts[path] = whiteoutReplaced
		}
		if filepath.Dir(path) == path {
			break
		}
	}
	u.whiteMu.Unlock()
	return u.layer.MkdirAll(dir, 0o777)
}

func (u *CopyOnWriteFs) isWhiteout(name string) bool {
	name = normalizeName(name)
	u.whiteMu.RLock()
	hidden := false
	for path := name; ; path = filepath.Dir(path) {
		if kind, marked := u.whiteouts[path]; marked && kind == whiteoutHidden {
			hidden = true
			break
		}
		parent := filepath.Dir(path)
		if parent == path {
			break
		}
	}
	u.whiteMu.RUnlock()
	return hidden
}

// whiteoutAt returns the marker on name itself, without walking ancestors.
func (u *CopyOnWriteFs) whiteoutAt(name string) (whiteoutKind, bool) {
	name = normalizeName(name)
	u.whiteMu.RLock()
	kind, ok := u.whiteouts[name]
	u.whiteMu.RUnlock()
	return kind, ok
}

// isBaseHidden reports whether the base entry at name must be suppressed in
// directory listings, either because name itself was deleted or recreated,
// or because an ancestor directory was deleted.
func (u *CopyOnWriteFs) isBaseHidden(name string) bool {
	name = normalizeName(name)
	u.whiteMu.RLock()
	_, hidden := u.whiteouts[name]
	if !hidden {
		for path := filepath.Dir(name); ; path = filepath.Dir(path) {
			if _, marked := u.whiteouts[path]; marked {
				hidden = true
				break
			}
			if filepath.Dir(path) == path {
				break
			}
		}
	}
	u.whiteMu.RUnlock()
	return hidden
}

// isNotExistError reports whether err denotes a missing file in any of the
// error shapes produced by the supported backends.
func (u *CopyOnWriteFs) isNotExistError(err error) bool {
	if err == nil {
		return false
	}
	if os.IsNotExist(err) {
		return true
	}
	if e, ok := err.(*os.PathError); ok {
		err = e.Err
	}
	return err == os.ErrNotExist || err == syscall.ENOENT || err == syscall.ENOTDIR
}

// Returns true if the file is not in the overlay
func (u *CopyOnWriteFs) isBaseFile(name string) (bool, error) {
	if u.isWhiteout(name) {
		return false, nil
	}
	if _, err := u.layer.Stat(name); err == nil {
		return false, nil
	}
	_, err := u.base.Stat(name)
	if err != nil {
		if u.isNotExistError(err) {
			return false, nil
		}
	}
	return true, err
}

func (u *CopyOnWriteFs) copyToLayer(name string) error {
	return copyToLayer(u.base, u.layer, name)
}

// materializeInLayer makes name writable in the overlay. A base-only file is
// copied up first; when no readable base entry exists (for example when an
// ancestor is whited out) the file is simply created in the overlay.
func (u *CopyOnWriteFs) materializeInLayer(name string, perm os.FileMode) error {
	if err := u.copyToLayer(name); err != nil {
		if !u.isNotExistError(err) {
			return err
		}
		f, createErr := u.layer.OpenFile(name, os.O_CREATE|os.O_RDWR|os.O_TRUNC, perm)
		if createErr != nil {
			return createErr
		}
		return f.Close()
	}
	return nil
}

func (u *CopyOnWriteFs) Chtimes(name string, atime, mtime time.Time) error {
	b, err := u.isBaseFile(name)
	if err != nil {
		return err
	}
	if b {
		if err := u.copyToLayer(name); err != nil {
			return err
		}
	}
	return u.layer.Chtimes(name, atime, mtime)
}

func (u *CopyOnWriteFs) Chmod(name string, mode os.FileMode) error {
	b, err := u.isBaseFile(name)
	if err != nil {
		return err
	}
	if b {
		if err := u.copyToLayer(name); err != nil {
			return err
		}
	}
	return u.layer.Chmod(name, mode)
}

func (u *CopyOnWriteFs) Chown(name string, uid, gid int) error {
	b, err := u.isBaseFile(name)
	if err != nil {
		return err
	}
	if b {
		if err := u.copyToLayer(name); err != nil {
			return err
		}
	}
	return u.layer.Chown(name, uid, gid)
}

func (u *CopyOnWriteFs) Stat(name string) (os.FileInfo, error) {
	if u.isWhiteout(name) {
		return nil, &os.PathError{Op: "stat", Path: name, Err: os.ErrNotExist}
	}
	fi, err := u.layer.Stat(name)
	if err != nil {
		if u.isNotExistError(err) {
			return u.base.Stat(name)
		}
		return nil, err
	}
	return fi, nil
}

func (u *CopyOnWriteFs) LstatIfPossible(name string) (os.FileInfo, bool, error) {
	llayer, ok1 := u.layer.(Lstater)
	lbase, ok2 := u.base.(Lstater)

	if ok1 {
		fi, b, err := llayer.LstatIfPossible(name)
		if err == nil {
			return fi, b, nil
		}

		if !u.isNotExistError(err) {
			return nil, b, err
		}
	}

	if u.isWhiteout(name) {
		return nil, false, &os.PathError{Op: "lstat", Path: name, Err: os.ErrNotExist}
	}

	if ok2 {
		fi, b, err := lbase.LstatIfPossible(name)
		if err == nil {
			return fi, b, nil
		}
		if !u.isNotExistError(err) {
			return nil, b, err
		}
	}

	fi, err := u.Stat(name)

	return fi, false, err
}

func (u *CopyOnWriteFs) SymlinkIfPossible(oldname, newname string) error {
	if slayer, ok := u.layer.(Linker); ok {
		return slayer.SymlinkIfPossible(oldname, newname)
	}

	return &os.LinkError{Op: "symlink", Old: oldname, New: newname, Err: ErrNoSymlink}
}

func (u *CopyOnWriteFs) ReadlinkIfPossible(name string) (string, error) {
	if rlayer, ok := u.layer.(LinkReader); ok {
		return rlayer.ReadlinkIfPossible(name)
	}

	if rbase, ok := u.base.(LinkReader); ok {
		return rbase.ReadlinkIfPossible(name)
	}

	return "", &os.PathError{Op: "readlink", Path: name, Err: ErrNoReadlink}
}

// Rename moves a file inside the union. Files only present in the base
// layer are copied to the overlay at the new name while the old name is
// hidden with a whiteout, so the read only base layer stays untouched.
func (u *CopyOnWriteFs) Rename(oldname, newname string) error {
	b, err := u.isBaseFile(oldname)
	if err != nil {
		return err
	}
	if b {
		if err := u.copyToLayer(oldname); err != nil {
			return err
		}
		if err := u.layer.Rename(oldname, newname); err != nil {
			return err
		}
		u.markWhiteout(oldname)
		u.clearWhiteout(newname)
		return nil
	}
	if err := u.layer.Rename(oldname, newname); err != nil {
		return err
	}
	u.clearWhiteout(newname)
	return nil
}

// Remove deletes a file from the union. Files present in the overlay are
// removed there; files only present in the read only base layer are hidden
// with a whiteout instead of modifying the base.
func (u *CopyOnWriteFs) Remove(name string) error {
	if u.isWhiteout(name) {
		return &os.PathError{Op: "remove", Path: name, Err: syscall.ENOENT}
	}
	err := u.layer.Remove(name)
	if err != nil && !u.isNotExistError(err) {
		return err
	}
	if err == nil {
		u.clearWhiteout(name)
		// The file may still exist in the base layer; the overlay copy is
		// gone, so hide the remaining base entry as well.
		if _, statErr := u.base.Stat(name); statErr == nil {
			u.markWhiteout(name)
		}
		return nil
	}
	// Nothing in the overlay: hide the base entry, if any.
	if _, err := u.base.Stat(name); err != nil {
		if u.isNotExistError(err) {
			return &os.PathError{Op: "remove", Path: name, Err: syscall.ENOENT}
		}
		return err
	}
	u.markWhiteout(name)
	return nil
}

// RemoveAll removes a path and any children it contains from the union.
// Entries that only exist in the base layer are covered by whiteout
// markers instead of being deleted in the read only base.
func (u *CopyOnWriteFs) RemoveAll(name string) error {
	if u.isWhiteout(name) {
		return &os.PathError{Op: "removeall", Path: name, Err: syscall.ENOENT}
	}
	err := u.layer.RemoveAll(name)
	if err != nil && !u.isNotExistError(err) {
		return err
	}
	baseExists := false
	if _, statErr := u.base.Stat(name); statErr == nil {
		baseExists = true
	} else if !u.isNotExistError(statErr) {
		return statErr
	}
	if !baseExists && err != nil {
		return &os.PathError{Op: "removeall", Path: name, Err: syscall.ENOENT}
	}
	u.markWhiteout(name)
	return nil
}

func (u *CopyOnWriteFs) OpenFile(name string, flag int, perm os.FileMode) (File, error) {
	b, err := u.isBaseFile(name)
	if err != nil {
		return nil, err
	}
	whitedOut := u.isWhiteout(name)
	_, selfMarked := u.whiteoutAt(name)
	hiddenAncestor := whitedOut && !selfMarked

	if flag&(os.O_WRONLY|os.O_RDWR|os.O_APPEND|os.O_CREATE|os.O_TRUNC) != 0 {
		if flag&os.O_CREATE != 0 {
			u.clearWhiteout(name)
			if hiddenAncestor {
				// A deleted ancestor directory is recreated on demand in
				// the overlay, with its base children kept hidden.
				if err = u.ensureAncestorDirs(name); err != nil {
					return nil, err
				}
			}
		}
		if b || (whitedOut && flag&os.O_CREATE != 0) || (hiddenAncestor && flag&os.O_CREATE != 0) {
			// A whited-out base entry is recreated in the overlay;
			// copyToLayer turns into a plain create when the base file is
			// no longer readable.
			if err = u.materializeInLayer(name, perm); err != nil {
				return nil, err
			}
			return u.layer.OpenFile(name, flag, perm)
		}

		dir := filepath.Dir(name)
		isaDir, err := IsDir(u.base, dir)
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		if isaDir {
			if err = u.layer.MkdirAll(dir, 0o777); err != nil {
				return nil, err
			}
			return u.layer.OpenFile(name, flag, perm)
		}

		isaDir, err = IsDir(u.layer, dir)
		if err != nil {
			return nil, err
		}
		if isaDir {
			return u.layer.OpenFile(name, flag, perm)
		}

		return nil, &os.PathError{
			Op:   "open",
			Path: name,
			Err:  syscall.ENOTDIR,
		} // ...or os.ErrNotExist?
	}
	if b {
		return u.base.OpenFile(name, flag, perm)
	}
	return u.layer.OpenFile(name, flag, perm)
}

// This function handles the 9 different possibilities caused
// by the union which are the intersection of the following...
//
//	layer: doesn't exist, exists as a file, and exists as a directory
//	base:  doesn't exist, exists as a file, and exists as a directory
func (u *CopyOnWriteFs) Open(name string) (File, error) {
	// Since the overlay overrides the base we check that first
	b, err := u.isBaseFile(name)
	if err != nil {
		return nil, err
	}

	if u.isWhiteout(name) {
		return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrNotExist}
	}

	// If overlay doesn't exist, return the base (base state irrelevant)
	if b {
		bfile, bErr := u.base.Open(name)
		if bErr != nil {
			return nil, bErr
		}
		// A base-only directory may contain whited-out entries, so route its
		// listing through the whiteout-aware merger instead of returning it raw.
		if dir, dirErr := IsDir(u.base, name); dirErr == nil && dir {
			return &UnionFile{Base: bfile, Merger: u.whiteoutAwareMerger(name)}, nil
		}
		return bfile, nil
	}

	// If overlay is a file, return it (base state irrelevant)
	dir, err := IsDir(u.layer, name)
	if err != nil {
		return nil, err
	}
	if !dir {
		return u.layer.Open(name)
	}

	// Overlay is a directory, base state now matters.
	// Base state has 3 states to check but 2 outcomes:
	// A. It's a file or non-readable in the base (return just the overlay)
	// B. It's an accessible directory in the base (return a UnionFile)

	// If base is file or nonreadable, return overlay
	dir, err = IsDir(u.base, name)
	if !dir || err != nil {
		return u.layer.Open(name)
	}

	// Both base & layer are directories
	// Return union file (if opens are without error)
	bfile, bErr := u.base.Open(name)
	lfile, lErr := u.layer.Open(name)

	// If either have errors at this point something is very wrong. Return nil and the errors
	if bErr != nil || lErr != nil {
		return nil, fmt.Errorf("BaseErr: %v\nOverlayErr: %v", bErr, lErr)
	}

	return &UnionFile{Base: bfile, Layer: lfile, Merger: u.whiteoutAwareMerger(name)}, nil
}

// whiteoutAwareMerger returns a DirsMerger that drops every directory entry
// whose base entry is covered by a whiteout, so a deleted name never shows
// up alongside an overlay entry of the same name.
func (u *CopyOnWriteFs) whiteoutAwareMerger(dir string) DirsMerger {
	return func(lofi, bofi []os.FileInfo) ([]os.FileInfo, error) {
		files := make(map[string]os.FileInfo, len(lofi)+len(bofi))

		// Overlay entries always win and are never filtered: a recreated
		// overlay directory contains only entries the user put there.
		for _, fi := range lofi {
			files[fi.Name()] = fi
		}

		// Base entries are suppressed when the name itself or an ancestor
		// directory is covered by a whiteout.
		for _, fi := range bofi {
			if _, exists := files[fi.Name()]; exists {
				continue
			}
			if u.isBaseHidden(filepath.Join(dir, fi.Name())) {
				continue
			}
			files[fi.Name()] = fi
		}

		visible := make([]os.FileInfo, 0, len(files))
		for _, fi := range files {
			visible = append(visible, fi)
		}
		return visible, nil
	}
}

func (u *CopyOnWriteFs) Mkdir(name string, perm os.FileMode) error {
	if kind, marked := u.whiteoutAt(name); marked && kind == whiteoutReplaced {
		// The directory was recreated in the overlay: treat it like an
		// already existing directory instead of matching the base copy.
		return nil
	} else if marked {
		u.markReplaced(name)
		return u.layer.MkdirAll(name, perm)
	}
	dir, err := IsDir(u.base, name)
	if err != nil {
		return u.layer.MkdirAll(name, perm)
	}
	if dir {
		return ErrFileExists
	}
	return u.layer.MkdirAll(name, perm)
}

func (u *CopyOnWriteFs) Name() string {
	return "CopyOnWriteFs"
}

func (u *CopyOnWriteFs) MkdirAll(name string, perm os.FileMode) error {
	if kind, marked := u.whiteoutAt(name); marked && kind == whiteoutReplaced {
		return nil
	} else if marked {
		u.markReplaced(name)
		// A still-marked ancestor hides the base tree: materialize the
		// directory purely in the overlay instead of short-circuiting on
		// the base directory.
		return u.layer.MkdirAll(name, perm)
	}
	dir, err := IsDir(u.base, name)
	if err != nil {
		return u.layer.MkdirAll(name, perm)
	}
	if dir {
		// This is in line with how os.MkdirAll behaves.
		return nil
	}
	return u.layer.MkdirAll(name, perm)
}

func (u *CopyOnWriteFs) Create(name string) (File, error) {
	return u.OpenFile(name, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o666)
}

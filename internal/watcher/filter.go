package watcher

import (
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// DefaultIgnoreNames are the base-name globs of files and directories that
// download and copy tools write while a file is incomplete. Events under a
// path with any component matching one of them are dropped.
var DefaultIgnoreNames = []string{"*.part", "*.!qB", "*.tmp", "_UNPACK_*"}

// Filter decides which paths the engine ignores.
type Filter struct {
	excludes    []*regexp.Regexp
	ignorePaths []string
	ignoreNames []string
	// libraries hold directory excludes that apply under one root; the most
	// specific root containing a directory decides, as stash picks a library.
	libraries []libraryExcludes
}

type libraryExcludes struct {
	root     string
	excludes []*regexp.Regexp
}

// NewFilter builds a Filter.
//
// excludes are regular expressions matched against the full path, as stash
// matches its exclude patterns: case-insensitive unless the pattern says
// otherwise, and a directory is tested with a trailing separator so a pattern
// like `/extras/` matches the directory itself. ignorePaths are directory
// trees to skip entirely (stash's generated, cache and blobs paths).
// ignoreNames are base-name globs (filepath.Match syntax); a path is skipped
// when any of its components matches one.
func NewFilter(excludes, ignorePaths, ignoreNames []string) (*Filter, error) {
	f := &Filter{}
	res, err := compileExcludes(excludes)
	if err != nil {
		return nil, err
	}
	f.excludes = res
	for _, p := range ignorePaths {
		if p == "" {
			continue
		}
		f.ignorePaths = append(f.ignorePaths, filepath.Clean(p))
	}
	for _, g := range ignoreNames {
		if _, err := filepath.Match(g, ""); err != nil {
			return nil, fmt.Errorf("ignore name %q: %w", g, err)
		}
		f.ignoreNames = append(f.ignoreNames, g)
	}
	return f, nil
}

// ExcludeDirsUnder registers a library root whose directories are skipped
// when they match one of patterns (same syntax as NewFilter's excludes).
// Only directories are tested: a directory under several registered roots
// uses the patterns of the longest root, and a root registered with no
// patterns skips nothing. Call it before handing the Filter to an Engine.
func (f *Filter) ExcludeDirsUnder(root string, patterns []string) error {
	res, err := compileExcludes(patterns)
	if err != nil {
		return err
	}
	f.libraries = append(f.libraries, libraryExcludes{root: filepath.Clean(root), excludes: res})
	return nil
}

func compileExcludes(patterns []string) ([]*regexp.Regexp, error) {
	var out []*regexp.Regexp
	for _, p := range patterns {
		if strings.TrimSpace(p) == "" {
			continue
		}
		if !strings.HasPrefix(p, "(?i)") {
			p = "(?i)" + p
		}
		re, err := regexp.Compile(p)
		if err != nil {
			return nil, fmt.Errorf("exclude pattern %q: %w", p, err)
		}
		out = append(out, re)
	}
	return out, nil
}

// Skip reports whether path should be ignored. isDir selects the
// trailing-separator form for exclude matching.
func (f *Filter) Skip(path string, isDir bool) bool {
	if f == nil {
		return false
	}
	path = filepath.Clean(path)
	for _, ip := range f.ignorePaths {
		if within(path, ip) {
			return true
		}
	}
	if len(f.ignoreNames) > 0 {
		for _, part := range strings.Split(filepath.ToSlash(path), "/") {
			if part == "" {
				continue
			}
			for _, g := range f.ignoreNames {
				if ok, _ := filepath.Match(g, part); ok {
					return true
				}
			}
		}
	}
	test := path
	if isDir {
		test += string(filepath.Separator)
	}
	for _, re := range f.excludes {
		if re.MatchString(test) {
			return true
		}
	}
	if isDir {
		var lib *libraryExcludes
		for i := range f.libraries {
			l := &f.libraries[i]
			if within(path, l.root) && (lib == nil || len(l.root) > len(lib.root)) {
				lib = l
			}
		}
		if lib != nil {
			for _, re := range lib.excludes {
				if re.MatchString(test) {
					return true
				}
			}
		}
	}
	return false
}

// within reports whether path is dir or lies under it.
func within(path, dir string) bool {
	if path == dir {
		return true
	}
	if dir == string(filepath.Separator) {
		return strings.HasPrefix(path, dir)
	}
	return strings.HasPrefix(path, dir+string(filepath.Separator))
}

// DropUnder returns paths without the ones at or under any of dirs.
func DropUnder(paths, dirs []string) []string {
	if len(dirs) == 0 {
		return paths
	}
	return slices.DeleteFunc(slices.Clone(paths), func(p string) bool {
		return slices.ContainsFunc(dirs, func(d string) bool { return within(p, d) })
	})
}

// Collapse returns paths sorted, without any path that lies under another
// path in the set.
func Collapse(paths []string) []string { return collapse(paths) }

// collapse sorts paths and drops any path that lies under another one in the
// set, so a directory absorbs its descendants.
func collapse(paths []string) []string {
	if len(paths) == 0 {
		return nil
	}
	sorted := slices.Clone(paths)
	// Shorter paths first, so every ancestor is kept before its descendants.
	slices.SortFunc(sorted, func(a, b string) int {
		if len(a) != len(b) {
			return len(a) - len(b)
		}
		return strings.Compare(a, b)
	})
	var out []string
	for _, p := range sorted {
		if slices.ContainsFunc(out, func(kept string) bool { return within(p, kept) }) {
			continue
		}
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

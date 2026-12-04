package watcher

import (
	"flag"
	"slices"
	"testing"
	"time"
)

func TestFilterSkip(t *testing.T) {
	f, err := NewFilter([]string{`\.nfo$`, `/Extras/`}, []string{"/lib/.stash/generated"}, DefaultIgnoreNames)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path  string
		isDir bool
		want  bool
	}{
		{"/lib/a/movie.mkv", false, false},
		{"/lib/a/movie.mkv.part", false, true},
		{"/lib/a/movie.!qB", false, true},
		{"/lib/a/x.tmp", false, true},
		{"/lib/_UNPACK_movie", true, true},
		{"/lib/_UNPACK_movie/m.mkv", false, true},
		{"/lib/.stash/generated", true, true},
		{"/lib/.stash/generated/x.jpg", false, true},
		{"/lib/.stash/generated2/x.jpg", false, false},
		{"/lib/a/movie.NFO", false, true}, // case-insensitive, as stash
		{"/lib/a/extras", true, true},     // directory tested with a trailing separator
		{"/lib/a/extras.mkv", false, false},
	} {
		if got := f.Skip(tc.path, tc.isDir); got != tc.want {
			t.Errorf("Skip(%q, %v) = %v, want %v", tc.path, tc.isDir, got, tc.want)
		}
	}
	var nilFilter *Filter
	if nilFilter.Skip("/x.part", false) {
		t.Error("nil filter skipped a path")
	}
}

func TestNewFilterRejectsBadPatterns(t *testing.T) {
	if _, err := NewFilter([]string{"("}, nil, nil); err == nil {
		t.Error("bad regex accepted")
	}
	if _, err := NewFilter(nil, nil, []string{"["}); err == nil {
		t.Error("bad glob accepted")
	}
}

func TestCollapse(t *testing.T) {
	got := collapse([]string{"/a/c", "/a b", "/a", "/b/x", "/b/x/y", "/ab"})
	want := []string{"/a", "/a b", "/ab", "/b/x"}
	if !slices.Equal(got, want) {
		t.Fatalf("collapse = %v, want %v", got, want)
	}
}

func TestTimingFlags(t *testing.T) {
	env := map[string]string{EnvQuiet: "45s", EnvSettle: "20s"}
	tm := DefaultTimings()
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	if err := RegisterTimingFlags(fs, &tm, func(k string) string { return env[k] }); err != nil {
		t.Fatal(err)
	}
	if err := fs.Parse([]string{"-settle", "5s"}); err != nil {
		t.Fatal(err)
	}
	want := Timings{Quiet: 45 * time.Second, Settle: 5 * time.Second, MaxWait: 30 * time.Minute, Tick: time.Second}
	if tm != want {
		t.Fatalf("timings = %+v, want %+v", tm, want)
	}

	bad := DefaultTimings()
	if err := RegisterTimingFlags(flag.NewFlagSet("t", flag.ContinueOnError), &bad,
		func(k string) string { return map[string]string{EnvMaxWait: "soon"}[k] }); err == nil {
		t.Error("bad duration accepted")
	}
	bad.Settle = 0
	if bad.Validate() == nil {
		t.Error("zero settle accepted")
	}
}

func TestFilterExcludeDirsUnder(t *testing.T) {
	f, err := NewFilter(nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.ExcludeDirsUnder("/lib", []string{`/extras/`}); err != nil {
		t.Fatal(err)
	}
	if err := f.ExcludeDirsUnder("/lib/keep", nil); err != nil {
		t.Fatal(err)
	}
	if err := f.ExcludeDirsUnder("/bad", []string{`(`}); err == nil {
		t.Error("bad pattern accepted")
	}
	for _, tc := range []struct {
		path  string
		isDir bool
		want  bool
	}{
		{"/lib/a/Extras", true, true},
		{"/lib/a/extras/x.mkv", false, false}, // files are not tested
		{"/lib/keep/extras", true, false},     // the more specific library has no excludes
		{"/other/extras", true, false},        // outside every library
	} {
		if got := f.Skip(tc.path, tc.isDir); got != tc.want {
			t.Errorf("Skip(%q, %v) = %v, want %v", tc.path, tc.isDir, got, tc.want)
		}
	}
}

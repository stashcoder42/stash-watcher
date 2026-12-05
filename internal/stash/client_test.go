package stash

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// fakeStash answers GraphQL requests with handler's result for the decoded
// request, and records the requests.
func fakeStash(t *testing.T, handler func(req gqlRequest, h http.Header) any) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/graphql" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req gqlRequest
		if err := json.Unmarshal(body, &req); err != nil {
			t.Errorf("bad request body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(handler(req, r.Header))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestDoSendsAPIKeyAndReportsErrors(t *testing.T) {
	var gotKey string
	srv := fakeStash(t, func(_ gqlRequest, h http.Header) any {
		gotKey = h.Get("ApiKey")
		return map[string]any{"errors": []map[string]any{{"message": "boom"}, {"message": "bang"}}}
	})
	c := NewClient(srv.URL+"/", "secret", nil)
	err := c.Do(context.Background(), "{ x }", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "boom; bang") {
		t.Fatalf("err = %v, want the GraphQL errors", err)
	}
	if gotKey != "secret" {
		t.Errorf("ApiKey header = %q", gotKey)
	}

	c = NewClient(srv.URL, "", nil)
	_ = c.Do(context.Background(), "{ x }", nil, nil)
	if gotKey != "" {
		t.Errorf("ApiKey header sent without a key: %q", gotKey)
	}
}

func TestDoHTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer srv.Close()
	err := NewClient(srv.URL, "", nil).Do(context.Background(), "{ x }", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("err = %v, want a 401 error", err)
	}
}

func TestConfiguration(t *testing.T) {
	srv := fakeStash(t, func(req gqlRequest, _ http.Header) any {
		if !strings.Contains(req.Query, "configuration") {
			t.Errorf("query = %s", req.Query)
		}
		return map[string]any{"data": map[string]any{"configuration": map[string]any{
			"general": map[string]any{
				"stashes":       []any{map[string]any{"path": "/lib", "excludeVideo": false, "excludeAudio": true, "excludeImage": false}},
				"excludes":      []any{`/extras/`},
				"imageExcludes": []any{`/extras/`, `\.gif$`},
				"generatedPath": "/gen",
				"cachePath":     "/cache",
				"blobsPath":     "",
			},
			"defaults": map[string]any{
				"scan": map[string]any{"rescan": false, "scanGenerateCovers": true, "scanGenerateImagePhashes": nil},
				"identify": map[string]any{
					"sources": []any{map[string]any{
						"source":  map[string]any{"stash_box_index": nil, "stash_box_endpoint": nil, "scraper_id": "builtin_autotag"},
						"options": nil,
					}},
					"options": map[string]any{"setOrganized": true, "skipMultipleMatchTag": nil},
				},
			},
		}}}
	})
	cfg, err := NewClient(srv.URL, "", nil).Configuration(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if want := []Library{{Path: "/lib", ExcludeAudio: true}}; !reflect.DeepEqual(cfg.Libraries, want) {
		t.Errorf("libraries = %+v", cfg.Libraries)
	}
	if cfg.GeneratedPath != "/gen" || cfg.CachePath != "/cache" || len(cfg.ImageExcludes) != 2 {
		t.Errorf("config = %+v", cfg)
	}
	if want := map[string]any{"rescan": false, "scanGenerateCovers": true}; !reflect.DeepEqual(cfg.ScanDefaults, want) {
		t.Errorf("scan defaults = %v, want nulls dropped", cfg.ScanDefaults)
	}
	wantID := map[string]any{
		"sources": []any{map[string]any{"source": map[string]any{"scraper_id": "builtin_autotag"}}},
		"options": map[string]any{"setOrganized": true},
	}
	if !reflect.DeepEqual(cfg.IdentifyDefaults, wantID) {
		t.Errorf("identify defaults = %v", cfg.IdentifyDefaults)
	}
	if !cfg.HasIdentifySources() {
		t.Error("HasIdentifySources = false")
	}
}

func TestConfigurationWithoutDefaults(t *testing.T) {
	srv := fakeStash(t, func(gqlRequest, http.Header) any {
		return map[string]any{"data": map[string]any{"configuration": map[string]any{
			"general":  map[string]any{"stashes": []any{}},
			"defaults": map[string]any{"scan": nil, "identify": nil},
		}}}
	})
	cfg, err := NewClient(srv.URL, "", nil).Configuration(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ScanDefaults != nil || cfg.IdentifyDefaults != nil || cfg.HasIdentifySources() {
		t.Errorf("config = %+v, want no defaults", cfg)
	}
	var nilCfg *Config
	if nilCfg.HasIdentifySources() {
		t.Error("nil config has sources")
	}
}

func TestMutationsAndFindJob(t *testing.T) {
	var got []gqlRequest
	srv := fakeStash(t, func(req gqlRequest, _ http.Header) any {
		got = append(got, req)
		switch {
		case strings.Contains(req.Query, "metadataScan"):
			return map[string]any{"data": map[string]any{"metadataScan": "7"}}
		case strings.Contains(req.Query, "metadataIdentify"):
			return map[string]any{"data": map[string]any{"metadataIdentify": "8"}}
		case strings.Contains(req.Query, "verifyPaths(input: $input)"):
			return map[string]any{"data": map[string]any{"verifyPaths": "9"}}
		case strings.Contains(req.Query, "purgeMissing(input: $input)"):
			return map[string]any{"data": map[string]any{"purgeMissing": "10"}}
		default:
			return map[string]any{"data": map[string]any{"findJob": map[string]any{"id": "7", "status": "RUNNING"}}}
		}
	})
	c := NewClient(srv.URL, "", nil)
	ctx := context.Background()
	if id, err := c.MetadataScan(ctx, map[string]any{"paths": []string{"/lib/a"}}); err != nil || id != "7" {
		t.Fatalf("scan = %q, %v", id, err)
	}
	if id, err := c.MetadataIdentify(ctx, map[string]any{"paths": []string{"/lib/a"}}); err != nil || id != "8" {
		t.Fatalf("identify = %q, %v", id, err)
	}
	j, err := c.FindJob(ctx, "7")
	if err != nil || j.Status != "RUNNING" || j.Ended() {
		t.Fatalf("job = %+v, %v", j, err)
	}
	in := got[0].Variables["input"].(map[string]any)
	if !reflect.DeepEqual(in["paths"], []any{"/lib/a"}) {
		t.Errorf("scan input = %v", in)
	}
	if got[2].Variables["id"] != "7" {
		t.Errorf("findJob variables = %v", got[2].Variables)
	}
	if id, err := c.VerifyPaths(ctx, map[string]any{"paths": []string{"/lib/b"}, "purgeMissing": false}); err != nil || id != "9" {
		t.Fatalf("verify = %q, %v", id, err)
	}
	if in := got[3].Variables["input"].(map[string]any); !reflect.DeepEqual(in, map[string]any{"paths": []any{"/lib/b"}, "purgeMissing": false}) {
		t.Errorf("verify input = %v", in)
	}
	if id, err := c.PurgeMissing(ctx, map[string]any{"missingSinceBefore": "2026-11-20T00:00:00Z"}); err != nil || id != "10" {
		t.Fatalf("purge = %q, %v", id, err)
	}
	if in := got[4].Variables["input"].(map[string]any); in["missingSinceBefore"] != "2026-11-20T00:00:00Z" {
		t.Errorf("purge input = %v", in)
	}
}

func TestWaitJob(t *testing.T) {
	ctx := context.Background()
	calls := 0
	find := func(context.Context, string) (*Job, error) {
		calls++
		switch calls {
		case 1:
			return nil, errors.New("transient")
		case 2:
			return &Job{Status: "RUNNING"}, nil
		default:
			return &Job{Status: JobFinished}, nil
		}
	}
	j, err := WaitJob(ctx, find, "1", time.Millisecond)
	if err != nil || j.Status != JobFinished || calls != 3 {
		t.Fatalf("job = %+v, err = %v, calls = %d", j, err, calls)
	}

	gone := func(context.Context, string) (*Job, error) { return nil, nil }
	if _, err := WaitJob(ctx, gone, "1", time.Millisecond); !errors.Is(err, ErrJobGone) {
		t.Errorf("err = %v, want ErrJobGone", err)
	}

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	running := func(context.Context, string) (*Job, error) { return &Job{Status: "RUNNING"}, nil }
	if _, err := WaitJob(cctx, running, "1", time.Hour); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

func TestUnorganizedSceneIDs(t *testing.T) {
	scenes := map[string][]any{
		"/lib/a_b.mp4": {
			map[string]any{"id": "1", "organized": false, "files": []any{map[string]any{"path": "/lib/a_b.mp4"}}},
			// a LIKE match on the wildcard _, not this file
			map[string]any{"id": "2", "organized": false, "files": []any{map[string]any{"path": "/lib/axb.mp4"}}},
		},
		"/lib/done.mp4": {
			map[string]any{"id": "3", "organized": true, "files": []any{map[string]any{"path": "/lib/done.mp4"}}},
		},
		"/lib/dup.mp4": {
			map[string]any{"id": "1", "organized": false, "files": []any{map[string]any{"path": "/lib/a_b.mp4"}, map[string]any{"path": "/lib/dup.mp4"}}},
		},
	}
	srv := fakeStash(t, func(req gqlRequest, _ http.Header) any {
		if !strings.Contains(req.Query, "findScenes") || !strings.Contains(req.Query, "EQUALS") {
			t.Errorf("query = %s", req.Query)
		}
		path, _ := req.Variables["path"].(string)
		return map[string]any{"data": map[string]any{"findScenes": map[string]any{"scenes": scenes[path]}}}
	})
	ids, err := NewClient(srv.URL, "", nil).UnorganizedSceneIDs(context.Background(),
		[]string{"/lib/a_b.mp4", "/lib/done.mp4", "/lib/dup.mp4", "/lib/none.mp4"})
	if err != nil || !reflect.DeepEqual(ids, []string{"1"}) {
		t.Fatalf("ids = %v, %v; want [1]", ids, err)
	}
}

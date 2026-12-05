package stash

import (
	"context"
	"errors"
	"slices"
	"time"
)

// Library is one configured stash library path.
type Library struct {
	Path         string `json:"path"`
	ExcludeVideo bool   `json:"excludeVideo"`
	ExcludeAudio bool   `json:"excludeAudio"`
	ExcludeImage bool   `json:"excludeImage"`
}

// Config is the part of stash's configuration the watcher uses.
type Config struct {
	Libraries     []Library
	VideoExcludes []string
	ImageExcludes []string
	GeneratedPath string
	CachePath     string
	BlobsPath     string
	// ScanDefaults are the saved scan options (configuration.defaults.scan)
	// with unset fields dropped; nil when none are saved. Their keys are the
	// ScanMetadataInput field names.
	ScanDefaults map[string]any
	// IdentifyDefaults are the saved identify options
	// (configuration.defaults.identify), shaped as IdentifyMetadataInput
	// without paths; nil when none are saved.
	IdentifyDefaults map[string]any
}

// HasIdentifySources reports whether the saved identify defaults name at
// least one source.
func (c *Config) HasIdentifySources() bool {
	if c == nil || c.IdentifyDefaults == nil {
		return false
	}
	sources, _ := c.IdentifyDefaults["sources"].([]any)
	return len(sources) > 0
}

const configQuery = `query StashWatcherConfig {
  configuration {
    general {
      stashes { path excludeVideo excludeAudio excludeImage }
      excludes
      imageExcludes
      generatedPath
      cachePath
      blobsPath
    }
    defaults {
      scan {
        rescan scanGenerateCovers scanGeneratePreviews scanGenerateImagePreviews
        scanGenerateSprites scanGeneratePhashes scanGenerateImagePhashes
        scanGenerateThumbnails scanGenerateClipPreviews scanGenerateAudioPeaks
      }
      identify {
        sources {
          source { stash_box_index stash_box_endpoint scraper_id }
          options { ...IdentifyOptions }
        }
        options { ...IdentifyOptions }
      }
    }
  }
}

fragment IdentifyOptions on IdentifyMetadataOptions {
  fieldOptions { field strategy createMissing }
  setCoverImage setOrganized includeMalePerformers performerGenders
  skipMultipleMatches skipMultipleMatchTag
  skipSingleNamePerformers skipSingleNamePerformerTag
}`

// Configuration reads stash's configuration.
func (c *Client) Configuration(ctx context.Context) (*Config, error) {
	var out struct {
		Configuration struct {
			General struct {
				Stashes       []Library `json:"stashes"`
				Excludes      []string  `json:"excludes"`
				ImageExcludes []string  `json:"imageExcludes"`
				GeneratedPath string    `json:"generatedPath"`
				CachePath     string    `json:"cachePath"`
				BlobsPath     string    `json:"blobsPath"`
			} `json:"general"`
			Defaults struct {
				Scan     map[string]any `json:"scan"`
				Identify map[string]any `json:"identify"`
			} `json:"defaults"`
		} `json:"configuration"`
	}
	if err := c.Do(ctx, configQuery, nil, &out); err != nil {
		return nil, err
	}
	g, d := out.Configuration.General, out.Configuration.Defaults
	cfg := &Config{
		Libraries:     g.Stashes,
		VideoExcludes: g.Excludes,
		ImageExcludes: g.ImageExcludes,
		GeneratedPath: g.GeneratedPath,
		CachePath:     g.CachePath,
		BlobsPath:     g.BlobsPath,
	}
	if d.Scan != nil {
		cfg.ScanDefaults, _ = dropNulls(d.Scan).(map[string]any)
	}
	if d.Identify != nil {
		cfg.IdentifyDefaults, _ = dropNulls(d.Identify).(map[string]any)
	}
	return cfg, nil
}

// dropNulls removes null members from JSON objects, recursively, so saved
// defaults are forwarded with only the fields that were set.
func dropNulls(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, x := range t {
			if x != nil {
				out[k] = dropNulls(x)
			}
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, x := range t {
			out[i] = dropNulls(x)
		}
		return out
	default:
		return v
	}
}

// MetadataScan starts a scan job and returns its id. input is a
// ScanMetadataInput.
func (c *Client) MetadataScan(ctx context.Context, input map[string]any) (string, error) {
	var out struct {
		ID string `json:"metadataScan"`
	}
	err := c.Do(ctx, `mutation StashWatcherScan($input: ScanMetadataInput!) { metadataScan(input: $input) }`,
		map[string]any{"input": input}, &out)
	return out.ID, err
}

// MetadataIdentify starts an identify job and returns its id. input is an
// IdentifyMetadataInput.
func (c *Client) MetadataIdentify(ctx context.Context, input map[string]any) (string, error) {
	var out struct {
		ID string `json:"metadataIdentify"`
	}
	err := c.Do(ctx, `mutation StashWatcherIdentify($input: IdentifyMetadataInput!) { metadataIdentify(input: $input) }`,
		map[string]any{"input": input}, &out)
	return out.ID, err
}

// VerifyPaths starts a job that checks the files and folders under input's
// paths and marks the ones that no longer exist as missing. input is a
// VerifyPathsInput.
func (c *Client) VerifyPaths(ctx context.Context, input map[string]any) (string, error) {
	var out struct {
		ID string `json:"verifyPaths"`
	}
	err := c.Do(ctx, `mutation StashWatcherVerify($input: VerifyPathsInput!) { verifyPaths(input: $input) }`,
		map[string]any{"input": input}, &out)
	return out.ID, err
}

// PurgeMissing starts a job that deletes files and folders marked missing.
// input is a PurgeMissingInput.
func (c *Client) PurgeMissing(ctx context.Context, input map[string]any) (string, error) {
	var out struct {
		ID string `json:"purgeMissing"`
	}
	err := c.Do(ctx, `mutation StashWatcherPurge($input: PurgeMissingInput!) { purgeMissing(input: $input) }`,
		map[string]any{"input": input}, &out)
	return out.ID, err
}

const scenesByPathQuery = `query StashWatcherScenesByPath($path: String!) {
  findScenes(scene_filter: {path: {value: $path, modifier: EQUALS}}, filter: {per_page: -1}) {
    scenes { id organized files { path } }
  }
}`

type sceneByPath struct {
	ID        string `json:"id"`
	Organized bool   `json:"organized"`
	Files     []struct {
		Path string `json:"path"`
	} `json:"files"`
}

// UnorganizedSceneIDs returns the ids of the scenes that are not organized
// and have one of files as a file, without duplicates.
func (c *Client) UnorganizedSceneIDs(ctx context.Context, files []string) ([]string, error) {
	var ids []string
	for _, f := range files {
		var out struct {
			FindScenes struct {
				Scenes []sceneByPath `json:"scenes"`
			} `json:"findScenes"`
		}
		if err := c.Do(ctx, scenesByPathQuery, map[string]any{"path": f}, &out); err != nil {
			return nil, err
		}
		for _, s := range out.FindScenes.Scenes {
			// The filter is a case-insensitive SQL LIKE, in which _ and %
			// are wildcards; keep only exact matches.
			exact := false
			for _, sf := range s.Files {
				exact = exact || sf.Path == f
			}
			if exact && !s.Organized && !slices.Contains(ids, s.ID) {
				ids = append(ids, s.ID)
			}
		}
	}
	return ids, nil
}

// Job statuses that mean a job has ended.
const (
	JobFinished  = "FINISHED"
	JobCancelled = "CANCELLED"
	JobFailed    = "FAILED"
)

// Job is the state of one stash job.
type Job struct {
	ID     string  `json:"id"`
	Status string  `json:"status"`
	Error  *string `json:"error"`
}

// Ended reports whether the job will not change any more.
func (j *Job) Ended() bool {
	return j.Status == JobFinished || j.Status == JobCancelled || j.Status == JobFailed
}

// FindJob returns the job with id, or nil when stash no longer knows it
// (it keeps only the last few finished jobs).
func (c *Client) FindJob(ctx context.Context, id string) (*Job, error) {
	var out struct {
		Job *Job `json:"findJob"`
	}
	err := c.Do(ctx, `query StashWatcherJob($id: ID!) { findJob(input: {id: $id}) { id status error } }`,
		map[string]any{"id": id}, &out)
	return out.Job, err
}

// ErrJobGone means stash forgot a job before it was seen to end.
var ErrJobGone = errors.New("job no longer known to stash")

// WaitJob polls the job every interval until it ends, and returns its last
// state. Query errors are retried until ctx ends.
func WaitJob(ctx context.Context, find func(context.Context, string) (*Job, error), id string, interval time.Duration) (*Job, error) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		j, err := find(ctx, id)
		switch {
		case err != nil && ctx.Err() != nil:
			return nil, ctx.Err()
		case err == nil && j == nil:
			return nil, ErrJobGone
		case err == nil && j.Ended():
			return j, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-t.C:
		}
	}
}

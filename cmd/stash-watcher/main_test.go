package main

import (
	"flag"
	"testing"
	"time"
)

func TestConfigIntervalFlag(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  string
		args []string
		want time.Duration
	}{
		{"default", "", nil, 10 * time.Minute},
		{"env", "90s", nil, 90 * time.Second},
		{"flag over env", "90s", []string{"-config-interval", "2m"}, 2 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet("t", flag.ContinueOnError)
			d, err := registerConfigInterval(fs, func(k string) string {
				if k == envConfigInterval {
					return tc.env
				}
				return ""
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := fs.Parse(tc.args); err != nil {
				t.Fatal(err)
			}
			if *d != tc.want {
				t.Fatalf("config interval = %s, want %s", *d, tc.want)
			}
		})
	}
	if _, err := registerConfigInterval(flag.NewFlagSet("t", flag.ContinueOnError), func(string) string { return "soon" }); err == nil {
		t.Error("bad duration accepted")
	}
}

func TestPurgeDaysFlag(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  string
		args []string
		want int
	}{
		{"default", "", nil, 14},
		{"env", "3", nil, 3},
		{"off", "0", nil, 0},
		{"flag over env", "3", []string{"-purge-days", "30"}, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet("t", flag.ContinueOnError)
			d, err := registerPurgeDays(fs, func(k string) string {
				if k == envPurgeDays {
					return tc.env
				}
				return ""
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := fs.Parse(tc.args); err != nil {
				t.Fatal(err)
			}
			if *d != tc.want {
				t.Fatalf("purge days = %d, want %d", *d, tc.want)
			}
		})
	}
	if _, err := registerPurgeDays(flag.NewFlagSet("t", flag.ContinueOnError), func(string) string { return "two weeks" }); err == nil {
		t.Error("bad day count accepted")
	}
}

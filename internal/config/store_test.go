package config

import (
	"context"
	"strings"
	"testing"
)

func TestStoreGroupPreservesCapturesWithoutExpansion(t *testing.T) {
	t.Setenv("STORE_TEST_PREFIX", "archive")
	path := writeSettings(t, "sources:\n  - name: logs\n    path: /tmp\n    store:\n      match: '^([^/]+)/(.*)$'\n      group: '${STORE_TEST_PREFIX}/${2}/$1'\n")
	cfg, err := LoadPreview(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	source := cfg.Sources[0]
	if source.Store.Group != "${STORE_TEST_PREFIX}/${2}/$1" || source.Domain().StoreGroup != source.Store.Group || source.Domain().StoreMatch != source.Store.Match {
		t.Fatalf("store=%+v", source.Store)
	}
}

func TestStoreValidationAndSourcePathSchema(t *testing.T) {
	for _, tc := range []struct{ body, want string }{
		{"sources:\n  - name: logs\n    root: /tmp\n", "invalid keys"},
		{"sources:\n  - name: logs\n    path: /tmp\n    store:\n      path: app.log\n", "invalid keys"},
		{"sources:\n  - name: logs\n    path: /tmp\n    store:\n      match: '.*'\n", "store.match requires store.group"},
		{"sources:\n  - name: logs\n    path: /tmp\n    store:\n      match: '['\n      group: app.log\n", "invalid store.match"},
		{"sources:\n  - name: logs\n    path: /tmp\n    store:\n      group: '../app.log'\n", "store.group"},
		{"sources:\n  - name: logs\n    path: /tmp\n    store:\n      group: '/app.log'\n", "store.group"},
	} {
		t.Run(tc.want+tc.body, func(t *testing.T) {
			path := writeSettings(t, tc.body)
			if _, err := LoadPreview(context.Background(), path); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error=%v want=%s", err, tc.want)
			}
		})
	}
}

func TestSourceMappingDefaultsPreserveCurrentBehavior(t *testing.T) {
	for _, tc := range []struct{ name, yaml, displayMatch, displayGroup, storeMatch, storeGroup string }{
		{name: "omitted", displayMatch: "^([^/]+)/", displayGroup: "${1}"},
		{
			name:         "empty",
			yaml:         "    display: {}\n    store: {}\n",
			displayMatch: "^([^/]+)/",
			displayGroup: "${1}",
		},
		{
			name:         "fixed",
			yaml:         "    display:\n      group: readable\n    store:\n      group: custom/app.log\n",
			displayGroup: "readable",
			storeGroup:   "custom/app.log",
		},
		{
			name:         "custom",
			yaml:         "    display:\n      match: '^([^/]+)/'\n      group: '$1'\n    store:\n      match: '^([^/]+)/(.*)$'\n      group: '$2'\n",
			displayMatch: "^([^/]+)/",
			displayGroup: "$1",
			storeMatch:   "^([^/]+)/(.*)$",
			storeGroup:   "$2",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeSettings(t, "sources:\n  - name: logs\n    path: /tmp\n"+tc.yaml)
			cfg, err := LoadPreview(context.Background(), path)
			if err != nil {
				t.Fatal(err)
			}
			source := cfg.Sources[0]
			if source.Display.Match != tc.displayMatch || source.Display.Group != tc.displayGroup || source.Store.Match != tc.storeMatch || source.Store.Group != tc.storeGroup {
				t.Fatalf("display=%+v store=%+v", source.Display, source.Store)
			}
		})
	}
}

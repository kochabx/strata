package query

import (
	"cmp"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"

	"github.com/kochabx/strata/internal/strata"
)

// cursor resumes a search or listing: the phase (live files first, then
// archives), the last finished item, and an optional file being scanned.
// A search cursor is self-contained so any server replica can continue it:
// it freezes the time window and binds the query by hash.
type cursor struct {
	Version          int                 `json:"v"`
	FileIdentity     string              `json:"fi,omitzero"`
	ResumedFiles     []string            `json:"rf,omitzero"`
	Phase            strata.Location     `json:"p"`
	After            string              `json:"k,omitzero"` // live: key of the last finished file
	Archive          string              `json:"a,omitzero"` // archived: page cursor after the last finished file
	File             string              `json:"f,omitzero"` // file still being scanned
	Pos              strata.ScanPosition `json:"o,omitzero"`
	Skip             int64               `json:"l,omitzero"` // File: drop matches at or before this line
	Start            int64               `json:"ws,omitzero"`
	End              int64               `json:"we,omitzero"`
	Query            string              `json:"q,omitzero"` // searchHash of the request
	AggregateMachine string              `json:"am,omitzero"`
	AggregateDedup   bool                `json:"ad,omitzero"`
	SearchNodeCursor string              `json:"sc,omitzero"`
}

const maxCursorBytes = 2048
const cursorVersion = 1

func (c cursor) encode() string {
	c.Version = cursorVersion
	// A live in-file continuation advances from File after it finishes.
	if c.Phase == strata.LocationLive && c.File != "" &&
		(c.FileIdentity != "" || c.Pos != (strata.ScanPosition{}) || c.Skip > 0) {
		c.After = ""
	}
	data, _ := json.Marshal(c)
	for base64.RawURLEncoding.EncodedLen(len(data)) > maxCursorBytes && len(c.ResumedFiles) != 0 {
		c.ResumedFiles = c.ResumedFiles[1:]
		data, _ = json.Marshal(c)
	}
	return base64.RawURLEncoding.EncodeToString(data)
}

func decodeCursor(value string) (cursor, error) {
	var c cursor
	if value == "" {
		return c, nil
	}
	invalid := fmt.Errorf("%w: invalid cursor", strata.ErrInvalidInput)
	if len(value) > maxCursorBytes {
		return c, invalid
	}
	data, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || json.Unmarshal(data, &c) != nil {
		return c, invalid
	}
	if c.Version != cursorVersion {
		return c, invalid
	}
	switch c.Phase {
	case strata.LocationLive, strata.LocationArchived:
	default:
		return c, invalid
	}
	if c.Pos.Offset < 0 || c.Pos.Line < 0 || c.Skip < 0 {
		return c, invalid
	}
	if c.Phase == strata.LocationLive && c.File != "" && c.FileIdentity == "" &&
		(c.Pos != (strata.ScanPosition{}) || c.Skip > 0) {
		return c, invalid
	}
	if c.Archive != "" {
		if _, err := strata.DecodeCursor(c.Archive); err != nil {
			return c, invalid
		}
	}
	return c, nil
}

func liveKey(f strata.FileInfo) string {
	return strata.LiveFileCursor(f.MachineID, strata.LiveFileCursor(f.Source, f.Name))
}

func compareNodeFiles(a, b strata.FileInfo) int {
	return cmp.Or(cmp.Compare(a.MachineID, b.MachineID), cmp.Compare(a.Source, b.Source), cmp.Compare(a.Name, b.Name))
}

func compareLiveCursor(f strata.FileInfo, after string) int {
	machine, rest, _ := strata.CutFileCursor(after)
	source, name, _ := strata.CutFileCursor(rest)
	return cmp.Or(cmp.Compare(f.MachineID, machine), cmp.Compare(f.Source, source), cmp.Compare(f.Name, name))
}

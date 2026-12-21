package query

import (
	"cmp"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"

	"github.com/kochabx/strata/internal/strata"
)

// cursor resumes a search or listing: the phase (local files first, then
// archives), the last finished item, and an optional file being scanned.
// A search cursor is self-contained so any server replica can continue it:
// it freezes the time window and binds the query by hash.
type cursor struct {
	Version      int                 `json:"v"`
	Snapshot     string              `json:"s,omitzero"`
	FileSnapshot string              `json:"fs,omitzero"`
	Phase        strata.Location     `json:"p"`
	After        string              `json:"k,omitzero"` // local: key of the last finished file
	Archive      string              `json:"a,omitzero"` // archived: page cursor after the last finished file
	File         string              `json:"f,omitzero"` // file still being scanned
	Pos          strata.ScanPosition `json:"o,omitzero"`
	Skip         int64               `json:"l,omitzero"` // File: drop matches at or before this line
	Start        int64               `json:"ws,omitzero"`
	End          int64               `json:"we,omitzero"`
	Query        string              `json:"q,omitzero"` // searchHash of the request
}

const maxCursorBytes = 2048
const cursorVersion = 1

func (c cursor) encode() string {
	c.Version = cursorVersion
	data, _ := json.Marshal(c)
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
		return c, strata.ErrFileSnapshotExpired
	}
	switch c.Phase {
	case strata.LocationLocal, strata.LocationArchived:
	default:
		return c, invalid
	}
	if c.Pos.Offset < 0 || c.Pos.Line < 0 || c.Skip < 0 {
		return c, invalid
	}
	if c.Archive != "" {
		if _, err := strata.DecodeCursor(c.Archive); err != nil {
			return c, invalid
		}
	}
	return c, nil
}

func localKey(f strata.FileInfo) string {
	return strata.LocalFileCursor(f.MachineID, strata.LocalFileCursor(f.Source, f.Name))
}

func compareNodeFiles(a, b strata.FileInfo) int {
	return cmp.Or(cmp.Compare(a.MachineID, b.MachineID), cmp.Compare(a.Source, b.Source), cmp.Compare(a.Name, b.Name))
}

func compareLocalCursor(f strata.FileInfo, after string) int {
	machine, rest, _ := strata.CutFileCursor(after)
	source, name, _ := strata.CutFileCursor(rest)
	return cmp.Or(cmp.Compare(f.MachineID, machine), cmp.Compare(f.Source, source), cmp.Compare(f.Name, name))
}

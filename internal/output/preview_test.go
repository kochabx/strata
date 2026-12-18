package output

import (
	"bytes"
	"encoding/json/v2"
	"strings"
	"testing"

	"github.com/charmbracelet/x/ansi"
	"github.com/kochabx/strata/internal/strata"
)

func TestPreviewJSONPreservesProtocol(t *testing.T) {
	var out bytes.Buffer
	row := strata.PreviewEntry{Path: "demo.log", Decision: "retain", Reason: "excluded", Size: 5}
	encoder := NewResultEncoder(&out, "json")
	if err := encoder.Encode(row); err != nil {
		t.Fatal(err)
	}
	var got strata.PreviewEntry
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got != row {
		t.Fatalf("got %+v, want %+v", got, row)
	}
}

func TestPreviewTextUsesGenericFields(t *testing.T) {
	for decision, label := range map[string]string{"upload-candidate": "待上传", "retain": "保留", "delete-candidate": "待删除"} {
		t.Run(decision, func(t *testing.T) {
			var out bytes.Buffer
			encoder := NewResultEncoder(&out, "text")
			row := strata.PreviewEntry{Path: "demo/demo.log", Decision: decision, Size: 5, Source: "logs"}
			if err := encoder.Encode(row); err != nil {
				t.Fatal(err)
			}
			text := ansi.Strip(out.String())
			if strings.Contains(text, label+"  demo/demo.log") {
				t.Fatal(text)
			}
			if strings.Contains(text, "size:") {
				t.Fatalf("unexpected size field: %s", text)
			}
			for _, field := range []string{"decision:", "path:", "source:"} {
				if !strings.Contains(text, field) {
					t.Fatalf("missing generic field %s: %s", field, text)
				}
			}
		})
	}
}

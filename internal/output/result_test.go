package output

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/charmbracelet/x/ansi"
	"github.com/kochabx/strata/internal/strata"
)

func TestResultEncoderPipePreservesJSON(t *testing.T) {
	var out bytes.Buffer
	encoder := NewResultEncoder(&out, "")
	want := []strata.JobRecord{{ID: "job", Job: strata.Job{Status: strata.JobFailed}}}
	if err := encoder.Encode(want); err != nil {
		t.Fatal(err)
	}
	var got []strata.JobRecord
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Job.Status != strata.JobFailed {
		t.Fatalf("unexpected output: %s", out.String())
	}
}

func TestResultEncoderJobText(t *testing.T) {
	var out bytes.Buffer
	encoder := NewResultEncoder(&out, "")
	encoder.text = true
	row := strata.JobRecord{
		ID:        "job-123",
		MachineID: "machine",
		Job:       strata.Job{Status: strata.JobFailed, Total: 3, Completed: 1, Error: "upload failed", Stale: true},
	}
	if err := encoder.Encode([]strata.JobRecord{row}); err != nil {
		t.Fatal(err)
	}
	text := ansi.Strip(out.String())
	for _, want := range []string{"job-123", "machine", "failed", "1/3", "upload failed", "状态可能已过期"} {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in %q", want, text)
		}
	}
}

func TestResultEncoderEmptyAndNestedText(t *testing.T) {
	var out bytes.Buffer
	encoder := NewResultEncoder(&out, "")
	encoder.text = true
	if err := encoder.Encode([]strata.JobRecord{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "暂无归档任务") {
		t.Fatal(out.String())
	}
	out.Reset()
	if err := encoder.Encode(map[string]any{"records": []any{map[string]any{"path": "a\x1b[31mb\nfile", "success": false}}, "count": 0}); err != nil {
		t.Fatal(err)
	}
	text := ansi.Strip(out.String())
	for _, want := range []string{"records [1]", "a�[31mb↵file", "false", "count", "0"} {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in %q", want, text)
		}
	}
}

func TestFinishEmptyStream(t *testing.T) {
	for _, text := range []bool{false, true} {
		var out bytes.Buffer
		encoder := NewResultEncoder(&out, "")
		encoder.text = text
		if err := encoder.Finish(nil); err != nil {
			t.Fatal(err)
		}
		if text && !strings.Contains(out.String(), "暂无匹配文件") {
			t.Fatal(out.String())
		}
		if !text && strings.TrimSpace(out.String()) != "[]" {
			t.Fatal(out.String())
		}
	}
}

func TestFinishDoesNotHideErrorsOrAppendToResults(t *testing.T) {
	var out bytes.Buffer
	encoder := NewResultEncoder(&out, "")
	failure := fmt.Errorf("request failed")
	if encoder.Finish(failure) != failure || out.Len() != 0 {
		t.Fatal("error masked by empty result")
	}
	if err := encoder.Encode(map[string]string{"status": "ready"}); err != nil {
		t.Fatal(err)
	}
	before := out.String()
	if err := encoder.Finish(nil); err != nil || out.String() != before {
		t.Fatal("extra result appended")
	}
}

func TestReclaimEmptyTextIsOneLine(t *testing.T) {
	for _, rows := range [][]strata.ReclaimRecord{nil, {}} {
		var out bytes.Buffer
		encoder := NewResultEncoder(&out, "text")
		if err := encoder.Encode(rows); err != nil {
			t.Fatal(err)
		}
		if got := ansi.Strip(out.String()); got != "暂无回收记录\n" {
			t.Fatalf("unexpected empty output: %q", got)
		}
	}
}

func TestGenericFieldsAlignAndNewFieldsAppear(t *testing.T) {
	t.Setenv("COLUMNS", "80")
	var out bytes.Buffer
	encoder := NewResultEncoder(&out, "text")
	for range 2 {
		if err := encoder.Encode(map[string]any{"path": "demo/demo.log", "size": 5, "new_field": "automatic"}); err != nil {
			t.Fatal(err)
		}
	}
	text := ansi.Strip(out.String())
	for _, want := range []string{"new_field:  automatic", "path:       demo/demo.log", "size:       5", "\n\nnew_field:"} {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in %q", want, text)
		}
	}
}

func TestGenericFieldsWrapWithoutLosingContent(t *testing.T) {
	for _, width := range []int{8, 24, 80} {
		var out strings.Builder
		value := strings.Repeat("长路径/", 20)
		renderResult(&out, map[string]any{"很长的字段名称_long_field": value, "nested": map[string]any{"path": value}}, "", 0, width)
		text := ansi.Strip(out.String())
		for line := range strings.SplitSeq(text, "\n") {
			if ansi.StringWidth(line) > width {
				t.Fatalf("width %d exceeded: %q", width, line)
			}
		}
		compact := strings.NewReplacer("\n", "", " ", "").Replace(text)
		if strings.Count(compact, value) != 2 {
			t.Fatalf("lost content: %q", text)
		}
	}
}

func TestResultEncoderTextPreservesLargeIntegerPrecision(t *testing.T) {
	var out bytes.Buffer
	encoder := NewResultEncoder(&out, "text")
	if err := encoder.Encode(map[string]any{"bytes": int64(9007199254740993)}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "9007199254740993") {
		t.Fatalf("integer precision lost: %s", out.String())
	}
}

func TestResultEncoderJSONStreamAndIndent(t *testing.T) {
	var out bytes.Buffer
	encoder := NewResultEncoder(&out, "json")
	encoder.SetIndent("", "  ")
	for range 2 {
		if err := encoder.Encode(map[string]string{"path": "<log>&"}); err != nil {
			t.Fatal(err)
		}
	}
	decoder := jsontext.NewDecoder(&out)
	for range 2 {
		var value map[string]string
		if err := json.UnmarshalDecode(decoder, &value); err != nil {
			t.Fatal(err)
		}
		if value["path"] != "<log>&" {
			t.Fatalf("unexpected value: %v", value)
		}
	}
	if _, err := decoder.ReadValue(); err != io.EOF {
		t.Fatalf("trailing data: %v", err)
	}
}

func TestArchiveSummaryAndJobProgressAreBorderless(t *testing.T) {
	summary := ArchiveSummary(strata.Summary{ID: "job", Stats: strata.Stats{Pushed: 7, Failed: 1}})
	var out bytes.Buffer
	encoder := NewResultEncoder(&out, "text")
	if err := encoder.Encode(&strata.JobRecord{ID: "job", Job: strata.Job{Status: strata.JobRunning, Completed: 8, Total: 10}}); err != nil {
		t.Fatal(err)
	}
	plain := ansi.Strip(summary) + out.String()
	for _, want := range []string{"WARN", "\n  归档", "上传 7", "回收", "RUNNING", "████████░░ 80%", "8/10"} {
		if !strings.Contains(plain, want) {
			t.Errorf("missing %q in %q", want, plain)
		}
	}
	if strings.ContainsAny(plain, "╭╮╰╯│┃─┄┼") {
		t.Fatal(plain)
	}
}

package content

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

func sampleLog(lines int) []byte {
	var b bytes.Buffer
	for i := 1; i <= lines; i++ {
		if i%97 == 0 {
			fmt.Fprintf(&b, "%06d ERROR request failed token=secret%d\n", i, i)
		} else {
			fmt.Fprintf(&b, "%06d INFO handled request in %dms\n", i, i%50)
		}
	}
	return b.Bytes()
}

func seekable(t testing.TB, data []byte, frame int) []byte {
	t.Helper()
	var out bytes.Buffer
	w, err := NewSeekableWriter(&out, 3, frame)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if w.CompressedSize() != int64(out.Len()) {
		t.Fatalf("compressed size %d != %d", w.CompressedSize(), out.Len())
	}
	return out.Bytes()
}

func TestSeekableIsStandardZstd(t *testing.T) {
	data := sampleLog(20000)
	object := seekable(t, data, 4096)
	decoder, err := zstd.NewReader(bytes.NewReader(object))
	if err != nil {
		t.Fatal(err)
	}
	defer decoder.Close()
	got, err := io.ReadAll(decoder)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("standard decode mismatch: err=%v len=%d want %d", err, len(got), len(data))
	}
	if path, err := exec.LookPath("zstd"); err == nil {
		file := filepath.Join(t.TempDir(), "a.zst")
		if err := os.WriteFile(file, object, 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command(path, "-d", "-c", file).Output()
		if err != nil || !bytes.Equal(out, data) {
			t.Fatalf("zstd -d failed: %v", err)
		}
	}
}

func TestSeekableReadLinesAcrossFrames(t *testing.T) {
	data := sampleLog(5000)
	object := seekable(t, data, 1000)
	r, err := OpenReaderAt(bytes.NewReader(object), int64(len(object)), true)
	if err != nil || r.Kind() != KindSeekable || len(r.Frames()) < 10 {
		t.Fatalf("kind=%v frames=%d err=%v", r.Kind(), len(r.Frames()), err)
	}
	want := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	for _, from := range []int64{1, 2, 37, 38, 1234, 4998, 5000} {
		lines, err := r.ReadLines(t.Context(), from, 3)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range lines {
			if line.Number != from+int64(i) || line.Text != want[from-1+int64(i)] {
				t.Fatalf("from %d: got %+v want %q", from, line, want[from-1+int64(i)])
			}
		}
		if wantN := min(3, 5000-int(from)+1); len(lines) != wantN {
			t.Fatalf("from %d: %d lines, want %d", from, len(lines), wantN)
		}
	}
	tail, err := r.Tail(t.Context(), 4)
	if err != nil || len(tail) != 4 || tail[3].Number != 5000 || tail[3].Text != want[4999] {
		t.Fatalf("tail=%+v err=%v", tail, err)
	}
}

func TestReadersAgreeForAllKinds(t *testing.T) {
	data := append(sampleLog(3000), []byte("last line without newline")...)
	var legacy bytes.Buffer
	enc, _ := zstd.NewWriter(&legacy)
	enc.Write(data)
	enc.Close()
	object := seekable(t, data, 777)
	for name, r := range map[string]*Reader{
		"plain":    must(OpenReaderAt(bytes.NewReader(data), int64(len(data)), false)),
		"legacy":   must(OpenReaderAt(bytes.NewReader(legacy.Bytes()), int64(legacy.Len()), true)),
		"seekable": must(OpenReaderAt(bytes.NewReader(object), int64(len(object)), true)),
	} {
		total, err := r.TotalLines(t.Context())
		if err != nil || total != 3001 {
			t.Fatalf("%s total=%d err=%v", name, total, err)
		}
		tail, err := r.Tail(t.Context(), 2)
		wantFirstLine := int64(3000)
		if name == "plain" {
			wantFirstLine = 0
		}
		if err != nil || len(tail) != 2 || tail[1].Text != "last line without newline" || tail[0].Number != wantFirstLine {
			t.Fatalf("%s tail=%+v err=%v", name, tail, err)
		}
		lines, err := r.ReadLines(t.Context(), 1500, 1)
		if err != nil || lines[0].Text != "001500 INFO handled request in 0ms" {
			t.Fatalf("%s line=%+v err=%v", name, lines, err)
		}
	}
}

func must(r *Reader, err error) *Reader {
	if err != nil {
		panic(err)
	}
	return r
}

func TestScanResumesWithoutGaps(t *testing.T) {
	data := sampleLog(10000)
	object := seekable(t, data, 2048)
	r := must(OpenReaderAt(bytes.NewReader(object), int64(len(object)), true))
	match, _ := Matcher{Text: "ERROR"}.Compile()
	var lines []int64
	pos := Position{}
	for slices := 0; ; slices++ {
		rc, err := r.OpenAt(pos.Offset)
		if err != nil {
			t.Fatal(err)
		}
		res, err := Scan(t.Context(), rc, pos, ScanOptions{Query: match, MaxMatches: 7, MaxBytes: 50000})
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, hit := range res.Hits {
			lines = append(lines, hit.Line)
		}
		if res.Next == nil {
			break
		}
		pos = *res.Next
		if slices > 1000 {
			t.Fatal("scan did not progress")
		}
	}
	if len(lines) != 10000/97 {
		t.Fatalf("got %d hits, want %d", len(lines), 10000/97)
	}
	for i, line := range lines {
		if line != int64(97*(i+1)) {
			t.Fatalf("hit %d at line %d", i, line)
		}
	}
}

func TestScanContextLinesAndRedaction(t *testing.T) {
	data := []byte("a\nb\nuser 13812345678 password=hunter2 ERROR\nc\nd\n")
	redactor, err := NewRedactor([]string{"kv_secret"}, []RedactRule{{Name: "phone", Searchable: true, Pattern: `(1[3-9]\d)\d{4}(\d{4})`, Replacement: "${1}****${2}"}})
	if err != nil {
		t.Fatal(err)
	}
	match, _ := Matcher{Text: "13812345678"}.Compile()
	res, err := Scan(t.Context(), bytes.NewReader(data), Position{}, ScanOptions{Query: match, Redactor: redactor, Before: 2, After: 1})
	if err != nil || len(res.Hits) != 1 {
		t.Fatalf("searchable rule must match original text: %+v %v", res, err)
	}
	hit := res.Hits[0]
	if hit.Text != "user 138****5678 password=[REDACTED] ERROR" || len(hit.Before) != 2 || len(hit.After) != 1 || hit.After[0].Text != "c" {
		t.Fatalf("hit=%+v", hit)
	}
	secret, _ := Matcher{Regex: `password=hunter`}.Compile()
	res, err = Scan(t.Context(), bytes.NewReader(data), Position{}, ScanOptions{Query: secret, Redactor: redactor})
	if err != nil || len(res.Hits) != 0 {
		t.Fatalf("unsearchable secret was matchable: %+v", res)
	}
}

func TestPartialMaskAndSearchSemantics(t *testing.T) {
	data := []byte("call 13812345678 password=hunter2\nmail 13900001111\n")
	phone := RedactRule{Name: "phone", Searchable: true, Pattern: `1[3-9]\d{9}`, KeepPrefix: 3, KeepSuffix: 4}
	redactor, err := NewRedactor([]string{"kv_secret"}, []RedactRule{phone})
	if err != nil {
		t.Fatal(err)
	}
	scan := func(m Matcher) ScanResult {
		t.Helper()
		match, err := m.Compile()
		if err != nil {
			t.Fatal(err)
		}
		res, err := Scan(t.Context(), bytes.NewReader(data), Position{}, ScanOptions{Query: match, Redactor: redactor, After: 1})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	// The complete original phone number finds the line; output is masked.
	res := scan(Matcher{Text: "13812345678"})
	if len(res.Hits) != 1 || res.Hits[0].Text != "call 138****5678 password=[REDACTED]" || res.Hits[0].After[0].Text != "mail 139****1111" {
		t.Fatalf("literal phone: %+v", res.Hits)
	}
	// A regex cannot probe the masked middle digits...
	if res := scan(Matcher{Regex: `138\d{4}5678`}); len(res.Hits) != 0 {
		t.Fatalf("regex matched original text: %+v", res.Hits)
	}
	// ...but does see the masked form.
	if res := scan(Matcher{Regex: `138\*{4}5678`}); len(res.Hits) != 1 {
		t.Fatalf("regex on masked text: %+v", res.Hits)
	}
	// Secrets stay unsearchable by value.
	if res := scan(Matcher{Text: "hunter2"}); len(res.Hits) != 0 {
		t.Fatalf("secret matched: %+v", res.Hits)
	}
}

func TestKeepMasking(t *testing.T) {
	cases := []struct {
		rule RedactRule
		in   string
		want string
	}{
		{RedactRule{Pattern: `1[3-9]\d{9}`, KeepPrefix: 3, KeepSuffix: 4}, "a 13812345678 b 13900001111", "a 138****5678 b 139****1111"},
		{RedactRule{Pattern: `password=(?P<value>\S+)`, KeepPrefix: 2, KeepSuffix: 2}, "password=hunter2 x", "password=hu****r2 x"},
		{RedactRule{Pattern: `id=(?P<value>\w+)`, KeepPrefix: 2, KeepSuffix: 2}, "id=abcd", "id=****"},
		{RedactRule{Pattern: `名字:(?P<value>\p{Han}+)`, KeepPrefix: 1}, "名字:张三丰", "名字:张****"},
		{RedactRule{Pattern: `t(?P<value>\d+)?x`, KeepSuffix: 1}, "tx t12x", "tx t****2x"},
	}
	for _, c := range cases {
		c.rule.Name = "r"
		redactor, err := NewRedactor(nil, []RedactRule{c.rule})
		if err != nil {
			t.Fatal(err)
		}
		if got := redactor.Output("", c.in); got != c.want {
			t.Errorf("%s on %q = %q, want %q", c.rule.Pattern, c.in, got, c.want)
		}
	}
	if _, err := NewRedactor(nil, []RedactRule{{Name: "r", Pattern: "x", KeepPrefix: 1, Replacement: "y"}}); err == nil {
		t.Fatal("replacement with keepPrefix accepted")
	}
	if _, err := NewRedactor(nil, []RedactRule{{Name: "r", Pattern: "x", KeepSuffix: -1}}); err == nil {
		t.Fatal("negative keepSuffix accepted")
	}
}

func TestScanRejectsBinary(t *testing.T) {
	match, _ := Matcher{Text: "x"}.Compile()
	if _, err := Scan(t.Context(), bytes.NewReader(append([]byte("x"), make([]byte, 64)...)), Position{}, ScanOptions{Query: match}); err != ErrBinary {
		t.Fatalf("err=%v", err)
	}
}

func TestScanDeadlineReturnsCursor(t *testing.T) {
	match, _ := Matcher{Text: "nothing"}.Compile()
	if _, err := Scan(t.Context(), bytes.NewReader(sampleLog(100)), Position{}, ScanOptions{Query: match, Deadline: time.Now().Add(-time.Second)}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired deadline err=%v, want DeadlineExceeded", err)
	}
	// When MaxBytes stops mid-scan after making progress, Next advances cleanly.
	res, err := Scan(t.Context(), bytes.NewReader(sampleLog(100)), Position{}, ScanOptions{Query: match, MaxBytes: 128})
	if err != nil || res.Next == nil || res.Next.Offset == 0 || res.Next.Line <= 1 {
		t.Fatalf("res=%+v err=%v", res, err)
	}
}

func BenchmarkSeekableWrite(b *testing.B) {
	data := sampleLog(100000)
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		w, _ := NewSeekableWriter(io.Discard, 3, DefaultFrameSize)
		w.Write(data)
		w.Close()
	}
}

func BenchmarkScan(b *testing.B) {
	data := sampleLog(100000)
	match, _ := Matcher{Text: "ERROR"}.Compile()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		Scan(b.Context(), bytes.NewReader(data), Position{}, ScanOptions{Query: match, MaxMatches: 1 << 30})
	}
}

func BenchmarkTail(b *testing.B) {
	object := seekable(b, sampleLog(200000), DefaultFrameSize)
	r := must(OpenReaderAt(bytes.NewReader(object), int64(len(object)), true))
	for b.Loop() {
		r.Tail(b.Context(), 50)
	}
}

func TestScanFromPreservesContextAcrossPages(t *testing.T) {
	data := []byte("before\n\nERROR first\nERROR second\nERROR third\nlast\n")
	reader, err := OpenReaderAt(bytes.NewReader(data), int64(len(data)), false)
	if err != nil {
		t.Fatal(err)
	}
	matcher, err := (Matcher{Text: "ERROR"}).Compile()
	if err != nil {
		t.Fatal(err)
	}
	opts := ScanOptions{Query: matcher, Before: 2, After: 2}
	full, err := reader.ScanFrom(t.Context(), Position{}, opts)
	if err != nil || len(full.Hits) != 3 || len(full.Hits[0].After) != 2 {
		t.Fatalf("full scan: %+v, err: %v", full, err)
	}
	for _, maxMatches := range []int{1, 2} {
		opts.MaxMatches = maxMatches
		opts.MaxBytes = 24
		var hits []Hit
		for next := new(Position{}); next != nil; {
			page, err := reader.ScanFrom(t.Context(), *next, opts)
			if err != nil {
				t.Fatal(err)
			}
			hits = append(hits, page.Hits...)
			next = page.Next
		}
		if !reflect.DeepEqual(hits, full.Hits) {
			t.Fatalf("max matches %d: paged=%+v, full=%+v", maxMatches, hits, full.Hits)
		}
	}
}

func TestPlainTailPreservesTerminatedBlankLine(t *testing.T) {
	data := []byte("first\n\n")
	reader, err := OpenReaderAt(bytes.NewReader(data), int64(len(data)), false)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := reader.Tail(t.Context(), 1)
	if err != nil || len(lines) != 1 || lines[0].Number != 0 || lines[0].Text != "" {
		t.Fatalf("tail = %+v, error = %v", lines, err)
	}
}

func TestScanSummaryPreservesRedactedMatchSemantics(t *testing.T) {
	r, err := NewRedactor(nil, []RedactRule{{Name: "mask", Pattern: "hunter2", Replacement: "masked", Searchable: true}})
	if err != nil {
		t.Fatal(err)
	}
	for _, matcher := range []Matcher{{Text: "hunter2"}, {Text: "masked"}, {Regex: "hunter2"}, {Regex: "masked"}} {
		query, err := matcher.Compile()
		if err != nil {
			t.Fatal(err)
		}
		opts := ScanOptions{Query: query, Redactor: r, MaxMatches: 4}
		log := "miss\npassword=hunter2\nmiss\npassword=hunter2\n"
		content, err := Scan(t.Context(), strings.NewReader(log), Position{}, opts)
		if err != nil {
			t.Fatal(err)
		}
		opts.SummaryOnly = true
		summary, err := Scan(t.Context(), strings.NewReader(log), Position{}, opts)
		if err != nil || summary.Summary == nil || summary.Summary.Count != len(content.Hits) || len(summary.Hits) != 0 {
			t.Fatalf("matcher=%+v content=%+v summary=%+v err=%v", matcher, content, summary, err)
		}
		if n := len(content.Hits); n > 0 && (summary.Summary.FirstLine != content.Hits[0].Line || summary.Summary.LastLine != content.Hits[n-1].Line) {
			t.Fatalf("matcher=%+v summary=%+v content=%+v", matcher, summary.Summary, content.Hits)
		}
	}
}

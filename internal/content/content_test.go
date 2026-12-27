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
	"github.com/kochabx/strata/internal/strata"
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
	object := seekable(t, data, 777)
	for name, r := range map[string]*Reader{
		"plain":    must(OpenReaderAt(bytes.NewReader(data), int64(len(data)), false)),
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

func TestOpenReaderRequiresStrataArchiveIndexes(t *testing.T) {
	data := sampleLog(10)
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	stream := encoder.EncodeAll(data, nil)

	var indexed bytes.Buffer
	writer, err := NewSeekableWriter(&indexed, 1, len(data))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	tableSize := skippableHeader + 8 + footerSize
	frameSize := int(writer.Frames()[0].CompressedSize)
	unindexed := bytes.Join([][]byte{indexed.Bytes()[:frameSize], indexed.Bytes()[indexed.Len()-tableSize:]}, nil)

	for name, object := range map[string][]byte{"unindexed": unindexed, "stream": stream} {
		t.Run(name, func(t *testing.T) {
			if _, err := OpenReaderAt(bytes.NewReader(object), int64(len(object)), true); err == nil {
				t.Fatal("opened archive without required indexes")
			}
		})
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

func TestDecodeCloserDoubleCloseIsIdempotent(t *testing.T) {
	data := sampleLog(100)
	var compressed bytes.Buffer
	enc, err := zstd.NewWriter(&compressed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	rc, err := newDecodeCloser(io.NopCloser(bytes.NewReader(compressed.Bytes())))
	if err != nil {
		t.Fatal(err)
	}
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestProjectJSONAndScanFields(t *testing.T) {
	line := `{"ts":"2026-12-24T10:00:00Z","url":"/api/order","errno":500,"err":{"code":"E_TIMEOUT","detail":"big stack"},"secret":"dropme"}`
	got, ok := ProjectJSON(line, []string{"url", "errno", "err.code"})
	if !ok {
		t.Fatal("expected ProjectJSON ok=true")
	}
	if got["url"] != "/api/order" || got["errno"] != float64(500) {
		t.Fatalf("unexpected projected fields: %+v", got)
	}
	errObj, _ := got["err"].(map[string]any)
	if errObj["code"] != "E_TIMEOUT" {
		t.Fatalf("expected nested err.code=E_TIMEOUT, got %+v", got["err"])
	}
	if _, exists := got["secret"]; exists {
		t.Fatalf("unselected field leaked: %+v", got)
	}
	if _, ok := ProjectJSON("plain text line", []string{"url"}); ok {
		t.Fatal("expected non-JSON line to return ok=false")
	}

	q, err := Matcher{Text: "E_TIMEOUT"}.Compile()
	if err != nil {
		t.Fatal(err)
	}
	res, err := Scan(t.Context(), strings.NewReader(line+"\nplain E_TIMEOUT\n"), Position{}, ScanOptions{
		Query:  q,
		Fields: []string{"url", "err.code"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Hits) != 2 {
		t.Fatalf("expected 2 hits, got %+v", res.Hits)
	}
	if res.Hits[0].Text != "" || res.Hits[0].Fields["url"] != "/api/order" {
		t.Fatalf("expected structured fields on JSON hit: %+v", res.Hits[0])
	}
	if res.Hits[1].Text != "plain E_TIMEOUT" || len(res.Hits[1].Fields) != 0 {
		t.Fatalf("expected plain fallback on non-JSON hit: %+v", res.Hits[1])
	}
}

func TestExtractorAndAggregatorMonoid(t *testing.T) {
	ext, err := CompileExtractor(strata.AggregateSpec{
		GroupBy:    []string{"$file", "url", "errno"},
		TimeBucket: "5m",
		TimeField:  "ts",
	})
	if err != nil {
		t.Fatal(err)
	}
	vals, ok := ext.Extract(`{"ts":"2026-12-24T10:03:45Z","url":"/a","errno":500}`, ExtractMeta{File: "app.log"})
	if !ok || !reflect.DeepEqual(vals, []string{"app.log", "/a", "500", "2026-12-24T10:00:00Z"}) {
		t.Fatalf("unexpected extracted values: ok=%v vals=%v", ok, vals)
	}

	reExt, err := CompileExtractor(strata.AggregateSpec{
		ExtractRegex: `(?P<method>GET|POST) (?P<url>\S+) errno=(?P<errno>\d+)`,
	})
	if err != nil {
		t.Fatal(err)
	}
	reVals, ok := reExt.Extract(`POST /api/pay errno=429`, ExtractMeta{})
	if !ok || !reflect.DeepEqual(reVals, []string{"POST", "/api/pay", "429"}) {
		t.Fatalf("unexpected regex extracted values: ok=%v vals=%v", ok, reVals)
	}

	// Test maxGroups cap and Monoid Merge.
	a1 := NewAggregator([]string{"k"}, 2, true)
	a1.Add([]string{"a"}, "s-a1")
	a1.Add([]string{"a"}, "s-a2")
	a1.Add([]string{"b"}, "s-b")
	a1.Add([]string{"c"}, "s-c") // overflows maxGroups=2

	a2 := NewAggregator([]string{"k"}, 2, true)
	a2.Add([]string{"b"}, "s-b2")
	a2.Add([]string{"d"}, "s-d")

	merged := NewAggregator([]string{"k"}, 2, true)
	merged.Merge(a1.Snapshot(0))
	merged.Merge(a2.Snapshot(0))
	snap := merged.Snapshot(2)
	if snap.TotalMatched != 6 || !snap.GroupsTruncated || snap.OtherCount != 2 {
		t.Fatalf("unexpected merged snapshot: %+v", snap)
	}
	if len(snap.Buckets) != 2 || snap.Buckets[0].Count != 2 || snap.Buckets[1].Count != 2 {
		t.Fatalf("unexpected top buckets: %+v", snap.Buckets)
	}
}

func TestAggregateUnboundedByMaxMatches(t *testing.T) {
	var buf strings.Builder
	for i := range 1500 {
		fmt.Fprintf(&buf, `{"url":"/u/%d","errno":500}`+"\n", i%3)
	}
	ext, err := CompileExtractor(strata.AggregateSpec{GroupBy: []string{"url"}})
	if err != nil {
		t.Fatal(err)
	}
	aggRes, err := Scan(t.Context(), strings.NewReader(buf.String()), Position{}, ScanOptions{
		Aggregate: ext,
	})
	if err != nil {
		t.Fatal(err)
	}
	if aggRes.Aggregate == nil || aggRes.Aggregate.TotalMatched != 1500 || len(aggRes.Aggregate.Buckets) != 3 {
		t.Fatalf("Aggregate with nil Query should scan all 1500 lines, got %+v", aggRes.Aggregate)
	}
}

func TestAggregateWithRedactorCorruptingJSON(t *testing.T) {
	redactor, err := NewRedactor([]string{strata.RedactKVSecret}, nil)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Join([]string{
		`{"URL":"/api/login","token":null,"RESULT":{"errno":0}}`,
		`{"URL":"/api/login","token":12345,"RESULT":{"errno":0}}`,
		`{"URL":"/api/pay","password":{"a":1},"RESULT":{"errno":500}}`,
		`{"URL":"/api/pay","secret":null,"RESULT":{"errno":500}}`,
	}, "\n") + "\n"

	q, err := Matcher{Text: "/api/"}.Compile()
	if err != nil {
		t.Fatal(err)
	}
	ext, err := CompileExtractor(strata.AggregateSpec{
		GroupBy: []string{"URL", "RESULT.errno"},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := Scan(t.Context(), strings.NewReader(lines), Position{}, ScanOptions{
		Query:     q,
		Redactor:  redactor,
		Aggregate: ext,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Aggregate == nil || res.Aggregate.TotalMatched != 4 || len(res.Aggregate.Buckets) != 2 {
		t.Fatalf("expected 4 matched lines in 2 buckets, got %+v", res.Aggregate)
	}

	// Grouping directly by a secret field or URL containing a secret must stay redacted.
	secretLines := strings.Join([]string{
		`{"URL":"/api/a?token=supersecret","token":"hunter2","RESULT":{"errno":0}}`,
		`{"URL":"/api/a?token=supersecret","token":null,"RESULT":{"errno":0}}`,
	}, "\n") + "\n"
	secretExt, err := CompileExtractor(strata.AggregateSpec{
		GroupBy: []string{"URL", "token"},
	})
	if err != nil {
		t.Fatal(err)
	}
	secretRes, err := Scan(t.Context(), strings.NewReader(secretLines), Position{}, ScanOptions{
		Redactor:      redactor,
		Aggregate:     secretExt,
		IncludeSample: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if secretRes.Aggregate == nil || secretRes.Aggregate.TotalMatched != 2 {
		t.Fatalf("expected 2 matched lines, got %+v", secretRes.Aggregate)
	}
	for _, b := range secretRes.Aggregate.Buckets {
		if strings.Contains(b.Values[0], "supersecret") || strings.Contains(b.Values[1], "hunter2") {
			t.Fatalf("secret leaked in bucket values: %+v", b.Values)
		}
		if strings.Contains(b.Sample, "supersecret") || strings.Contains(b.Sample, "hunter2") {
			t.Fatalf("secret leaked in sample: %q", b.Sample)
		}
	}
}

func TestAggregateTruncatedAndPrefixedJSON(t *testing.T) {
	ext, err := CompileExtractor(strata.AggregateSpec{
		GroupBy: []string{"URL", "RESULT.errno"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Line exceeding MaxLineBytes (256 KiB): fields before truncation must still be extracted.
	hugePadding := strings.Repeat("x", MaxLineBytes+1024)
	truncatedLine := `{"URL":"/api/huge","RESULT":{"errno":502},"payload":"` + hugePadding + `"}` + "\n"
	prefixedLine := `2026-12-25 16:00:00 INFO {"URL":"/api/prefixed","RESULT":{"errno":0}}` + "\n"

	res, err := Scan(t.Context(), strings.NewReader(truncatedLine+prefixedLine), Position{}, ScanOptions{
		Aggregate: ext,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Aggregate == nil || res.Aggregate.TotalMatched != 2 || len(res.Aggregate.Buckets) != 2 {
		t.Fatalf("expected 2 buckets from truncated and prefixed lines, got %+v", res.Aggregate)
	}
}

func TestAggregateTimeBucketAndParseTimestamp(t *testing.T) {
	// 1. Explicit time_field=REQUEST_DATE
	extExplicit, err := CompileExtractor(strata.AggregateSpec{
		GroupBy:    []string{"URL"},
		TimeBucket: "5m",
		TimeField:  "REQUEST_DATE",
	})
	if err != nil {
		t.Fatal(err)
	}
	vals, ok := extExplicit.Extract(`{"URL":"/a","REQUEST_DATE":"2026-12-25 16:03:45+08:00"}`, ExtractMeta{})
	if !ok || !reflect.DeepEqual(vals, []string{"/a", "2026-12-25T08:00:00Z"}) {
		t.Fatalf("explicit REQUEST_DATE failed: ok=%v vals=%v", ok, vals)
	}

	// 2. time_bucket without time_field or source config fails fast with ErrInvalidInput.
	if _, err := CompileExtractor(strata.AggregateSpec{
		GroupBy:    []string{"URL"},
		TimeBucket: "1h",
	}); !errors.Is(err, strata.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput without time_field, got %v", err)
	}

	// 3. Per-source TimeConfig resolves REQUEST_DATE + layout and ignores numeric "time": 0.045.
	extSource, err := CompileExtractorWithSources(strata.AggregateSpec{
		GroupBy:    []string{"URL"},
		TimeBucket: "1h",
	}, map[string]strata.TimeConfig{
		"gateway": {Field: "REQUEST_DATE", Layout: "2006-01-02 15:04:05"},
	})
	if err != nil {
		t.Fatal(err)
	}
	vals, ok = extSource.Extract(`{"URL":"/b","time":0.045,"REQUEST_DATE":"2026-12-25 16:45:10"}`, ExtractMeta{Source: "gateway"})
	if !ok || !reflect.DeepEqual(vals, []string{"/b", "2026-12-25T16:00:00Z"}) {
		t.Fatalf("source-configured REQUEST_DATE failed: ok=%v vals=%v", ok, vals)
	}

	// 4. extract_regex with named capture group (?P<ts>...) and explicit TimeField.
	reExt, err := CompileExtractor(strata.AggregateSpec{
		ExtractRegex: `^(?P<ts>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) \S+ URL=(?P<url>\S+)`,
		TimeBucket:   "15m",
		TimeField:    "ts",
	})
	if err != nil {
		t.Fatal(err)
	}
	vals, ok = reExt.Extract(`2026-12-25 16:22:00 INFO URL=/d`, ExtractMeta{})
	if !ok || !reflect.DeepEqual(vals, []string{"2026-12-25 16:22:00", "/d", "2026-12-25T16:15:00Z"}) {
		t.Fatalf("extract_regex with named ts group failed: ok=%v vals=%v", ok, vals)
	}

	// 4. parseTimestamp formats
	cases := []struct {
		raw  string
		want string
	}{
		{"2026-12-25T16:03:45Z", "2026-12-25T16:03:45Z"},
		{"2026-12-25 16:03:45.123+08:00", "2026-12-25T08:03:45Z"},
		{"2026-12-25T16:03:45-0700", "2026-12-25T23:03:45Z"},
		{"2026-12-25 16:03:45-0700", "2026-12-25T23:03:45Z"},
		{"2026-12-25 16:03:45", "2026-12-25T16:03:45Z"},
		{"2026/12/25 16:03:45", "2026-12-25T16:03:45Z"},
		{"25/Dec/2026:16:03:45 +0000", "2026-12-25T16:03:45Z"},
		{"1798189060", "2026-12-25T08:57:40Z"},
		{"1798189060123", "2026-12-25T08:57:40Z"},
		{"1798189060123456", "2026-12-25T08:57:40Z"},
		{"1798189060123456789", "2026-12-25T08:57:40Z"},
		{"1798189060.5", "2026-12-25T08:57:40Z"},
	}
	for _, tc := range cases {
		got, ok := parseTimestamp(tc.raw)
		if !ok {
			t.Fatalf("parseTimestamp(%q) failed", tc.raw)
		}
		if gotStr := got.UTC().Truncate(time.Second).Format(time.RFC3339); gotStr != tc.want {
			t.Fatalf("parseTimestamp(%q) = %s, want %s", tc.raw, gotStr, tc.want)
		}
	}
}

func TestScanFieldsWithRedactorPrefixedAndTruncatedJSON(t *testing.T) {
	redactor, err := NewRedactor([]string{strata.RedactKVSecret}, nil)
	if err != nil {
		t.Fatal(err)
	}
	hugePadding := strings.Repeat("x", MaxLineBytes+1024)
	lines := strings.Join([]string{
		`{"URL":"/api/login","token":null,"RESULT":{"errno":0}}`,
		`2026-12-25 16:00:00 INFO {"URL":"/api/pay","token":"secret123","RESULT":{"errno":500}}`,
		`{"URL":"/api/huge","RESULT":{"errno":502},"payload":"` + hugePadding + `"}`,
	}, "\n") + "\n"

	q, err := Matcher{Text: "/api/"}.Compile()
	if err != nil {
		t.Fatal(err)
	}
	res, err := Scan(t.Context(), strings.NewReader(lines), Position{}, ScanOptions{
		Query:    q,
		Redactor: redactor,
		Fields:   []string{"URL", "token", "RESULT.errno"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Hits) != 3 {
		t.Fatalf("expected 3 hits, got %+v", res.Hits)
	}
	for i, hit := range res.Hits {
		if len(hit.Fields) == 0 || hit.Text != "" {
			t.Fatalf("hit %d should have projected fields without raw text: %+v", i, hit)
		}
	}
	if res.Hits[1].Fields["token"] == "secret123" {
		t.Fatalf("secret leaked in projected fields: %+v", res.Hits[1].Fields)
	}
	if res.Hits[2].Fields["URL"] != "/api/huge" {
		t.Fatalf("truncated JSON hit missing URL: %+v", res.Hits[2].Fields)
	}
}

func TestChunkPreScanEdgeCases(t *testing.T) {
	redactor, err := NewRedactor([]string{strata.RedactKVSecret}, []RedactRule{
		{Name: "phone", Searchable: true, Pattern: `1[3-9]\d{9}`, KeepPrefix: 3, KeepSuffix: 4},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Build a payload spanning multiple 64 KiB bufio chunks with:
	// - long lines (> 64 KiB)
	// - matches near buffer boundaries
	// - matches inside unsearchable secrets (must NOT match)
	// - matches inside searchable phone numbers (MUST match)
	var b strings.Builder
	for i := 1; i <= 3000; i++ {
		switch {
		case i == 100 || i == 1500 || i == 2999:
			fmt.Fprintf(&b, "%05d needle-hit phone=13812345678\n", i)
		case i == 200 || i == 2000:
			fmt.Fprintf(&b, "%05d password=needle-hit\n", i)
		case i == 700:
			// > 64 KiB line with match at the end
			b.WriteString(strings.Repeat("a", 70*1024))
			b.WriteString(" needle-hit\n")
		case i == 1200:
			// > 64 KiB line with no match
			b.WriteString(strings.Repeat("b", 70*1024))
			b.WriteByte('\n')
		default:
			fmt.Fprintf(&b, "%05d INFO ordinary log line number %d\n", i, i)
		}
	}
	payload := b.String()

	for _, needle := range []string{"needle-hit", "13812345678", "not-present"} {
		q, err := Matcher{Text: needle}.Compile()
		if err != nil {
			t.Fatal(err)
		}
		for _, withRedactor := range []*Redactor{nil, redactor} {
			// Full content scan
			want, err := Scan(t.Context(), strings.NewReader(payload), Position{}, ScanOptions{
				Query:      q,
				Redactor:   withRedactor,
				MaxMatches: 1000,
			})
			if err != nil {
				t.Fatal(err)
			}
			// Paged with MaxBytes (smaller than 64 KiB)
			pagedHits := []Hit{}
			pos := Position{}
			for {
				res, err := Scan(t.Context(), strings.NewReader(payload[pos.Offset:]), pos, ScanOptions{
					Query:      q,
					Redactor:   withRedactor,
					MaxMatches: 1000,
					MaxBytes:   16 * 1024,
				})
				if err != nil {
					t.Fatal(err)
				}
				pagedHits = append(pagedHits, res.Hits...)
				if res.Next == nil {
					break
				}
				pos = *res.Next
			}
			if !reflect.DeepEqual(pagedHits, want.Hits) {
				t.Fatalf("needle=%q paged hits mismatch: got %d want %d", needle, len(pagedHits), len(want.Hits))
			}
		}
	}
}

func TestScanStreamAndAggregateStreamMatchSeekableReader(t *testing.T) {
	data := sampleLog(5000)
	object := seekable(t, data, 1024)
	r := must(OpenReaderAt(bytes.NewReader(object), int64(len(object)), true))

	q, err := Matcher{Text: "ERROR"}.Compile()
	if err != nil {
		t.Fatal(err)
	}
	opts := ScanOptions{Query: q, Before: 1, After: 1, MaxMatches: 1000}
	want, err := r.ScanFrom(t.Context(), Position{}, opts)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ScanStream(t.Context(), io.NopCloser(bytes.NewReader(object)), true, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Hits, want.Hits) || got.Scanned != want.Scanned {
		t.Fatalf("ScanStream mismatch: got=%d/%d want=%d/%d", len(got.Hits), got.Scanned, len(want.Hits), want.Scanned)
	}

	ext, err := CompileExtractor(strata.AggregateSpec{ExtractRegex: `^(?P<seq>\d+) (?P<level>\w+)`})
	if err != nil {
		t.Fatal(err)
	}
	aggOpts := ScanOptions{Query: q, Aggregate: ext, MaxGroups: 100}
	wantAgg, err := r.ScanAggregateFrom(t.Context(), Position{}, aggOpts)
	if err != nil {
		t.Fatal(err)
	}
	gotAgg, err := ScanAggregateStream(t.Context(), io.NopCloser(bytes.NewReader(object)), true, aggOpts)
	if err != nil {
		t.Fatal(err)
	}
	if gotAgg.Scanned != wantAgg.Scanned || gotAgg.Aggregate.TotalMatched != wantAgg.Aggregate.TotalMatched {
		t.Fatalf("ScanAggregateStream mismatch: got=%+v want=%+v", gotAgg.Aggregate, wantAgg.Aggregate)
	}
}

type countingReaderAt struct {
	io.ReaderAt
	reads int
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.reads++
	return c.ReaderAt.ReadAt(p, off)
}

func TestTwoLevelBloomSkipsFrames(t *testing.T) {
	var raw bytes.Buffer
	var sw *SeekableWriter
	sw, err := NewSeekableWriter(&bytes.Buffer{}, 1, 8<<10)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	sw, err = NewSeekableWriter(&out, 1, 8<<10)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2000 {
		if i == 1500 {
			line := "2026-12-26 INFO unique-needle-10.244.3.106 ok\n"
			raw.WriteString(line)
			_, _ = sw.Write([]byte(line))
		} else {
			line := fmt.Sprintf("2026-12-26 INFO ordinary log line number %06d status=200\n", i)
			raw.WriteString(line)
			_, _ = sw.Write([]byte(line))
		}
	}
	if err := sw.Close(); err != nil {
		t.Fatal(err)
	}
	fileBloom := sw.FileBloom()
	if !BloomMayContainLiteral(fileBloom, []byte("10.244.3.106")) {
		t.Fatal("file bloom falsely rejected present IP")
	}
	if BloomMayContainLiteral(fileBloom, []byte("99.99.99.999")) {
		t.Fatal("file bloom failed to reject absent IP")
	}

	cra := &countingReaderAt{ReaderAt: bytes.NewReader(out.Bytes())}
	r, err := OpenReaderAt(cra, int64(out.Len()), true)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.FrameBlooms()) != len(r.Frames()) || len(r.Frames()) < 5 {
		t.Fatalf("expected frame blooms for multi-frame archive, frames=%d blooms=%d", len(r.Frames()), len(r.FrameBlooms()))
	}
	cra.reads = 0
	q, _ := Matcher{Text: "10.244.3.106"}.Compile()
	res, err := r.ScanFrom(t.Context(), Position{}, ScanOptions{Query: q, MaxMatches: 10})
	if err != nil || len(res.Hits) != 1 || res.Hits[0].Line != 1501 {
		t.Fatalf("expected 1 hit at line 1501, got res=%+v err=%v", res, err)
	}
	if cra.reads >= len(r.Frames()) {
		t.Fatalf("expected frame bloom to skip frames, reads=%d totalFrames=%d", cra.reads, len(r.Frames()))
	}
}

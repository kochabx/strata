package content

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

// A hint must never skip a line its regex matches, or a secret would leak.
func TestHintsNeverHideMatches(t *testing.T) {
	patterns := []string{
		`1[3-9]\d{9}`,
		`password=(?P<value>\S+)`,
		`(?i)secret|token`,
		`(?i)(?:ab|cd)+x`,
		`x?`,
		`[a-z]+@corp\.com`,
		`(?i)kelvin|stack`,
		`日志\d+`,
	}
	for _, rule := range BuiltinRules {
		patterns = append(patterns, rule.Pattern)
	}
	words := []string{
		"Bearer ", "BEARER ", "bEaReR ", "password=", "PASSWD: ", "Token=", "api-key:", "ACCESS_KEY=",
		"AKIAABCDEFGHIJKLMNOP", "ASIA0123456789ABCDEF", "-----BEGIN RSA PRIVATE KEY-----", "13812345678",
		"secret", "SeCrEt", "Kelvin", "ſtack", "ſecret", "日志42", "user@corp.com", "abcdx", "CDABX",
		"hunter2", "abcdefghijkl", " ", "\"", "'", "=", ":", "x",
	}
	rng := rand.New(rand.NewPCG(7, 9))
	for _, pattern := range patterns {
		re := regexp.MustCompile(pattern)
		h := newHint(pattern)
		for range 3000 {
			var b strings.Builder
			for range 1 + rng.IntN(6) {
				b.WriteString(words[rng.IntN(len(words))])
			}
			line := b.String()
			var view foldView
			if re.MatchString(line) && !h.may([]byte(line), &view) {
				t.Fatalf("hint %+v for %q skipped matching line %q", h, pattern, line)
			}
		}
	}
	if h := newHint(`(?i)bearer\s+\S+`); !h.fold || len(h.lits) != 1 || string(h.lits[0]) != "bearer" {
		t.Fatalf("bearer hint = %+v", h)
	}
	if h := newHint(`x*`); h.lits != nil {
		t.Fatalf("optional pattern must have no hint: %+v", h)
	}
}

func TestRedactorOutputUnchangedByHints(t *testing.T) {
	redactor, err := NewRedactor([]string{"bearer", "kv_secret", "aws_key", "private_key"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{
		"Authorization: BEARER abcdefghijk",
		"PASSWORD = hunter2 and token:xyz",
		"KEY",
		"id=AKIAABCDEFGHIJKLMNOP ok",
		"plain line without secrets",
	} {
		want := line
		for _, rule := range redactor.rules {
			want = rule.re.ReplaceAllString(want, rule.Replacement)
		}
		if got := redactor.Output("", line); got != want {
			t.Fatalf("Output(%q) = %q, want %q", line, got, want)
		}
	}
}

// Text search matches the raw line and the masked line both, so text that
// only exists after masking is never found.
func TestLiteralSearchNeedsRawAndMaskedText(t *testing.T) {
	data := []byte("before\nAuthorization: Bearer abcdefghijkl\nafter password=hunter2\n")
	redactor, err := NewRedactor([]string{"bearer", "kv_secret"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	scan := func(text string, before, after int) ScanResult {
		t.Helper()
		match, _ := Matcher{Text: text}.Compile()
		res, err := Scan(t.Context(), bytes.NewReader(data), Position{}, ScanOptions{Query: match, Redactor: redactor, Before: before, After: after})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	for _, text := range []string{"[REDACTED]", "abcdefghijkl", "hunter2"} {
		if res := scan(text, 0, 0); len(res.Hits) != 0 {
			t.Fatalf("%q found: %+v", text, res.Hits)
		}
	}
	res := scan("Authorization", 1, 1)
	if len(res.Hits) != 1 {
		t.Fatalf("hits=%+v", res.Hits)
	}
	hit := res.Hits[0]
	if hit.Text != "Authorization: Bearer [REDACTED]" || hit.Before[0].Text != "before" || hit.After[0].Text != "after password=[REDACTED]" {
		t.Fatalf("hit=%+v", hit)
	}
	// Context lines that are themselves secrets are masked too.
	res = scan("before", 0, 2)
	if len(res.Hits) != 1 || res.Hits[0].After[0].Text != "Authorization: Bearer [REDACTED]" || res.Hits[0].After[1].Text != "after password=[REDACTED]" {
		t.Fatalf("after context=%+v", res.Hits)
	}
	res = scan("after", 2, 0)
	if len(res.Hits) != 1 || res.Hits[0].Before[1].Text != "Authorization: Bearer [REDACTED]" {
		t.Fatalf("before context=%+v", res.Hits)
	}
}

// Before-context kept across many lines is the last N lines, in order.
func TestBeforeContextRingOrder(t *testing.T) {
	var b bytes.Buffer
	for i := 1; i <= 20; i++ {
		fmt.Fprintf(&b, "line %d\n", i)
	}
	b.WriteString("hit\n")
	match, _ := Matcher{Text: "hit"}.Compile()
	res, err := Scan(t.Context(), bytes.NewReader(b.Bytes()), Position{}, ScanOptions{Query: match, Before: 3})
	if err != nil || len(res.Hits) != 1 {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	var got []string
	for _, l := range res.Hits[0].Before {
		got = append(got, fmt.Sprintf("%d:%s", l.Number, l.Text))
	}
	if strings.Join(got, ",") != "18:line 18,19:line 19,20:line 20" {
		t.Fatalf("before=%v", got)
	}
}

func TestFrameStreamMatchesRawAtEveryOffset(t *testing.T) {
	raw := sampleLog(3000)
	object := seekable(t, raw, 4<<10)
	reader := must(OpenReaderAt(bytes.NewReader(object), int64(len(object)), true))
	if reader.Kind() != KindSeekable || len(reader.Frames()) < 20 {
		t.Fatalf("kind=%v frames=%d", reader.Kind(), len(reader.Frames()))
	}
	for _, offset := range []int64{0, 1, 4095, 4096, 4097, int64(len(raw)) / 2, int64(len(raw)) - 1, int64(len(raw)), int64(len(raw)) + 10} {
		src, err := reader.OpenAt(offset)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(src)
		src.Close()
		want := raw[min(offset, int64(len(raw))):]
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("offset %d: %d bytes, want %d, err=%v", offset, len(got), len(want), err)
		}
	}
}

func TestFrameStreamCloseEarlyAndErrors(t *testing.T) {
	raw := sampleLog(3000)
	object := seekable(t, raw, 4<<10)
	reader := must(OpenReaderAt(bytes.NewReader(object), int64(len(object)), true))
	src, err := reader.OpenAt(0)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 100)
	if _, err := io.ReadFull(src, buf); err != nil || !bytes.Equal(buf, raw[:100]) {
		t.Fatalf("read=%q err=%v", buf, err)
	}
	src.Close()
	src.Close()

	// A failing range read surfaces as a read error.
	failing := failAfter{r: bytes.NewReader(object), limit: int64(len(object)) / 2}
	reader = must(OpenReaderAt(failing, int64(len(object)), true))
	src, err = reader.OpenAt(0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(src); !errors.Is(err, errBrokenObject) {
		t.Fatalf("err=%v", err)
	}
	src.Close()
}

var errBrokenObject = errors.New("broken object")

// failAfter fails reads that start past limit (the seek table at the end
// stays readable).
type failAfter struct {
	r     io.ReaderAt
	limit int64
}

func (f failAfter) ReadAt(p []byte, off int64) (int, error) {
	if off > f.limit && off+int64(len(p)) < f.limit*2-64 {
		return 0, errBrokenObject
	}
	return f.r.ReadAt(p, off)
}

// The regex pre-filter must never change results: scanning with it equals
// scanning every line, with and without redaction, including patterns that
// target mask text and lines with invalid UTF-8 or folding specials.
func TestRegexPrefilterMatchesFullScan(t *testing.T) {
	redactors := map[string]*Redactor{"none": nil}
	for name, rules := range map[string][]RedactRule{
		"builtins": nil,
		"keep":     {{Name: "phone", Pattern: `1[3-9]\d{9}`, KeepPrefix: 3, KeepSuffix: 4, Searchable: true}},
		"join":     {{Name: "join", Pattern: `(ab)XY(cd)`, Replacement: "${1}${2}"}},
		"inject":   {{Name: "inject", Pattern: `zz\d+`, Replacement: "needle"}},
		"opaque":   {{Name: "opaque", Pattern: `\d{3}`, Replacement: "[N]"}},
	} {
		builtins := []string{"bearer", "kv_secret", "aws_key", "private_key"}
		if name != "builtins" {
			builtins = nil
		}
		r, err := NewRedactor(builtins, rules)
		if err != nil {
			t.Fatal(err)
		}
		redactors[name] = r
	}
	patterns := []string{
		`needle`, `(?i)NEEDLE \d+`, `abcd`, `\*{4}`, `138\*+5678`, `REDACTED`, `(?i)redacted`, `\?x`,
		`\[N\]`, `needle|token`, `(?i)kelvin`, `ſtack`, `x?`, `\d+ failed`, `order=\d+ needle`,
	}
	words := []string{
		"needle ", "NEEDLE 7 ", "abXYcd", "ab", "cd", "13812345678", "password=hunter2 ", "Bearer abcdefghijkl ",
		"zz42", "\xff", "x", "Kelvin", "ſtack", "[REDACTED]", "****", "order=5 ", "failed", "1 ", "token:", "日志",
	}
	rng := rand.New(rand.NewPCG(3, 4))
	var b bytes.Buffer
	for range 1500 {
		for range 1 + rng.IntN(5) {
			b.WriteString(words[rng.IntN(len(words))])
		}
		b.WriteByte('\n')
	}
	data := b.Bytes()
	for name, redactor := range redactors {
		for _, pattern := range patterns {
			filtered, err := Matcher{Regex: pattern}.Compile()
			if err != nil {
				t.Fatal(err)
			}
			unfiltered := *filtered
			unfiltered.hint = hint{}
			scan := func(q *Query) ScanResult {
				res, err := Scan(t.Context(), bytes.NewReader(data), Position{}, ScanOptions{
					Query: q, Redactor: redactor, Before: 1, After: 1, MaxMatches: 1 << 20,
				})
				if err != nil {
					t.Fatal(err)
				}
				return res
			}
			want, got := scan(&unfiltered), scan(filtered)
			if fmt.Sprint(want.Hits) != fmt.Sprint(got.Hits) {
				t.Fatalf("redactor=%s pattern=%q: %d hits with pre-filter, %d without", name, pattern, len(got.Hits), len(want.Hits))
			}
		}
	}
}

type cancelableFrameSource struct {
	started chan struct{}
	stopped chan error
}

func (r cancelableFrameSource) ReadAt([]byte, int64) (int, error) {
	return 0, errors.New("expected contextual read")
}

func (r cancelableFrameSource) ReadAtContext(ctx context.Context, _ []byte, _ int64) (int, error) {
	close(r.started)
	<-ctx.Done()
	r.stopped <- ctx.Err()
	return 0, ctx.Err()
}

func TestFrameStreamCancelsInflightRead(t *testing.T) {
	for _, mode := range []string{"close", "request cancelled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			source := cancelableFrameSource{make(chan struct{}), make(chan error, 1)}
			stream := newFrameStream(ctx, source, []Frame{{CompressedSize: 1}}, 0)
			defer stream.Close()
			select {
			case <-source.started:
			case <-time.After(time.Second):
				t.Fatal("frame read did not start")
			}
			if mode == "close" {
				stream.Close()
			} else {
				cancel()
			}
			select {
			case err := <-source.stopped:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("read error: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("frame read stayed active after cancellation")
			}
		})
	}
}

func BenchmarkFrameDecodeScheduling(b *testing.B) {
	raw := sampleLog(160_000)
	object := seekable(b, raw, 128<<10)
	backing := bytes.NewReader(object)
	reader := must(OpenReaderAt(backing, int64(len(object)), true))
	for _, policy := range []string{"per-frame", "workers-per-query", "shared-workers"} {
		b.Run(policy, func(b *testing.B) {
			const clients = 4
			startWorkers := func() (func(func()), func()) {
				queue := make(chan func(), prefetchFrames)
				var wg sync.WaitGroup
				for range 4 {
					wg.Go(func() {
						for work := range queue {
							work()
						}
					})
				}
				return func(work func()) { queue <- work }, func() { close(queue); wg.Wait() }
			}
			var shared func(func())
			if policy == "shared-workers" {
				submit, stop := startWorkers()
				shared = submit
				defer stop()
			}
			b.SetBytes(int64(clients * len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				var wg sync.WaitGroup
				for range clients {
					wg.Go(func() {
						submit := shared
						if policy == "workers-per-query" {
							local, stop := startWorkers()
							submit = local
							defer stop()
						}
						stream := newScheduledFrameStream(b.Context(), backing, reader.Frames(), 0, submit)
						n, err := io.Copy(io.Discard, stream)
						stream.Close()
						if err != nil || n != int64(len(raw)) {
							b.Errorf("read %d of %d: %v", n, len(raw), err)
						}
					})
				}
				wg.Wait()
			}
		})
	}
}

func TestFrameStreamWithOutOfOrderDecode(t *testing.T) {
	raw := sampleLog(6000)
	object := seekable(t, raw, 4<<10)
	backing := bytes.NewReader(object)
	reader := must(OpenReaderAt(backing, int64(len(object)), true))
	var sequence int
	var wg sync.WaitGroup
	scheduled := newScheduledFrameStream(t.Context(), backing, reader.Frames(), 0, func(job func()) {
		sequence++
		slow := sequence%2 == 0
		wg.Go(func() {
			if slow {
				time.Sleep(time.Millisecond)
			}
			job()
		})
	})
	data, err := io.ReadAll(scheduled)
	scheduled.Close()
	if err != nil || !bytes.Equal(data, raw) {
		t.Fatalf("out-of-order decode: got %d bytes, want %d, err %v", len(data), len(raw), err)
	}
	wg.Wait()
}

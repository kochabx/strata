package content

import (
	"bytes"
	"fmt"
	"testing"
)

// benchLog is ~32 MiB of synthetic service logs with occasional secrets and
// phone numbers; "needle-7f3a" appears on a handful of lines.
var benchLog = func() []byte {
	var b bytes.Buffer
	for i := 0; b.Len() < 32<<20; i++ {
		switch {
		case i%250000 == 0:
			fmt.Fprintf(&b, "2026-12-03T10:00:00Z ERROR order=%d needle-7f3a failed\n", i)
		case i%997 == 0:
			fmt.Fprintf(&b, "2026-12-03T10:00:00Z INFO login user=u%d password=hunter2 phone=13812345678\n", i)
		case i%1009 == 0:
			fmt.Fprintf(&b, "2026-12-03T10:00:00Z DEBUG call Authorization: Bearer abcdefghijklmnop%d\n", i)
		default:
			fmt.Fprintf(&b, "2026-12-03T10:00:00Z INFO request id=%d path=/api/v1/orders status=200 took=%dms\n", i, i%500)
		}
	}
	return b.Bytes()
}()

func benchRedactor(b *testing.B) *Redactor {
	r, err := NewRedactor([]string{"bearer", "kv_secret", "aws_key", "private_key"}, []RedactRule{
		{Name: "phone", Pattern: `1[3-9]\d{9}`, KeepPrefix: 3, KeepSuffix: 4, Searchable: true},
	})
	if err != nil {
		b.Fatal(err)
	}
	return r
}

func BenchmarkScanModes(b *testing.B) {
	for _, tc := range []struct {
		name    string
		matcher Matcher
		redact  bool
	}{
		{"text/plain", Matcher{Text: "needle-7f3a"}, false},
		{"text/redact", Matcher{Text: "needle-7f3a"}, true},
		{"regex/plain", Matcher{Regex: `needle-[0-9a-f]+ failed`}, false},
		{"regex/redact", Matcher{Regex: `needle-[0-9a-f]+ failed`}, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			match, err := tc.matcher.Compile()
			if err != nil {
				b.Fatal(err)
			}
			opts := ScanOptions{Query: match, Source: "app", MaxMatches: 100}
			if tc.redact {
				opts.Redactor = benchRedactor(b)
			}
			b.SetBytes(int64(len(benchLog)))
			for b.Loop() {
				result, err := Scan(b.Context(), bytes.NewReader(benchLog), Position{}, opts)
				if err != nil || len(result.Hits) == 0 {
					b.Fatalf("hits=%d err=%v", len(result.Hits), err)
				}
			}
		})
	}
}

func BenchmarkDenseScanSummary(b *testing.B) {
	log := bytes.Repeat([]byte("ERROR "+string(bytes.Repeat([]byte("x"), 1024))+"\n"), 1000)
	match, err := (Matcher{Text: "ERROR"}).Compile()
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		summary bool
	}{{"content", false}, {"summary", true}} {
		b.Run(tc.name, func(b *testing.B) {
			opts := ScanOptions{Query: match, MaxMatches: 1000, SummaryOnly: tc.summary}
			b.SetBytes(int64(len(log)))
			b.ReportAllocs()
			for b.Loop() {
				result, err := Scan(b.Context(), bytes.NewReader(log), Position{}, opts)
				if err != nil {
					b.Fatal(err)
				}
				if tc.summary {
					if result.Summary == nil || result.Summary.Count != 1000 || len(result.Hits) != 0 {
						b.Fatal("invalid summary")
					}
				} else if len(result.Hits) != 1000 {
					b.Fatal("invalid content result")
				}
			}
		})
	}
}

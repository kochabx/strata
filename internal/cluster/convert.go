package cluster

import (
	pb "github.com/kochabx/strata/internal/cluster/clusterpb"
	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Conversions between the wire contract (clusterpb) and the shared model.

func fileToPB(f strata.FileInfo) *pb.FileInfo {
	out := &pb.FileInfo{Source: f.Source, Name: f.Name, Size: f.Size, BirthTime: f.BirthTime, Fingerprint: f.Fingerprint}
	if !f.ModifyTime.IsZero() {
		out.ModifyTime = timestamppb.New(f.ModifyTime)
	}
	return out
}

func fileFromPB(f *pb.FileInfo, machineID string) strata.FileInfo {
	out := strata.FileInfo{
		Location:    strata.LocationLocal,
		MachineID:   machineID,
		Source:      f.GetSource(),
		Name:        f.GetName(),
		Size:        f.GetSize(),
		BirthTime:   f.GetBirthTime(),
		Fingerprint: f.GetFingerprint(),
	}
	if f.GetModifyTime() != nil {
		out.ModifyTime = f.GetModifyTime().AsTime()
	}
	return out
}

func rulesToPB(rules []strata.RedactRule) []*pb.RedactRule {
	out := make([]*pb.RedactRule, len(rules))
	for i, r := range rules {
		out[i] = &pb.RedactRule{
			Name:        r.Name,
			Pattern:     r.Pattern,
			Replacement: r.Replacement,
			KeepPrefix:  int32(r.KeepPrefix),
			KeepSuffix:  int32(r.KeepSuffix),
			Sources:     r.Sources,
			Searchable:  r.Searchable,
		}
	}
	return out
}

func rulesFromPB(rules []*pb.RedactRule) []strata.RedactRule {
	if len(rules) == 0 {
		return nil
	}
	out := make([]strata.RedactRule, len(rules))
	for i, r := range rules {
		out[i] = strata.RedactRule{
			Name:        r.GetName(),
			Pattern:     r.GetPattern(),
			Replacement: r.GetReplacement(),
			KeepPrefix:  int(r.GetKeepPrefix()),
			KeepSuffix:  int(r.GetKeepSuffix()),
			Sources:     r.GetSources(),
			Searchable:  r.GetSearchable(),
		}
	}
	return out
}

func positionToPB(p strata.ScanPosition) *pb.ScanPosition {
	return &pb.ScanPosition{Offset: p.Offset, Line: p.Line}
}

func positionFromPB(p *pb.ScanPosition) strata.ScanPosition {
	return strata.ScanPosition{Offset: p.GetOffset(), Line: p.GetLine()}
}

func linesToPB(lines []strata.TextLine) []*pb.TextLine {
	out := make([]*pb.TextLine, len(lines))
	for i, l := range lines {
		out[i] = &pb.TextLine{Line: l.Number, Text: l.Text, Truncated: l.Truncated}
	}
	return out
}

func linesFromPB(lines []*pb.TextLine) []strata.TextLine {
	if len(lines) == 0 {
		return nil
	}
	out := make([]strata.TextLine, len(lines))
	for i, l := range lines {
		out[i] = strata.TextLine{Number: l.GetLine(), Text: l.GetText(), Truncated: l.GetTruncated()}
	}
	return out
}

func scanRequestToPB(req strata.LocalScanRequest) *pb.ScanRequest {
	return &pb.ScanRequest{
		Source:          req.Source,
		Name:            req.Name,
		Text:            req.Text,
		Regex:           req.Regex,
		BeforeLines:     int32(req.Before),
		AfterLines:      int32(req.After),
		MaxMatches:      int32(req.MaxMatches),
		MaxBytes:        req.MaxBytes,
		TimeoutMs:       req.TimeoutMS,
		Start:           positionToPB(req.Start),
		Redact:          rulesToPB(req.Redact),
		SummaryOnly:     req.SummaryOnly,
		SkipThroughLine: req.SkipThroughLine,
		FileIdentity:    req.FileIdentity,
	}
}

func scanRequestFromPB(req *pb.ScanRequest) strata.LocalScanRequest {
	return strata.LocalScanRequest{
		Source:          req.GetSource(),
		Name:            req.GetName(),
		Text:            req.GetText(),
		Regex:           req.GetRegex(),
		Before:          int(req.GetBeforeLines()),
		After:           int(req.GetAfterLines()),
		MaxMatches:      int(req.GetMaxMatches()),
		MaxBytes:        req.GetMaxBytes(),
		TimeoutMS:       req.GetTimeoutMs(),
		Start:           positionFromPB(req.GetStart()),
		Redact:          rulesFromPB(req.GetRedact()),
		SummaryOnly:     req.GetSummaryOnly(),
		SkipThroughLine: req.GetSkipThroughLine(),
		FileIdentity:    req.GetFileIdentity(),
	}
}

func scanResultToPB(r strata.ScanResult) *pb.ScanResponse {
	out := &pb.ScanResponse{FileIdentity: r.FileIdentity, More: r.More, ScannedBytes: r.Scanned, Hits: make([]*pb.Match, len(r.Hits))}
	for i, m := range r.Hits {
		out.Hits[i] = &pb.Match{
			Line:      m.Line,
			Text:      m.Text,
			Truncated: m.Truncated,
			Before:    linesToPB(m.Before),
			After:     linesToPB(m.After),
		}
	}
	if r.Summary != nil {
		out.Summary = &pb.ScanSummary{Count: int32(r.Summary.Count), FirstLine: r.Summary.FirstLine, LastLine: r.Summary.LastLine}
	}
	if r.Next != nil {
		out.Next = positionToPB(*r.Next)
	}
	return out
}

func scanResultFromPB(r *pb.ScanResponse) strata.ScanResult {
	out := strata.ScanResult{FileIdentity: r.GetFileIdentity(), More: r.GetMore(), Scanned: r.GetScannedBytes(), Hits: make([]strata.Match, len(r.GetHits()))}
	for i, m := range r.GetHits() {
		out.Hits[i] = strata.Match{
			Line:      m.GetLine(),
			Text:      m.GetText(),
			Truncated: m.GetTruncated(),
			Before:    linesFromPB(m.GetBefore()),
			After:     linesFromPB(m.GetAfter()),
		}
	}
	if summary := r.GetSummary(); summary != nil {
		out.Summary = &strata.ScanSummary{Count: int(summary.GetCount()), FirstLine: summary.GetFirstLine(), LastLine: summary.GetLastLine()}
	}
	if r.GetNext() != nil {
		next := positionFromPB(r.GetNext())
		out.Next = &next
	}
	return out
}

func readRequestToPB(req strata.LocalReadRequest) *pb.ReadRequest {
	return &pb.ReadRequest{
		Source: req.Source,
		Name:   req.Name,
		From:   req.From,
		Count:  int32(req.Count),
		Tail:   int32(req.Tail),
		Redact: rulesToPB(req.Redact),
	}
}

func readRequestFromPB(req *pb.ReadRequest) strata.LocalReadRequest {
	return strata.LocalReadRequest{
		Source: req.GetSource(),
		Name:   req.GetName(),
		From:   req.GetFrom(),
		Count:  int(req.GetCount()),
		Tail:   int(req.GetTail()),
		Redact: rulesFromPB(req.GetRedact()),
	}
}

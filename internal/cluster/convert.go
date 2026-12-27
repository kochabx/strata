package cluster

import (
	"encoding/json/v2"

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
		Location:    strata.LocationLive,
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

func scanRequestToPB(req strata.NodeScanRequest) *pb.ScanRequest {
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
		Start:        positionToPB(req.Start),
		Redact:       rulesToPB(req.Redact),
		FileIdentity: req.FileIdentity,
		Fields:       req.Fields,
	}
}

func scanRequestFromPB(req *pb.ScanRequest) strata.NodeScanRequest {
	return strata.NodeScanRequest{
		Source:       req.GetSource(),
		Name:         req.GetName(),
		Text:         req.GetText(),
		Regex:        req.GetRegex(),
		Before:       int(req.GetBeforeLines()),
		After:        int(req.GetAfterLines()),
		MaxMatches:   int(req.GetMaxMatches()),
		MaxBytes:     req.GetMaxBytes(),
		TimeoutMS:    req.GetTimeoutMs(),
		Start:        positionFromPB(req.GetStart()),
		Redact:       rulesFromPB(req.GetRedact()),
		FileIdentity: req.GetFileIdentity(),
		Fields:       req.GetFields(),
	}
}

func scanResultToPB(r strata.ScanResult) *pb.ScanResponse {
	out := &pb.ScanResponse{FileIdentity: r.FileIdentity, More: r.More, ScannedBytes: r.Scanned, Hits: make([]*pb.Match, len(r.Hits))}
	for i, m := range r.Hits {
		var fieldsJSON []byte
		if len(m.Fields) > 0 {
			fieldsJSON, _ = json.Marshal(m.Fields)
		}
		out.Hits[i] = &pb.Match{
			Line:       m.Line,
			Text:       m.Text,
			Truncated:  m.Truncated,
			Before:     linesToPB(m.Before),
			After:      linesToPB(m.After),
			FieldsJson: fieldsJSON,
		}
	}
	if r.Next != nil {
		out.Next = positionToPB(*r.Next)
	}
	return out
}

func scanResultFromPB(r *pb.ScanResponse) strata.ScanResult {
	out := strata.ScanResult{FileIdentity: r.GetFileIdentity(), More: r.GetMore(), Scanned: r.GetScannedBytes(), Hits: make([]strata.Match, len(r.GetHits()))}
	for i, m := range r.GetHits() {
		var fields map[string]any
		if raw := m.GetFieldsJson(); len(raw) > 0 {
			_ = json.Unmarshal(raw, &fields)
		}
		out.Hits[i] = strata.Match{
			Line:      m.GetLine(),
			Text:      m.GetText(),
			Fields:    fields,
			Truncated: m.GetTruncated(),
			Before:    linesFromPB(m.GetBefore()),
			After:     linesFromPB(m.GetAfter()),
		}
	}
	if r.GetNext() != nil {
		next := positionFromPB(r.GetNext())
		out.Next = &next
	}
	return out
}

func readRequestToPB(req strata.NodeReadRequest) *pb.ReadRequest {
	return &pb.ReadRequest{
		Source: req.Source,
		Name:   req.Name,
		From:   req.From,
		Count:  int32(req.Count),
		Tail:   int32(req.Tail),
		Redact: rulesToPB(req.Redact),
	}
}

func readRequestFromPB(req *pb.ReadRequest) strata.NodeReadRequest {
	return strata.NodeReadRequest{
		Source: req.GetSource(),
		Name:   req.GetName(),
		From:   req.GetFrom(),
		Count:  int(req.GetCount()),
		Tail:   int(req.GetTail()),
		Redact: rulesFromPB(req.GetRedact()),
	}
}

func aggregateRequestToPB(req strata.NodeAggregateRequest) *pb.AggregateRequest {
	return &pb.AggregateRequest{
		Source:              req.Source,
		Name:                req.Name,
		Contains:            req.Contains,
		StartUnix:           req.TimeRange.Start,
		EndUnix:             req.TimeRange.End,
		Text:                req.Text,
		Regex:               req.Regex,
		Redact:              rulesToPB(req.Redact),
		GroupBy:             req.Spec.GroupBy,
		ExtractRegex:        req.Spec.ExtractRegex,
		TimeBucket:          req.Spec.TimeBucket,
		TimeField:           req.Spec.TimeField,
		MaxGroups:           int32(req.Spec.MaxGroups),
		IncludeSample:       req.Spec.IncludeSample,
		IncludeFingerprints: req.IncludeFingerprints,
		MaxBytes:            req.MaxBytes,
		TimeoutMs:           req.TimeoutMS,
		After:               req.After,
	}
}

func aggregateRequestFromPB(req *pb.AggregateRequest) strata.NodeAggregateRequest {
	return strata.NodeAggregateRequest{
		Source:    req.GetSource(),
		Name:      req.GetName(),
		Contains:  req.GetContains(),
		TimeRange: strata.TimeRange{Start: req.GetStartUnix(), End: req.GetEndUnix()},
		Text:      req.GetText(),
		Regex:     req.GetRegex(),
		Redact:    rulesFromPB(req.GetRedact()),
		Spec: strata.AggregateSpec{
			GroupBy:       req.GetGroupBy(),
			ExtractRegex:  req.GetExtractRegex(),
			TimeBucket:    req.GetTimeBucket(),
			TimeField:     req.GetTimeField(),
			MaxGroups:     int(req.GetMaxGroups()),
			IncludeSample: req.GetIncludeSample(),
		},
		IncludeFingerprints: req.GetIncludeFingerprints(),
		MaxBytes:            req.GetMaxBytes(),
		TimeoutMS:           req.GetTimeoutMs(),
		After:               req.GetAfter(),
	}
}

func aggregateResponseToPB(r strata.NodeAggregateResult) *pb.AggregateResponse {
	out := &pb.AggregateResponse{
		Keys:            r.Aggregate.Keys,
		Buckets:         make([]*pb.AggregateBucket, len(r.Aggregate.Buckets)),
		TotalMatched:    r.Aggregate.TotalMatched,
		OtherCount:      r.Aggregate.OtherCount,
		GroupsTruncated: r.Aggregate.GroupsTruncated,
		ScannedFiles:    int32(r.ScannedFiles),
		MatchedFiles:    int32(r.MatchedFiles),
		ScannedBytes:    r.ScannedBytes,
		Fingerprints:    make([]*pb.AggregateIdentity, len(r.Fingerprints)),
		Next:            r.Next,
	}
	for i, b := range r.Aggregate.Buckets {
		out.Buckets[i] = &pb.AggregateBucket{
			Values: b.Values,
			Count:  b.Count,
			Files:  int32(b.Files),
			Sample: b.Sample,
		}
	}
	for i, fp := range r.Fingerprints {
		out.Fingerprints[i] = &pb.AggregateIdentity{
			Source:      fp.SourceName,
			Name:        fp.Name,
			Fingerprint: fp.Fingerprint,
		}
	}
	return out
}

func aggregateResponseFromPB(r *pb.AggregateResponse, machineID string) strata.NodeAggregateResult {
	out := strata.NodeAggregateResult{
		Aggregate: strata.ScanAggregate{
			Keys:            r.GetKeys(),
			Buckets:         make([]strata.AggregateBucket, len(r.GetBuckets())),
			TotalMatched:    r.GetTotalMatched(),
			OtherCount:      r.GetOtherCount(),
			GroupsTruncated: r.GetGroupsTruncated(),
		},
		ScannedFiles: int(r.GetScannedFiles()),
		MatchedFiles: int(r.GetMatchedFiles()),
		ScannedBytes: r.GetScannedBytes(),
		Fingerprints: make([]strata.ArchiveIdentity, len(r.GetFingerprints())),
		Next:         r.GetNext(),
	}
	for i, b := range r.GetBuckets() {
		out.Aggregate.Buckets[i] = strata.AggregateBucket{
			Values: b.GetValues(),
			Count:  b.GetCount(),
			Files:  int(b.GetFiles()),
			Sample: b.GetSample(),
		}
	}
	for i, fp := range r.GetFingerprints() {
		out.Fingerprints[i] = strata.ArchiveIdentity{
			MachineID:   machineID,
			SourceName:  fp.GetSource(),
			Name:        fp.GetName(),
			Fingerprint: fp.GetFingerprint(),
		}
	}
	return out
}

func nodeSearchRequestToPB(req strata.NodeSearchRequest) *pb.SearchRequest {
	return &pb.SearchRequest{
		Source:              req.Source,
		Name:                req.Name,
		Contains:            req.Contains,
		StartUnix:           req.TimeRange.Start,
		EndUnix:             req.TimeRange.End,
		Text:                req.Text,
		Regex:               req.Regex,
		BeforeLines:         int32(req.Before),
		AfterLines:          int32(req.After),
		MaxMatches:          int32(req.MaxMatches),
		MaxBytes:            req.MaxBytes,
		TimeoutMs:           req.TimeoutMS,
		Redact:              rulesToPB(req.Redact),
		Fields:              req.Fields,
		After:               req.Cursor,
		IncludeFingerprints: req.IncludeFingerprints,
	}
}

func nodeSearchRequestFromPB(req *pb.SearchRequest) strata.NodeSearchRequest {
	return strata.NodeSearchRequest{
		Source:              req.GetSource(),
		Name:                req.GetName(),
		Contains:            req.GetContains(),
		TimeRange:           strata.TimeRange{Start: req.GetStartUnix(), End: req.GetEndUnix()},
		Text:                req.GetText(),
		Regex:               req.GetRegex(),
		Before:              int(req.GetBeforeLines()),
		After:               int(req.GetAfterLines()),
		MaxMatches:          int(req.GetMaxMatches()),
		MaxBytes:            req.GetMaxBytes(),
		TimeoutMS:           req.GetTimeoutMs(),
		Redact:              rulesFromPB(req.GetRedact()),
		Fields:              req.GetFields(),
		Cursor:              req.GetAfter(),
		IncludeFingerprints: req.GetIncludeFingerprints(),
	}
}

func nodeSearchResponseToPB(r strata.NodeSearchResult) *pb.SearchResponse {
	out := &pb.SearchResponse{
		Files:        make([]*pb.SearchFileResult, len(r.Files)),
		ScannedFiles: int32(r.ScannedFiles),
		MatchedFiles: int32(r.MatchedFiles),
		ScannedBytes: r.ScannedBytes,
		Next:         r.Next,
	}
	for i, f := range r.Files {
		hits := make([]*pb.Match, len(f.Hits))
		for j, m := range f.Hits {
			var fieldsJSON []byte
			if len(m.Fields) > 0 {
				fieldsJSON, _ = json.Marshal(m.Fields)
			}
			hits[j] = &pb.Match{
				Line:       m.Line,
				Text:       m.Text,
				Truncated:  m.Truncated,
				Before:     linesToPB(m.Before),
				After:      linesToPB(m.After),
				FieldsJson: fieldsJSON,
			}
		}
		out.Files[i] = &pb.SearchFileResult{
			File:         fileToPB(f.File),
			Hits:         hits,
			More:         f.More,
			Error:        f.Error,
			FileIdentity: f.FileIdentity,
			Resume:       f.Resume,
		}
	}
	return out
}

func nodeSearchResponseFromPB(r *pb.SearchResponse, machineID string) strata.NodeSearchResult {
	out := strata.NodeSearchResult{
		Files:        make([]strata.NodeSearchFile, len(r.GetFiles())),
		ScannedFiles: int(r.GetScannedFiles()),
		MatchedFiles: int(r.GetMatchedFiles()),
		ScannedBytes: r.GetScannedBytes(),
		Next:         r.GetNext(),
	}
	for i, f := range r.GetFiles() {
		hits := make([]strata.Match, len(f.GetHits()))
		for j, m := range f.GetHits() {
			var fields map[string]any
			if raw := m.GetFieldsJson(); len(raw) > 0 {
				_ = json.Unmarshal(raw, &fields)
			}
			hits[j] = strata.Match{
				Line:      m.GetLine(),
				Text:      m.GetText(),
				Fields:    fields,
				Truncated: m.GetTruncated(),
				Before:    linesFromPB(m.GetBefore()),
				After:     linesFromPB(m.GetAfter()),
			}
		}
		out.Files[i] = strata.NodeSearchFile{
			File:         fileFromPB(f.GetFile(), machineID),
			Hits:         hits,
			More:         f.GetMore(),
			Error:        f.GetError(),
			FileIdentity: f.GetFileIdentity(),
			Resume:       f.GetResume(),
		}
	}
	return out
}

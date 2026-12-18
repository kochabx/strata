package strata

type ObjectMetadata struct {
	SourceName string
	Name       string
	Compressed bool
	// Size is the upload content length. Negative means the stream size is unknown.
	Size int64
}

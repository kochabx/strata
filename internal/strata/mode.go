package strata

type Mode string

const (
	ModeOnline  Mode = "online"
	ModeArchive Mode = "archive"
	ModeHybrid  Mode = "hybrid"
)

func (m Mode) HasOnline() bool  { return m == ModeOnline || m == ModeHybrid }
func (m Mode) HasArchive() bool { return m == ModeArchive || m == ModeHybrid }

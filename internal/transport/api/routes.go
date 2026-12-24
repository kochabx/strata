package api

const (
	v1Prefix      = "/v1/"
	FilesPath     = v1Prefix + "files"
	SearchPath    = FilesPath + "/search"
	AggregatePath = FilesPath + "/aggregate"
	ReadPath      = FilesPath + "/read"
	NodesPath     = v1Prefix + "nodes"
	StatusPath    = v1Prefix + "status"
)

package strata

import "time"

// Availability is a last-observed remote presence, independent of upload protocol
// and thaw status. Expired means missing after a previously observed expiry.
type ObjectAvailability string

const (
	ObjectUnknown   ObjectAvailability = "unknown"
	ObjectAvailable ObjectAvailability = "available"
	ObjectMissing   ObjectAvailability = "missing"
	ObjectExpired   ObjectAvailability = "expired"
)

type ObjectObservation struct {
	Availability ObjectAvailability
	CheckedAt    time.Time
	ExpiresAt    *time.Time
}

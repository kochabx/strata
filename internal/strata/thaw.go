package strata

import "fmt"

type ThawState string

const (
	ThawAvailable  ThawState = "available"
	ThawArchived   ThawState = "archived"
	ThawInProgress ThawState = "in-progress"
	ThawRestored   ThawState = "restored"
)

type ThawStatus struct {
	StorageClass string    `json:"storageClass"`
	State        ThawState `json:"state"`
	ExpiresAt    string    `json:"expiresAt,omitzero"`
}

type ThawOptions struct {
	Days int32
	Tier string
}

func (o ThawOptions) Validate() error {
	if o.Days <= 0 {
		return fmt.Errorf("%w: thaw days must be positive", ErrInvalidInput)
	}
	switch o.Tier {
	case "Standard", "Bulk", "Expedited":
		return nil
	default:
		return fmt.Errorf("%w: thaw tier must be Standard, Bulk or Expedited", ErrInvalidInput)
	}
}

type RestoreMode string

const (
	RestoreModeLatest RestoreMode = "latest"
	RestoreModeMerge  RestoreMode = "merge"
)

// ObjectObservationUpdate pairs an archive target with its observed storage state.
type ObjectObservationUpdate struct {
	ID          int64
	Key         string
	Observation ObjectObservation
}

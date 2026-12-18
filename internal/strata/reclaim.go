package strata

// ReclaimOutcome describes local cleanup independently of archival success.
type ReclaimOutcome string

const (
	ReclaimPhaseArchived = "archived"
	ReclaimPhaseExcluded = "excluded"
)

const (
	ReclaimPending  ReclaimOutcome = "pending"
	ReclaimDeleted  ReclaimOutcome = "deleted"
	ReclaimRetained ReclaimOutcome = "retained"
	ReclaimChanged  ReclaimOutcome = "changed"
	ReclaimMissing  ReclaimOutcome = "missing"
	ReclaimCanceled ReclaimOutcome = "canceled"
	ReclaimFailed   ReclaimOutcome = "failed"
)

type ReclaimReason string

const (
	ReclaimAuditFailed       ReclaimReason = "audit-failed"
	ReclaimRemoved           ReclaimReason = "removed"
	ReclaimPolicyDisabled    ReclaimReason = "policy-disabled"
	ReclaimRetentionDisabled ReclaimReason = "retention-disabled"
	ReclaimNotExpired        ReclaimReason = "not-expired"
	ReclaimNotRegular        ReclaimReason = "not-regular"
	ReclaimLocked            ReclaimReason = "locked"
	ReclaimSourceChanged     ReclaimReason = "source-changed"
	ReclaimAlreadyMissing    ReclaimReason = "already-missing"
	ReclaimContextCanceled   ReclaimReason = "context-canceled"
	ReclaimOpenFailed        ReclaimReason = "open-failed"
	ReclaimVerifyFailed      ReclaimReason = "verify-failed"
	ReclaimRemoveFailed      ReclaimReason = "remove-failed"
)

type ReclaimResult struct {
	Outcome ReclaimOutcome
	Reason  ReclaimReason
	Err     error
}

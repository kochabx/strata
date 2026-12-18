package fs

import "testing"

func TestUnlockIsIdempotent(t *testing.T) {
	locker := NewFileLocker()

	if err := locker.TryLock("app.log"); err != nil {
		t.Fatalf("TryLock() error = %v", err)
	}
	if !locker.IsLocked("app.log") {
		t.Fatal("file should be locked")
	}

	locker.Unlock("app.log")
	locker.Unlock("app.log")
	if locker.IsLocked("app.log") {
		t.Fatal("file should be unlocked")
	}
}

func TestTryLockRejectsLockedPath(t *testing.T) {
	locker := NewFileLocker()

	if err := locker.TryLock("app.log"); err != nil {
		t.Fatalf("TryLock() error = %v", err)
	}
	defer locker.Unlock("app.log")

	if err := locker.TryLock("app.log"); err == nil {
		t.Fatal("TryLock accepted locked path")
	}
}

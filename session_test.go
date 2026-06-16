package tgbotapi

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestSessionManagerConcurrent hammers the SessionManager from many goroutines.
// Run with -race (as CI does) to detect data races on session fields and the
// internal map. Without -race it still validates that no "concurrent map
// writes" panic occurs.
func TestSessionManagerConcurrent(t *testing.T) {
	sm := NewSessionManager(time.Hour)
	defer sm.Stop()

	const (
		workers    = 50
		iterations = 200
		userCount  = 8 // intentionally small so goroutines contend on shared sessions
	)

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := range iterations {
				userID := int64((w + i) % userCount)

				sm.GetSession(userID, userID)
				sm.SetState(userID, fmt.Sprintf("state-%d", i))
				sm.SetData(userID, "key", i)

				_, _ = sm.GetState(userID)
				_, _ = sm.GetData(userID, "key")

				if i%50 == 0 {
					sm.ClearSession(userID)
				}
			}
		}(w)
	}

	wg.Wait()
}

// TestSessionManagerStopIdempotent verifies Stop can be called multiple times
// without panicking on a double close of the done channel.
func TestSessionManagerStopIdempotent(t *testing.T) {
	sm := NewSessionManager(time.Hour)
	sm.Stop()
	sm.Stop() // must not panic
}

// TestSessionManagerBasics covers the happy-path semantics of the API.
func TestSessionManagerBasics(t *testing.T) {
	sm := NewSessionManager(time.Hour)
	defer sm.Stop()

	const uid int64 = 42

	// State/Data on a missing session should report not-found.
	if ok := sm.SetState(uid, "x"); ok {
		t.Fatal("SetState should return false for an unknown session")
	}
	if _, ok := sm.GetState(uid); ok {
		t.Fatal("GetState should return false for an unknown session")
	}

	sm.GetSession(uid, uid) // creates the session

	if ok := sm.SetState(uid, "ready"); !ok {
		t.Fatal("SetState should succeed after the session exists")
	}
	if state, ok := sm.GetState(uid); !ok || state != "ready" {
		t.Fatalf("GetState = (%q, %v), want (\"ready\", true)", state, ok)
	}

	if ok := sm.SetData(uid, "n", 7); !ok {
		t.Fatal("SetData should succeed")
	}
	if v, ok := sm.GetData(uid, "n"); !ok || v != 7 {
		t.Fatalf("GetData = (%v, %v), want (7, true)", v, ok)
	}

	sm.ClearSession(uid)
	if _, ok := sm.GetState(uid); ok {
		t.Fatal("session should be gone after ClearSession")
	}
}

package core

import (
	"testing"
	"time"
)

func TestMessageDedup_Basic(t *testing.T) {
	var d MessageDedup
	if d.IsDuplicate("msg-1") {
		t.Error("first call should not be duplicate")
	}
	if !d.IsDuplicate("msg-1") {
		t.Error("second call should be duplicate")
	}
	if d.IsDuplicate("msg-2") {
		t.Error("different ID should not be duplicate")
	}
}

func TestMessageDedup_EmptyID(t *testing.T) {
	var d MessageDedup
	if d.IsDuplicate("") {
		t.Error("empty ID should never be duplicate")
	}
	if d.IsDuplicate("") {
		t.Error("empty ID should never be duplicate on second call")
	}
}

func TestMessageDedup_Concurrent(t *testing.T) {
	var d MessageDedup
	done := make(chan struct{})
	for i := 0; i < 100; i++ {
		go func(id string) {
			d.IsDuplicate(id)
			done <- struct{}{}
		}("msg-" + string(rune('a'+i%26)))
	}
	for i := 0; i < 100; i++ {
		<-done
	}
}

func TestIsOldMessage(t *testing.T) {
	if IsOldMessage(time.Now()) {
		t.Error("current time should not be considered old")
	}
	if IsOldMessage(time.Now().Add(1 * time.Minute)) {
		t.Error("future time should not be considered old")
	}
	if !IsOldMessage(StartTime.Add(-10 * time.Second)) {
		t.Error("message 10s before startup should be old")
	}
	if IsOldMessage(StartTime.Add(-1 * time.Second)) {
		t.Error("message 1s before startup should be within grace period")
	}
}

func TestMessageDedup_SkewRetention(t *testing.T) {
	now := time.Now()
	d := MessageDedup{seen: map[string]time.Time{
		"admitted-early": now.Add(-89 * time.Second),
		"expired":        now.Add(-91 * time.Second),
	}}
	if !d.IsDuplicateWithRetention("admitted-early", 90*time.Second) {
		t.Fatal("retry near stale cutoff lost dedupe protection")
	}
	if d.IsDuplicateWithRetention("expired", 90*time.Second) {
		t.Fatal("expired key was retained")
	}
	d = MessageDedup{seen: map[string]time.Time{"legacy": now.Add(-61 * time.Second)}}
	if d.IsDuplicate("legacy") {
		t.Fatal("default platform retention changed")
	}
}

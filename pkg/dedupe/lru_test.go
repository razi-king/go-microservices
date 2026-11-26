package dedupe

import "testing"

func TestSetEvictsOldest(t *testing.T) {
	s := New(2)
	s.Add("a")
	s.Add("b")
	s.Seen("a") // touch a: now b is the oldest
	s.Add("c")  // evicts b
	if !s.Seen("a") || !s.Seen("c") || s.Seen("b") || s.Len() != 2 {
		t.Fatal("LRU eviction order is wrong")
	}
}

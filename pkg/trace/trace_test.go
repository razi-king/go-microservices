package trace

import (
	"context"
	"testing"
)

func TestTraceparentRoundTrip(t *testing.T) {
	tr := New("svc", nil)
	_, s := tr.Start(context.Background(), "x", Server)
	got, ok := Parse(s.Context.Traceparent())
	if !ok || got != s.Context {
		t.Fatalf("round trip failed: %v %v", got, ok)
	}
	for _, bad := range []string{"", "garbage", "01-" + s.Context.TraceID.String() + "-" + s.Context.SpanID.String() + "-01",
		"00-00000000000000000000000000000000-" + s.Context.SpanID.String() + "-01", "00-zz-yy-01"} {
		if _, ok := Parse(bad); ok {
			t.Errorf("Parse(%q) should fail", bad)
		}
	}
}

func TestParentChild(t *testing.T) {
	rec := &Recorder{}
	tr := New("svc", rec)
	ctx, root := tr.Start(context.Background(), "root", Server)
	_, child := tr.Start(ctx, "child", Client)
	child.End()
	root.End()
	if child.Context.TraceID != root.Context.TraceID || child.ParentID != root.Context.SpanID {
		t.Fatal("child must share the trace id and point at its parent")
	}
	if root.ParentID != (SpanID{}) {
		t.Fatal("root has no parent")
	}
	// Across a process boundary: inject into headers, extract on the other side.
	h := map[string]string{}
	Inject(ctx, h)
	_, remote := New("other", rec).Start(Extract(context.Background(), h), "consume", Consumer)
	if remote.Context.TraceID != root.Context.TraceID || remote.ParentID != root.Context.SpanID {
		t.Fatal("trace must continue through message headers")
	}
	if len(rec.Snapshot()) != 2 {
		t.Fatalf("recorded %d spans", len(rec.Snapshot()))
	}
}

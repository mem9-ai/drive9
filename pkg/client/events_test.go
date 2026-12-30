package client

import "testing"

func TestParseAndDispatchResetIncludesStructuralFields(t *testing.T) {
	data := `{"seq":7,"reason":"structural_change","path":"/old","op":"rename","actor":"actor1"}`

	var got *ResetEvent
	parseAndDispatch("reset", data, func(change *ChangeEvent, reset *ResetEvent) {
		if change != nil {
			t.Fatalf("change=%+v, want nil", change)
		}
		got = reset
	}, nil)

	if got == nil {
		t.Fatal("reset event was not dispatched")
	}
	if got.Seq != 7 {
		t.Errorf("Seq=%d, want 7", got.Seq)
	}
	if got.Reason != "structural_change" {
		t.Errorf("Reason=%q, want structural_change", got.Reason)
	}
	if got.Path != "/old" {
		t.Errorf("Path=%q, want /old", got.Path)
	}
	if got.Op != "rename" {
		t.Errorf("Op=%q, want rename", got.Op)
	}
	if got.Actor != "actor1" {
		t.Errorf("Actor=%q, want actor1", got.Actor)
	}
}

func TestParseAndDispatchHeartbeatMarksStreamCurrent(t *testing.T) {
	var gotSeq uint64
	var handlerCalled bool

	parseAndDispatch("heartbeat", `{"seq":42}`, func(*ChangeEvent, *ResetEvent) {
		handlerCalled = true
	}, func(seq uint64) {
		gotSeq = seq
	})

	if handlerCalled {
		t.Fatal("heartbeat should not dispatch a filesystem event")
	}
	if gotSeq != 42 {
		t.Fatalf("current seq = %d, want 42", gotSeq)
	}
}

func TestParseAndDispatchLegacyChangeEventOmitsInodeFields(t *testing.T) {
	data := `{"seq":11,"path":"/docs/a.txt","op":"write","actor":"m1","ts":1700000000}`

	var got *ChangeEvent
	parseAndDispatch("file_changed", data, func(change *ChangeEvent, reset *ResetEvent) {
		if reset != nil {
			t.Fatalf("reset=%+v, want nil", reset)
		}
		got = change
	}, nil)

	if got == nil {
		t.Fatal("change event was not dispatched")
	}
	if got.Seq != 11 || got.Path != "/docs/a.txt" || got.Op != "write" || got.Actor != "m1" || got.Ts != 1700000000 {
		t.Fatalf("legacy ChangeEvent = %+v", got)
	}
	if got.NodeID != "" || got.ParentNodeID != "" || got.EventMeta != nil {
		t.Fatalf("expected empty inode fields on legacy event, got %+v", got)
	}
}

func TestParseAndDispatchEnrichedChangeEvent(t *testing.T) {
	data := `{"seq":19,"path":"/dir/new.txt","op":"rename","actor":"m2","ts":1700000123,"node_id":"n_src","parent_node_id":"p_src","event_meta":{"src_name":"old.txt","dst_parent_node_id":"p_dst","dst_name":"new.txt","replaced_node_id":"n_old"}}`

	var got *ChangeEvent
	parseAndDispatch("file_changed", data, func(change *ChangeEvent, reset *ResetEvent) {
		if reset != nil {
			t.Fatalf("reset=%+v, want nil", reset)
		}
		got = change
	}, nil)

	if got == nil {
		t.Fatal("enriched change event was not dispatched")
	}
	if got.Seq != 19 || got.NodeID != "n_src" || got.ParentNodeID != "p_src" {
		t.Fatalf("ChangeEvent = %+v", got)
	}
	if got.EventMeta == nil {
		t.Fatal("EventMeta = nil, want populated")
	}
	if got.EventMeta.SrcName != "old.txt" ||
		got.EventMeta.DstParentNodeID != "p_dst" ||
		got.EventMeta.DstName != "new.txt" ||
		got.EventMeta.ReplacedNodeID != "n_old" {
		t.Fatalf("EventMeta = %+v", got.EventMeta)
	}
}

func TestParseAndDispatchEnrichedAndRetentionGapResetEvent(t *testing.T) {
	enriched := `{"seq":25,"reason":"structural_change","path":"/dst/file.txt","op":"rename","actor":"m3","node_id":"n_1","parent_node_id":"p_1","event_meta":{"src_name":"a.txt","dst_parent_node_id":"p_2","dst_name":"file.txt","replaced_node_id":"n_2"}}`

	var got *ResetEvent
	parseAndDispatch("reset", enriched, func(change *ChangeEvent, reset *ResetEvent) {
		if change != nil {
			t.Fatalf("change=%+v, want nil", change)
		}
		got = reset
	}, nil)

	if got == nil || got.Seq != 25 || got.NodeID != "n_1" || got.ParentNodeID != "p_1" || got.EventMeta == nil {
		t.Fatalf("enriched ResetEvent = %+v", got)
	}
	if got.EventMeta.SrcName != "a.txt" || got.EventMeta.DstParentNodeID != "p_2" || got.EventMeta.DstName != "file.txt" || got.EventMeta.ReplacedNodeID != "n_2" {
		t.Fatalf("enriched ResetEvent.EventMeta = %+v", got.EventMeta)
	}

	gap := `{"seq":99,"reason":"retention_gap"}`
	got = nil
	parseAndDispatch("reset", gap, func(change *ChangeEvent, reset *ResetEvent) {
		if change != nil {
			t.Fatalf("change=%+v, want nil", change)
		}
		got = reset
	}, nil)

	if got == nil || got.Seq != 99 || got.Reason != "retention_gap" || got.NodeID != "" || got.EventMeta != nil {
		t.Fatalf("retention_gap ResetEvent = %+v", got)
	}
}

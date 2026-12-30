package main

import "testing"

type leaseModel struct {
	id      string
	expires int
	etag    int
}

func (m *leaseModel) acquire(id string, now int) bool {
	if now < m.expires && m.id != id {
		return false
	}
	m.id, m.expires = id, now+60
	return true
}

func (m *leaseModel) put(id string, etag, now int) bool {
	if m.id != id || now >= m.expires || m.etag != etag {
		return false
	}
	m.etag++
	return true
}

func TestLeaseAcquisitionFencingModel(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		replayAcquire  bool
		wantLateCommit bool
	}{
		{name: "Success: one wire acquisition cannot resurrect a used lease"},
		{name: "Counterexample: duplicate acquisition defeats a fresh fence", replayAcquire: true, wantLateCommit: true},
	}
	for _, test := range tests {
		model := leaseModel{}
		if !model.acquire("P", 0) || !model.acquire("Q", 61) {
			t.Fatalf("%s: model setup failed", test.name)
		}
		model.expires = 61
		if !model.acquire("GC", 62) {
			t.Fatalf("%s: GC fence failed", test.name)
		}
		model.expires = 62
		if test.replayAcquire && !model.acquire("P", 63) {
			t.Fatalf("%s: Azure permits an old proposed ID on an available Blob", test.name)
		}
		if got := model.put("P", 0, 64); got != test.wantLateCommit {
			t.Errorf("%s: publication after terminal noncommit=%v, want=%v", test.name, got, test.wantLateCommit)
		}
	}
}

func TestAmbiguousAcquisitionModel(t *testing.T) {
	t.Parallel()
	model := leaseModel{}
	acquisitionConfirmed := false
	abandoned := true
	if !model.acquire("never-confirmed", 90) {
		t.Fatal("late single acquisition should be possible")
	}
	dependentWriteDispatched := acquisitionConfirmed && !abandoned
	if dependentWriteDispatched {
		t.Fatal("an abandoned unconfirmed acquisition authorized a write")
	}
	if model.acquire("successor", 91) {
		t.Fatal("late finite lease should temporarily delay a successor")
	}
	if !model.acquire("successor", 151) || !model.put("successor", 0, 152) {
		t.Fatal("a fresh confirmed successor should make progress after finite expiry")
	}
}

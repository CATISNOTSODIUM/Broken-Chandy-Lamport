package model

import (
	"sync"
)

type SnapshotManager struct {
	Node   *Node                // back pointer to the owner
	Slots  map[string]*Snapshot // snapshotID -> snapshot
	mtx    sync.Mutex
	Logger Logger
}

type Snapshot struct {
	Balance          float64
	Blacklist        []int
	CapturedMessages map[int][]Transaction
}

func CreateSnapshotManager(node *Node) *SnapshotManager {
	return &SnapshotManager{
		Node:   node,
		Slots:  make(map[string]*Snapshot),
		Logger: Logger{},
	}
}

func (m *SnapshotManager) Register(snapshotID string) *Snapshot {
	m.Node.mtx.Lock()
	balance := m.Node.Balance
	m.Node.mtx.Unlock()
	snapshot := Snapshot{
		Balance:          balance,
		Blacklist:        make([]int, 0),
		CapturedMessages: make(map[int][]Transaction),
	}
	m.Slots[snapshotID] = &snapshot
	return &snapshot
}

func (m *SnapshotManager) HasRegistered(snapshotID string) bool {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	_, ok := m.Slots[snapshotID]
	return ok
}

func (m *SnapshotManager) Submit(snapshotID string) {

	if !m.HasRegistered(snapshotID) {
		return
	}

	result := m.GetSnapshot(snapshotID)
	m.Unregister(snapshotID)
	// Submit with log
	m.Logger.Printf("[%s: Node %d]\t %.2f SGD\n", snapshotID, m.Node.ID, result.Balance)
	for key, msg := range result.CapturedMessages {
		m.Logger.Printf("[%s: Channel %d->%d]\t %s\n", snapshotID, m.Node.ID, key, msg)
	}
}

func (m *SnapshotManager) GetSnapshot(snapshotID string) *Snapshot {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	return m.Slots[snapshotID]
}

func (m *SnapshotManager) Unregister(snapshotID string) {
	m.mtx.Lock()
	delete(m.Slots, snapshotID)
	m.mtx.Unlock()
}

func (m *SnapshotManager) cleanUp() {
	for key := range m.Slots {
		m.Unregister(key)
	}
}

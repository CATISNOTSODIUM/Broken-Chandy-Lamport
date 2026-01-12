package model

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

type Node struct {
	ID               int
	OutgoingChannels map[int]chan Transaction
	IsRecording      map[int]bool
	IncomingChannel  chan Transaction
	mtx              sync.Mutex // Guarding Balance (since two threads can access)
	Balance          float64
	NumNodes         int

	// Snapshot related fields
	Manager *SnapshotManager
}

var bufferSize int = 100

func CreateNode(ID int, numNodes int, balance float64) *Node {
	node := Node{
		ID:               ID,
		IncomingChannel:  make(chan Transaction, bufferSize),
		IsRecording:      make(map[int]bool),
		OutgoingChannels: make(map[int]chan Transaction, numNodes),
		Balance:          balance,
		NumNodes:         numNodes,
	}
	node.Manager = CreateSnapshotManager(&node)
	return &node
}

func (n *Node) Run(ctx context.Context) {
	defer n.cleanUp()
	fmt.Printf("[%d: start]\n", n.ID)
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-n.IncomingChannel:
			if msg.Type != SNAPSHOT_MARKER {
				n.captureMessage(msg)
			}
			switch msg.Type {
			case PAYMENT:
				n.receivePayment(msg)
			case SNAPSHOT_MARKER:
				n.receiveSnapshotMarker(msg)
			}
		}
	}
}

func (n *Node) captureMessage(tx Transaction) {
	if !n.Manager.HasRegistered(tx.TransactionID) {
		return
	}
	snapshot := n.Manager.GetSnapshot(tx.TransactionID)
	if slices.Contains(snapshot.Blacklist, tx.SenderID) {
		return
	}
	snapshot.CapturedMessages[tx.SenderID] = append(snapshot.CapturedMessages[tx.SenderID], tx)
}

func (n *Node) cleanUp() {
	fmt.Printf("[%d: shutdown]\n", n.ID)
	close(n.IncomingChannel)
	n.Manager.cleanUp()

}

func (n *Node) TransferPayment(targetID int, amount float64) {
	tx := Transaction{
		Type:       PAYMENT,
		Amount:     amount,
		SenderID:   n.ID,
		ReceiverID: targetID,
	}

	n.mtx.Lock()
	if n.Balance < amount {
		n.mtx.Unlock()
		fmt.Printf("[%d: failed, not enough money] %s\n", n.ID, tx)
		return
	}
	n.Balance -= amount
	n.mtx.Unlock()

	select {
	case n.OutgoingChannels[targetID] <- tx:
		fmt.Printf("[%d: success] %s\n", n.ID, tx)
	default:
		fmt.Printf("[%d: failed, buffer full] %s\n", n.ID, tx)
	}
}

func (n *Node) TransferMessage(targetID int, tx Transaction) {
	select {
	case n.OutgoingChannels[targetID] <- tx:
		fmt.Printf("[%d: success] %s\n", n.ID, tx)
	default:
		fmt.Printf("[%d: failed, buffer full] %s\n", n.ID, tx)
	}
}

func (n *Node) receivePayment(tx Transaction) {
	n.mtx.Lock()
	n.Balance += tx.Amount
	n.mtx.Unlock()

	fmt.Printf("[%d: receive] %s\n", n.ID, tx)
}

// Meant to be run with goroutine
func (n *Node) CreateSnapshot() {
	snapshotID := fmt.Sprintf("snapshot_%d_%s", n.ID, time.Now().Format(time.RFC3339Nano))
	n.Manager.Register(snapshotID) // start recording
	markerMessage := Transaction{
		Type:          SNAPSHOT_MARKER,
		SenderID:      n.ID,
		TransactionID: snapshotID,
	} // ReceiverID is initially not specified
	go n.broadcastMessage(markerMessage)
}

func (n *Node) receiveSnapshotMarker(tx Transaction) {
	// Check blacklist and ignore message

	status := n.Manager.HasRegistered(tx.TransactionID)
	fmt.Printf("[%d: receive] %s\n", n.ID, tx)

	if !status {
		fmt.Printf("[%d: marker] Registering\n", n.ID)
		snapshot := n.Manager.Register(tx.TransactionID)
		snapshot.Blacklist = append(snapshot.Blacklist, tx.SenderID)
		n.broadcastMessage(Transaction{
			Type:          SNAPSHOT_MARKER,
			SenderID:      n.ID,
			TransactionID: tx.TransactionID,
		})
	} else {
		snapshot := n.Manager.GetSnapshot(tx.TransactionID)
		if slices.Contains(snapshot.Blacklist, tx.SenderID) {
			return
		}
		// TODO: Stop recording channel
		snapshot.Blacklist = append(snapshot.Blacklist, tx.SenderID)
		if len(snapshot.Blacklist) >= n.NumNodes-1 {
			n.Manager.Submit(tx.TransactionID)
		}
	}
}

func (n *Node) broadcastMessage(tx Transaction) {
	for i := 0; i < n.NumNodes; i++ {
		if i == n.ID {
			continue
		}
		localTx := tx // capture local variable
		localTx.ReceiverID = i
		go n.TransferMessage(i, localTx)
	}
}

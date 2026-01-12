package model

import (
	"context"
	"log"
)

type Node struct {
	ID               int
	OutgoingChannels map[int]chan Transaction
	IncomingChannel  chan Transaction
}

var bufferSize int = 100

func CreateNode(ID int, numNodes int) Node {
	return Node{
		ID:               ID,
		IncomingChannel:  make(chan Transaction, bufferSize),
		OutgoingChannels: make(map[int]chan Transaction, numNodes),
	}
}

func (n *Node) Run(ctx context.Context) {
	defer n.cleanUp()
	log.Printf("[%d: start]\n", n.ID)
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-n.IncomingChannel:
			switch msg.Type {
			case PAYMENT:
				n.receivePayment(msg)
			case SNAPSHOT_MARKER:
				n.receiveSnapshotMarker(msg)
			}
		}
	}
}

func (n *Node) cleanUp() {
	log.Printf("[%d: shutdown]\n", n.ID)
	close(n.IncomingChannel)
}

func (n *Node) receivePayment(tx Transaction) {
	log.Printf("[%d: receive] %s\n", n.ID, tx)
}

func (n *Node) receiveSnapshotMarker(tx Transaction) {
	log.Printf("[%d: receive] %s\n", n.ID, tx)
}

func (n *Node) TransferPayment(targetID int, amount float64) {
	tx := Transaction{
		Type:       PAYMENT,
		Amount:     amount,
		SenderID:   n.ID,
		ReceiverID: targetID,
	}
	select {
	case n.OutgoingChannels[targetID] <- tx:
		log.Printf("[%d: success] %s\n", n.ID, tx)
	default:
		log.Fatalf("[%d: failed] %s\n", n.ID, tx)
	}
}

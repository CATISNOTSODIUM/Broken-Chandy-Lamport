package model

import "fmt"

type TransactionType int

const (
	SNAPSHOT_MARKER TransactionType = iota
	PAYMENT
)

// Transaction represents communication messages between nodes.
type Transaction struct {
	Type          TransactionType
	Amount        float64
	SenderID      int
	ReceiverID    int
	TransactionID string // optional, can be used for identifying transaction
}

func (t Transaction) String() string {
	switch t.Type {
	case SNAPSHOT_MARKER:
		return fmt.Sprintf("<Marker[%d=>%d]>", t.SenderID, t.ReceiverID)
	case PAYMENT:
		return fmt.Sprintf("<Payment[%d=>%d:%.2f$]>", t.SenderID, t.ReceiverID, t.Amount)
	default:
		return "<?>"
	}
}

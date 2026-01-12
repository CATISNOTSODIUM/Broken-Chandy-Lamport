package model

import "fmt"

// Snapshot represents the node state taken from a given point in time.
// Snapshot keeps both local states (in this case is balance) and on-the-fly
// transactions
type Snapshot struct {
	NodeID            int                   // Used for back-reference to the snapshot's holder ID
	OnFlyTransactions map[int][]Transaction // Maps node ID to a list of transactions
	Balance           float64
}

func (s Snapshot) String() string {
	res := fmt.Sprintf("--------SNAPSHOT FROM %d --------\n", s.NodeID)
	for senderID, transactions := range s.OnFlyTransactions {
		res += fmt.Sprintf("Messages coming from Node %d:\n", senderID)
		for i, tx := range transactions {
			res += fmt.Sprintf("[%d] %s\n",
				i, tx.String())
		}
	}
	return res
}

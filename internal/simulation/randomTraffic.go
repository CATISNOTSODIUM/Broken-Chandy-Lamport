package simulation

import (
	"chandy-lamport/internal/model"
	"math/rand/v2"
	"time"
)

func SimulateTraffic(c *model.Cluster) {
	ticker := time.NewTicker(100 * time.Millisecond)
	var maxAmount float64 = 1000
	// busy transaction
	go func() {
		for {
			select {
			case <-c.Context.Done():
				return
			case <-ticker.C:
				senderID := rand.IntN(int(c.NumNodes))
				receiverID := rand.IntN(int(c.NumNodes))
				amount := rand.Float64() * maxAmount
				if senderID == receiverID {
					continue
				} else {
					c.Nodes[senderID].TransferPayment(receiverID, amount)
				}
			}
		}
	}()
	time.Sleep(time.Second)
	// busy snapshot
	snapshotTicker := time.NewTicker(time.Second)
	go func() {
		for {
			select {
			case <-c.Context.Done():
				return
			case <-snapshotTicker.C:
				ID := rand.IntN(int(c.NumNodes))
				c.Nodes[ID].CreateSnapshot()
			}
		}
	}()
}

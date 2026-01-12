package model

import (
	"context"
)

/*
An abstraction of a server with multiple nodes using goroutines with bidirectional
channels for communication.

It is guaranteed that node ID ranges from [0, NumNodes - 1]
*/
type Cluster struct {
	Nodes    []*Node
	NumNodes uint
	Context  context.Context
}

var initialBalance float64 = 10000.00

func CreateCluster(numNodes uint, ctx context.Context) Cluster {
	nodes := make([]*Node, numNodes)
	for i := 0; i < int(numNodes); i++ {
		nodes[i] = CreateNode(i, int(numNodes), initialBalance)
		go nodes[i].Run(ctx)
	}
	for i := 0; i < int(numNodes); i++ {
		for j := 0; j < int(numNodes); j++ {
			if i != j {
				nodes[i].OutgoingChannels[j] = nodes[j].IncomingChannel
			}
		}
	}
	return Cluster{
		Nodes:    nodes,
		NumNodes: numNodes,
		Context:  ctx,
	}
}

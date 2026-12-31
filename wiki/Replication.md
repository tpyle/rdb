# Replication

## The picture

Every node connects to every other node. On each connection one node
reads the other's changes: first everything it has missed, then each new
change as it is committed. The node that reads confirms how far it has
got, so after a break it carries on where it stopped.

```
   node A  <------>  node B
      ^                 ^
       \               /
        v             v
           node C
```

There is no leader. A node that cannot reach the others keeps reading and
writing its own copy, and exchanges changes when the connection is back.
It does not matter how long the break was, up to the retention time (see
[Running it](Operations.md#nodes-that-are-away-for-long)).

Changes also travel through other nodes. If A cannot reach C but both
reach B, then C gets A's changes from B.

## What travels

Rows, not statements. After `UPDATE users SET city = 'Oslo' WHERE ...`,
the changed columns of the changed rows are sent, each with the time of
the change. Deleted rows are sent as a short record of the deletion.

The changes of one transaction arrive together and are applied together.

## How long it takes

A change is sent as soon as it is committed. On a healthy connection
other nodes have it within a few milliseconds plus the network's delay.

## What a node can know

`node.Status()` describes the connections:

```go
st := node.Status()
for _, p := range st.Peers {
	fmt.Println(p.Addr, p.Connected, p.Err, p.LastContact)
}
for _, r := range st.Readers {
	fmt.Println(r.SiteID, "is behind by", r.Behind, "transactions")
}
```

`node.WaitSynced(ctx)` waits until this node and the nodes it can reach
have each other's changes as of the moment of the call. Nodes that cannot
be reached are not waited for. It is meant for tests and tools.

## Finding the other nodes

`rdb.WithPeers` takes a `discovery.Discoverer`, which is asked for the
list of addresses every ten seconds:

| | |
|---|---|
| `discovery.Static("a:7000", "b:7000")` | A fixed list |
| `discovery.DNS("nodes.internal", 7000)` | Every address a DNS name resolves to |
| `discovery.Func(func(ctx) ([]string, error) {...})` | Anything else |

All nodes should know of all nodes. Housekeeping relies on it: a node
only forgets deleted rows once every node it knows has confirmed them.

## Durability

A commit is written to the node's database before the statement returns,
and survives a crash of the program. It does not wait for the disk to
confirm, so if the whole machine loses power, the node can lose its last
few transactions. A node that was not closed properly notices when it
starts again, and the other nodes send back whatever they had already
read from it.

A transaction that no other node had read when the machine failed is
lost. If that matters for a particular write, call `WaitSynced` after it,
or use `rdb.WithFullSync()` to make every commit wait for the disk, at
the cost of slower writes.

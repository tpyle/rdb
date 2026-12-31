# Running it

## Encryption

Without TLS, anyone who can reach a node's listen address can read and
change the data. On any network that is not private, give every node a
certificate and require one from the others:

```go
cert, err := tls.LoadX509KeyPair("node.crt", "node.key")
pool := x509.NewCertPool()
pool.AppendCertsFromPEM(caPEM)

rdb.WithTLS(&tls.Config{
	Certificates: []tls.Certificate{cert},
	RootCAs:      pool,                           // to check the nodes this one dials
	ClientCAs:    pool,                           // to check the nodes that dial this one
	ClientAuth:   tls.RequireAndVerifyClientCert,
	MinVersion:   tls.VersionTLS13,
})
```

A node's certificate must be valid for the address the others dial it at.

## Clocks

Run a time service such as NTP or chrony on every machine. The clock
decides which of two conflicting writes is the later one.

A node refuses changes dated more than one minute ahead of its own clock
(`rdb.WithMaxClockDrift`), and reports `rdb.ErrClockDrift` for that peer
until the clocks agree again. Nothing is lost meanwhile: the changes are
read once they are no longer in the future.

## Watching a node

`node.Status()` is cheap; export what it returns to your monitoring.

| What to watch | Meaning |
|---|---|
| `Peers[i].Connected` is false for long | The node cannot reach that peer. `Err` says why |
| `Peers[i].Err` is `rdb.ErrNewerSchema` | That peer is upgraded and this node is not yet |
| `Peers[i].Err` is `rdb.ErrSchemaDiffers` | The two nodes were built with different migrations |
| `Peers[i].Err` is `rdb.ErrStale` | This node or that peer was away too long; see below |
| `Peers[i].Err` is `rdb.ErrClockDrift` | The clocks of the two machines disagree |
| `Readers[i].Behind` keeps growing | That node is not keeping up with this node's writes |
| Rows appear in `rdb_conflicts` | Repairs were made; see [Constraints](Constraints.md) |

`rdb.WithLogger` sends connection events to a `slog.Logger`.

## Adding a node

Start it with an empty directory, the same migrations, and the list of
nodes. It copies the data from the others and then takes part like any
other node. Add its address to the lists of the other nodes.

Never copy a node's directory to make another node. The directory holds
the node's identity, and two nodes with one identity corrupt each other's
view of the data.

## Removing a node

Stop it and take its address out of the lists. The remaining nodes keep
a record of every deleted row for it until they drop it, which they do by
themselves once it has been away for the retention time (30 days unless
`rdb.WithRetention` says otherwise). To drop it at once, call
`node.Forget(ctx, siteID)` on each remaining node.

## Nodes that are away for long

A node may be away, or cut off, for as long as the retention time and
then simply catches up.

A node that comes back after the others dropped it is turned away with
`rdb.ErrStale`: the others no longer have what it would need to merge its
old copy safely. Stop it, delete its directory and start it again as a
new node. Writes it made while it was cut off and never sent are lost, so
choose a retention time longer than any outage you expect.

## Upgrading the schema

Add a migration and deploy the new version of the program node by node.
[Schema rules](Schema-Rules.md#changing-the-schema-while-nodes-are-running)
says which changes this allows.

## Backups

Every node is a full copy, which protects against the loss of a machine
but not against a bad `DELETE`: that is replicated like everything else.

To keep copies you can go back to, stop a node and copy its directory, or
copy the data out with SQL (a read-only transaction gives a consistent
view while the node keeps running).

- A node that lost its disk: start it again with an empty directory. It
  copies the data from the others.
- Going back in time for the whole cluster: stop all nodes, restore the
  copied directory on one of them, and start the others with empty
  directories.

Do not put an old copy of a directory back under a node while the other
nodes carry on: they may already have forgotten deleted rows that the old
copy still holds, and those rows would come back.

## Files

A node's directory holds an SQLite database in WAL mode. Only one process
may open it at a time. Do not open it with other tools while the node is
running; changes made behind the node's back are not sent to anyone.

## Settings

| Option | Default | Purpose |
|---|---|---|
| `WithListen(addr)` | none | Address other nodes connect to |
| `WithPeers(d)` | none | How to find the other nodes |
| `WithTLS(cfg)` | off | Encrypt and authenticate connections |
| `WithMaxClockDrift(d)` | 1 minute | How far ahead another node's clock may be |
| `WithRetention(d)` | 30 days | How long a node may be away |
| `WithHeartbeat(d)` | 1 second | Keep-alive interval; a silent connection is dropped after four |
| `WithFullSync()` | off | Make every commit wait for the disk |
| `WithReadConns(n)` | number of CPUs, 2 to 16 | Queries that run at the same time |
| `WithLogger(l)` | none | Where to report connection events |

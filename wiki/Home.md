# rdb

rdb is a relational database for Go programs that run in more than one
place. Every instance of the program holds all the data in a local SQLite
file, reads and writes it locally, and exchanges changes with the other
instances in the background.

## Pages

- [Getting started](Getting-Started.md): open a database, define tables,
  connect instances.
- [Schema rules](Schema-Rules.md): what tables must look like, and how to
  change them.
- [How conflicts are settled](Conflict-Resolution.md): what happens when
  two instances change the same row.
- [Constraints](Constraints.md): unique values and foreign keys when
  instances disagree.
- [Replication](Replication.md): how changes travel.
- [Running it](Operations.md): encryption, monitoring, adding and removing
  instances, backups.
- [Limits](Limits.md): what rdb does not do.

## Words used here

| Word | Meaning |
|---|---|
| Node | One instance of your program with its own copy of the data |
| Site ID | The name a node gives itself when its directory is created |
| Peer | Another node that a node exchanges changes with |
| Conflict | Two nodes changed the same data before hearing of each other |
| Repair | A change a node makes to restore a constraint after merging |

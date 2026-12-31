# Notes service

A small HTTP service that keeps notes in rdb. Three instances run side by
side; each has its own copy of the data and they keep each other up to
date.

## Run it

```sh
docker compose up --build -d
```

The instances listen on ports 8081, 8082 and 8083.

## Try it

Write on one instance, read on another:

```sh
curl -X POST -d '{"text": "try rdb"}' http://localhost:8081/notes
curl http://localhost:8083/notes
```

Like the same note on two instances; both likes count:

```sh
ID=...   # the id from the answer above
curl -X POST http://localhost:8081/notes/$ID/like
curl -X POST http://localhost:8082/notes/$ID/like
curl http://localhost:8083/notes
```

Stop an instance, write elsewhere, start it again and see it catch up:

```sh
docker compose stop node3
curl -X POST -d '{"text": "written while node3 was away"}' http://localhost:8081/notes
docker compose start node3
curl http://localhost:8083/notes
```

See which instances are connected:

```sh
curl http://localhost:8081/status
```

## Requests

| Request | What it does |
|---|---|
| `GET /notes` | Lists all notes |
| `POST /notes` with `{"text": "..."}` | Adds a note |
| `PUT /notes/{id}` with `{"text": "..."}` | Changes a note |
| `POST /notes/{id}/like` | Adds a like |
| `DELETE /notes/{id}` | Deletes a note |
| `GET /status` | Shows this instance and its connections |

## Clean up

```sh
docker compose down -v
```

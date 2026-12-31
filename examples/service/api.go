package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/tpyle/rdb"
)

// migrations is the schema of the service. Every instance runs the same
// list.
var migrations = []rdb.Migration{
	{Version: 1, Name: "notes", SQL: `
		CREATE TABLE notes(
			id    TEXT PRIMARY KEY,
			text  TEXT NOT NULL,
			likes INTEGER NOT NULL DEFAULT 0
		) STRICT, WITHOUT ROWID`},
}

// tableOptions makes likes a counter, so that likes given on different
// instances at the same time all count.
var tableOptions = rdb.WithTable("notes", rdb.Counter("likes"))

type note struct {
	ID    string `json:"id"`
	Text  string `json:"text"`
	Likes int    `json:"likes"`
}

// api serves the notes over HTTP. It depends only on a database handle
// and a way to ask for the node's status, so that it can be tested
// without a network.
type api struct {
	db     *sql.DB
	status func() rdb.Status
}

// newAPI returns the HTTP handler of the service.
func newAPI(db *sql.DB, status func() rdb.Status) http.Handler {
	a := &api{db: db, status: status}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /notes", a.list)
	mux.HandleFunc("POST /notes", a.create)
	mux.HandleFunc("PUT /notes/{id}", a.update)
	mux.HandleFunc("DELETE /notes/{id}", a.remove)
	mux.HandleFunc("POST /notes/{id}/like", a.like)
	mux.HandleFunc("GET /status", a.showStatus)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	return mux
}

func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, msg string) {
	reply(w, code, map[string]string{"error": msg})
}

// readText reads {"text": "..."} from the request body.
func readText(w http.ResponseWriter, r *http.Request) (string, bool) {
	var in struct {
		Text string `json:"text"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil || in.Text == "" {
		fail(w, http.StatusBadRequest, `send JSON like {"text": "..."}`)
		return "", false
	}
	return in.Text, true
}

func (a *api) get(r *http.Request, id string) (note, error) {
	n := note{ID: id}
	err := a.db.QueryRowContext(r.Context(), `SELECT text, likes FROM notes WHERE id = ?`, id).Scan(&n.Text, &n.Likes)
	return n, err
}

// answer replies with the note, or with 404 if it does not exist.
func (a *api) answer(w http.ResponseWriter, r *http.Request, id string, code int) {
	n, err := a.get(r, id)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		fail(w, http.StatusNotFound, "no such note")
	case err != nil:
		fail(w, http.StatusInternalServerError, "could not read the note")
	default:
		reply(w, code, n)
	}
}

func (a *api) list(w http.ResponseWriter, r *http.Request) {
	rows, err := a.db.QueryContext(r.Context(), `SELECT id, text, likes FROM notes ORDER BY id`)
	if err != nil {
		fail(w, http.StatusInternalServerError, "could not read the notes")
		return
	}
	defer func() { _ = rows.Close() }()
	notes := []note{}
	for rows.Next() {
		var n note
		if err := rows.Scan(&n.ID, &n.Text, &n.Likes); err != nil {
			fail(w, http.StatusInternalServerError, "could not read the notes")
			return
		}
		notes = append(notes, n)
	}
	reply(w, http.StatusOK, notes)
}

func (a *api) create(w http.ResponseWriter, r *http.Request) {
	text, ok := readText(w, r)
	if !ok {
		return
	}
	id := rdb.NewID()
	if _, err := a.db.ExecContext(r.Context(), `INSERT INTO notes(id, text) VALUES(?, ?)`, id, text); err != nil {
		fail(w, http.StatusInternalServerError, "could not save the note")
		return
	}
	a.answer(w, r, id, http.StatusCreated)
}

func (a *api) update(w http.ResponseWriter, r *http.Request) {
	text, ok := readText(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	if _, err := a.db.ExecContext(r.Context(), `UPDATE notes SET text = ? WHERE id = ?`, text, id); err != nil {
		fail(w, http.StatusInternalServerError, "could not save the note")
		return
	}
	a.answer(w, r, id, http.StatusOK)
}

func (a *api) like(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := a.db.ExecContext(r.Context(), `UPDATE notes SET likes = likes + 1 WHERE id = ?`, id); err != nil {
		fail(w, http.StatusInternalServerError, "could not save the like")
		return
	}
	a.answer(w, r, id, http.StatusOK)
}

func (a *api) remove(w http.ResponseWriter, r *http.Request) {
	if _, err := a.db.ExecContext(r.Context(), `DELETE FROM notes WHERE id = ?`, r.PathValue("id")); err != nil {
		fail(w, http.StatusInternalServerError, "could not delete the note")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) showStatus(w http.ResponseWriter, _ *http.Request) {
	st := a.status()
	type peer struct {
		Addr      string `json:"addr"`
		Connected bool   `json:"connected"`
		Problem   string `json:"problem,omitempty"`
	}
	out := struct {
		Node  string `json:"node"`
		Peers []peer `json:"peers"`
	}{Node: st.SiteID, Peers: []peer{}}
	for _, p := range st.Peers {
		item := peer{Addr: p.Addr, Connected: p.Connected}
		if p.Err != nil {
			item.Problem = p.Err.Error()
		}
		out.Peers = append(out.Peers, item)
	}
	reply(w, http.StatusOK, out)
}

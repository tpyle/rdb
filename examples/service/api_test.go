package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tpyle/rdb"
)

func newServer(t *testing.T) *httptest.Server {
	t.Helper()
	node, err := rdb.Open(t.TempDir(), rdb.WithMigrations(migrations...), tableOptions)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(newAPI(node.DB(), node.Status))
	t.Cleanup(func() {
		srv.Close()
		_ = node.Close()
	})
	return srv
}

// call makes a request and decodes the JSON answer into out.
func call(t *testing.T, method, url, body string, out any) int {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatalf("%s %s: %v", method, url, err)
		}
	}
	return resp.StatusCode
}

func TestNotes(t *testing.T) {
	srv := newServer(t)
	var n note
	if code := call(t, "POST", srv.URL+"/notes", `{"text": "first"}`, &n); code != http.StatusCreated || n.ID == "" || n.Text != "first" {
		t.Fatalf("create: %d %+v", code, n)
	}
	id := n.ID
	if code := call(t, "PUT", srv.URL+"/notes/"+id, `{"text": "changed"}`, &n); code != http.StatusOK || n.Text != "changed" {
		t.Fatalf("update: %d %+v", code, n)
	}
	for i := 1; i <= 2; i++ {
		if code := call(t, "POST", srv.URL+"/notes/"+id+"/like", "", &n); code != http.StatusOK || n.Likes != i {
			t.Fatalf("like %d: %d %+v", i, code, n)
		}
	}
	var all []note
	if code := call(t, "GET", srv.URL+"/notes", "", &all); code != http.StatusOK || len(all) != 1 || all[0] != n {
		t.Fatalf("list: %d %+v", code, all)
	}
	if code := call(t, "DELETE", srv.URL+"/notes/"+id, "", nil); code != http.StatusNoContent {
		t.Fatalf("delete: %d", code)
	}
	if code := call(t, "GET", srv.URL+"/notes", "", &all); code != http.StatusOK || len(all) != 0 {
		t.Fatalf("list after delete: %d %+v", code, all)
	}
}

func TestBadRequests(t *testing.T) {
	srv := newServer(t)
	var e map[string]string
	for _, body := range []string{``, `nonsense`, `{"text": ""}`} {
		if code := call(t, "POST", srv.URL+"/notes", body, &e); code != http.StatusBadRequest || e["error"] == "" {
			t.Errorf("create with %q: %d %v", body, code, e)
		}
	}
	if code := call(t, "PUT", srv.URL+"/notes/x", `{}`, &e); code != http.StatusBadRequest {
		t.Errorf("update without text: %d", code)
	}
	if code := call(t, "PUT", srv.URL+"/notes/missing", `{"text": "x"}`, &e); code != http.StatusNotFound {
		t.Errorf("update of a missing note: %d", code)
	}
	if code := call(t, "POST", srv.URL+"/notes/missing/like", "", &e); code != http.StatusNotFound {
		t.Errorf("like of a missing note: %d", code)
	}
}

func TestStatusAndHealth(t *testing.T) {
	srv := newServer(t)
	var st struct {
		Node  string
		Peers []any
	}
	if code := call(t, "GET", srv.URL+"/status", "", &st); code != http.StatusOK || len(st.Node) != 32 || st.Peers == nil {
		t.Fatalf("status: %d %+v", code, st)
	}
	if code := call(t, "GET", srv.URL+"/healthz", "", nil); code != http.StatusNoContent {
		t.Fatalf("health: %d", code)
	}
	if got := healthcheck(strings.TrimPrefix(srv.URL, "http://")); got != 0 {
		t.Fatalf("healthcheck of a running server: %d", got)
	}
	srv.Close()
	if got := healthcheck(strings.TrimPrefix(srv.URL, "http://")); got != 1 {
		t.Fatalf("healthcheck of a stopped server: %d", got)
	}
}

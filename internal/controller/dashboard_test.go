package controller

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"testing"

	"github.com/gathik-jindal/mini-distributed-object-store/internal/config"
)

func TestDashboardServed(t *testing.T) {
	tc := newCluster(t, t.TempDir())
	noRedirect := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := noRedirect.Get(tc.srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != "/ui/" {
		t.Fatalf("/ should redirect to /ui/, got %d %q", resp.StatusCode, resp.Header.Get("Location"))
	}
	resp, err = http.Get(tc.srv.URL + "/ui/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), "Object Store Dashboard") {
		t.Fatalf("dashboard not served: %d", resp.StatusCode)
	}
	// unknown API routes still get the JSON envelope
	resp, _ = http.Get(tc.srv.URL + "/api/v1/nope")
	resp.Body.Close()
	if resp.StatusCode != 404 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("unknown route: %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
}

func TestEventFeed(t *testing.T) {
	old := slog.Default()
	slog.SetDefault(slog.New(EventHandler(slog.NewTextHandler(io.Discard, nil))).With("component", "controller"))
	defer slog.SetDefault(old)

	tc := newCluster(t, t.TempDir())
	_, last := Events.Since(0, 1)
	tc.kill("worker3")
	resp, err := http.Get(tc.srv.URL + "/api/v1/cluster/events?after=" + itoa(last))
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Events  []Event `json:"events"`
		LastSeq int64   `json:"last_seq"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	found := false
	for _, e := range out.Events {
		if e.Msg == "WORKER_DEAD" && e.Attrs["worker_id"] == "worker3" {
			found = true
			if _, ok := e.Attrs["component"]; ok {
				t.Fatal("component attr should be dropped")
			}
		}
	}
	if !found || out.LastSeq <= last {
		t.Fatalf("WORKER_DEAD not in feed: %+v", out)
	}
	// plain log lines (not UPPER_SNAKE event names) stay out of the feed
	slog.Info("listening", "addr", ":8000")
	if evs, _ := Events.Since(out.LastSeq, 10); len(evs) != 0 {
		t.Fatalf("non-event line captured: %+v", evs)
	}
}

func TestInfoEndpoint(t *testing.T) {
	tc := newCluster(t, t.TempDir())
	resp, err := http.Get(tc.srv.URL + "/api/v1/cluster/info")
	if err != nil {
		t.Fatal(err)
	}
	var info map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&info)
	resp.Body.Close()
	if info["replication_factor"] != float64(2) || info["chunk_size"] != float64(testChunk) || info["demo_tools"] != true {
		t.Fatalf("info %v", info)
	}
}

func TestDemoCorruptIsDetectedAndRepaired(t *testing.T) {
	tc := newCluster(t, t.TempDir())
	data := randBytes(3 * testChunk)
	res := tc.upload(data, "f", nil)
	ch := res.Chunks[1]
	ws := append([]string(nil), ch.Workers...)
	sort.Strings(ws)
	body, _ := json.Marshal(map[string]string{"chunk_id": ch.ChunkID, "worker_id": ws[0]})
	resp := tc.post("/api/v1/cluster/demo/corrupt", json.RawMessage(body))
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("demo corrupt: %d", resp.StatusCode)
	}
	if got, _, _ := tc.workers[ws[0]].store.Get(ch.ChunkID); bytes.Equal(got, data[testChunk:2*testChunk]) {
		t.Fatal("bytes on disk were not changed")
	}
	if got, err := tc.download(res.ObjectID); err != nil || !bytes.Equal(got, data) {
		t.Fatal("corrupted bytes must never be served")
	}
	if !tc.replicas(res.ObjectID)[ch.ChunkID][ws[0]+":CORRUPT"] {
		t.Fatal("corruption not detected on read")
	}
	tc.repairPass()
	if got, _, _ := tc.workers[ws[0]].store.Get(ch.ChunkID); !bytes.Equal(got, data[testChunk:2*testChunk]) {
		t.Fatal("not repaired")
	}
}

func TestDemoToolsDisabledByDefault(t *testing.T) {
	tc := newCluster(t, t.TempDir(), func(c *config.Config) { c.DemoTools = false })
	resp := tc.post("/api/v1/cluster/demo/corrupt", map[string]string{"chunk_id": "x-c00000", "worker_id": "worker1"})
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("demo endpoint must be off unless DEMO_TOOLS is set, got %d", resp.StatusCode)
	}
	if config.Defaults().DemoTools {
		t.Fatal("DemoTools must default to false")
	}
}

func itoa(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

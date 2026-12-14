package signalstest_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/turfbuild/turf-watcher-go/signals"
	"github.com/turfbuild/turf-watcher-go/signalstest"
)

// The admin surface sets the watch set and reports every request it saw,
// headers included.
func TestAdmin(t *testing.T) {
	fake := signalstest.New("prod-east", false)
	mux := http.NewServeMux()
	mux.Handle("/admin/", fake.Admin())
	mux.Handle("/", fake)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/admin/watch-set", strings.NewReader(
		`{"provider":"hashicorp/kubernetes","items":[{"identity":{"api_version":"v1","kind":"ConfigMap","name":"c","namespace":"n"},"types":["kubernetes_config_map_v1"]}]}`))
	res, err := http.DefaultClient.Do(req)
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("PUT watch-set: %v %v", res, err)
	}
	postPath, wsPath := signals.Paths("prod-east", false)
	res, err = http.Post(srv.URL+wsPath, "application/json", strings.NewReader(`{"provider":"hashicorp/kubernetes"}`))
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("WatchSet: %v %v", res, err)
	}
	var ws signals.WatchSetJSON
	_ = json.NewDecoder(res.Body).Decode(&ws)
	if ws.Provider != "registry.opentofu.org/hashicorp/kubernetes" || len(ws.Items) != 1 || !ws.Built ||
		len(ws.Items[0].Types) != 1 || ws.Items[0].Types[0] != "kubernetes_config_map_v1" {
		t.Errorf("watch set = %+v", ws)
	}
	body := `[{"specversion":"1.0","type":"build.turf.heartbeat","source":"prod-east","id":"a1","data":{"provider":"hashicorp/kubernetes"}}]`
	preq, _ := http.NewRequest(http.MethodPost, srv.URL+postPath, strings.NewReader(body))
	preq.Header.Set("Content-Type", signals.ContentTypeBatch)
	preq.Header.Set("Authorization", "Bearer x")
	if res, err := http.DefaultClient.Do(preq); err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("Post: %v %v", res, err)
	}
	// A wrong content type is a 415, and still recorded.
	if res, _ := http.Post(srv.URL+postPath, "text/plain", strings.NewReader(body)); res.StatusCode != http.StatusUnsupportedMediaType {
		t.Errorf("text/plain: %d", res.StatusCode)
	}

	res, err = http.Get(srv.URL + "/admin/received")
	if err != nil {
		t.Fatal(err)
	}
	var got signalstest.Received
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(res.Body)
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatalf("%v: %s", err, buf.Bytes())
	}
	if len(got.Posts) != 2 || got.Posts[0].Headers.Get("Authorization") != "Bearer x" || got.Posts[1].Headers.Get("Authorization") != "" ||
		len(got.Posts[0].Events) != 1 || got.Posts[0].Events[0].Type != signals.TypeHeartbeat || len(got.WatchSetCalls) != 1 {
		t.Errorf("received = %s", buf.Bytes())
	}
}

// Events whose source is not the URL's are refused, and the bounds hold.
func TestRefusals(t *testing.T) {
	fake := signalstest.New("prod-east", false)
	fake.SetWatchSet("hashicorp/kubernetes")
	srv := httptest.NewServer(fake)
	defer srv.Close()
	postPath, _ := signals.Paths("prod-east", false)
	body := `[{"specversion":"1.0","type":"build.turf.heartbeat","source":"prod-west","id":"a1","data":{"provider":"hashicorp/kubernetes"}},
	          {"specversion":"1.0","type":"build.turf.nope","source":"prod-east","id":"a2","data":{}}]`
	res, err := http.Post(srv.URL+postPath, signals.ContentTypeBatch, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var ans signals.AnswerJSON
	_ = json.NewDecoder(res.Body).Decode(&ans)
	if ans.Events.Received != 2 || ans.Events.Invalid != 1 || ans.Events.Ignored != 1 || ans.WatchSetVersion == nil {
		t.Errorf("answer = %+v", ans)
	}
	if len(fake.Violations()) != 1 {
		t.Errorf("violations = %v", fake.Violations())
	}
}

// An identity is any JSON object: the endpoint matches its attributes and
// values and knows no platform's shape.
func TestIdentitiesOfAnyShape(t *testing.T) {
	fake := signalstest.New("prod-account", false)
	served := `{"account_id":"111122223333","function_name":"checkout","qualifier":null,"region":"us-east-1"}`
	fake.SetWatchSet("hashicorp/aws", served)
	srv := httptest.NewServer(fake)
	defer srv.Close()
	postPath, _ := signals.Paths("prod-account", false)
	event := func(id, identity string) string {
		return `{"specversion":"1.0","type":"build.turf.signal","source":"prod-account","id":"` + id + `","data":{"provider":"hashicorp/aws","kinds":[],"identity":` + identity + `}}`
	}
	body := "[" + event("a1", served) + "," + event("a2", `{"account_id":"111122223333","function_name":"other","region":"us-east-1"}`) + "]"
	res, err := http.Post(srv.URL+postPath, signals.ContentTypeBatch, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var ans signals.AnswerJSON
	_ = json.NewDecoder(res.Body).Decode(&ans)
	if ans.Signals.Accepted != 1 || ans.Signals.Unknown != 1 || ans.Signals.Invalid != 0 {
		t.Errorf("answer = %+v", ans)
	}
	if got := fake.Signals()[0].IdentityJSON; got != served {
		t.Errorf("recorded identity %s, want it as served", got)
	}
}

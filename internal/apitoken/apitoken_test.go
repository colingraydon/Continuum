package apitoken

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

var (
	tokA = strings.Repeat("a", MinBytes)
	tokB = strings.Repeat("b", MinBytes)
)

func TestParse(t *testing.T) {
	if got, err := Parse(""); err != nil || got != nil {
		t.Errorf("Parse(\"\") = %v, %v; want nil, nil (auth off)", got, err)
	}
	got, err := Parse(tokA + "," + tokB)
	if err != nil || len(got) != 2 || got[0] != tokA {
		t.Errorf("Parse(two) = %v, %v; want [A B]", got, err)
	}
	if _, err := Parse(tokA + ",short"); err == nil {
		t.Error("Parse accepted a token under MinBytes")
	}
}

func TestValid(t *testing.T) {
	toks := Tokens{tokA, tokB}
	cases := map[string]bool{
		"Bearer " + tokA:       true,
		"Bearer " + tokB:       true, // rotation: any listed token
		"bearer " + tokA:       true, // scheme is case-insensitive
		"":                     false,
		tokA:                   false, // no scheme
		"Basic " + tokA:        false,
		"Bearer " + tokA + "x": false,
		"Bearer " + tokA[:31]:  false,
		"Bearer  " + tokA:      false, // extra space is part of the credential
		"Bearer " + strings.Repeat("c", MinBytes): false,
	}
	for header, want := range cases {
		if got := toks.Valid(header); got != want {
			t.Errorf("Valid(%q) = %v, want %v", header, got, want)
		}
	}
}

func TestRequire(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	h := Require(Tokens{tokA}, ok)
	cases := []struct {
		method, path, auth string
		want               int
	}{
		{http.MethodGet, "/keys/k", "", http.StatusUnauthorized},
		{http.MethodPut, "/keys/k", "Bearer wrong", http.StatusUnauthorized},
		{http.MethodGet, "/keys/k", "Bearer " + tokA, http.StatusNoContent},
		{http.MethodPost, "/gossip", "", http.StatusUnauthorized}, // peer routes too
		{http.MethodGet, "/health", "", http.StatusNoContent},     // probe stays open
		{http.MethodGet, "/metrics", "", http.StatusNoContent},    // scraper stays open
		{http.MethodPost, "/health", "", http.StatusUnauthorized}, // only GET is exempt
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if tc.auth != "" {
			req.Header.Set("Authorization", tc.auth)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.want {
			t.Errorf("%s %s auth=%q: got %d, want %d", tc.method, tc.path, tc.auth, w.Code, tc.want)
		}
		if w.Code == http.StatusUnauthorized && w.Header().Get("WWW-Authenticate") == "" {
			t.Errorf("%s %s: 401 without WWW-Authenticate", tc.method, tc.path)
		}
	}
}

func TestRequire_OffPassesThrough(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	w := httptest.NewRecorder()
	Require(nil, ok).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/keys/k", nil))
	if w.Code != http.StatusNoContent {
		t.Errorf("auth off: got %d, want 204", w.Code)
	}
}

func TestTransport(t *testing.T) {
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Get("Authorization"))
	}))
	defer srv.Close()
	c := &http.Client{Transport: Transport(Tokens{tokA, tokB}, nil)}

	// Act: one plain request, one that already names its own credential.
	req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
	if _, err := c.Do(req); err != nil {
		t.Fatal(err)
	}
	if req.Header.Get("Authorization") != "" {
		t.Error("Transport modified the caller's request")
	}
	req2, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
	req2.Header.Set("Authorization", "Bearer mine")
	if _, err := c.Do(req2); err != nil {
		t.Fatal(err)
	}

	// Assert: the first token is sent; an existing header is left alone.
	if len(seen) != 2 || seen[0] != "Bearer "+tokA || seen[1] != "Bearer mine" {
		t.Errorf("server saw %q, want [Bearer <first token>, Bearer mine]", seen)
	}
	if Transport(nil, http.DefaultTransport) != http.DefaultTransport {
		t.Error("Transport with no tokens should return base unchanged")
	}
}

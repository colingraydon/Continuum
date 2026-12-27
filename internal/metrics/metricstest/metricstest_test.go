package metricstest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPopulated_EveryLabelledFamilyHasASeries(t *testing.T) {
	m, err := Populated()
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`continuum_http_requests_total{method="GET",path="/keys/",status="200"} 1`,
		`continuum_antientropy_vnode_syncs_total{result="repaired"} 1`,
		`continuum_hints_pending{node="n2"} 3`,
		`continuum_hints_lost_total{node="n3"} 7`,
		"continuum_ring_suspect_nodes 1",
		"continuum_store_tables 4",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("exposition is missing %q", want)
		}
	}
}

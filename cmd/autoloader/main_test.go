package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/m-lab/autoloader/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestInstrument(t *testing.T) {
	h := instrument("test", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))

	got := testutil.ToFloat64(metrics.LoadRequestsTotal.WithLabelValues("test", "500"))
	if got != 1 {
		t.Errorf("LoadRequestsTotal{version=test, code=500} = %v, want 1", got)
	}
}

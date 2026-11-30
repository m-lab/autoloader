package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// AutoloadDuration is a histogram of the latency of the autoloading process
	// for each datatype.
	AutoloadDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "autoloader_duration",
			Help: "A histogram of autoload latency for each datatype.",
			Buckets: []float64{
				10, 21.5, 46.4,
				100, 215, 464,
				1000, 2150, 4640,
				10000, 21500, 46400,
			},
		},
		[]string{"version", "experiment", "datatype", "period", "status"},
	)

	// BigQueryOperationsTotal counts the number of create, update, and load operations
	// that the autoloader performs in BigQuery.
	BigQueryOperationsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "autoloader_bigquery_operations_total",
			Help: "The number of create, update, and load operations that the autoloader performs.",
		},
		[]string{"version", "experiment", "datatype", "operation", "status"},
	)

	// LoadedDates keeps track of the most recently loaded date for each datatype
	// and job period type (e.g., daily).
	LoadedDates = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "autoloader_loaded_dates",
			Help: "Most recently loaded date for each datatype and job period type.",
		},
		[]string{"version", "experiment", "datatype", "period", "status"},
	)

	// LoadErrorsTotal counts the failures of v3 load jobs per org and BigQuery
	// reason. A failed job counts once for each distinct org and reason it
	// names. The org is "unknown" when the error names no file.
	LoadErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "autoloader_load_errors_total",
			Help: "The number of v3 load job failures per org and BigQuery reason; a failed job counts once for each distinct org and reason it names.",
		},
		[]string{"version", "experiment", "datatype", "org", "reason"},
	)

	// LoadRequestsTotal counts the load requests by API version and HTTP
	// status code. Unlike the per-datatype metrics, it also counts the
	// requests that fail before any datatype is processed.
	LoadRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "autoloader_load_requests_total",
			Help: "The number of load requests, by API version and HTTP status code.",
		},
		[]string{"version", "code"},
	)
)

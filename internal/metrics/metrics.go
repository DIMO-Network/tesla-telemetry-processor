package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var BatchRequestDuration = promauto.NewHistogram(
	prometheus.HistogramOpts{
		Namespace: "tesla_telemetry_processor",
		Subsystem: "tesla",
		Name:      "batch_request_duration_seconds",
		Buckets:   []float64{.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500},
	},
)

var TotalWindowProcessingDuration = promauto.NewHistogramVec(
	prometheus.HistogramOpts{
		Namespace: "tesla_telemetry_processor",
		Subsystem: "tesla",
		Name:      "total_window_processing_duration_seconds",
		Buckets:   []float64{.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500},
	},
	[]string{"status"},
)

var VehiclesTransmittingData = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "tesla_telemetry_processor",
		Subsystem: "tesla",
		Name:      "vehicles_transmitting_data",
	},
)

var BatchSize = promauto.NewCounter(
	prometheus.CounterOpts{
		Namespace: "tesla_telemetry_processor",
		Subsystem: "tesla",
		Name:      "batch_size"},
)

var RequestCount = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Namespace: "tesla_telemetry_processor",
		Subsystem: "tesla",
		Name:      "dis_request_count",
		Help:      "The total number of DIS requests",
	},
	[]string{"status"},
)

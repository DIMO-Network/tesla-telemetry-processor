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

// var TotalBatchesToSend = promauto.NewHistogram(
// 	prometheus.HistogramOpts{
// 		Namespace: "tesla_telemetry_processor",
// 		Subsystem: "tesla",
// 		Name:      "total_number_of_batches",
// 		Buckets:   []float64{10, 25, 100, 6, 10, 25, 50, 100, 250, 500},
// 	},
// )

// var BatchSize = promauto.NewHistogram(
// 	prometheus.HistogramOpts{
// 		Namespace: "tesla_telemetry_processor",
// 		Subsystem: "tesla",
// 		Name:      "batch_size",
// 		Buckets:   []float64{0, 1, 3, 6, 10, 25, 50, 100, 250, 500},
// 	},
// )

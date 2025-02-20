package services

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/rs/zerolog"
)

type DISClient struct {
	host                *url.URL
	client              *http.Client
	retry               int
	retryBackoffSeconds int
	logger              *zerolog.Logger
}

func NewDISClient(teslaDISClientTLSCert, teslaDISClientTLSKey, disCACert, host string, retryBackoffSeconds int, retry int, logger *zerolog.Logger) (*DISClient, error) {
	teslaDISCert, err := tls.X509KeyPair([]byte(teslaDISClientTLSCert), []byte(teslaDISClientTLSKey))
	if err != nil {
		return nil, fmt.Errorf("failed to create cert key pair: %w", err)
	}

	disCertPool := x509.NewCertPool()
	if ok := disCertPool.AppendCertsFromPEM([]byte(disCACert)); !ok {
		return nil, fmt.Errorf("failed to parse certificates: %w", err)
	}

	teslaDISTLSConf := tls.Config{
		Certificates: []tls.Certificate{teslaDISCert},
		RootCAs:      disCertPool,
	}

	url, err := url.ParseRequestURI(host)
	if err != nil {
		return nil, fmt.Errorf("failed to parse url: %w", err)
	}

	return &DISClient{
		client: &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &teslaDISTLSConf,
			},
			Timeout: 5 * time.Second,
		},
		retry:               retry,
		retryBackoffSeconds: retryBackoffSeconds,
		host:                url,
		logger:              logger,
	}, nil
}

func (d *DISClient) Send(ctx context.Context, data []byte) error {
	timer := prometheus.NewTimer(batchRequestDuration)
	defer timer.ObserveDuration()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.host.String(), bytes.NewBuffer(data))
	if err != nil {
		return err
	}

	for i := range d.retry {
		resp, err := d.client.Do(req)
		if err != nil {
			d.logger.Err(err).Int("retryAttempt", i).Msgf("failed to send http request to DIS. retrying in %d seconds", d.retryBackoffSeconds)
			time.Sleep(time.Duration(d.retryBackoffSeconds) * time.Second)
			continue
		}

		if resp.StatusCode == http.StatusOK {
			return nil
		}

		if resp.StatusCode < http.StatusInternalServerError {
			err := fmt.Errorf("invalid status code, not retrying: %d", resp.StatusCode)
			d.logger.Err(err).Msg("failed to send to dis")
			return err
		}

		time.Sleep(time.Duration(d.retryBackoffSeconds) * time.Second)
	}

	return fmt.Errorf("failed to send data to DIS: retry limit %d exceeded", d.retry)
}

var batchRequestDuration = promauto.NewHistogram(
	prometheus.HistogramOpts{
		Namespace: "tesla_telemetry_processor",
		Subsystem: "tesla",
		Name:      "batch_request_duration_seconds",
		Buckets:   []float64{.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500},
	},
)

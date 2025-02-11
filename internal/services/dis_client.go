package services

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/rs/zerolog"
)

type DISClient struct {
	host   *url.URL
	client *http.Client
	retry  int
	logger *zerolog.Logger
}

func NewDISClient(teslaDISClientTLSCert, teslaDISClientTLSKey, disCACert, host string, logger *zerolog.Logger) (*DISClient, error) {
	teslaDISCert, err := tls.X509KeyPair([]byte(teslaDISClientTLSCert), []byte(teslaDISClientTLSKey))
	if err != nil {
		return nil, err
	}

	disCertPool := x509.NewCertPool()
	if ok := disCertPool.AppendCertsFromPEM([]byte(disCACert)); !ok {
		return nil, err
	}

	teslaDISTLSConf := tls.Config{
		Certificates: []tls.Certificate{teslaDISCert},
		RootCAs:      disCertPool,
	}

	url, err := url.ParseRequestURI(host)
	if err != nil {
		return nil, err
	}

	return &DISClient{
		client: &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &teslaDISTLSConf,
			},
			Timeout: 5 * time.Second,
		},
		host: url,
	}, nil
}

func (d *DISClient) Send(ctx context.Context, data []byte) error {
	var errs []error

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.host.String(), bytes.NewBuffer(data))
	if err != nil {
		return err
	}

	for i := range d.retry {
		resp, err := d.client.Do(req)
		if err != nil {
			errs = append(errs, err)
			continue
		}

		if resp.StatusCode == http.StatusOK {
			return nil
		}

		if resp.StatusCode < http.StatusInternalServerError {
			errs = append(errs, fmt.Errorf("non-200 response from dis: %d", resp.StatusCode))
			break
		}

		errs = append(errs, fmt.Errorf("dis server error: %d; retry: %d", resp.StatusCode, i))
	}

	return errors.Join(errs...)
}

package services

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/rs/zerolog"
)

type DISClient struct {
	host   *url.URL
	client *http.Client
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

func (d *DISClient) Send(ctx context.Context, data []byte) (bool, error) {

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.host.String(), bytes.NewBuffer(data))
	if err != nil {
		return false, err
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return false, err
	}

	defer resp.Body.Close()
	if _, err := io.ReadAll(resp.Body); err != nil {
		return false, err
	}

	if resp.StatusCode != http.StatusOK {
		d.logger.Err(err).Msg("failed to send data to DIS")
		return false, err
	}

	return true, nil
}

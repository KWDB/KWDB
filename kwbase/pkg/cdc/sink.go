//
// Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
//
// This software is the confidential and proprietary information of Shanghai Yunxi Technology Co, Ltd.
// You shall not disclose such confidential information and shall use it only in accordance with
// the terms of the license agreement you entered into with Shanghai Yunxi Technology Co, Ltd.
//
// Shanghai Yunxi Technology Co, Ltd makes no representations or warranties about the suitability
// of the software, either express or implied, including but not limited to the implied warranties
// of merchantability, fitness for a particular purpose, or non-infringement. Shanghai Yunxi
// Technology Co, Ltd shall not be liable for any damages suffered by licensee as a result
// of using, modifying or distributing this software or its derivatives.
//

package cdc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	gojson "encoding/json"
	"fmt"
	"io/ioutil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"gitee.com/kwbasedb/kwbase/pkg/cdc/cdcpb"
	"gitee.com/kwbasedb/kwbase/pkg/settings"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgcode"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgerror"
	"gitee.com/kwbasedb/kwbase/pkg/util/log"
	"gitee.com/kwbasedb/kwbase/pkg/util/syncutil"
	"gitee.com/kwbasedb/kwbase/pkg/util/timeutil"
	"github.com/Shopify/sarama"
	"github.com/jackc/pgx"
	"github.com/pkg/errors"
)

// Sink schemes
const (
	SinkSchemeKafka = "kafka"
	SinkSchemeMock  = "mock"
)

// URI query parameter names
const (
	queryParamTopic          = "topic_name"
	queryParamSchemaTopic    = "schema_topic"
	queryParamTLS            = "tls_enabled"
	queryParamCACert         = "ca_cert"
	queryParamClientCert     = "client_cert"
	queryParamClientKey      = "client_key"
	queryParamCAFile         = "ca_cert_file"
	queryParamClientCertFile = "client_cert_file"
	queryParamClientKeyFile  = "client_key_file"
	queryParamSASL           = "sasl_enabled"
	queryParamSASLHandshake  = "sasl_handshake"
	queryParamSASLUser       = "sasl_user"
	queryParamSASLPassword   = "sasl_password"
	queryParamSync           = "sync_mode"
	queryParamMockDB         = "mock_sink_to_db"
)

// TsPipeSinkMaxRetries controls the maximum retry count for pipe sink operations.
var TsPipeSinkMaxRetries = func() *settings.IntSetting {
	s := settings.RegisterNonNegativeIntSetting(
		"ts.pipe.sink_max_retries",
		"the max retry times of pipe sink",
		5,
	)
	s.SetVisibility(settings.Public)
	return s
}()

// Sink is the common interface for all message destinations.
type Sink interface {
	Send(ctx context.Context, key string, value []byte) error
	SendWithFormat(ctx context.Context, format cdcpb.FormatType, value []byte) error
	SendHighWater(ctx context.Context, highWater int64) error
	Flush(ctx context.Context) error
	Close() error
}

// ---------------------------------------------------------------------------
// Kafka sink configuration and implementation
// ---------------------------------------------------------------------------

// kafkaConnParams bundles all connection and authentication parameters for a Kafka sink.
type kafkaConnParams struct {
	brokers           string
	topic             string
	tlsOn             bool
	caMaterial        []byte
	certMaterial      []byte
	keyMaterial       []byte
	saslOn            bool
	saslInitHandshake bool
	saslUser          string
	saslPass          string
	syncSend          bool
	retryLimit        int
	maxMsgBytes       int
}

// extractKafkaParams parses the sink URI and extracts a kafkaConnParams struct.
// It validates all mandatory and conditional parameters, returning descriptive errors.
func extractKafkaParams(sinkURI string) (*kafkaConnParams, error) {
	u, err := url.Parse(sinkURI)
	if err != nil {
		return nil, errors.Wrap(err, "invalid kafka sink URL")
	}
	raw := u.Query()

	p := &kafkaConnParams{
		brokers:           u.Host,
		saslInitHandshake: true, // default to true
	}

	// --- topic (required) ---
	p.topic = raw.Get(queryParamTopic)
	if p.topic == "" {
		return nil, errors.Errorf("sink URI missing required parameter %q", queryParamTopic)
	}

	// --- unsupported feature ---
	if raw.Get(queryParamSchemaTopic) != "" {
		return nil, errors.Errorf("schema_topic is not yet available")
	}

	// --- TLS ---
	if v := raw.Get(queryParamTLS); v != "" {
		on, err := parseBoolParam(v, queryParamTLS)
		if err != nil {
			return nil, err
		}
		p.tlsOn = on
	}

	// --- certificates ---
	// File-based inputs take precedence over inline base64.
	caFile := raw.Get(queryParamCAFile)
	certFile := raw.Get(queryParamClientCertFile)
	keyFile := raw.Get(queryParamClientKeyFile)

	hasFiles := caFile != "" || certFile != "" || keyFile != ""
	if hasFiles {
		if !p.tlsOn {
			return nil, errors.New("certificate files given but TLS is not enabled")
		}
		p.caMaterial, err = loadFileBytes(caFile)
		if err != nil {
			return nil, errors.Wrap(err, "reading CA certificate file")
		}
		p.certMaterial, err = loadFileBytes(certFile)
		if err != nil {
			return nil, errors.Wrap(err, "reading client certificate file")
		}
		p.keyMaterial, err = loadFileBytes(keyFile)
		if err != nil {
			return nil, errors.Wrap(err, "reading client key file")
		}
	} else {
		// Inline base64-encoded data
		p.caMaterial, err = decodeBase64Param(raw, queryParamCACert)
		if err != nil {
			return nil, err
		}
		p.certMaterial, err = decodeBase64Param(raw, queryParamClientCert)
		if err != nil {
			return nil, err
		}
		p.keyMaterial, err = decodeBase64Param(raw, queryParamClientKey)
		if err != nil {
			return nil, err
		}
		// If inline cert/key are provided, TLS must be on.
		if (p.certMaterial != nil || p.keyMaterial != nil) && !p.tlsOn {
			return nil, errors.Errorf("TLS client credentials require %s=true", queryParamTLS)
		}
	}

	// --- SASL ---
	if v := raw.Get(queryParamSASL); v != "" {
		on, err := parseBoolParam(v, queryParamSASL)
		if err != nil {
			return nil, err
		}
		p.saslOn = on
	}

	if v := raw.Get(queryParamSASLHandshake); v != "" {
		if !p.saslOn {
			return nil, errors.Errorf("%s can only be used when SASL is enabled", queryParamSASLHandshake)
		}
		val, err := parseBoolParam(v, queryParamSASLHandshake)
		if err != nil {
			return nil, err
		}
		p.saslInitHandshake = val
	}

	p.saslUser = raw.Get(queryParamSASLUser)
	p.saslPass = raw.Get(queryParamSASLPassword)

	if p.saslOn {
		if p.saslUser == "" {
			return nil, errors.New("SASL is enabled but sasl_user is not set")
		}
		if p.saslPass == "" {
			return nil, errors.New("SASL is enabled but sasl_password is not set")
		}
	} else {
		if p.saslUser != "" || p.saslPass != "" {
			return nil, errors.Errorf("SASL credentials found but %s is false", queryParamSASL)
		}
	}

	// --- sync / async ---
	if v := raw.Get(queryParamSync); v != "" {
		on, err := parseBoolParam(v, queryParamSync)
		if err != nil {
			return nil, err
		}
		p.syncSend = on
	}

	return p, nil
}

// loadFileBytes reads the file at path and returns its content. Empty path yields nil, nil.
func loadFileBytes(path string) ([]byte, error) {
	if path == "" {
		return nil, nil
	}
	data, err := ioutil.ReadFile(path)
	if err != nil {
		return nil, errors.Wrapf(err, "cannot read file %q", path)
	}
	return data, nil
}

// decodeBase64Param decodes a base64 query parameter, removes it from raw, and returns raw bytes.
func decodeBase64Param(raw url.Values, name string) ([]byte, error) {
	enc := raw.Get(name)
	raw.Del(name)
	if enc == "" {
		return nil, nil
	}
	dec, err := base64.StdEncoding.DecodeString(enc)
	if err != nil {
		return nil, errors.Errorf("parameter %q contains invalid base64 data", name)
	}
	return dec, nil
}

// parseBoolParam converts a query value to bool, or returns a descriptive error.
func parseBoolParam(val, name string) (bool, error) {
	b, err := strconv.ParseBool(val)
	if err != nil {
		return false, errors.Errorf("parameter %q must be 'true' or 'false', got %q", name, val)
	}
	return b, nil
}

// kafkaSink is a Sink implementation backed by a Kafka cluster.
type kafkaSink struct {
	params *kafkaConnParams

	client    sarama.Client
	syncProd  sarama.SyncProducer
	asyncProd sarama.AsyncProducer

	// Async flush coordination
	mu         syncutil.Mutex
	cond       *sync.Cond
	pending    int
	firstErr   error
	terminated bool

	wg     sync.WaitGroup
	stopCh chan struct{}
}

var _ Sink = (*kafkaSink)(nil)

// newKafkaSink creates a new Kafka sink from the given connection parameters.
func newKafkaSink(params *kafkaConnParams) (Sink, error) {
	cfg := sarama.NewConfig()
	cfg.ClientID = "KaiwuDB"
	cfg.Net.DialTimeout = 500 * time.Millisecond
	cfg.Producer.Return.Successes = true
	cfg.Producer.Retry.Max = params.retryLimit
	cfg.Producer.Retry.Backoff = 2 * time.Second
	cfg.Producer.MaxMessageBytes = 1024 * 1024 * 1024 // 1 GiB

	// TLS setup
	if params.tlsOn {
		tc := &tls.Config{}
		if len(params.caMaterial) > 0 {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(params.caMaterial) {
				return nil, errors.New("failed to add CA certificate to pool")
			}
			tc.RootCAs = pool
		}
		if len(params.certMaterial) > 0 {
			if len(params.keyMaterial) == 0 {
				return nil, errors.New("client certificate supplied without a private key")
			}
			kp, err := tls.X509KeyPair(params.certMaterial, params.keyMaterial)
			if err != nil {
				return nil, errors.Wrap(err, "invalid client certificate/key pair")
			}
			tc.Certificates = []tls.Certificate{kp}
		}
		cfg.Net.TLS.Enable = true
		cfg.Net.TLS.Config = tc
	}

	// SASL
	if params.saslOn {
		cfg.Net.SASL.Enable = true
		cfg.Net.SASL.Handshake = params.saslInitHandshake
		cfg.Net.SASL.User = params.saslUser
		cfg.Net.SASL.Password = params.saslPass
	}

	brokerList := strings.Split(params.brokers, ",")
	client, err := sarama.NewClient(brokerList, cfg)
	if err != nil {
		return nil, pgerror.Wrapf(err, pgcode.CannotConnectNow,
			"kafka connection to %s failed", params.brokers)
	}

	ks := &kafkaSink{
		params: params,
		client: client,
		stopCh: make(chan struct{}),
	}
	ks.cond = sync.NewCond(&ks.mu)

	if params.syncSend {
		ks.syncProd, err = sarama.NewSyncProducerFromClient(client)
		if err != nil {
			_ = client.Close()
			return nil, pgerror.Wrapf(err, pgcode.CannotConnectNow,
				"kafka sync producer setup for %s failed", params.brokers)
		}
	} else {
		ks.asyncProd, err = sarama.NewAsyncProducerFromClient(client)
		if err != nil {
			_ = client.Close()
			return nil, pgerror.Wrapf(err, pgcode.CannotConnectNow,
				"kafka async producer setup for %s failed", params.brokers)
		}
		ks.wg.Add(1)
		go ks.drainAsyncResults()
	}

	return ks, nil
}

// drainAsyncResults reads from the async producer channels and updates pending count and errors.
func (ks *kafkaSink) drainAsyncResults() {
	defer ks.wg.Done()
	for {
		select {
		case <-ks.stopCh:
			return
		case _, ok := <-ks.asyncProd.Successes():
			if !ok {
				return
			}
			ks.mu.Lock()
			ks.pending--
			if ks.pending == 0 {
				ks.cond.Broadcast()
			}
			ks.mu.Unlock()
		case e, ok := <-ks.asyncProd.Errors():
			if !ok {
				return
			}
			ks.mu.Lock()
			if ks.firstErr == nil {
				ks.firstErr = e.Err
			}
			ks.pending--
			if ks.pending == 0 {
				ks.cond.Broadcast()
			}
			ks.mu.Unlock()
		}
	}
}

// buildMessage creates a sarama.ProducerMessage with the given key/value.
func (ks *kafkaSink) buildMessage(key string, value []byte) *sarama.ProducerMessage {
	return &sarama.ProducerMessage{
		Topic: ks.params.topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(value),
	}
}

// Send enqueues a message for delivery (async) or sends it immediately (sync).
func (ks *kafkaSink) Send(ctx context.Context, key string, value []byte) error {
	return ks.sendMessage(ctx, ks.buildMessage(key, value))
}

// SendWithFormat ignores the format hint and delegates to Send.
func (ks *kafkaSink) SendWithFormat(ctx context.Context, _ cdcpb.FormatType, value []byte) error {
	return ks.Send(ctx, timeutil.Now().String(), value)
}

// SendHighWater pushes a high-water mark message after refreshing metadata.
func (ks *kafkaSink) SendHighWater(ctx context.Context, highWater int64) error {
	// Periodic metadata refresh is safe to call every time; Kafka client caches.
	if err := ks.client.RefreshMetadata(ks.params.topic); err != nil {
		return err
	}
	msg := &sarama.ProducerMessage{
		Topic: ks.params.topic,
		Key:   nil,
		Value: sarama.ByteEncoder(strconv.FormatInt(highWater, 10)),
	}
	return ks.sendMessage(ctx, msg)
}

// sendMessage dispatches the message according to the configured mode.
func (ks *kafkaSink) sendMessage(ctx context.Context, msg *sarama.ProducerMessage) error {
	if ks.params.syncSend {
		_, _, err := ks.syncProd.SendMessage(msg)
		return err
	}

	// Async mode
	ks.mu.Lock()
	defer ks.mu.Unlock()

	if ks.terminated {
		return errors.New("kafka sink has been closed")
	}
	if ks.firstErr != nil {
		return ks.firstErr
	}
	ks.pending++

	select {
	case <-ctx.Done():
		ks.pending--
		return ctx.Err()
	case ks.asyncProd.Input() <- msg:
		return nil
	}
}

// Flush waits until all outstanding async messages are acknowledged.
func (ks *kafkaSink) Flush(ctx context.Context) error {
	if ks.params.syncSend {
		return nil
	}

	ks.mu.Lock()
	if ks.pending == 0 || ks.firstErr != nil {
		err := ks.firstErr
		ks.firstErr = nil
		ks.mu.Unlock()
		return err
	}
	ks.mu.Unlock()

	waitDone := make(chan error, 1)
	go func() {
		ks.mu.Lock()
		defer ks.mu.Unlock()
		for ks.pending > 0 && ks.firstErr == nil {
			ks.cond.Wait()
		}
		err := ks.firstErr
		ks.firstErr = nil
		waitDone <- err
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case e := <-waitDone:
		return e
	}
}

// Close shuts down producers and the underlying client.
func (ks *kafkaSink) Close() error {
	ks.mu.Lock()
	if ks.terminated {
		ks.mu.Unlock()
		return nil
	}
	ks.terminated = true
	ks.mu.Unlock()

	close(ks.stopCh)

	if ks.asyncProd != nil {
		ks.asyncProd.AsyncClose()
	}
	ks.wg.Wait()

	if ks.syncProd != nil {
		if err := ks.syncProd.Close(); err != nil {
			log.Warningf(context.Background(), "closing sync producer: %v", err)
		}
	}
	return ks.client.Close()
}

// MockSink is a test double for the Sink interface that stores messages in memory
// or forwards them to a database for verification.
type MockSink struct {
	table     string
	db        *pgx.Conn
	topic     string
	highWater int64
	mu        syncutil.Mutex
}

var _ Sink = &MockSink{}

// MockData is a global map used by unit tests to capture messages sent to mock sinks.
var MockData map[string][][]byte

// newMockSink creates a mock sink for testing purposes.
func newMockSink(topic, uri string) (Sink, error) {
	s := &MockSink{topic: topic}
	if MockData == nil && cdcpb.MockData != nil {
		MockData = cdcpb.MockData
	}
	if MockData != nil {
		if _, ok := MockData[topic]; !ok {
			MockData[topic] = [][]byte{}
		}
	}
	if strings.Contains(uri, queryParamMockDB) {
		u, err := url.Parse(uri)
		if err != nil {
			return nil, err
		}
		q := u.Query()
		s.table = q.Get(queryParamMockDB)
		cfg, err := pgx.ParseURI(strings.ReplaceAll(uri, "mock://", "postgresql://"))
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.db, err = pgx.Connect(cfg)
		if err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Send processes a message and stores it in the mock database or memory.
func (m *MockSink) Send(_ context.Context, key string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var msg MessageFormat
	if err := gojson.Unmarshal(value, &msg); err != nil {
		return err
	}
	if strings.Contains(msg.Table, "kafka_error") {
		return errors.Errorf("Failed to produce message to topic %s: "+
			"kafka server: Message was too large, server rejected it to avoid allocation error.", m.topic)
	}
	if strings.Contains(msg.Table, "error") {
		return errors.Errorf("Failed to send data to topic %s.", m.topic)
	}
	if m.db != nil {
		if msg.Statement != "" {
			if _, err := m.db.Exec(
				fmt.Sprintf("insert into %s values ($1,$2,$3,$4,$5,$6)", m.table),
				m.topic, msg.Kind, msg.Database, msg.Table, timeutil.Now().UnixMilli(), value,
			); err != nil {
				return err
			}
		} else if len(msg.ColumnValues) > 0 {
			for _, row := range msg.ColumnValues {
				var ts int64
				if strings.Contains(msg.ColumnTypes[0], "TIMESTAMP") {
					ts = int64(row[0].(float64))
				} else {
					ts = timeutil.Now().UnixMilli()
				}
				rowVal, _ := gojson.Marshal(row)
				if _, err := m.db.Exec(
					fmt.Sprintf("insert into %s values ($1,$2,$3,$4,$5,$6)", m.table),
					m.topic, msg.Kind, msg.Database, msg.Table, ts, rowVal,
				); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if MockData == nil {
		fmt.Println(m.topic, key, string(value))
		return nil
	}
	data := make([]byte, len(value))
	copy(data, value)
	MockData[m.topic] = append(MockData[m.topic], data)
	return nil
}

// SendWithFormat delegates to Send, ignoring the format type.
func (m *MockSink) SendWithFormat(ctx context.Context, _ cdcpb.FormatType, value []byte) error {
	return m.Send(ctx, "", value)
}

// SendHighWater records the high-water mark for later verification.
func (m *MockSink) SendHighWater(_ context.Context, highWater int64) error {
	m.highWater = highWater
	return nil
}

// Flush is a no-op for the mock sink.
func (m *MockSink) Flush(_ context.Context) error { return nil }

// Close disconnects the mock database connection if one was opened.
func (m *MockSink) Close() error {
	if m.db != nil {
		return m.db.Close()
	}
	return nil
}

// CheckSlink validates the sink URI by attempting to create a sink (optionally in verify-only mode).
func CheckSlink(sinkURI string, enabled bool) error {
	sink, err := CreateSink(context.Background(), sinkURI, int(TsPipeSinkMaxRetries.Default()), 0, !enabled)
	if err != nil {
		return err
	}
	if !enabled {
		return nil
	}
	return sink.Close()
}

// CreateSink builds the appropriate Sink implementation from the given URI.
func CreateSink(
	_ context.Context, sinkURI string, maxRetries int, maxMsgBytes int, verifyOnly bool,
) (Sink, error) {
	u, err := url.Parse(sinkURI)
	if err != nil {
		return nil, err
	}

	switch u.Scheme {
	case SinkSchemeKafka:
		params, err := extractKafkaParams(sinkURI)
		if err != nil {
			return nil, err
		}
		params.retryLimit = maxRetries
		params.maxMsgBytes = maxMsgBytes
		if verifyOnly {
			return nil, nil
		}
		return newKafkaSink(params)

	case SinkSchemeMock:
		// For mock we only need the topic; parse a minimal config to get it.
		params, err := extractKafkaParams(sinkURI)
		if err != nil {
			return nil, err
		}
		if verifyOnly {
			return nil, nil
		}
		return newMockSink(params.topic, sinkURI)

	default:
		return nil, errors.Errorf("unsupported sink scheme %q", u.Scheme)
	}
}

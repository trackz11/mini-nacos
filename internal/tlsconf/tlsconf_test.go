package tlsconf

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDevSelfSigned(t *testing.T) {
	src := DevSelfSigned()
	cfg, err := src.TLSConfig()
	require.NoError(t, err)
	require.NotNil(t, cfg)
	require.GreaterOrEqual(t, cfg.MinVersion, uint16(tls.VersionTLS12))
	require.Len(t, cfg.Certificates, 1)

	leaf := cfg.Certificates[0].Leaf
	require.NotNil(t, leaf)
	require.True(t, time.Now().After(leaf.NotBefore))
	require.True(t, time.Now().Before(leaf.NotAfter))
	require.Equal(t, "mini-nacos dev", leaf.Subject.CommonName)
	require.Contains(t, leaf.DNSNames, "localhost")

	// 真握手：以该配置起 TLS 服务，客户端信任该证书（RootCAs，非跳过校验）
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	ts.TLS = cfg
	ts.StartTLS()
	defer ts.Close()

	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	client := &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: pool},
	}}
	resp, err := client.Get(ts.URL)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// 证书导出 → 重新加载信任
	pemPath := filepath.Join(t.TempDir(), "dev-cert.pem")
	require.NoError(t, src.WriteCertPEM(pemPath))
}

func TestFromFiles(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	require.NoError(t, WriteSelfSignedPEM(certPath, keyPath))

	cfg, err := FromFiles(certPath, keyPath).TLSConfig()
	require.NoError(t, err)
	require.Len(t, cfg.Certificates, 1)

	// 错误路径：不存在的文件
	_, err = FromFiles(filepath.Join(dir, "none.pem"), keyPath).TLSConfig()
	require.Error(t, err)
}

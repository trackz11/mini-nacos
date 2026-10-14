// Package tlsconf 定义 TLS 配置来源契约（design-m7 §1）：实现可整体替换——
// 开发自签、文件证书，未来可加 ACME / K8s Secret 轮换等，不影响装配与业务代码。
// 密码学均走 stdlib，签名 ECDSA P-256 + SHA-256（安全约束禁用弱哈希）。
package tlsconf

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"sync"
	"time"
)

// loopbackIPs 自签证书的 SAN IP 列表。
func loopbackIPs() []net.IP {
	return []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")}
}

// Source TLS 配置契约：bootstrap 启动时调用一次，返回 nil 表示未启用（调用方走纯 HTTP）。
type Source interface {
	TLSConfig() (*tls.Config, error)
}

// DevSelfSigned 返回内存自签证书 Source：首次调用时生成（SAN 覆盖本机回环与
// localhost），进程内缓存复用。仅供开发/演示——自签不受任何客户端默认信任，
// 证书可经 WriteCertPEM 导出给 CLI/SDK 加载进 RootCAs。
func DevSelfSigned() *SelfSigned { return &SelfSigned{} }

// SelfSigned 内存自签实现（具体类型以便导出证书；同时实现 Source 契约）。
type SelfSigned struct {
	once sync.Once
	cfg  *tls.Config
	der  []byte
	err  error
}

func (s *SelfSigned) TLSConfig() (*tls.Config, error) {
	s.once.Do(func() {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			s.err = fmt.Errorf("tlsconf: generate key: %w", err)
			return
		}
		serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
		if err != nil {
			s.err = fmt.Errorf("tlsconf: serial: %w", err)
			return
		}
		tmpl := x509.Certificate{
			SerialNumber: serial,
			Subject:      pkix.Name{CommonName: "mini-nacos dev"},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(90 * 24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			DNSNames:     []string{"localhost"},
			IPAddresses:  loopbackIPs(),
		}
		der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
		if err != nil {
			s.err = fmt.Errorf("tlsconf: self-sign: %w", err)
			return
		}
		leaf, err := x509.ParseCertificate(der)
		if err != nil {
			s.err = fmt.Errorf("tlsconf: parse self-signed: %w", err)
			return
		}
		s.der = der
		s.cfg = &tls.Config{
			Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}},
			MinVersion:   tls.VersionTLS12,
		}
	})
	return s.cfg, s.err
}

// WriteCertPEM 把自签证书写成 PEM（dev 模式下 bootstrap 导出到 {DataDir}/dev-cert.pem，
// CLI --tls-ca 与 SDK RootCAs 加载它完成可验证的信任）。
func (s *SelfSigned) WriteCertPEM(path string) error {
	if _, err := s.TLSConfig(); err != nil {
		return err
	}
	return os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.der}), 0o644)
}

// FromFiles 返回文件证书 Source（生产形态：证书与私钥路径，PEM）。
func FromFiles(certFile, keyFile string) Source {
	return &fromFiles{certFile: certFile, keyFile: keyFile}
}

type fromFiles struct {
	certFile, keyFile string
}

func (f *fromFiles) TLSConfig() (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(f.certFile, f.keyFile)
	if err != nil {
		return nil, fmt.Errorf("tlsconf: load cert/key: %w", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}, nil
}

// WriteSelfSignedPEM 把新生成的自签证书/私钥写成 PEM 文件（授权迁移：dev → 文件模式
// 复用同一张证书；文件属主自定权限由调用方收紧）。
func WriteSelfSignedPEM(certFile, keyFile string) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return fmt.Errorf("tlsconf: generate key: %w", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return fmt.Errorf("tlsconf: serial: %w", err)
	}
	tmpl := x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "mini-nacos"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  loopbackIPs(),
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		return fmt.Errorf("tlsconf: self-sign: %w", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return fmt.Errorf("tlsconf: marshal key: %w", err)
	}
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		return err
	}
	return os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600)
}

package authsvc

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
)

// JWT（HS256）与 bootstrap token（design-m3 §6.2/§6.3）。
// 纯标准库实现：crypto/hmac + crypto/sha256 + encoding/base64，不引入第三方 JWT 库。

const (
	tokenTTL       = 24 * time.Hour   // JWT 有效期（§6.2）
	bootstrapTTL   = 10 * time.Minute // bootstrap token 有效期（§6.3）
	bootstrapBytes = 32               // 随机字节数 → hex 后 64 字符
)

var b64 = base64.RawURLEncoding // base64url 无 padding

// jwtHeader 固定 header；json.Marshal 按字段序产出 {"alg":"HS256","typ":"JWT"}。
type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

// jwtClaims 载荷：sub/role/nss/iat/exp（iat/exp 为 Unix 秒，exp = iat + 24h）。
type jwtClaims struct {
	Sub  string   `json:"sub"`
	Role string   `json:"role"`
	Nss  []string `json:"nss"`
	Iat  int64    `json:"iat"`
	Exp  int64    `json:"exp"`
}

// Login 校验用户名/密码并签发 JWT。查库与 bcrypt 比对只在请求线程做，绝不进 Apply（§6.1）；
// 用户不存在与密码错误返回同一哨兵，避免用户枚举。
func (s *Service) Login(username, password string) (token string, expiresAt time.Time, err error) {
	user, ok := s.Get(username)
	if !ok || bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)) != nil {
		return "", time.Time{}, ErrInvalidCredentials
	}
	now := time.Now()
	expiresAt = now.Add(tokenTTL)
	token = s.signClaims(jwtClaims{
		Sub:  user.Username,
		Role: user.Role,
		Nss:  user.Namespaces,
		Iat:  now.Unix(),
		Exp:  expiresAt.Unix(),
	})
	return token, expiresAt, nil
}

// Authenticate 本地无状态校验 JWT：签名/格式错误 → ErrInvalidToken，过期 → ErrTokenExpired。
func (s *Service) Authenticate(token string) (Identity, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return Identity{}, ErrInvalidToken
	}
	mac := hmac.New(sha256.New, s.secret)
	mac.Write([]byte(parts[0] + "." + parts[1]))
	got, err := b64.DecodeString(parts[2])
	if err != nil || !hmac.Equal(mac.Sum(nil), got) {
		return Identity{}, ErrInvalidToken
	}
	payload, err := b64.DecodeString(parts[1])
	if err != nil {
		return Identity{}, ErrInvalidToken
	}
	// claims 解成 map：nss 需从 []any 逐项转 []string
	var m map[string]any
	if err := json.Unmarshal(payload, &m); err != nil {
		return Identity{}, ErrInvalidToken
	}
	exp, ok := toInt64(m["exp"])
	if !ok || time.Now().Unix() > exp {
		return Identity{}, ErrTokenExpired
	}
	sub, _ := m["sub"].(string)
	role, _ := m["role"].(string)
	nss := []string{}
	if raw, ok := m["nss"]; ok {
		list, ok := raw.([]any)
		if !ok {
			return Identity{}, ErrInvalidToken
		}
		for _, it := range list {
			ns, ok := it.(string)
			if !ok {
				return Identity{}, ErrInvalidToken
			}
			nss = append(nss, ns)
		}
	}
	return Identity{Username: sub, Role: role, Namespaces: nss}, nil
}

// signClaims 以 HS256 签发：base64url(header).base64url(claims).HMAC-SHA256(secret, 前两段)。
func (s *Service) signClaims(c jwtClaims) string {
	header, _ := json.Marshal(jwtHeader{Alg: "HS256", Typ: "JWT"})
	claims, _ := json.Marshal(c)
	signingInput := b64.EncodeToString(header) + "." + b64.EncodeToString(claims)
	mac := hmac.New(sha256.New, s.secret)
	mac.Write([]byte(signingInput))
	return signingInput + "." + b64.EncodeToString(mac.Sum(nil))
}

// toInt64 把 claims 里的 JSON 数字（any 装箱后为 float64）转为 int64；缺字段/类型不符返回 false。
func toInt64(v any) (int64, bool) {
	f, ok := v.(float64)
	if !ok {
		return 0, false
	}
	return int64(f), true
}

// IssueBootstrapToken 签发一次性 bootstrap token（32 字节随机 hex，10 分钟有效）。
// 仅存本节点内存，不进状态机；服务端启动检测到无任何用户时由装配层签发并打印（§6.3）。
func (s *Service) IssueBootstrapToken() string {
	buf := make([]byte, bootstrapBytes)
	if _, err := rand.Read(buf); err != nil {
		panic(fmt.Sprintf("authsvc: read crypto/rand: %v", err)) // 随机源失败无法安全签发，fail-fast
	}
	token := hex.EncodeToString(buf)
	now := time.Now()
	s.mu.Lock()
	for t, exp := range s.bootstraps { // 顺手清理过期项
		if now.After(exp) {
			delete(s.bootstraps, t)
		}
	}
	s.bootstraps[token] = now.Add(bootstrapTTL)
	s.mu.Unlock()
	if s.log != nil {
		s.log.Info("authsvc: bootstrap token issued", "ttl", bootstrapTTL.String())
	}
	return token
}

// ConsumeBootstrapToken 校验并消费：存在且未过期 → 删除并返回 true（一次性）；
// 不存在/已消费 → false；已过期 → 消费掉并返回 false。
func (s *Service) ConsumeBootstrapToken(token string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	exp, ok := s.bootstraps[token]
	if !ok {
		return false
	}
	delete(s.bootstraps, token)
	return time.Now().Before(exp)
}

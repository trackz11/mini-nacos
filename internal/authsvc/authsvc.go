// Package authsvc 实现认证服务（design-m3 §6）：用户表全内存、写操作经 Command → 一致性层，
// JWT（HS256）签发与校验、三角色权限矩阵与一次性 bootstrap token。
// 「日志即存储」，重启由 WAL 重放重建用户表；快照导出供集群快照聚合（§4.6）。
// 密码校验（bcrypt）只发生在 Login 请求线程，Apply 内纯内存操作（§6.1）。
package authsvc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zelinw/mini-nacos/internal/consensus"
	"golang.org/x/crypto/bcrypt"
)

// User 一条用户记录。
type User struct {
	Username     string   `json:"username"`
	PasswordHash string   `json:"passwordHash"` // bcrypt
	Role         string   `json:"role"`         // admin|operator|reader
	Namespaces   []string `json:"namespaces"`   // operator/reader 授权范围；admin 忽略
}

// 命令 payload（CmdUpsertUser / CmdDeleteUser）。

type UpsertUserPayload struct {
	Operator string
	User     User
}

type DeleteUserPayload struct {
	Operator string
	Username string
}

// 角色枚举。
const (
	RoleAdmin    = "admin"
	RoleOperator = "operator"
	RoleReader   = "reader"
)

var (
	ErrUserNotFound       = errors.New("user not found")
	ErrInvalidCredentials = errors.New("invalid credentials")
	ErrInvalidToken       = errors.New("invalid token")
	ErrTokenExpired       = errors.New("token expired")
)

// Action 权限动作（§6.2 权限矩阵的行）。
type Action int

const (
	ActionRead  Action = iota // GET/订阅/WS
	ActionWrite               // 注册/心跳/注销、配置发布/删除/灰度
	ActionAdmin               // 用户管理
)

// Identity 认证通过后的主体；由 Authenticate 从 JWT claims 解出。
type Identity struct {
	Username   string
	Role       string
	Namespaces []string
}

var (
	usernameRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	roleSet    = map[string]bool{RoleAdmin: true, RoleOperator: true, RoleReader: true}
)

// Service 认证门面：实现 consensus.StateMachine 与重放抑制钩子。
// bootstraps 是仅存本节点内存的一次性 bootstrap token（§6.3），不进状态机。
type Service struct {
	secret     []byte
	cons       consensus.Consensus
	mu         sync.RWMutex
	users      map[string]*User     // key = username
	bootstraps map[string]time.Time // token → 过期时刻
	replaying  atomic.Bool
	log        *slog.Logger
}

func New(secret []byte, logger *slog.Logger) *Service {
	return &Service{
		secret:     append([]byte(nil), secret...),
		users:      map[string]*User{},
		bootstraps: map[string]time.Time{},
		log:        logger,
	}
}

// BindConsensus 绑定一致性实现（与 naming/configsvc 同模式：装配顺序需要先建状态机）。
func (s *Service) BindConsensus(cons consensus.Consensus) {
	if s.cons == nil {
		s.cons = cons
	}
}

// BeginReplay/EndReplay 供 Router 在 WAL 重放期间转发；本状态机无事件，保持模式一致。
func (s *Service) BeginReplay() { s.replaying.Store(true) }
func (s *Service) EndReplay()   { s.replaying.Store(false) }

// Upsert 创建/更新用户：校验入参后在请求线程算 bcrypt，再提交命令（覆盖语义由 Apply 幂等保证）。
func (s *Service) Upsert(ctx context.Context, operator string, username, password, role string, namespaces []string) error {
	if !roleSet[role] {
		return fmt.Errorf("authsvc: invalid role %q", role)
	}
	if !usernameRe.MatchString(username) {
		return fmt.Errorf("authsvc: invalid username %q", username)
	}
	if len(password) < 6 || len(password) > 64 {
		return fmt.Errorf("authsvc: password length must be 6~64 bytes, got %d", len(password))
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return fmt.Errorf("authsvc: hash password: %w", err)
	}
	if s.cons == nil {
		return errors.New("authsvc: consensus not bound yet")
	}
	cmd, err := consensus.NewCommand(consensus.CmdUpsertUser, UpsertUserPayload{
		Operator: operator,
		User: User{
			Username:     username,
			PasswordHash: string(hash),
			Role:         role,
			Namespaces:   append([]string(nil), namespaces...),
		},
	})
	if err != nil {
		return err
	}
	return s.cons.Propose(ctx, cmd)
}

// Delete 删除用户；不存在返回 ErrUserNotFound（不进日志）。
func (s *Service) Delete(ctx context.Context, operator, username string) error {
	if _, ok := s.Get(username); !ok {
		return ErrUserNotFound
	}
	if s.cons == nil {
		return errors.New("authsvc: consensus not bound yet")
	}
	cmd, err := consensus.NewCommand(consensus.CmdDeleteUser, DeleteUserPayload{Operator: operator, Username: username})
	if err != nil {
		return err
	}
	return s.cons.Propose(ctx, cmd)
}

// Get 返回用户拷贝（含 hash，Login 依赖）；不存在返回 false。
func (s *Service) Get(username string) (User, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u, ok := s.users[username]
	if !ok {
		return User{}, false
	}
	return *u, true
}

// List 返回按 username 排序的用户列表；PasswordHash 置空（对外不泄露）。
func (s *Service) List() []User {
	s.mu.RLock()
	users := make([]User, 0, len(s.users))
	for _, u := range s.users {
		c := *u
		c.PasswordHash = ""
		users = append(users, c)
	}
	s.mu.RUnlock()
	sort.Slice(users, func(i, j int) bool { return users[i].Username < users[j].Username })
	return users
}

// Count 当前用户数（§6.3 启动检测「无任何用户」用）。
func (s *Service) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.users)
}

// NamespaceUsed 是否有 operator/reader 用户的授权范围引用了该 namespace
// （命名空间删除守卫用，design-m5 §1.3；admin 角色忽略 namespace，不算引用）。
func (s *Service) NamespaceUsed(ns string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, u := range s.users {
		if u.Role == RoleAdmin {
			continue
		}
		for _, v := range u.Namespaces {
			if v == ns {
				return true
			}
		}
	}
	return false
}

// Apply 实现 consensus.StateMachine：按 §6.1 幂等矩阵执行（upsert 覆盖、delete 不存在 no-op）。
func (s *Service) Apply(cmd consensus.Command) error {
	switch cmd.Type {
	case consensus.CmdUpsertUser:
		var p UpsertUserPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return err
		}
		s.applyUpsert(p.User)
		return nil
	case consensus.CmdDeleteUser:
		var p DeleteUserPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return err
		}
		s.applyDelete(p.Username)
		return nil
	default:
		return fmt.Errorf("authsvc: unknown command type %q", cmd.Type)
	}
}

// applyUpsert：插入或整体覆盖（幂等）。nil namespaces 归一为空切片，保证快照字节稳定。
func (s *Service) applyUpsert(u User) {
	if u.Namespaces == nil {
		u.Namespaces = []string{}
	}
	c := u
	s.mu.Lock()
	s.users[u.Username] = &c
	s.mu.Unlock()
}

// applyDelete：不存在为 no-op（重放安全）。
func (s *Service) applyDelete(username string) {
	s.mu.Lock()
	delete(s.users, username)
	s.mu.Unlock()
}

// Authorize 权限矩阵（§6.2）纯函数：admin 全通过；operator 非管理动作且 namespace ∈ 授权范围；
// reader 仅读且 namespace ∈ 授权范围；未知角色一律拒绝。
func (s *Service) Authorize(id Identity, act Action, namespace string) bool {
	switch id.Role {
	case RoleAdmin:
		return true
	case RoleOperator:
		if act == ActionAdmin {
			return false
		}
		return containsNamespace(id.Namespaces, namespace)
	case RoleReader:
		if act != ActionRead {
			return false
		}
		return containsNamespace(id.Namespaces, namespace)
	default:
		return false
	}
}

func containsNamespace(nss []string, ns string) bool {
	for _, n := range nss {
		if n == ns {
			return true
		}
	}
	return false
}

// SnapshotData 全量导出用户表（含 hash），按 username 排序保证字节稳定（§11 不读时钟）。
func (s *Service) SnapshotData() ([]byte, error) {
	s.mu.RLock()
	users := make([]User, 0, len(s.users))
	for _, u := range s.users {
		users = append(users, *u)
	}
	s.mu.RUnlock()
	sort.Slice(users, func(i, j int) bool { return users[i].Username < users[j].Username })
	return json.Marshal(users)
}

// RestoreData 清空后整体恢复（快照聚合 / InstallSnapshot 路径）；非法字节报错且不改动现态。
func (s *Service) RestoreData(data []byte) error {
	var users []User
	if err := json.Unmarshal(data, &users); err != nil {
		return fmt.Errorf("authsvc: decode snapshot: %w", err)
	}
	usersMap := make(map[string]*User, len(users))
	for _, u := range users {
		if u.Namespaces == nil {
			u.Namespaces = []string{}
		}
		c := u
		usersMap[c.Username] = &c
	}
	s.mu.Lock()
	s.users = usersMap
	s.mu.Unlock()
	return nil
}

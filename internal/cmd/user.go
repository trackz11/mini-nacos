package cmd

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"github.com/spf13/cobra"
)

// newStatusCmd 打印节点角色/term/commitIndex/leader（design-m3 §9）。
func newStatusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show node role, term, commit index and leader",
		RunE: func(cmd *cobra.Command, args []string) error {
			cl := newAPIClient(cmd)
			var st map[string]any
			if err := cl.get("/v1/operator/status", nil, &st); err != nil {
				return err
			}
			keys := []string{"nodeId", "state", "leaderId", "term", "commitIndex", "lastIndex", "snapIndex", "mode"}
			for _, k := range keys {
				if v, ok := st[k]; ok {
					fmt.Printf("%-12s %v\n", k+":", v)
				}
			}
			return nil
		},
	}
}

func newUserCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "user",
		Short: "Manage users (requires admin token, or --bootstrap-token for the first admin)",
	}
	cmd.AddCommand(newUserInitCmd(), newUserCreateCmd(), newUserDeleteCmd(), newUserListCmd())
	return cmd
}

func userFlags(cmd *cobra.Command) {
	cmd.Flags().String("username", "", "username (required)")
	cmd.Flags().String("password", "", "password (6-64 bytes)")
}

func requireUsername(cmd *cobra.Command) (string, error) {
	u, _ := cmd.Flags().GetString("username")
	if u == "" {
		return "", fmt.Errorf("--username is required")
	}
	return u, nil
}

// newUserInitCmd 用启动日志里的一次性 bootstrap token 创建首个 admin。
func newUserInitCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Create the first admin with the one-time bootstrap token",
		RunE: func(cmd *cobra.Command, args []string) error {
			user, err := requireUsername(cmd)
			if err != nil {
				return err
			}
			pass, _ := cmd.Flags().GetString("password")
			boot, _ := cmd.Flags().GetString("bootstrap-token")
			if boot == "" {
				return fmt.Errorf("--bootstrap-token is required (printed in server log at first boot with --auth on)")
			}
			cl := newAPIClient(cmd)
			body := map[string]any{"username": user, "password": pass, "role": "admin"}
			return cl.doJSONWithHeaders("POST", "/v1/auth/user", body, nil,
				map[string]string{"X-Bootstrap-Token": boot})
		},
	}
	userFlags(cmd)
	cmd.Flags().String("bootstrap-token", "", "one-time token from server startup log")
	return cmd
}

func newUserCreateCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create or update a user (admin token required)",
		RunE: func(cmd *cobra.Command, args []string) error {
			user, err := requireUsername(cmd)
			if err != nil {
				return err
			}
			pass, _ := cmd.Flags().GetString("password")
			role, _ := cmd.Flags().GetString("role")
			nsRaw, _ := cmd.Flags().GetString("namespaces")
			var nss []string
			for _, ns := range strings.Split(nsRaw, ",") {
				if ns = strings.TrimSpace(ns); ns != "" {
					nss = append(nss, ns)
				}
			}
			cl := newAPIClient(cmd)
			body := map[string]any{"username": user, "password": pass, "role": role, "namespaces": nss}
			return cl.doJSONWithHeaders("POST", "/v1/auth/user", body, nil, nil)
		},
	}
	userFlags(cmd)
	cmd.Flags().String("role", "operator", "role: admin|operator|reader")
	cmd.Flags().String("namespaces", "public", "comma-separated namespaces the user can access")
	return cmd
}

func newUserDeleteCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "delete",
		Short: "Delete a user (admin token required)",
		RunE: func(cmd *cobra.Command, args []string) error {
			user, err := requireUsername(cmd)
			if err != nil {
				return err
			}
			cl := newAPIClient(cmd)
			return cl.doJSONWithHeaders("DELETE", "/v1/auth/user?"+url.Values{"username": {user}}.Encode(), nil, nil, nil)
		},
	}
	userFlags(cmd)
	return cmd
}

func newUserListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List users (admin token required)",
		RunE: func(cmd *cobra.Command, args []string) error {
			cl := newAPIClient(cmd)
			raw, err := cl.getRaw("/v1/auth/user/list")
			if err != nil {
				return err
			}
			var out struct {
				Users []struct {
					Username   string   `json:"username"`
					Role       string   `json:"role"`
					Namespaces []string `json:"namespaces"`
				} `json:"users"`
			}
			if err := json.Unmarshal(raw, &out); err != nil {
				return err
			}
			for _, u := range out.Users {
				fmt.Printf("%-16s %-9s %s\n", u.Username, u.Role, strings.Join(u.Namespaces, ","))
			}
			return nil
		},
	}
}

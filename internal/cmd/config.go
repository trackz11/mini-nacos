package cmd

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

func newConfigCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "config",
		Short: "Manage configs on the server",
	}
	cmd.AddCommand(newConfigPublishCmd(), newConfigGetCmd(), newConfigDeleteCmd(), newConfigListCmd(),
		newConfigBetaCmd(), newConfigBetaReleaseCmd(), newConfigBetaAbandonCmd(),
		newConfigHistoryCmd(), newConfigRollbackCmd(), newConfigExportCmd(), newConfigImportCmd())
	return cmd
}

// ---------- 导入导出（M5，design-m5 §2.2；单命名空间） ----------

func newConfigExportCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "export",
		Short: "Export all configs of one namespace to a JSON file",
		RunE: func(cmd *cobra.Command, args []string) error {
			ns, _ := cmd.Flags().GetString("namespace")
			file, _ := cmd.Flags().GetString("file")
			if file == "" {
				return fmt.Errorf("--file is required")
			}
			cl := newAPIClient(cmd)
			q := url.Values{"namespace": {ns}}
			raw, err := cl.getRaw("/v1/cs/config/export?" + q.Encode())
			if err != nil {
				return err
			}
			if err := os.WriteFile(file, raw, 0o644); err != nil {
				return err
			}
			fmt.Printf("exported namespace %s to %s (%d bytes)\n", ns, file, len(raw))
			return nil
		},
	}
	cmd.Flags().String("namespace", "public", "config namespace")
	cmd.Flags().String("file", "", "output file path (required)")
	return cmd
}

func newConfigImportCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "import",
		Short: "Import configs from a JSON file (upsert into one namespace)",
		RunE: func(cmd *cobra.Command, args []string) error {
			ns, _ := cmd.Flags().GetString("namespace")
			file, _ := cmd.Flags().GetString("file")
			if file == "" {
				return fmt.Errorf("--file is required")
			}
			raw, err := os.ReadFile(file)
			if err != nil {
				return err
			}
			var dump struct {
				Items []map[string]string `json:"items"`
			}
			if err := json.Unmarshal(raw, &dump); err != nil {
				return fmt.Errorf("invalid import file: %w", err)
			}
			body := map[string]any{"namespace": ns, "items": dump.Items}
			cl := newAPIClient(cmd)
			var out struct {
				Imported int `json:"imported"`
				Skipped  int `json:"skipped"`
			}
			if err := cl.doJSON("POST", "/v1/cs/config/import", body, &out); err != nil {
				return err
			}
			fmt.Printf("imported %d, skipped %d (same digest) into namespace %s\n",
				out.Imported, out.Skipped, ns)
			return nil
		},
	}
	cmd.Flags().String("namespace", "public", "target config namespace")
	cmd.Flags().String("file", "", "input file exported by `config export` (required)")
	return cmd
}

// ---------- 灰度（design-m3 §7/§9） ----------

func newConfigBetaCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "beta",
		Short: "Publish a beta (gray) config for whitelisted IPs",
		RunE: func(cmd *cobra.Command, args []string) error {
			dataID, err := requireDataID(cmd)
			if err != nil {
				return err
			}
			ns, _ := cmd.Flags().GetString("namespace")
			group, _ := cmd.Flags().GetString("group")
			content, _ := cmd.Flags().GetString("content")
			ipsRaw, _ := cmd.Flags().GetString("ips")
			var ips []string
			for _, ip := range strings.Split(ipsRaw, ",") {
				if ip = strings.TrimSpace(ip); ip != "" {
					ips = append(ips, ip)
				}
			}
			if content == "" || len(ips) == 0 {
				return fmt.Errorf("--content and --ips (comma-separated whitelist) are required")
			}
			cl := newAPIClient(cmd)
			body := map[string]any{"namespace": ns, "group": group, "dataId": dataID, "content": content, "ips": ips}
			if err := cl.doJSON("POST", "/v1/cs/config/beta", body, nil); err != nil {
				return err
			}
			fmt.Printf("beta published %s#%s#%s for %v\n", ns, group, dataID, ips)
			return nil
		},
	}
	configFlags(cmd)
	cmd.Flags().String("content", "", "beta content")
	cmd.Flags().String("ips", "", "comma-separated client IP whitelist")
	return cmd
}

func newConfigBetaReleaseCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "beta-release",
		Short: "Promote beta to the official config (full release)",
		RunE: func(cmd *cobra.Command, args []string) error {
			return betaKeyAction(cmd, "/v1/cs/config/beta/release", "released")
		},
	}
	configFlags(cmd)
	return cmd
}

func newConfigBetaAbandonCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "beta-abandon",
		Short: "Abandon the beta config",
		RunE: func(cmd *cobra.Command, args []string) error {
			return betaKeyAction(cmd, "/v1/cs/config/beta/abandon", "abandoned")
		},
	}
	configFlags(cmd)
	return cmd
}

func betaKeyAction(cmd *cobra.Command, path, verb string) error {
	dataID, err := requireDataID(cmd)
	if err != nil {
		return err
	}
	ns, _ := cmd.Flags().GetString("namespace")
	group, _ := cmd.Flags().GetString("group")
	cl := newAPIClient(cmd)
	q := url.Values{"namespace": {ns}, "group": {group}, "dataId": {dataID}}
	if err := cl.doJSON("POST", path+"?"+q.Encode(), nil, nil); err != nil {
		return err
	}
	fmt.Printf("beta %s %s#%s#%s\n", verb, ns, group, dataID)
	return nil
}

func configFlags(cmd *cobra.Command) {
	cmd.Flags().String("namespace", "public", "config namespace")
	cmd.Flags().String("group", "DEFAULT_GROUP", "config group")
	cmd.Flags().String("data-id", "", "config data id (required)")
}

func requireDataID(cmd *cobra.Command) (string, error) {
	id, _ := cmd.Flags().GetString("data-id")
	if id == "" {
		return "", fmt.Errorf("--data-id is required")
	}
	return id, nil
}

func newConfigPublishCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "publish",
		Short: "Publish a config (create or update)",
		RunE: func(cmd *cobra.Command, args []string) error {
			dataID, err := requireDataID(cmd)
			if err != nil {
				return err
			}
			ns, _ := cmd.Flags().GetString("namespace")
			group, _ := cmd.Flags().GetString("group")
			format, _ := cmd.Flags().GetString("format")
			content, _ := cmd.Flags().GetString("content")
			if file, _ := cmd.Flags().GetString("file"); file != "" {
				b, err := os.ReadFile(file)
				if err != nil {
					return err
				}
				content = string(b)
			}
			if content == "" {
				return fmt.Errorf("provide --content or --file")
			}
			cl := newAPIClient(cmd)
			body := map[string]string{
				"namespace": ns, "group": group, "dataId": dataID,
				"content": content, "format": format,
			}
			if err := cl.doJSON("POST", "/v1/cs/config", body, nil); err != nil {
				return err
			}
			fmt.Printf("published %s#%s#%s\n", ns, group, dataID)
			return nil
		},
	}
	configFlags(cmd)
	cmd.Flags().String("content", "", "config content (mutually exclusive with --file)")
	cmd.Flags().String("file", "", "read content from file")
	cmd.Flags().String("format", "text", "content format: text|yaml|json|properties")
	return cmd
}

func newConfigGetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "get",
		Short: "Get a config",
		RunE: func(cmd *cobra.Command, args []string) error {
			dataID, err := requireDataID(cmd)
			if err != nil {
				return err
			}
			ns, _ := cmd.Flags().GetString("namespace")
			group, _ := cmd.Flags().GetString("group")
			cl := newAPIClient(cmd)
			var cfg struct {
				Content string `json:"content"`
				Digest  string `json:"digest"`
				Format  string `json:"format"`
			}
			q := url.Values{"namespace": {ns}, "group": {group}, "dataId": {dataID}}
			if err := cl.get("/v1/cs/config", q, &cfg); err != nil {
				return err
			}
			fmt.Print(cfg.Content)
			return nil
		},
	}
	configFlags(cmd)
	return cmd
}

func newConfigDeleteCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "delete",
		Short: "Delete a config",
		RunE: func(cmd *cobra.Command, args []string) error {
			dataID, err := requireDataID(cmd)
			if err != nil {
				return err
			}
			ns, _ := cmd.Flags().GetString("namespace")
			group, _ := cmd.Flags().GetString("group")
			cl := newAPIClient(cmd)
			q := url.Values{"namespace": {ns}, "group": {group}, "dataId": {dataID}}
			if err := cl.doJSON("DELETE", "/v1/cs/config?"+q.Encode(), nil, nil); err != nil {
				return err
			}
			fmt.Printf("deleted %s#%s#%s\n", ns, group, dataID)
			return nil
		},
	}
	configFlags(cmd)
	return cmd
}

func newConfigListCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List configs",
		RunE: func(cmd *cobra.Command, args []string) error {
			ns, _ := cmd.Flags().GetString("namespace")
			cl := newAPIClient(cmd)
			var out struct {
				Count int `json:"count"`
				Items []struct {
					Namespace string `json:"namespace"`
					Group     string `json:"group"`
					DataID    string `json:"dataId"`
					Digest    string `json:"digest"`
				} `json:"items"`
			}
			q := url.Values{"namespace": {ns}}
			if err := cl.get("/v1/cs/config/list", q, &out); err != nil {
				return err
			}
			for _, it := range out.Items {
				short := it.Digest
				if len(short) > 12 {
					short = short[:12]
				}
				fmt.Printf("%s#%s#%s  digest=%s\n", it.Namespace, it.Group, it.DataID, short)
			}
			fmt.Printf("total %d\n", out.Count)
			return nil
		},
	}
	cmd.Flags().String("namespace", "public", "config namespace")
	return cmd
}

// ---------- 变更历史与回滚 ----------

func newConfigHistoryCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "history",
		Short: "Show change history of a config (newest first)",
		RunE: func(cmd *cobra.Command, args []string) error {
			dataID, err := requireDataID(cmd)
			if err != nil {
				return err
			}
			ns, _ := cmd.Flags().GetString("namespace")
			group, _ := cmd.Flags().GetString("group")
			cl := newAPIClient(cmd)
			var out struct {
				Count int `json:"count"`
				Items []struct {
					Version   uint64    `json:"version"`
					Type      string    `json:"type"`
					Digest    string    `json:"digest"`
					UpdatedAt time.Time `json:"updatedAt"`
				} `json:"items"`
			}
			q := url.Values{"namespace": {ns}, "group": {group}, "dataId": {dataID}}
			if err := cl.get("/v1/cs/config/history", q, &out); err != nil {
				return err
			}
			for _, it := range out.Items { // 服务端已按新→旧返回
				short := it.Digest
				if len(short) > 12 {
					short = short[:12]
				}
				fmt.Printf("v%d  %s  digest=%s  %s\n", it.Version, it.Type, short, it.UpdatedAt.Format(time.RFC3339))
			}
			fmt.Printf("total %d\n", out.Count)
			return nil
		},
	}
	configFlags(cmd)
	return cmd
}

func newConfigRollbackCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "rollback",
		Short: "Roll back a config to a history version",
		RunE: func(cmd *cobra.Command, args []string) error {
			dataID, err := requireDataID(cmd)
			if err != nil {
				return err
			}
			ns, _ := cmd.Flags().GetString("namespace")
			group, _ := cmd.Flags().GetString("group")
			version, _ := cmd.Flags().GetUint64("version")
			if version == 0 {
				return fmt.Errorf("--version is required")
			}
			cl := newAPIClient(cmd)
			body := map[string]any{"namespace": ns, "group": group, "dataId": dataID, "version": version}
			if err := cl.doJSON("POST", "/v1/cs/config/rollback", body, nil); err != nil {
				return err
			}
			fmt.Printf("rolled back %s#%s#%s to v%d\n", ns, group, dataID, version)
			return nil
		},
	}
	configFlags(cmd)
	cmd.Flags().Uint64("version", 0, "history version to roll back to (required)")
	return cmd
}

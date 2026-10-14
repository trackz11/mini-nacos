package cmd

import (
	"fmt"
	"net/url"

	"github.com/spf13/cobra"
)

// newNamespaceCmd 命名空间管理（M5，design-m5 §1.3）；创建/删除为 admin 操作。
func newNamespaceCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "namespace",
		Short: "Manage namespaces (create/delete require admin)",
	}
	cmd.AddCommand(newNamespaceCreateCmd(), newNamespaceDeleteCmd(), newNamespaceListCmd())
	return cmd
}

func newNamespaceCreateCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create or update a namespace (admin only)",
		RunE: func(cmd *cobra.Command, args []string) error {
			ns, err := requireNamespaceFlag(cmd)
			if err != nil {
				return err
			}
			name, _ := cmd.Flags().GetString("name")
			desc, _ := cmd.Flags().GetString("description")
			cl := newAPIClient(cmd)
			body := map[string]string{"namespace": ns, "name": name, "description": desc}
			if err := cl.doJSON("POST", "/v1/namespace", body, nil); err != nil {
				return err
			}
			fmt.Printf("created namespace %s\n", ns)
			return nil
		},
	}
	cmd.Flags().String("namespace", "", "namespace id (required)")
	cmd.Flags().String("name", "", "display name")
	cmd.Flags().String("description", "", "description")
	return cmd
}

func newNamespaceDeleteCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "delete",
		Short: "Delete a namespace (admin only; rejected while referenced)",
		RunE: func(cmd *cobra.Command, args []string) error {
			ns, err := requireNamespaceFlag(cmd)
			if err != nil {
				return err
			}
			cl := newAPIClient(cmd)
			q := url.Values{"namespace": {ns}}
			if err := cl.doJSON("DELETE", "/v1/namespace?"+q.Encode(), nil, nil); err != nil {
				return err
			}
			fmt.Printf("deleted namespace %s\n", ns)
			return nil
		},
	}
	cmd.Flags().String("namespace", "", "namespace id (required)")
	return cmd
}

func newNamespaceListCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List namespaces (implicit public included)",
		RunE: func(cmd *cobra.Command, args []string) error {
			cl := newAPIClient(cmd)
			var out struct {
				Count int `json:"count"`
				Items []struct {
					Namespace   string `json:"namespace"`
					Name        string `json:"name"`
					Description string `json:"description"`
					Implicit    bool   `json:"implicit"`
				} `json:"items"`
			}
			if err := cl.get("/v1/namespace/list", nil, &out); err != nil {
				return err
			}
			for _, it := range out.Items {
				mark := ""
				if it.Implicit {
					mark = "  (implicit)"
				}
				fmt.Printf("%-24s %-16s %s%s\n", it.Namespace, it.Name, it.Description, mark)
			}
			fmt.Printf("total %d\n", out.Count)
			return nil
		},
	}
	return cmd
}

func requireNamespaceFlag(cmd *cobra.Command) (string, error) {
	ns, _ := cmd.Flags().GetString("namespace")
	if ns == "" {
		return "", fmt.Errorf("--namespace is required")
	}
	return ns, nil
}

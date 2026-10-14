package cmd

import (
	"fmt"
	"net/url"
	"sort"
	"strings"

	"github.com/spf13/cobra"
)

func newServiceCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "service",
		Short: "Query services and instances on the server",
	}
	cmd.AddCommand(newServiceListCmd(), newServiceInstancesCmd(),
		newServiceGetCmd(), newServiceUpdateCmd(), newServiceWeightCmd())
	return cmd
}

// ---------- 服务级元数据与权重热调（M6，design-m6 §1.3） ----------

func newServiceGetCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "get",
		Short: "Show service info (protectThreshold, metadata, counts)",
		RunE: func(cmd *cobra.Command, args []string) error {
			svc, err := requireServiceFlag(cmd)
			if err != nil {
				return err
			}
			ns, _ := cmd.Flags().GetString("namespace")
			cl := newAPIClient(cmd)
			var out struct {
				ProtectThreshold float64           `json:"protectThreshold"`
				Metadata         map[string]string `json:"metadata"`
				Count            int               `json:"count"`
				HealthyCount     int               `json:"healthyCount"`
				PersistentCount  int               `json:"persistentCount"`
			}
			q := url.Values{"namespace": {ns}, "serviceName": {svc}}
			if err := cl.get("/v1/ns/service", q, &out); err != nil {
				return err
			}
			fmt.Printf("protectThreshold %.2f\n", out.ProtectThreshold)
			fmt.Printf("instances %d (healthy %d, persistent %d)\n", out.Count, out.HealthyCount, out.PersistentCount)
			if len(out.Metadata) > 0 {
				keys := make([]string, 0, len(out.Metadata))
				for k := range out.Metadata {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				for _, k := range keys {
					fmt.Printf("meta %s=%s\n", k, out.Metadata[k])
				}
			}
			return nil
		},
	}
	serviceFlags(cmd)
	return cmd
}

func newServiceUpdateCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "update",
		Short: "Update service-level info (protectThreshold / metadata)",
		RunE: func(cmd *cobra.Command, args []string) error {
			svc, err := requireServiceFlag(cmd)
			if err != nil {
				return err
			}
			ns, _ := cmd.Flags().GetString("namespace")
			body := map[string]any{"namespace": ns, "serviceName": svc}
			if cmd.Flags().Changed("protect-threshold") {
				t, _ := cmd.Flags().GetFloat64("protect-threshold")
				body["protectThreshold"] = t
			}
			if raw, _ := cmd.Flags().GetString("metadata"); raw != "" {
				meta := map[string]string{}
				for _, kv := range strings.Split(raw, ",") {
					k, v, ok := strings.Cut(kv, "=")
					if !ok || k == "" {
						return fmt.Errorf("--metadata expects comma-separated k=v pairs, got %q", kv)
					}
					meta[k] = v
				}
				body["metadata"] = meta
			}
			cl := newAPIClient(cmd)
			if err := cl.doJSON("PUT", "/v1/ns/service", body, nil); err != nil {
				return err
			}
			fmt.Printf("updated service %s#%s\n", ns, svc)
			return nil
		},
	}
	serviceFlags(cmd)
	cmd.Flags().Float64("protect-threshold", 0, "protection threshold in [0,1]: when healthy ratio falls below it, healthyOnly queries return all instances")
	cmd.Flags().String("metadata", "", "comma-separated k=v pairs (replaces existing metadata)")
	return cmd
}

func newServiceWeightCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "weight",
		Short: "Hot-adjust instance weight without re-registering",
		RunE: func(cmd *cobra.Command, args []string) error {
			svc, err := requireServiceFlag(cmd)
			if err != nil {
				return err
			}
			ns, _ := cmd.Flags().GetString("namespace")
			ip, _ := cmd.Flags().GetString("ip")
			port, _ := cmd.Flags().GetInt("port")
			weight, _ := cmd.Flags().GetFloat64("weight")
			if ip == "" || port == 0 {
				return fmt.Errorf("--ip and --port are required")
			}
			if weight <= 0 || weight > 1000 {
				return fmt.Errorf("--weight must be in (0,1000]")
			}
			cl := newAPIClient(cmd)
			body := map[string]any{"namespace": ns, "serviceName": svc, "ip": ip, "port": port, "weight": weight}
			if err := cl.doJSON("PUT", "/v1/ns/instance/weight", body, nil); err != nil {
				return err
			}
			fmt.Printf("weight of %s#%s#%s:%d set to %.2f\n", ns, svc, ip, port, weight)
			return nil
		},
	}
	serviceFlags(cmd)
	cmd.Flags().String("ip", "", "instance ip (required)")
	cmd.Flags().Int("port", 0, "instance port (required)")
	cmd.Flags().Float64("weight", 0, "new weight in (0,1000] (required)")
	return cmd
}

func serviceFlags(cmd *cobra.Command) {
	cmd.Flags().String("service", "", "service name (required)")
	cmd.Flags().String("namespace", "public", "service namespace")
}

func requireServiceFlag(cmd *cobra.Command) (string, error) {
	svc, _ := cmd.Flags().GetString("service")
	if svc == "" {
		return "", fmt.Errorf("--service is required")
	}
	return svc, nil
}

func newServiceListCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List service names",
		RunE: func(cmd *cobra.Command, args []string) error {
			ns, _ := cmd.Flags().GetString("namespace")
			cl := newAPIClient(cmd)
			var out struct {
				Count    int      `json:"count"`
				Services []string `json:"services"`
			}
			q := url.Values{"namespace": {ns}}
			if err := cl.get("/v1/ns/service/list", q, &out); err != nil {
				return err
			}
			for _, s := range out.Services {
				fmt.Println(s)
			}
			fmt.Printf("total %d\n", out.Count)
			return nil
		},
	}
	cmd.Flags().String("namespace", "public", "service namespace")
	return cmd
}

func newServiceInstancesCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "instances",
		Short: "List instances of a service",
		RunE: func(cmd *cobra.Command, args []string) error {
			svc, _ := cmd.Flags().GetString("service")
			if svc == "" {
				return fmt.Errorf("--service is required")
			}
			ns, _ := cmd.Flags().GetString("namespace")
			healthyOnly, _ := cmd.Flags().GetBool("healthy-only")
			cl := newAPIClient(cmd)
			var out struct {
				Count        int `json:"count"`
				HealthyCount int `json:"healthyCount"`
				Instances    []struct {
					IP      string  `json:"ip"`
					Port    int     `json:"port"`
					Weight  float64 `json:"weight"`
					Healthy bool    `json:"healthy"`
				} `json:"instances"`
			}
			q := url.Values{"namespace": {ns}, "serviceName": {svc}}
			if healthyOnly {
				q.Set("healthyOnly", "true")
			}
			if err := cl.get("/v1/ns/instance/list", q, &out); err != nil {
				return err
			}
			for _, in := range out.Instances {
				mark := "UP"
				if !in.Healthy {
					mark = "DOWN"
				}
				fmt.Printf("%s:%d  weight=%.1f  %s\n", in.IP, in.Port, in.Weight, mark)
			}
			fmt.Printf("total %d, healthy %d\n", out.Count, out.HealthyCount)
			return nil
		},
	}
	cmd.Flags().String("service", "", "service name (required)")
	cmd.Flags().String("namespace", "public", "service namespace")
	cmd.Flags().Bool("healthy-only", false, "only healthy instances")
	return cmd
}

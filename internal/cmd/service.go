package cmd

import (
	"fmt"
	"net/url"

	"github.com/spf13/cobra"
)

func newServiceCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "service",
		Short: "Query services and instances on the server",
	}
	cmd.AddCommand(newServiceListCmd(), newServiceInstancesCmd())
	return cmd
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

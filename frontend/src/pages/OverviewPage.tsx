import { useEffect, useState } from "react";
import { apiGet, apiGetText, errorMessage } from "../api";
import { Badge } from "../components/Badge";
import { ErrorBar } from "../components/ErrorBar";
import { Loading } from "../components/Loading";
import { formatNumber } from "../format";
import type {
  ConfigListResp,
  NamespaceListResp,
  OperatorStatus,
  ServiceListResp,
  SubscriptionsResp,
} from "../types";

// 对 metrics 文本中 mini_nacos_http_requests_total 的各系列求和；无数据返回 null。
function sumHttpRequestsTotal(text: string): number | null {
  let total = 0;
  let seen = false;
  for (const raw of text.split("\n")) {
    const line = raw.trim();
    if (line === "" || line.startsWith("#")) continue;
    const m = /^mini_nacos_http_requests_total(?:\{[^}]*\})?\s+(\S+)\s*$/.exec(line);
    if (m === null) continue;
    const value = Number(m[1]);
    if (Number.isFinite(value)) {
      total += value;
      seen = true;
    }
  }
  return seen ? total : null;
}

// 概览页：汇总节点状态、服务/配置/命名空间计数、订阅数与 HTTP 请求总量；单项失败不阻塞整页。
export function OverviewPage() {
  const [status, setStatus] = useState<OperatorStatus | null>(null);
  const [nsCount, setNsCount] = useState<number | null>(null);
  const [serviceTotal, setServiceTotal] = useState<number | null>(null);
  const [configTotal, setConfigTotal] = useState<number | null>(null);
  const [subs, setSubs] = useState<SubscriptionsResp | null>(null);
  const [requestTotal, setRequestTotal] = useState<number | null>(null);
  const [errors, setErrors] = useState<string[]>([]);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    let alive = true;
    const errs: string[] = [];
    (async () => {
      const [statusR, nsR, subsR, metricsR] = await Promise.allSettled([
        apiGet<OperatorStatus>("/v1/operator/status"),
        apiGet<NamespaceListResp>("/v1/namespace/list"),
        apiGet<SubscriptionsResp>("/v1/operator/subscriptions"),
        apiGetText("/metrics"),
      ]);
      if (!alive) return;
      if (statusR.status === "fulfilled") setStatus(statusR.value);
      else errs.push(`节点状态加载失败：${errorMessage(statusR.reason)}`);
      if (subsR.status === "fulfilled") setSubs(subsR.value);
      else errs.push(`订阅数据加载失败：${errorMessage(subsR.reason)}`);
      if (metricsR.status === "fulfilled") setRequestTotal(sumHttpRequestsTotal(metricsR.value));
      // metrics 为可选数据源，失败时静默跳过，不展示假数据。

      if (nsR.status === "fulfilled") {
        const namespaces = nsR.value.items ?? [];
        setNsCount(namespaces.length);
        // pageSize=1 只取 count 字段，跨全部命名空间聚合服务数与配置数。
        const svcRs = await Promise.allSettled(
          namespaces.map((n) =>
            apiGet<ServiceListResp>(`/v1/ns/service/list?namespace=${encodeURIComponent(n.namespace)}&page=1&pageSize=1`),
          ),
        );
        const cfgRs = await Promise.allSettled(
          namespaces.map((n) =>
            apiGet<ConfigListResp>(`/v1/cs/config/list?namespace=${encodeURIComponent(n.namespace)}&page=1&pageSize=1`),
          ),
        );
        if (!alive) return;
        let svc = 0;
        let cfg = 0;
        svcRs.forEach((r, i) => {
          if (r.status === "fulfilled") svc += r.value.count;
          else errs.push(`命名空间 ${namespaces[i].namespace} 服务数加载失败：${errorMessage(r.reason)}`);
        });
        cfgRs.forEach((r, i) => {
          if (r.status === "fulfilled") cfg += r.value.count;
          else errs.push(`命名空间 ${namespaces[i].namespace} 配置数加载失败：${errorMessage(r.reason)}`);
        });
        setServiceTotal(svc);
        setConfigTotal(cfg);
      } else {
        errs.push(`命名空间加载失败：${errorMessage(nsR.reason)}`);
      }
      if (alive) {
        setErrors(errs);
        setLoading(false);
      }
    })();
    return () => {
      alive = false;
    };
  }, []);

  if (loading) return <Loading />;

  const subTotal = subs === null ? null : subs.configCount + subs.serviceCount;

  return (
    <div>
      <h2 className="page-title">概览</h2>
      <ErrorBar error={errors} />
      <div className="card-grid">
        <div className="card card-hero">
          <div className="card-label">节点</div>
          <div className="card-value">{status?.nodeId ?? "-"}</div>
          <div className="card-meta">
            {status !== null && (
              <Badge tone={/leader/i.test(status.state) ? "green" : "blue"}>{status.state}</Badge>
            )}
            {status !== null && (
              <span>
                term {status.term} · commit {status.commitIndex}
              </span>
            )}
          </div>
          {status !== null && (
            <div className="card-note">
              lastIndex {status.lastIndex}
              {typeof status.snapIndex === "number" ? ` · snapIndex ${status.snapIndex}` : ""}
              {status.mode ? ` · mode ${status.mode}` : ""}
            </div>
          )}
        </div>
        <div className="card">
          <div className="card-label">服务数</div>
          <div className="card-value">{formatNumber(serviceTotal)}</div>
          <div className="card-note">来源：各命名空间 service/list 的 count 聚合</div>
        </div>
        <div className="card">
          <div className="card-label">配置数</div>
          <div className="card-value">{formatNumber(configTotal)}</div>
          <div className="card-note">来源：各命名空间 config/list 的 count 聚合</div>
        </div>
        <div className="card">
          <div className="card-label">订阅数</div>
          <div className="card-value">{formatNumber(subTotal)}</div>
          {subs !== null && (
            <div className="card-note">
              配置订阅 {subs.configCount} · 服务订阅 {subs.serviceCount}
            </div>
          )}
        </div>
        <div className="card">
          <div className="card-label">命名空间</div>
          <div className="card-value">{formatNumber(nsCount)}</div>
        </div>
        <div className="card card-wide">
          <div className="card-label">HTTP 请求累计</div>
          <div className="card-value">{requestTotal === null ? "-" : formatNumber(requestTotal)}</div>
          <div className="card-note">来源：/metrics http_requests_total 求和</div>
        </div>
      </div>
    </div>
  );
}

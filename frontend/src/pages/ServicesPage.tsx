import { Fragment, useEffect, useState } from "react";
import { apiGet, errorMessage } from "../api";
import { Badge } from "../components/Badge";
import { Empty } from "../components/Empty";
import { ErrorBar } from "../components/ErrorBar";
import { Loading } from "../components/Loading";
import { NamespaceSelect } from "../components/NamespaceSelect";
import { Pagination } from "../components/Pagination";
import { Tag } from "../components/Tag";
import { enc, formatTime } from "../format";
import type { InstanceListResp, ServiceListResp } from "../types";

const PAGE_SIZE = 20;
const FETCH_SIZE = 500; // 一次拉取服务名列表，前端排序 + 分页

// 元数据 k=v 标签组。
function MetaChips({ metadata }: { metadata: Record<string, string> | undefined }) {
  const entries = Object.entries(metadata ?? {});
  if (entries.length === 0) return <span className="muted">-</span>;
  return (
    <div className="chips">
      {entries.map(([k, v]) => (
        <Tag key={k}>
          {k}={v}
        </Tag>
      ))}
    </div>
  );
}

// 服务实例面板：展开某服务后懒加载实例列表。
function InstancesPanel({ namespace, serviceName }: { namespace: string; serviceName: string }) {
  const [data, setData] = useState<InstanceListResp | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let alive = true;
    apiGet<InstanceListResp>(
      `/v1/ns/instance/list?namespace=${enc(namespace)}&serviceName=${enc(serviceName)}&healthyOnly=false`,
    )
      .then((resp) => {
        if (alive) setData(resp);
      })
      .catch((e: unknown) => {
        if (alive) setError(errorMessage(e));
      });
    return () => {
      alive = false;
    };
  }, [namespace, serviceName]);

  if (error !== null) return <ErrorBar error={error} />;
  if (data === null) return <Loading text="实例加载中…" />;
  if (data.instances.length === 0) return <Empty text="该服务暂无实例" />;

  return (
    <div>
      <p className="muted">
        实例 {data.count} 个，健康 {data.healthyCount} 个
      </p>
      <table className="table">
        <thead>
          <tr>
            <th>实例</th>
            <th>权重</th>
            <th>健康</th>
            <th>元数据</th>
            <th>注册时间</th>
          </tr>
        </thead>
        <tbody>
          {data.instances.map((inst) => (
            <tr key={`${inst.ip}:${inst.port}`}>
              <td className="mono">
                {inst.ip}:{inst.port}
              </td>
              <td>{inst.weight}</td>
              <td>
                <Badge tone={inst.healthy ? "green" : "red"}>{inst.healthy ? "healthy" : "unhealthy"}</Badge>
              </td>
              <td>
                <MetaChips metadata={inst.metadata} />
              </td>
              <td className="muted">{formatTime(inst.registeredAt)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

// 服务页：命名空间下服务名列表（前端排序分页），行点击展开实例表。
export function ServicesPage() {
  const [ns, setNs] = useState("");
  const [services, setServices] = useState<string[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [page, setPage] = useState(1);
  const [expanded, setExpanded] = useState<string | null>(null);

  useEffect(() => {
    if (ns === "") return;
    let alive = true;
    setServices(null);
    setError(null);
    setPage(1);
    setExpanded(null);
    apiGet<ServiceListResp>(`/v1/ns/service/list?namespace=${enc(ns)}&page=1&pageSize=${FETCH_SIZE}`)
      .then((resp) => {
        if (alive) setServices([...(resp.services ?? [])].sort((a, b) => a.localeCompare(b)));
      })
      .catch((e: unknown) => {
        if (alive) setError(errorMessage(e));
      });
    return () => {
      alive = false;
    };
  }, [ns]);

  const total = services?.length ?? 0;
  const pageServices = services?.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE) ?? [];

  return (
    <div>
      <h2 className="page-title">服务</h2>
      <div className="toolbar">
        <span className="toolbar-label">命名空间</span>
        <NamespaceSelect value={ns} onChange={setNs} />
        {services !== null && <span className="muted">共 {total} 个服务</span>}
      </div>
      <ErrorBar error={error} />
      {ns !== "" && services === null && error === null && <Loading />}
      {services !== null && (
        <div className="panel">
          <table className="table">
            <thead>
              <tr>
                <th>服务名</th>
              </tr>
            </thead>
            <tbody>
              {pageServices.length === 0 ? (
                <tr>
                  <td>
                    <Empty text="该命名空间下暂无服务" />
                  </td>
                </tr>
              ) : (
                pageServices.map((name) => (
                  <Fragment key={name}>
                    <tr className="row-click" onClick={() => setExpanded(expanded === name ? null : name)}>
                      <td>
                        <span className="mono">{name}</span>
                        <span className="muted">{expanded === name ? "（点击收起）" : "（点击展开实例）"}</span>
                      </td>
                    </tr>
                    {expanded === name && (
                      <tr>
                        <td className="expand-cell">
                          <InstancesPanel namespace={ns} serviceName={name} />
                        </td>
                      </tr>
                    )}
                  </Fragment>
                ))
              )}
            </tbody>
          </table>
          <Pagination page={page} pageSize={PAGE_SIZE} total={total} onPage={setPage} />
        </div>
      )}
    </div>
  );
}

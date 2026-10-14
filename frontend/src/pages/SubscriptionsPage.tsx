import { useEffect, useState } from "react";
import { apiGet, errorMessage } from "../api";
import { Empty } from "../components/Empty";
import { ErrorBar } from "../components/ErrorBar";
import { Loading } from "../components/Loading";
import { Tag } from "../components/Tag";
import type { SubClient, SubscriptionsResp } from "../types";

// 订阅客户端 IP 标签列表（悬停提示完整客户端 id）。
function ClientChips({ clients }: { clients: SubClient[] }) {
  if (clients.length === 0) return <span className="muted">-</span>;
  return (
    <div className="chips">
      {clients.map((c) => (
        <Tag key={c.id} title={c.id}>
          {c.remoteIP ?? c.id}
        </Tag>
      ))}
    </div>
  );
}

// 订阅页：展示配置订阅与服务订阅两张推送表。
export function SubscriptionsPage() {
  const [data, setData] = useState<SubscriptionsResp | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let alive = true;
    apiGet<SubscriptionsResp>("/v1/operator/subscriptions")
      .then((resp) => {
        if (alive) setData(resp);
      })
      .catch((e: unknown) => {
        if (alive) setError(errorMessage(e));
      });
    return () => {
      alive = false;
    };
  }, []);

  return (
    <div>
      <h2 className="page-title">订阅</h2>
      <ErrorBar error={error} />
      {data === null && error === null && <Loading />}
      {data !== null && (
        <>
          <div className="panel">
            <div className="panel-head">
              <h3 className="panel-title">配置订阅（{data.configCount}）</h3>
            </div>
            <table className="table">
              <thead>
                <tr>
                  <th>配置（namespace / group / dataId）</th>
                  <th>客户端数</th>
                  <th>客户端</th>
                </tr>
              </thead>
              <tbody>
                {data.configs.length === 0 ? (
                  <tr>
                    <td colSpan={3}>
                      <Empty text="暂无配置订阅" />
                    </td>
                  </tr>
                ) : (
                  data.configs.map((c) => (
                    <tr key={`${c.namespace}##${c.group}##${c.dataId}`}>
                      <td className="mono">
                        {c.namespace} / {c.group} / {c.dataId}
                      </td>
                      <td>{c.clients.length}</td>
                      <td>
                        <ClientChips clients={c.clients} />
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
          <div className="panel">
            <div className="panel-head">
              <h3 className="panel-title">服务订阅（{data.serviceCount}）</h3>
            </div>
            <table className="table">
              <thead>
                <tr>
                  <th>服务（namespace / serviceName）</th>
                  <th>客户端数</th>
                  <th>客户端</th>
                </tr>
              </thead>
              <tbody>
                {data.services.length === 0 ? (
                  <tr>
                    <td colSpan={3}>
                      <Empty text="暂无服务订阅" />
                    </td>
                  </tr>
                ) : (
                  data.services.map((s) => (
                    <tr key={`${s.namespace}##${s.serviceName}`}>
                      <td className="mono">
                        {s.namespace} / {s.serviceName}
                      </td>
                      <td>{s.clients.length}</td>
                      <td>
                        <ClientChips clients={s.clients} />
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </>
      )}
    </div>
  );
}

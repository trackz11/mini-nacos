import { useEffect, useState } from "react";
import { apiGet, errorMessage } from "../api";
import { Badge } from "../components/Badge";
import { Empty } from "../components/Empty";
import { ErrorBar } from "../components/ErrorBar";
import { Loading } from "../components/Loading";
import { formatTime } from "../format";
import type { NamespaceInfo, NamespaceListResp } from "../types";

// 命名空间页：展示全部命名空间（public 为内置隐式项）。
export function NamespacesPage() {
  const [items, setItems] = useState<NamespaceInfo[] | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let alive = true;
    apiGet<NamespaceListResp>("/v1/namespace/list")
      .then((resp) => {
        if (alive) setItems(resp.items ?? []);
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
      <h2 className="page-title">命名空间</h2>
      <ErrorBar error={error} />
      {items === null && error === null && <Loading />}
      {items !== null && (
        <div className="panel">
          <table className="table">
            <thead>
              <tr>
                <th>namespace</th>
                <th>名称</th>
                <th>描述</th>
                <th>创建时间</th>
                <th>类型</th>
              </tr>
            </thead>
            <tbody>
              {items.length === 0 ? (
                <tr>
                  <td colSpan={5}>
                    <Empty text="暂无命名空间" />
                  </td>
                </tr>
              ) : (
                items.map((n) => (
                  <tr key={n.namespace}>
                    <td className="mono">{n.namespace}</td>
                    <td>{n.name}</td>
                    <td className="muted">{n.description || "-"}</td>
                    <td className="muted">{formatTime(n.createdAt)}</td>
                    <td>{n.implicit ? <Badge tone="gray">隐式</Badge> : "-"}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

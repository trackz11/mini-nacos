import { useEffect, useState } from "react";
import { apiGet, ApiError, errorMessage } from "../api";
import { Badge } from "../components/Badge";
import { Empty } from "../components/Empty";
import { ErrorBar } from "../components/ErrorBar";
import { Loading } from "../components/Loading";
import { NamespaceSelect } from "../components/NamespaceSelect";
import { Pagination } from "../components/Pagination";
import { Tag } from "../components/Tag";
import { enc, formatTime, shortDigest } from "../format";
import type { ConfigDetail, ConfigHistoryItem, ConfigHistoryResp, ConfigItem, ConfigListResp, GrayInfo } from "../types";

const PAGE_SIZE = 20;
const FETCH_SIZE = 500; // 一次拉取配置列表，前端分页

// 抽屉定位用的配置三元组。
interface ConfigKey {
  namespace: string;
  group: string;
  dataId: string;
}

// 灰度信息：白名单标签 + 可折叠灰度内容。
function GraySection({ gray }: { gray: GrayInfo }) {
  const whitelist = gray.whitelist ?? [];
  return (
    <section className="drawer-section">
      <h4 className="drawer-section-title">灰度发布</h4>
      {whitelist.length > 0 ? (
        <div className="chips">
          {whitelist.map((ip) => (
            <Tag key={ip}>{ip}</Tag>
          ))}
        </div>
      ) : (
        <span className="muted">白名单为空</span>
      )}
      <details className="gray-box">
        <summary>灰度内容{gray.digest ? `（digest ${shortDigest(gray.digest)}）` : ""}</summary>
        <pre className="content-pre">{gray.content}</pre>
      </details>
    </section>
  );
}

// 配置详情抽屉：基本信息、内容、灰度与历史版本（详情 404 单独提示）。
function ConfigDrawer({ configKey, onClose }: { configKey: ConfigKey; onClose: () => void }) {
  const [detail, setDetail] = useState<ConfigDetail | null>(null);
  const [history, setHistory] = useState<ConfigHistoryItem[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [historyError, setHistoryError] = useState<string | null>(null);
  const [notFound, setNotFound] = useState(false);

  useEffect(() => {
    let alive = true;
    const query = `namespace=${enc(configKey.namespace)}&group=${enc(configKey.group)}&dataId=${enc(configKey.dataId)}`;
    (async () => {
      const [detailR, historyR] = await Promise.allSettled([
        apiGet<ConfigDetail>(`/v1/cs/config?${query}`),
        apiGet<ConfigHistoryResp>(`/v1/cs/config/history?${query}`),
      ]);
      if (!alive) return;
      if (detailR.status === "fulfilled") setDetail(detailR.value);
      else if (detailR.reason instanceof ApiError && detailR.reason.status === 404) setNotFound(true);
      else setError(errorMessage(detailR.reason));
      if (historyR.status === "fulfilled") setHistory(historyR.value.items ?? []);
      else setHistoryError(errorMessage(historyR.reason));
    })();
    return () => {
      alive = false;
    };
  }, [configKey]);

  return (
    <>
      <div className="drawer-overlay" onClick={onClose} />
      <aside className="drawer">
        <div className="drawer-head">
          <h3 className="drawer-title">
            {configKey.group} / {configKey.dataId}
          </h3>
          <button className="btn" onClick={onClose}>
            关闭
          </button>
        </div>
        {notFound && <Empty text="配置不存在（可能已被删除）" />}
        <ErrorBar error={error} />
        {detail !== null && (
          <>
            <section className="drawer-section">
              <h4 className="drawer-section-title">基本信息</h4>
              <dl className="kv">
                <dt>namespace</dt>
                <dd className="mono">{detail.namespace}</dd>
                <dt>group</dt>
                <dd className="mono">{detail.group}</dd>
                <dt>dataId</dt>
                <dd className="mono">{detail.dataId}</dd>
                <dt>format</dt>
                <dd>{detail.format ?? "-"}</dd>
                <dt>digest</dt>
                <dd className="mono">{detail.digest ?? "-"}</dd>
                <dt>updatedAt</dt>
                <dd>{formatTime(detail.updatedAt)}</dd>
              </dl>
            </section>
            <section className="drawer-section">
              <h4 className="drawer-section-title">配置内容</h4>
              <pre className="content-pre">{detail.content}</pre>
            </section>
            {detail.gray !== undefined && <GraySection gray={detail.gray} />}
            <section className="drawer-section">
              <h4 className="drawer-section-title">历史版本</h4>
              <ErrorBar error={historyError} />
              {history === null ? (
                historyError === null ? (
                  <Loading text="历史加载中…" />
                ) : null
              ) : history.length === 0 ? (
                <Empty text="暂无历史版本" />
              ) : (
                <table className="table">
                  <thead>
                    <tr>
                      <th>版本</th>
                      <th>类型</th>
                      <th>digest</th>
                      <th>格式</th>
                      <th>时间</th>
                    </tr>
                  </thead>
                  <tbody>
                    {history.map((h) => (
                      <tr key={h.version}>
                        <td className="mono">v{h.version}</td>
                        <td>
                          <Badge tone={h.type === "publish" ? "green" : "red"}>{h.type}</Badge>
                        </td>
                        <td className="mono muted">{shortDigest(h.digest)}</td>
                        <td>{h.format ?? "-"}</td>
                        <td className="muted">{formatTime(h.updatedAt)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </section>
          </>
        )}
        {detail === null && !notFound && error === null && <Loading text="配置加载中…" />}
      </aside>
    </>
  );
}

// 配置页：命名空间下配置列表，行点击打开右侧详情抽屉。
export function ConfigsPage() {
  const [ns, setNs] = useState("");
  const [items, setItems] = useState<ConfigItem[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [page, setPage] = useState(1);
  const [selected, setSelected] = useState<ConfigKey | null>(null);

  useEffect(() => {
    if (ns === "") return;
    let alive = true;
    setItems(null);
    setError(null);
    setPage(1);
    setSelected(null);
    apiGet<ConfigListResp>(`/v1/cs/config/list?namespace=${enc(ns)}&page=1&pageSize=${FETCH_SIZE}`)
      .then((resp) => {
        if (alive) setItems(resp.items ?? []);
      })
      .catch((e: unknown) => {
        if (alive) setError(errorMessage(e));
      });
    return () => {
      alive = false;
    };
  }, [ns]);

  const total = items?.length ?? 0;
  const pageItems = items?.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE) ?? [];

  return (
    <div>
      <h2 className="page-title">配置</h2>
      <div className="toolbar">
        <span className="toolbar-label">命名空间</span>
        <NamespaceSelect value={ns} onChange={setNs} />
        {items !== null && <span className="muted">共 {total} 条配置</span>}
      </div>
      <ErrorBar error={error} />
      {ns !== "" && items === null && error === null && <Loading />}
      {items !== null && (
        <div className="panel">
          <table className="table">
            <thead>
              <tr>
                <th>Group</th>
                <th>Data ID</th>
                <th>digest</th>
                <th>更新时间</th>
              </tr>
            </thead>
            <tbody>
              {pageItems.length === 0 ? (
                <tr>
                  <td colSpan={4}>
                    <Empty text="该命名空间下暂无配置" />
                  </td>
                </tr>
              ) : (
                pageItems.map((item) => (
                  <tr
                    key={`${item.group}##${item.dataId}`}
                    className="row-click"
                    onClick={() =>
                      setSelected({ namespace: item.namespace, group: item.group, dataId: item.dataId })
                    }
                  >
                    <td className="mono">{item.group}</td>
                    <td className="mono">{item.dataId}</td>
                    <td className="mono muted">{shortDigest(item.digest)}</td>
                    <td className="muted">{formatTime(item.updatedAt)}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
          <Pagination page={page} pageSize={PAGE_SIZE} total={total} onPage={setPage} />
        </div>
      )}
      {selected !== null && <ConfigDrawer configKey={selected} onClose={() => setSelected(null)} />}
    </div>
  );
}

import { useEffect, useState } from "react";
import { apiDelete, apiGet, apiPost, ApiError, errorMessage } from "../api";
import { Badge } from "../components/Badge";
import { ConfirmDialog } from "../components/ConfirmDialog";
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

// 发布格式可选项（与后端 text|yaml|json|properties 约定一致）。
const FORMATS = ["text", "yaml", "json", "properties"] as const;
type ConfigFormat = (typeof FORMATS)[number];

function isFormat(value: string | undefined): value is ConfigFormat {
  return value !== undefined && (FORMATS as readonly string[]).includes(value);
}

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

// 抽屉内写操作的确认框：删除 / 回滚到指定版本 / 发布空内容。
type DrawerConfirm =
  | { kind: "delete" }
  | { kind: "rollback"; version: number }
  | { kind: "publishEmpty" };

// 配置详情抽屉：基本信息、内容（可编辑发布）、灰度与历史版本（可回滚），支持删除。
function ConfigDrawer({
  configKey,
  onClose,
  onChanged,
}: {
  configKey: ConfigKey;
  onClose: () => void;
  onChanged: () => void;
}) {
  const [detail, setDetail] = useState<ConfigDetail | null>(null);
  const [history, setHistory] = useState<ConfigHistoryItem[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [historyError, setHistoryError] = useState<string | null>(null);
  const [notFound, setNotFound] = useState(false);
  // 编辑态：内容/格式草稿、写操作进行中、确认框与行内成功提示。
  const [editing, setEditing] = useState(false);
  const [draftContent, setDraftContent] = useState("");
  const [draftFormat, setDraftFormat] = useState<ConfigFormat>("text");
  const [busy, setBusy] = useState(false);
  const [confirm, setConfirm] = useState<DrawerConfirm | null>(null);
  const [hint, setHint] = useState<string | null>(null);
  // 详情/历史刷新计数：发布、回滚成功后 +1 重新拉取。
  const [reloadTick, setReloadTick] = useState(0);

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
  }, [configKey, reloadTick]);

  // 详情（重新）加载后同步编辑草稿并退出编辑态。
  useEffect(() => {
    if (detail === null) return;
    setEditing(false);
    setDraftContent(detail.content);
    setDraftFormat(isFormat(detail.format) ? detail.format : "text");
  }, [detail]);

  // 发布/回滚成功后的统一刷新：详情 + 历史 + 外层列表。
  const refreshAll = () => {
    setReloadTick((t) => t + 1);
    onChanged();
  };

  const publishDraft = () => {
    setBusy(true);
    setError(null);
    setHint(null);
    apiPost<{ ok: boolean }>("/v1/cs/config", {
      namespace: configKey.namespace,
      group: configKey.group,
      dataId: configKey.dataId,
      content: draftContent,
      format: draftFormat,
    })
      .then(() => {
        setBusy(false);
        setConfirm(null);
        setEditing(false);
        setHint("发布成功");
        refreshAll();
      })
      .catch((e: unknown) => {
        setBusy(false);
        setConfirm(null);
        setError(errorMessage(e));
      });
  };

  const handleSaveClick = () => {
    if (draftContent.trim() === "") {
      setConfirm({ kind: "publishEmpty" }); // 空内容可直接提交，但需二次确认
      return;
    }
    publishDraft();
  };

  const handleDelete = () => {
    setBusy(true);
    setError(null);
    const query = `namespace=${enc(configKey.namespace)}&group=${enc(configKey.group)}&dataId=${enc(configKey.dataId)}`;
    apiDelete<{ ok: boolean }>(`/v1/cs/config?${query}`)
      .then(() => {
        onChanged(); // 刷新列表
        onClose(); // 配置已删，关抽屉
      })
      .catch((e: unknown) => {
        setBusy(false);
        setConfirm(null);
        setError(errorMessage(e));
      });
  };

  const handleRollback = (version: number) => {
    setBusy(true);
    setError(null);
    setHint(null);
    apiPost<{ ok: boolean }>("/v1/cs/config/rollback", {
      namespace: configKey.namespace,
      group: configKey.group,
      dataId: configKey.dataId,
      version,
    })
      .then(() => {
        setBusy(false);
        setConfirm(null);
        setHint(`已回滚到 v${version}`);
        refreshAll();
      })
      .catch((e: unknown) => {
        setBusy(false);
        setConfirm(null);
        setError(errorMessage(e));
      });
  };

  return (
    <>
      <div className="drawer-overlay" onClick={busy ? undefined : onClose} />
      <aside className="drawer">
        <div className="drawer-head">
          <h3 className="drawer-title">
            {configKey.group} / {configKey.dataId}
          </h3>
          <div className="drawer-actions">
            {detail !== null && !editing && (
              <>
                <button
                  className="btn"
                  onClick={() => {
                    setHint(null);
                    setEditing(true);
                  }}
                >
                  编辑
                </button>
                <button className="btn btn-danger" onClick={() => setConfirm({ kind: "delete" })}>
                  删除配置
                </button>
              </>
            )}
            <button className="btn" onClick={onClose} disabled={busy}>
              关闭
            </button>
          </div>
        </div>
        {notFound && <Empty text="配置不存在（可能已被删除）" />}
        <ErrorBar error={error} />
        {hint !== null && <p className="inline-ok">{hint}</p>}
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
              {editing ? (
                <>
                  <label className="form-row">
                    <span>格式</span>
                    <select
                      className="input"
                      value={draftFormat}
                      onChange={(e) => setDraftFormat(e.target.value as ConfigFormat)}
                      disabled={busy}
                    >
                      {FORMATS.map((f) => (
                        <option key={f} value={f}>
                          {f}
                        </option>
                      ))}
                    </select>
                  </label>
                  <textarea
                    className="input textarea"
                    value={draftContent}
                    onChange={(e) => setDraftContent(e.target.value)}
                    disabled={busy}
                    rows={14}
                    spellCheck={false}
                  />
                  <div className="drawer-actions drawer-actions-end">
                    <button className="btn" onClick={() => setEditing(false)} disabled={busy}>
                      取消
                    </button>
                    <button className="btn btn-primary" onClick={handleSaveClick} disabled={busy}>
                      {busy ? "发布中…" : "保存发布"}
                    </button>
                  </div>
                </>
              ) : (
                <pre className="content-pre">{detail.content}</pre>
              )}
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
                      <th>操作</th>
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
                        <td>
                          {h.type === "publish" ? (
                            <button
                              className="btn btn-sm"
                              disabled={busy}
                              onClick={() => setConfirm({ kind: "rollback", version: h.version })}
                            >
                              回滚
                            </button>
                          ) : (
                            <span className="muted">-</span>
                          )}
                        </td>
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
      {confirm?.kind === "delete" && (
        <ConfirmDialog
          title="删除配置"
          danger
          confirmText="确认删除"
          busy={busy}
          onConfirm={handleDelete}
          onCancel={() => setConfirm(null)}
        >
          确定删除配置{" "}
          <span className="mono">
            {configKey.namespace} / {configKey.group} / {configKey.dataId}
          </span>{" "}
          吗？删除后订阅端将无法再拉取该配置。
        </ConfirmDialog>
      )}
      {confirm?.kind === "rollback" && (
        <ConfirmDialog
          title="回滚配置"
          confirmText="确认回滚"
          busy={busy}
          onConfirm={() => handleRollback(confirm.version)}
          onCancel={() => setConfirm(null)}
        >
          确定回滚到版本 <span className="mono">v{confirm.version}</span> 吗？将以该版本的内容重新发布一次。
        </ConfirmDialog>
      )}
      {confirm?.kind === "publishEmpty" && (
        <ConfirmDialog
          title="发布空内容"
          confirmText="仍要发布"
          busy={busy}
          onConfirm={publishDraft}
          onCancel={() => setConfirm(null)}
        >
          配置内容为空，确定发布吗？
        </ConfirmDialog>
      )}
    </>
  );
}

// 新建配置抽屉：namespace 用当前页选中项，group 缺省 DEFAULT_GROUP，dataId 必填。
function CreateConfigDrawer({
  namespace,
  onClose,
  onPublished,
}: {
  namespace: string;
  onClose: () => void;
  onPublished: () => void;
}) {
  const [group, setGroup] = useState("DEFAULT_GROUP");
  const [dataId, setDataId] = useState("");
  const [format, setFormat] = useState<ConfigFormat>("text");
  const [content, setContent] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [confirmEmpty, setConfirmEmpty] = useState(false);

  const publish = () => {
    setSaving(true);
    setError(null);
    apiPost<{ ok: boolean }>("/v1/cs/config", {
      namespace,
      group,
      dataId: dataId.trim(),
      content,
      format,
    })
      .then(() => {
        onPublished(); // 刷新列表
        onClose();
      })
      .catch((e: unknown) => {
        setSaving(false);
        setConfirmEmpty(false);
        setError(errorMessage(e));
      });
  };

  const handleSubmit = () => {
    if (dataId.trim() === "") {
      setError("请填写 Data ID");
      return;
    }
    if (content.trim() === "") {
      setConfirmEmpty(true); // 空内容可直接提交，但需二次确认
      return;
    }
    publish();
  };

  return (
    <>
      <div className="drawer-overlay" onClick={saving ? undefined : onClose} />
      <aside className="drawer">
        <div className="drawer-head">
          <h3 className="drawer-title">新建配置</h3>
          <button className="btn" onClick={onClose} disabled={saving}>
            关闭
          </button>
        </div>
        <ErrorBar error={error} />
        <section className="drawer-section">
          <div className="form-stack">
            <label className="form-row">
              <span>Namespace</span>
              <input className="input mono" value={namespace} disabled />
            </label>
            <label className="form-row">
              <span>Group</span>
              <input
                className="input mono"
                value={group}
                onChange={(e) => setGroup(e.target.value)}
                placeholder="DEFAULT_GROUP"
                disabled={saving}
              />
            </label>
            <label className="form-row">
              <span>Data ID（必填）</span>
              <input
                className="input mono"
                value={dataId}
                onChange={(e) => setDataId(e.target.value)}
                placeholder="例如 application.properties"
                disabled={saving}
              />
            </label>
            <label className="form-row">
              <span>格式</span>
              <select className="input" value={format} onChange={(e) => setFormat(e.target.value as ConfigFormat)} disabled={saving}>
                {FORMATS.map((f) => (
                  <option key={f} value={f}>
                    {f}
                  </option>
                ))}
              </select>
            </label>
            <label className="form-row">
              <span>配置内容</span>
              <textarea
                className="input textarea"
                value={content}
                onChange={(e) => setContent(e.target.value)}
                rows={12}
                spellCheck={false}
                disabled={saving}
              />
            </label>
            <button className="btn btn-primary btn-block" onClick={handleSubmit} disabled={saving}>
              {saving ? "发布中…" : "发布"}
            </button>
          </div>
        </section>
      </aside>
      {confirmEmpty && (
        <ConfirmDialog
          title="发布空内容"
          confirmText="仍要发布"
          busy={saving}
          onConfirm={publish}
          onCancel={() => setConfirmEmpty(false)}
        >
          配置内容为空，确定发布吗？
        </ConfirmDialog>
      )}
    </>
  );
}

// 配置页：命名空间下配置列表，行点击打开右侧详情抽屉；支持新建 / 编辑发布 / 删除 / 回滚。
export function ConfigsPage() {
  const [ns, setNs] = useState("");
  const [items, setItems] = useState<ConfigItem[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [page, setPage] = useState(1);
  const [selected, setSelected] = useState<ConfigKey | null>(null);
  const [creating, setCreating] = useState(false);
  // 刷新计数：新建/发布/删除/回滚成功后 +1 重新拉取列表。
  const [reloadTick, setReloadTick] = useState(0);
  const refreshList = () => setReloadTick((t) => t + 1);

  // 切换命名空间时重置分页与选中/新建态。
  useEffect(() => {
    setPage(1);
    setSelected(null);
    setCreating(false);
  }, [ns]);

  useEffect(() => {
    if (ns === "") return;
    let alive = true;
    setItems(null);
    setError(null);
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
  }, [ns, reloadTick]);

  const total = items?.length ?? 0;
  const pageItems = items?.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE) ?? [];

  return (
    <div>
      <h2 className="page-title">配置</h2>
      <div className="toolbar">
        <span className="toolbar-label">命名空间</span>
        <NamespaceSelect value={ns} onChange={setNs} />
        {items !== null && <span className="muted">共 {total} 条配置</span>}
        <button className="btn btn-primary toolbar-end" onClick={() => setCreating(true)} disabled={ns === ""}>
          新建配置
        </button>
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
      {creating && ns !== "" && (
        <CreateConfigDrawer namespace={ns} onClose={() => setCreating(false)} onPublished={refreshList} />
      )}
      {selected !== null && (
        <ConfigDrawer configKey={selected} onClose={() => setSelected(null)} onChanged={refreshList} />
      )}
    </div>
  );
}

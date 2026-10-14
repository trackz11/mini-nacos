import { useEffect, useRef, useState } from "react";
import { apiGet, errorMessage } from "../api";
import type { NamespaceInfo, NamespaceListResp } from "../types";

// 命名空间下拉：自行拉取列表；value 为空时默认选 public（不存在则第一项）。
export function NamespaceSelect({ value, onChange }: { value: string; onChange: (ns: string) => void }) {
  const [items, setItems] = useState<NamespaceInfo[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  // 只做一次默认选中，避免与父组件状态形成回环。
  const defaultedRef = useRef(false);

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

  useEffect(() => {
    if (defaultedRef.current || items === null || value !== "") return;
    defaultedRef.current = true;
    const hasPublic = items.some((n) => n.namespace === "public");
    onChange(hasPublic || items.length === 0 ? "public" : items[0].namespace);
  }, [items, value, onChange]);

  if (error !== null) {
    return <span className="inline-error">命名空间加载失败：{error}</span>;
  }

  return (
    <select className="input" value={value} onChange={(e) => onChange(e.target.value)} aria-label="命名空间">
      {value === "" && <option value="">加载中…</option>}
      {(items ?? []).map((n) => (
        <option key={n.namespace} value={n.namespace}>
          {n.name && n.name !== n.namespace ? `${n.namespace}（${n.name}）` : n.namespace}
        </option>
      ))}
    </select>
  );
}

// 空态占位（列表 count=0 等）。
export function Empty({ text = "暂无数据" }: { text?: string }) {
  return <div className="empty">{text}</div>;
}

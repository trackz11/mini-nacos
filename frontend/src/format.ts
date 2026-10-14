// 展示层小工具：URL 编码、时间与 digest 摘要格式化。

// 查询参数值编码。
export function enc(value: string): string {
  return encodeURIComponent(value);
}

// 时间展示：空值回退为 "-"。
export function formatTime(value?: string): string {
  return value ? value : "-";
}

// digest 取前 N 位展示。
export function shortDigest(value?: string, length = 12): string {
  return value ? value.slice(0, length) : "-";
}

// 数字千分位展示，null 回退为 "-"。
export function formatNumber(value: number | null): string {
  return value === null ? "-" : value.toLocaleString();
}

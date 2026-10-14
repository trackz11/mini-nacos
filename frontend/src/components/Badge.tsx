import type { ReactNode } from "react";

export type BadgeTone = "green" | "red" | "gray" | "blue";

// 状态徽标：healthy 绿 / unhealthy 红 / leader 绿 / implicit 灰等。
export function Badge({ tone, children }: { tone: BadgeTone; children: ReactNode }) {
  return <span className={`badge badge-${tone}`}>{children}</span>;
}

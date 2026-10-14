import type { ReactNode } from "react";

// 小标签：metadata k=v、订阅客户端 IP、灰度白名单等。
export function Tag({ children, title }: { children: ReactNode; title?: string }) {
  return (
    <span className="tag" title={title}>
      {children}
    </span>
  );
}

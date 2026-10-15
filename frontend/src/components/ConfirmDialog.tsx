import type { ReactNode } from "react";

// 确认对话框：写操作（删除/回滚/空内容发布）提交前的二次确认，浮层盖在抽屉之上。
export function ConfirmDialog({
  title,
  children,
  confirmText = "确认",
  danger = false,
  busy = false,
  onConfirm,
  onCancel,
}: {
  title: string;
  children: ReactNode;
  confirmText?: string;
  danger?: boolean;
  busy?: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}) {
  return (
    <>
      <div className="modal-overlay" onClick={busy ? undefined : onCancel} />
      <div className="modal" role="dialog" aria-modal="true" aria-label={title}>
        <h4 className="modal-title">{title}</h4>
        <div className="modal-body">{children}</div>
        <div className="modal-actions">
          <button className="btn" onClick={onCancel} disabled={busy}>
            取消
          </button>
          <button className={danger ? "btn btn-danger" : "btn btn-primary"} onClick={onConfirm} disabled={busy}>
            {busy ? "处理中…" : confirmText}
          </button>
        </div>
      </div>
    </>
  );
}

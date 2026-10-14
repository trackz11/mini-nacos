// 错误条：展示一条或多条接口错误信息，替代白屏。
export function ErrorBar({ error }: { error: string | string[] | null }) {
  if (!error) return null;
  const list = Array.isArray(error) ? error : [error];
  if (list.length === 0) return null;
  return (
    <div className="error-bar" role="alert">
      {list.map((msg, i) => (
        <div key={i}>{msg}</div>
      ))}
    </div>
  );
}

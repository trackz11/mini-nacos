import { useState } from "react";
import type { FormEvent } from "react";
import { useNavigate } from "react-router-dom";
import { apiLogin, errorMessage, setToken } from "../api";
import { ErrorBar } from "../components/ErrorBar";

// 登录页：居中卡片，凭据默认空值；成功存 token 跳概览，失败展示错误。
export function LoginPage() {
  const navigate = useNavigate();
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  const handleSubmit = (e: FormEvent) => {
    e.preventDefault();
    setSubmitting(true);
    setError(null);
    apiLogin(username, password)
      .then((resp) => {
        setToken(resp.token);
        navigate("/", { replace: true });
      })
      .catch((err: unknown) => {
        setError(errorMessage(err));
        setSubmitting(false);
      });
  };

  return (
    <div className="login-wrap">
      <form className="login-card" onSubmit={handleSubmit}>
        <div className="login-logo">mini-nacos</div>
        <p className="login-hint">登录控制台（服务端未启用鉴权时可直接访问各页面）</p>
        <ErrorBar error={error} />
        <label className="form-row">
          <span>用户名</span>
          <input
            className="input"
            value={username}
            onChange={(e) => setUsername(e.target.value)}
            placeholder="请输入用户名"
            autoComplete="username"
          />
        </label>
        <label className="form-row">
          <span>密码</span>
          <input
            className="input"
            type="password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
            placeholder="请输入密码"
            autoComplete="current-password"
          />
        </label>
        <button className="btn btn-primary btn-block" type="submit" disabled={submitting}>
          {submitting ? "登录中…" : "登录"}
        </button>
      </form>
    </div>
  );
}

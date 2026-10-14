import { NavLink, Navigate, Outlet, Route, Routes, useLocation } from "react-router-dom";
import { clearToken, decodeJwtInfo, getToken } from "./api";
import { ConfigsPage } from "./pages/ConfigsPage";
import { LoginPage } from "./pages/LoginPage";
import { NamespacesPage } from "./pages/NamespacesPage";
import { OverviewPage } from "./pages/OverviewPage";
import { ServicesPage } from "./pages/ServicesPage";
import { SubscriptionsPage } from "./pages/SubscriptionsPage";

// 侧栏导航项（"概览"需要 end 精确匹配根路径）。
const NAV_ITEMS: ReadonlyArray<{ to: string; label: string; end?: boolean }> = [
  { to: "/", label: "概览", end: true },
  { to: "/services", label: "服务" },
  { to: "/configs", label: "配置" },
  { to: "/subscriptions", label: "订阅" },
  { to: "/namespaces", label: "命名空间" },
];

// 布局壳：左侧导航 + 顶栏登录态，子路由经 Outlet 渲染。
function Layout() {
  // 订阅路由变化：登录/登出跳转后重渲染，从而重读 localStorage 中的登录态。
  useLocation();
  const token = getToken();
  const info = token === null ? null : decodeJwtInfo(token);

  // 登出：清 token 并整页刷新到首页（鉴权开启时会被 401 引导回登录页）。
  const handleLogout = () => {
    clearToken();
    window.location.assign("/");
  };

  return (
    <div className="app">
      <aside className="sidebar">
        <div className="sidebar-logo">mini-nacos</div>
        <nav className="sidebar-nav">
          {NAV_ITEMS.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.end}
              className={({ isActive }) => (isActive ? "nav-link nav-link-active" : "nav-link")}
            >
              {item.label}
            </NavLink>
          ))}
        </nav>
      </aside>
      <div className="main">
        <header className="topbar">
          {token !== null ? (
            <>
              <span className="topbar-user">
                已登录 {info?.sub ?? "未知用户"}
                {info?.role !== undefined ? `（${info.role}）` : ""}
              </span>
              <button className="btn" onClick={handleLogout}>登出</button>
            </>
          ) : (
            <span className="topbar-user">未启用鉴权</span>
          )}
        </header>
        <main className="content">
          <Outlet />
        </main>
      </div>
    </div>
  );
}

// 根路由：/login 独立布局，其余页面共用侧栏布局。
export default function App() {
  return (
    <Routes>
      <Route path="/login" element={<LoginPage />} />
      <Route element={<Layout />}>
        <Route path="/" element={<OverviewPage />} />
        <Route path="/services" element={<ServicesPage />} />
        <Route path="/configs" element={<ConfigsPage />} />
        <Route path="/subscriptions" element={<SubscriptionsPage />} />
        <Route path="/namespaces" element={<NamespacesPage />} />
      </Route>
      <Route path="*" element={<Navigate to="/" replace />} />
    </Routes>
  );
}

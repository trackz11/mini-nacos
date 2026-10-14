import { NavLink, Navigate, Outlet, Route, Routes, useLocation } from "react-router-dom";
import { clearToken, decodeJwtInfo, getToken } from "./api";
import { ConfigsPage } from "./pages/ConfigsPage";
import { LoginPage } from "./pages/LoginPage";
import { NamespacesPage } from "./pages/NamespacesPage";
import { OverviewPage } from "./pages/OverviewPage";
import { ServicesPage } from "./pages/ServicesPage";
import { SubscriptionsPage } from "./pages/SubscriptionsPage";

// 侧栏图标：16px 线性 SVG（stroke 跟随 currentColor，随导航状态变色）。
const iconProps = {
  width: 16,
  height: 16,
  viewBox: "0 0 24 24",
  fill: "none",
  stroke: "currentColor",
  strokeWidth: 1.8,
  strokeLinecap: "round" as const,
  strokeLinejoin: "round" as const,
};

const IconGauge = () => (
  <svg {...iconProps}>
    <path d="M12 14a2 2 0 1 0 0-4 2 2 0 0 0 0 4Z" />
    <path d="m13.4 12.6 4-4" />
    <path d="M3.3 17A9 9 0 1 1 20.7 17" />
  </svg>
);
const IconBoxes = () => (
  <svg {...iconProps}>
    <rect x="3" y="3" width="7.5" height="7.5" rx="1.6" />
    <rect x="13.5" y="3" width="7.5" height="7.5" rx="1.6" />
    <rect x="3" y="13.5" width="7.5" height="7.5" rx="1.6" />
    <rect x="13.5" y="13.5" width="7.5" height="7.5" rx="1.6" />
  </svg>
);
const IconFile = () => (
  <svg {...iconProps}>
    <path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8Z" />
    <path d="M14 3v5h5" />
    <path d="M9 13h6M9 17h4" />
  </svg>
);
const IconFeed = () => (
  <svg {...iconProps}>
    <path d="M4 11a9 9 0 0 1 9 9" />
    <path d="M4 4a16 16 0 0 1 16 16" />
    <circle cx="5" cy="19" r="1.4" />
  </svg>
);
const IconLayers = () => (
  <svg {...iconProps}>
    <path d="m12 3 8.5 4.5L12 12 3.5 7.5 12 3Z" />
    <path d="m3.5 12.5 8.5 4.5 8.5-4.5" />
    <path d="m3.5 17 8.5 4.5 8.5-4.5" />
  </svg>
);

// 侧栏导航项（"概览"需要 end 精确匹配根路径）。
const NAV_ITEMS: ReadonlyArray<{ to: string; label: string; icon: () => JSX.Element; end?: boolean }> = [
  { to: "/", label: "概览", icon: IconGauge, end: true },
  { to: "/services", label: "服务", icon: IconBoxes },
  { to: "/configs", label: "配置", icon: IconFile },
  { to: "/subscriptions", label: "订阅", icon: IconFeed },
  { to: "/namespaces", label: "命名空间", icon: IconLayers },
];

// 渐变 logo：圆角方块 + 节点连线（呼应注册中心语义）。
const LogoMark = () => (
  <span className="logo-mark" aria-hidden="true">
    <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#0a0e17" strokeWidth="2.1" strokeLinecap="round">
      <circle cx="6" cy="17" r="2.4" fill="#0a0e17" stroke="none" />
      <circle cx="18" cy="7" r="2.4" fill="#0a0e17" stroke="none" />
      <circle cx="17" cy="17" r="2.4" />
      <path d="M7.4 15.6 16 8.4M8.4 17h6.2" />
    </svg>
  </span>
);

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
        <div className="sidebar-logo">
          <LogoMark />
          <span className="logo-text">
            <span className="logo-name">mini-nacos</span>
            <span className="logo-sub">CONSOLE</span>
          </span>
        </div>
        <nav className="sidebar-nav">
          {NAV_ITEMS.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.end}
              className={({ isActive }) => (isActive ? "nav-link nav-link-active" : "nav-link")}
            >
              <item.icon />
              {item.label}
            </NavLink>
          ))}
        </nav>
        <div className="sidebar-foot">single binary · raft · ws</div>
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

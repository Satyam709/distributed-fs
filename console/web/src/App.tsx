import { useEffect, useState, type ReactNode } from "react";
import { BrowserRouter, Navigate, NavLink, Outlet, Route, Routes, useNavigate } from "react-router";
import { checkSession, logout, setUnauthorizedHandler } from "./api";
import FileDetail from "./pages/FileDetail";
import Files from "./pages/Files";
import Login from "./pages/Login";
import MapPage from "./pages/Map";
import Nodes from "./pages/Nodes";
import Overview from "./pages/Overview";
import Repairs from "./pages/Repairs";
import { ClusterContext, useCluster } from "./store";

export default function App() {
  return (
    <BrowserRouter>
      <UnauthorizedRedirect />
      <Routes>
        <Route path="/login" element={<Login />} />
        <Route element={<RequireSession />}>
          <Route index element={<Navigate to="/overview" replace />} />
          <Route path="map" element={<MapPage />} />
          <Route path="overview" element={<Overview />} />
          <Route path="files" element={<Files />} />
          <Route path="files/:id" element={<FileDetail />} />
          <Route path="nodes" element={<Nodes />} />
          <Route path="repairs" element={<Repairs />} />
          <Route path="*" element={<Navigate to="/overview" replace />} />
        </Route>
      </Routes>
    </BrowserRouter>
  );
}

/** Routes every 401 from the API to the login page. */
function UnauthorizedRedirect() {
  const navigate = useNavigate();
  useEffect(() => {
    setUnauthorizedHandler(() => navigate("/login", { replace: true }));
  }, [navigate]);
  return null;
}

/** Renders the shell once GET /api/session confirms the session; a 401
 * routes to /login instead. */
function RequireSession() {
  const [ok, setOk] = useState(false);
  const [error, setError] = useState("");
  useEffect(() => {
    checkSession()
      .then(() => setOk(true))
      .catch((err: unknown) => {
        // A 401 has already routed to /login.
        setError(err instanceof Error ? err.message : "Cannot reach the console.");
      });
  }, []);
  if (error) {
    return <div className="login error">{error}</div>;
  }
  return ok ? <Shell /> : null;
}

const NAV: { to: string; label: string; icon: ReactNode }[] = [
  {
    to: "/map",
    label: "Map",
    icon: <path d="M9 4 3 6v14l6-2 6 2 6-2V4l-6 2-6-2Zm0 0v14m6-12v14" />,
  },
  {
    to: "/overview",
    label: "Overview",
    icon: <path d="M4 4h7v7H4zM13 4h7v7h-7zM4 13h7v7H4zM13 13h7v7h-7z" />,
  },
  {
    to: "/files",
    label: "Files",
    icon: <path d="M6 3h8l4 4v14H6zM14 3v4h4" />,
  },
  {
    to: "/nodes",
    label: "Nodes",
    icon: <path d="M4 5h16v5H4zM4 14h16v5H4zM7 7.5h.01M7 16.5h.01" />,
  },
  {
    to: "/repairs",
    label: "Repairs",
    icon: <path d="M20 12a8 8 0 1 1-2.3-5.7M20 4v4h-4" />,
  },
];

/** The signed-in app: nav, backend banner and the current page, with the
 * live cluster state shared through ClusterContext. */
function Shell() {
  const navigate = useNavigate();
  const cluster = useCluster();

  const signOut = () => {
    // A stale session answers 401, which routes to /login as well.
    logout()
      .catch(() => {})
      .finally(() => navigate("/login", { replace: true }));
  };

  return (
    <ClusterContext.Provider value={cluster}>
      <div className="shell">
        <nav className="nav" aria-label="Main">
          <div className="nav-brand">DFS Console</div>
          {NAV.map((item) => (
            <NavLink key={item.to} to={item.to} className="nav-link">
              <svg
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                strokeWidth="1.8"
                strokeLinecap="round"
                strokeLinejoin="round"
                aria-hidden="true"
              >
                {item.icon}
              </svg>
              <span>{item.label}</span>
            </NavLink>
          ))}
          <div className="nav-spacer" />
          <button type="button" className="nav-logout" onClick={signOut}>
            Log out
          </button>
        </nav>
        <main className="main">
          {!cluster.backendAvailable && (
            <div className="banner" role="status">
              The metadata service is unreachable. Showing the last known state; updates resume
              automatically when it is back.
            </div>
          )}
          <Outlet />
        </main>
      </div>
    </ClusterContext.Provider>
  );
}

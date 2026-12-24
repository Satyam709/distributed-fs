import { useEffect, useState } from "react";
import { BrowserRouter, Navigate, NavLink, Outlet, Route, Routes, useNavigate } from "react-router";
import { checkSession, logout, setUnauthorizedHandler } from "./api";
import FileDetail from "./pages/FileDetail";
import Files from "./pages/Files";
import Login from "./pages/Login";
import MapPage from "./pages/Map";
import Nodes from "./pages/Nodes";
import Overview from "./pages/Overview";
import Repairs from "./pages/Repairs";
import { Brand } from "./Brand";
import { clusterHealth } from "./health";
import { statusColour } from "./status";
import { ClusterContext, useCluster, useClusterState } from "./store";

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
    return (
      <div className="login error" role="alert">
        {error}
      </div>
    );
  }
  return ok ? <Shell /> : null;
}

const NAV: { to: string; label: string }[] = [
  { to: "/overview", label: "Overview" },
  { to: "/map", label: "Map" },
  { to: "/files", label: "Files" },
  { to: "/nodes", label: "Nodes" },
  { to: "/repairs", label: "Repairs" },
];

/** The signed-in app: top bar, backend banner and the current page, with
 * the live cluster state shared through ClusterContext. */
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
      <header className="topbar">
        <div className="topbar-inner">
          <NavLink to="/overview" className="brand" aria-label="DFS console home">
            <Brand />
          </NavLink>
          <nav className="tabs" aria-label="Main">
            {NAV.map((item) => (
              <NavLink key={item.to} to={item.to} className="tab">
                {item.label}
              </NavLink>
            ))}
          </nav>
          <div className="topbar-spacer" />
          <ClusterBadge />
          <button type="button" className="signout" onClick={signOut}>
            Sign out
          </button>
        </div>
      </header>
      <main className="main">
        {!cluster.backendAvailable && (
          <div className="banner" role="status">
            <span className="dot" style={{ background: statusColour("suspect") }} aria-hidden="true" />
            <span>
              The metadata service is unreachable. Showing the last known state; updates resume
              automatically when it is back.
            </span>
          </div>
        )}
        <Outlet />
      </main>
    </ClusterContext.Provider>
  );
}

/** The cluster's health in one glance, shown in the top bar on every page. */
function ClusterBadge() {
  const { cluster, backendAvailable } = useClusterState();
  if (!cluster) return null;
  const health = clusterHealth(cluster, backendAvailable);
  return (
    <div className="cluster-badge" role="status">
      <span className="dot ring" style={{ background: health.colour, color: health.colour }} aria-hidden="true" />
      {health.label}
    </div>
  );
}

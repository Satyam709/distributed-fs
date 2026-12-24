import { useState, type FormEvent } from "react";
import { useNavigate } from "react-router";
import { login } from "../api";
import { Brand } from "../Brand";

export default function Login() {
  const navigate = useNavigate();
  const [password, setPassword] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError("");
    try {
      if (await login(password)) {
        navigate("/", { replace: true });
        return;
      }
      setError("That password is incorrect. Try again.");
    } catch (err) {
      setError(err instanceof Error ? err.message : "Login failed.");
    } finally {
      setBusy(false);
    }
  };

  return (
    <main className="login">
      <form className="panel" onSubmit={submit}>
        <div className="brand">
          <Brand />
        </div>
        <h1>Sign in</h1>
        <p>Manage the cluster's nodes, files and repairs.</p>
        <label htmlFor="password">Admin password</label>
        <input
          id="password"
          type="password"
          autoComplete="current-password"
          autoFocus
          required
          value={password}
          onChange={(e) => setPassword(e.target.value)}
        />
        {error && (
          <div className="error" role="alert">
            {error}
          </div>
        )}
        <button type="submit" disabled={busy || password === ""}>
          {busy ? "Signing in…" : "Sign in"}
        </button>
      </form>
    </main>
  );
}

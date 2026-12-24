import { useEffect, useState } from "react";

/** The current time in Unix ms, refreshed every intervalMs, so relative
 * times such as "12s ago" keep counting. */
export function useNow(intervalMs = 1000): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), intervalMs);
    return () => clearInterval(t);
  }, [intervalMs]);
  return now;
}

// Status colours, shared by CSS (theme.css defines the same values as
// --status-* variables) and by code that draws, such as the map.

export const STATUS_COLOURS = {
  alive: "#22c55e",
  suspect: "#f59e0b",
  dead: "#ef4444",
  draining: "#38bdf8",
  metadata: "#a78bfa",
} as const;

const UNKNOWN_COLOUR = "#94a3b8";

/** The colour of a node status; grey for an unknown one. */
export function statusColour(status: string): string {
  return (STATUS_COLOURS as Record<string, string>)[status] ?? UNKNOWN_COLOUR;
}

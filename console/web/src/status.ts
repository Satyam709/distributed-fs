// Status colours, shared by CSS (theme.css defines the same values as
// --status-* variables) and by code that draws, such as the map.

export const STATUS_COLOURS = {
  alive: "#1e9e6a",
  suspect: "#d98e04",
  dead: "#d64545",
  draining: "#0f93b0",
  metadata: "#6e56cf",
} as const;

const UNKNOWN_COLOUR = "#8a94a0";

/** The colour of a node status; grey for an unknown one. */
export function statusColour(status: string): string {
  return (STATUS_COLOURS as Record<string, string>)[status] ?? UNKNOWN_COLOUR;
}

const REPAIR_COLOURS: Record<string, string> = {
  pending: UNKNOWN_COLOUR,
  "in-progress": STATUS_COLOURS.suspect,
  done: STATUS_COLOURS.alive,
  failed: STATUS_COLOURS.dead,
  abandoned: UNKNOWN_COLOUR,
};

/** The colour of a repair job status; grey for an unknown one. */
export function repairColour(status: string): string {
  return REPAIR_COLOURS[status] ?? UNKNOWN_COLOUR;
}

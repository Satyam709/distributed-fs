/** A status label outlined and tinted in the status's colour. */
export default function StatusPill({ status, colour }: { status: string; colour: string }) {
  return (
    <span className="pill" style={{ color: colour, borderColor: colour }}>
      {status || "unknown"}
    </span>
  );
}

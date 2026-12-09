/** A status word led by a dot in the status's colour. */
export default function StatusPill({ status, colour }: { status: string; colour: string }) {
  return (
    <span className="status">
      <span className="dot" style={{ background: colour }} aria-hidden="true" />
      {status || "unknown"}
    </span>
  );
}

/** A page that is not built yet. */
export default function Placeholder({ title }: { title: string }) {
  return (
    <>
      <h1 className="page-title">{title}</h1>
      <div className="panel muted">Coming soon.</div>
    </>
  );
}

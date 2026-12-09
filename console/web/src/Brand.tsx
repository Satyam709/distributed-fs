/** The console's mark: three replicas linked in a write chain. */
export function BrandMark() {
  return (
    <svg viewBox="0 0 26 26" aria-hidden="true">
      <path d="M6 19 13 7l7 12" fill="none" stroke="var(--accent)" strokeWidth="1.6" strokeLinecap="round" />
      <circle cx="6" cy="19" r="3.2" fill="var(--accent)" />
      <circle cx="13" cy="7" r="3.2" fill="var(--accent)" />
      <circle cx="20" cy="19" r="3.2" fill="var(--surface)" stroke="var(--accent)" strokeWidth="1.6" />
    </svg>
  );
}

/** The mark with the product name. */
export function Brand() {
  return (
    <>
      <BrandMark />
      <span>
        dfs <span className="brand-sub">console</span>
      </span>
    </>
  );
}

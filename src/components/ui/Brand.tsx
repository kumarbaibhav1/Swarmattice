import { SwarmatticeMark } from "./SwarmatticeMark";

export function SwarmatticeBrand({
  compact = false,
  tagline,
}: {
  compact?: boolean;
  tagline?: string;
}) {
  return (
    <div className={`swarmattice-brand${compact ? " is-compact" : ""}`}>
      <SwarmatticeMark size={compact ? 34 : 42} />
      <div className="swarmattice-brand-copy">
        <span className="swarmattice-wordmark">Swarmattice</span>
        {tagline ? <span className="swarmattice-tagline">{tagline}</span> : null}
      </div>
    </div>
  );
}

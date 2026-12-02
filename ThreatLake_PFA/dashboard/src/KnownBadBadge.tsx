// "yes" if the IP is on HoneyDB's known-bad list, "no" if not, "–" if the list was unavailable.
export default function KnownBadBadge({ knownBad }: { knownBad: boolean | null }) {
  if (knownBad === null) return <span className="dim">–</span>;
  return <span className={knownBad ? "badge badge-bad" : "badge badge-clean"}>{knownBad ? "yes" : "no"}</span>;
}

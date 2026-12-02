// Attackers tab: every attacking IP, sortable by any column, filterable by IP.
import { useState } from "react";
import type { AttackerProfile } from "./api";
import KnownBadBadge from "./KnownBadBadge";

type SortKey =
  | "src_ip" | "country" | "asn_org" | "total_events" | "distinct_services" | "first_seen" | "last_seen" | "known_bad";

const COLUMNS: { key: SortKey; label: string; numeric?: boolean }[] = [
  { key: "src_ip", label: "Source IP" },
  { key: "country", label: "Country" },
  { key: "asn_org", label: "Organization" },
  { key: "total_events", label: "Events", numeric: true },
  { key: "distinct_services", label: "Services", numeric: true },
  { key: "first_seen", label: "First seen" },
  { key: "last_seen", label: "Last seen" },
  { key: "known_bad", label: "Known bad" },
];

// "10.0.0.2" must sort before "10.0.0.10", so IPs are compared number by number.
function compareIps(a: string, b: string): number {
  const x = a.split(".").map(Number);
  const y = b.split(".").map(Number);
  for (let i = 0; i < 4; i++) if (x[i] !== y[i]) return x[i] - y[i];
  return 0;
}

function compare(a: AttackerProfile, b: AttackerProfile, key: SortKey): number {
  if (key === "src_ip") return compareIps(a.src_ip, b.src_ip);
  if (key === "total_events" || key === "distinct_services") return a[key] - b[key];
  if (key === "known_bad") return Number(a.known_bad) - Number(b.known_bad); // null counts as "no"
  return (a[key] ?? "").localeCompare(b[key] ?? ""); // ISO dates sort correctly as text
}

// "2026-11-30T20:29:25.503Z" -> "2026-11-30 20:29" (UTC)
const formatTime = (iso: string) => iso.slice(0, 16).replace("T", " ");

export default function AttackersView({ profiles }: { profiles: AttackerProfile[] | null }) {
  const [sortKey, setSortKey] = useState<SortKey>("total_events");
  const [ascending, setAscending] = useState(false);
  const [search, setSearch] = useState("");

  if (profiles === null) return <p className="message">Loading attackers…</p>;

  const shown = profiles
    .filter((p) => p.src_ip.includes(search.trim()))
    .sort((a, b) => compare(a, b, sortKey) * (ascending ? 1 : -1));

  function sortBy(key: SortKey) {
    if (key === sortKey) {
      setAscending(!ascending);
    } else {
      setSortKey(key);
      setAscending(!["total_events", "distinct_services", "known_bad"].includes(key)); // biggest / "yes" first
    }
  }

  return (
    <section className="card">
      <div className="card-toolbar">
        <input
          className="search"
          type="search"
          placeholder="Search IP…"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
        <span className="card-note">
          {shown.length} of {profiles.length} IPs · times in UTC
        </span>
      </div>
      <table>
        <thead>
          <tr>
            {COLUMNS.map((col) => (
              <th key={col.key} className={col.numeric ? "num" : ""}>
                <button className={sortKey === col.key ? "sort active" : "sort"} onClick={() => sortBy(col.key)}>
                  {col.label}
                  {sortKey === col.key && (ascending ? " ↑" : " ↓")}
                </button>
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {shown.map((p) => (
            <tr key={p.src_ip}>
              <td className="mono">{p.src_ip}</td>
              <td>{p.country ?? "–"}</td>
              <td className="org" title={p.asn_org ?? ""}>{p.asn_org ?? "–"}</td>
              <td className="mono num">{p.total_events}</td>
              <td className="mono num">{p.distinct_services}</td>
              <td className="mono">{formatTime(p.first_seen)}</td>
              <td className="mono">{formatTime(p.last_seen)}</td>
              <td>
                <KnownBadBadge knownBad={p.known_bad} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}

import { useState } from "react";
import type { AttackerProfile } from "./api";
import SearchInput from "./SearchInput";

interface AttackersViewProps {
  profiles: AttackerProfile[] | null;
  error: string | null;
}

type SortKey = "src_ip" | "total_events" | "distinct_services_hit" | "first_seen" | "last_seen";

const COLUMNS: { key: SortKey; label: string }[] = [
  { key: "src_ip", label: "Src IP" },
  { key: "total_events", label: "Total events" },
  { key: "distinct_services_hit", label: "Services" },
  { key: "first_seen", label: "First seen" },
  { key: "last_seen", label: "Last seen" },
];

// "13.0.0.1" < "2.0.0.1" as plain strings, so IPs are compared octet by octet.
function compareIp(a: string, b: string): number {
  const x = a.split(".").map(Number);
  const y = b.split(".").map(Number);
  for (let i = 0; i < 4; i++) if (x[i] !== y[i]) return x[i] - y[i];
  return 0;
}

function compare(a: AttackerProfile, b: AttackerProfile, key: SortKey): number {
  if (key === "src_ip") return compareIp(a.src_ip, b.src_ip);
  if (key === "total_events" || key === "distinct_services_hit") return a[key] - b[key];
  return (a[key] ?? "").localeCompare(b[key] ?? ""); // ISO dates sort as strings
}

// One row per attacking IP (GET /attacker_profiles), sortable by any
// column and filterable by IP - both done in the browser, no extra requests.
export default function AttackersView({ profiles, error }: AttackersViewProps) {
  const [sortKey, setSortKey] = useState<SortKey>("total_events");
  const [ascending, setAscending] = useState(false);
  const [search, setSearch] = useState("");

  if (error) return <p className="error">Could not load attacker profiles: {error}</p>;
  if (profiles === null) return <p className="hint">Loading attacker profiles...</p>;
  if (profiles.length === 0) return <p className="hint">No attackers yet - run the pipeline first.</p>;

  const needle = search.trim();
  const shown = profiles
    .filter((p) => p.src_ip.includes(needle))
    .sort((a, b) => compare(a, b, sortKey) * (ascending ? 1 : -1));

  // Clicking the active column flips direction; clicking another selects it.
  function sortBy(key: SortKey) {
    if (key === sortKey) setAscending(!ascending);
    else {
      setSortKey(key);
      setAscending(key !== "total_events" && key !== "distinct_services_hit");
    }
  }

  return (
    <div className="view-stack">
      <SearchInput value={search} onChange={setSearch} placeholder="Filter by src IP..." />
      <div className="card">
        {shown.length === 0 ? (
          <p className="hint panel-section">No attackers match "{search}".</p>
        ) : (
          <table className="data-table">
            <thead>
              <tr>
                {COLUMNS.map((col) => (
                  <th key={col.key}>
                    <button
                      type="button"
                      className={`sort-header ${sortKey === col.key ? "sort-header-active" : ""}`}
                      onClick={() => sortBy(col.key)}
                    >
                      {col.label}
                      {sortKey === col.key && (ascending ? " ↑" : " ↓")}
                    </button>
                  </th>
                ))}
                <th>Location</th>
              </tr>
            </thead>
            <tbody>
              {shown.map((p) => (
                <tr key={p.src_ip}>
                  <td className="mono">{p.src_ip}</td>
                  <td className="mono">{p.total_events}</td>
                  <td className="mono">{p.distinct_services_hit}</td>
                  <td className="mono">{p.first_seen ?? "-"}</td>
                  <td className="mono">{p.last_seen ?? "-"}</td>
                  <td className="mono">
                    {p.latitude !== null && p.longitude !== null
                      ? `${p.latitude.toFixed(2)}, ${p.longitude.toFixed(2)}`
                      : "-"}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
}

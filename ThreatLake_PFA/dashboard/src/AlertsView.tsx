import { useState } from "react";
import type { AlertItem } from "./api";
import SearchInput from "./SearchInput";

interface AlertsViewProps {
  alerts: AlertItem[] | null;
  error: string | null;
}

// Every event either detector flagged (GET /alerts). The "Alert source"
// badge says which detector fired: "rule" (port-scan rule), "ml"
// (IsolationForest), or "both".
export default function AlertsView({ alerts, error }: AlertsViewProps) {
  const [search, setSearch] = useState("");

  if (error) return <p className="error">Could not load alerts: {error}</p>;
  if (alerts === null) return <p className="hint">Loading alerts...</p>;
  if (alerts.length === 0) return <p className="hint">No alerts yet - run the pipeline first.</p>;

  const needle = search.trim();
  const shown = needle ? alerts.filter((a) => a.src_ip?.includes(needle)) : alerts;

  return (
    <div className="view-stack">
      <SearchInput value={search} onChange={setSearch} placeholder="Filter by src IP..." />
      <div className="card">
        {shown.length === 0 ? (
          <p className="hint panel-section">No alerts match "{search}".</p>
        ) : (
          <table className="data-table">
            <thead>
              <tr>
                <th>Event time</th>
                <th>Src IP</th>
                <th>Category</th>
                <th>Severity</th>
                <th>Alert source</th>
                <th>Anomaly score</th>
              </tr>
            </thead>
            <tbody>
              {shown.map((alert) => (
                <tr key={alert.event_id}>
                  <td className="mono">{alert.event_time ?? "-"}</td>
                  <td className="mono">{alert.src_ip ?? "-"}</td>
                  <td>{alert.attack_category ?? "-"}</td>
                  <td>{alert.severity ?? "-"}</td>
                  <td>
                    <span className={`badge badge-${alert.alert_source ?? "none"}`}>
                      {alert.alert_source ?? "-"}
                    </span>
                  </td>
                  <td className="mono">{alert.anomaly_score?.toFixed(3) ?? "-"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
}

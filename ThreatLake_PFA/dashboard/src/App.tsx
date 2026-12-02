// Page layout: header with 3 stat cards, then the Alerts / Attackers / Map tabs.
// Both API calls happen once here; every tab reads the same data.
import { type ReactNode, useEffect, useState } from "react";
import AlertsView from "./AlertsView";
import { type Alert, type AttackerProfile, fetchAlerts, fetchAttackerProfiles } from "./api";
import AttackersView from "./AttackersView";
import MapView from "./MapView";

const TABS = ["Alerts", "Attackers", "Map"] as const;
type Tab = (typeof TABS)[number];

function StatCard({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="stat-card">
      <span className="stat-label">{label}</span>
      <div className="stat-value">{children}</div>
    </div>
  );
}

export default function App() {
  const [tab, setTab] = useState<Tab>("Alerts");
  const [alerts, setAlerts] = useState<Alert[] | null>(null);
  const [profiles, setProfiles] = useState<AttackerProfile[] | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    fetchAlerts().then(setAlerts).catch((e: Error) => setError(e.message));
    fetchAttackerProfiles().then(setProfiles).catch((e: Error) => setError(e.message));
  }, []);

  const countBySource = (source: Alert["alert_source"]) =>
    alerts?.filter((a) => a.alert_source === source).length ?? "–";

  // Share of alerts on HoneyDB's known-bad list ("–" if the list was unavailable).
  const checked = alerts?.filter((a) => a.known_bad !== null) ?? [];
  const knownBadShare = checked.length
    ? `${Math.round((100 * checked.filter((a) => a.known_bad).length) / checked.length)}%`
    : "–";

  return (
    <div className="app">
      <header className="header">
        <div>
          <h1>ThreatLake</h1>
          <p className="subtitle">Real honeypot attacks from HoneyDB, scored by IsolationForest and a service-scan rule</p>
        </div>
        <div className="stats">
          <StatCard label="Alerts">{alerts?.length ?? "–"}</StatCard>
          <StatCard label="Attacker IPs">{profiles?.length ?? "–"}</StatCard>
          <StatCard label="Alerts by source">
            <span className="source-counts">
              <span className="badge badge-rule">rule {countBySource("rule")}</span>
              <span className="badge badge-ml">ml {countBySource("ml")}</span>
              <span className="badge badge-both">both {countBySource("both")}</span>
            </span>
          </StatCard>
          <StatCard label="Alerts known bad">{knownBadShare}</StatCard>
        </div>
      </header>

      <nav className="tabs">
        {TABS.map((name) => (
          <button key={name} className={tab === name ? "tab active" : "tab"} onClick={() => setTab(name)}>
            {name}
          </button>
        ))}
      </nav>

      <main>
        {error && <p className="message error">Could not reach the API: {error}</p>}
        {!error && tab === "Alerts" && <AlertsView alerts={alerts} profiles={profiles} />}
        {!error && tab === "Attackers" && <AttackersView profiles={profiles} />}
        {!error && tab === "Map" && <MapView profiles={profiles} />}
      </main>
    </div>
  );
}

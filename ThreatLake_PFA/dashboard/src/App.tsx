import { useEffect, useState } from "react";
import AlertsView from "./AlertsView";
import { type AlertItem, type AttackerProfile, fetchAlerts, fetchAttackerProfiles } from "./api";
import AttackersView from "./AttackersView";
import MapView from "./MapView";

type Tab = "alerts" | "attackers" | "map";

// The whole dashboard: three tabs over the API's two endpoints.
// Both endpoints are fetched once, here, and passed down - so switching
// tabs never re-fetches, and Attackers and Map always show the same data.
// The pipeline is batch, so there is nothing to poll: reload the page
// after a new pipeline run.
export default function App() {
  const [tab, setTab] = useState<Tab>("alerts");
  const [alerts, setAlerts] = useState<AlertItem[] | null>(null);
  const [alertsError, setAlertsError] = useState<string | null>(null);
  const [profiles, setProfiles] = useState<AttackerProfile[] | null>(null);
  const [profilesError, setProfilesError] = useState<string | null>(null);

  useEffect(() => {
    fetchAlerts()
      .then((response) => setAlerts(response.items))
      .catch((err: Error) => setAlertsError(err.message));
    fetchAttackerProfiles()
      .then((response) => setProfiles(response.items))
      .catch((err: Error) => setProfilesError(err.message));
  }, []);

  const tabButton = (id: Tab, label: string) => (
    <button className={tab === id ? "active" : ""} onClick={() => setTab(id)}>
      {label}
    </button>
  );

  return (
    <div className="app">
      <header className="page-header">
        <h1>ThreatLake PFA</h1>
        <p className="subtitle">Real HoneyDB attacks — detector alerts, attacker profiles, and where they come from</p>
      </header>

      <nav>
        {tabButton("alerts", "Alerts")}
        {tabButton("attackers", "Attackers")}
        {tabButton("map", "Map")}
      </nav>

      <main>
        {tab === "alerts" && <AlertsView alerts={alerts} error={alertsError} />}
        {tab === "attackers" && <AttackersView profiles={profiles} error={profilesError} />}
        {tab === "map" && <MapView profiles={profiles} error={profilesError} />}
      </main>
    </div>
  );
}

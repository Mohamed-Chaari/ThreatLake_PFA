// The two API calls the dashboard makes. Field names match the gold tables.

export interface Alert {
  src_ip: string;
  total_events: number;
  distinct_services: number;
  anomaly_score: number;
  alert_source: "rule" | "ml" | "both";
}

export interface AttackerProfile {
  src_ip: string;
  first_seen: string;
  last_seen: string;
  total_events: number;
  distinct_services: number;
  country: string | null;
  city: string | null;
  latitude: number | null;
  longitude: number | null;
}

async function getItems<T>(url: string): Promise<T[]> {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`${url} returned HTTP ${response.status}`);
  const body = await response.json();
  return body.items as T[];
}

export const fetchAlerts = () => getItems<Alert>("/alerts?limit=1000");
export const fetchAttackerProfiles = () => getItems<AttackerProfile>("/attacker_profiles?limit=1000");

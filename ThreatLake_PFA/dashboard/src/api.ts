// The two API calls the dashboard makes. Field names match the gold tables.

export interface Alert {
  src_ip: string;
  total_events: number;
  distinct_services: number;
  anomaly_score: number;
  alert_source: "rule" | "ml" | "both";
  known_bad: boolean | null; // null: HoneyDB's bad-hosts list was unavailable
}

export interface AttackerProfile {
  src_ip: string;
  first_seen: string;
  last_seen: string;
  total_events: number;
  distinct_services: number;
  country: string | null;
  city: string | null;
  asn_org: string | null; // the network owner, from MaxMind's ASN database
  known_bad: boolean | null;
  latitude: number | null;
  longitude: number | null;
}

async function getItems<T>(url: string): Promise<T[]> {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`${url} returned HTTP ${response.status}`);
  const body = await response.json();
  return body.items as T[];
}

// The data is small (a few thousand IPs at most), so the dashboard loads it all at once.
export const fetchAlerts = () => getItems<Alert>("/alerts?limit=10000");
export const fetchAttackerProfiles = () => getItems<AttackerProfile>("/attacker_profiles?limit=10000");

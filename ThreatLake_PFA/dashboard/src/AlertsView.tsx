// Alerts tab: one row per flagged IP, with the detector(s) that flagged it.
import type { Alert, AttackerProfile } from "./api";
import KnownBadBadge from "./KnownBadBadge";

interface AlertsViewProps {
  alerts: Alert[] | null;
  profiles: AttackerProfile[] | null; // used only to show each IP's country and organization
}

export default function AlertsView({ alerts, profiles }: AlertsViewProps) {
  if (alerts === null) return <p className="message">Loading alerts…</p>;
  if (alerts.length === 0) return <p className="message">No alerts yet — run the pipeline first.</p>;

  const profileByIp = new Map((profiles ?? []).map((p) => [p.src_ip, p]));

  return (
    <section className="card">
      <p className="card-note">Anomaly score: lower means more unusual. Rows are sorted most unusual first.</p>
      <table>
        <thead>
          <tr>
            <th>Source IP</th>
            <th>Country</th>
            <th>Organization</th>
            <th className="num">Events</th>
            <th className="num">Services</th>
            <th className="num">Anomaly score</th>
            <th>Flagged by</th>
            <th>Known bad</th>
          </tr>
        </thead>
        <tbody>
          {alerts.map((alert) => {
            const profile = profileByIp.get(alert.src_ip);
            return (
              <tr key={alert.src_ip}>
                <td className="mono">{alert.src_ip}</td>
                <td>{profile?.country ?? "–"}</td>
                <td className="org" title={profile?.asn_org ?? ""}>{profile?.asn_org ?? "–"}</td>
                <td className="mono num">{alert.total_events}</td>
                <td className="mono num">{alert.distinct_services}</td>
                <td className="mono num">{alert.anomaly_score.toFixed(3)}</td>
                <td>
                  <span className={`badge badge-${alert.alert_source}`}>{alert.alert_source}</span>
                </td>
                <td>
                  <KnownBadBadge knownBad={alert.known_bad} />
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </section>
  );
}

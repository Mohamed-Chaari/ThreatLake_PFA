// Alerts tab: one row per flagged IP, with the detector(s) that flagged it.
import type { Alert } from "./api";

export default function AlertsView({ alerts }: { alerts: Alert[] | null }) {
  if (alerts === null) return <p className="message">Loading alerts…</p>;
  if (alerts.length === 0) return <p className="message">No alerts yet — run the pipeline first.</p>;

  return (
    <section className="card">
      <p className="card-note">Anomaly score: lower means more unusual. Rows are sorted most unusual first.</p>
      <table>
        <thead>
          <tr>
            <th>Source IP</th>
            <th className="num">Events</th>
            <th className="num">Services</th>
            <th className="num">Anomaly score</th>
            <th>Flagged by</th>
          </tr>
        </thead>
        <tbody>
          {alerts.map((alert) => (
            <tr key={alert.src_ip}>
              <td className="mono">{alert.src_ip}</td>
              <td className="mono num">{alert.total_events}</td>
              <td className="mono num">{alert.distinct_services}</td>
              <td className="mono num">{alert.anomaly_score.toFixed(3)}</td>
              <td>
                <span className={`badge badge-${alert.alert_source}`}>{alert.alert_source}</span>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}

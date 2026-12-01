import "leaflet/dist/leaflet.css";
import { CircleMarker, MapContainer, Popup, TileLayer } from "react-leaflet";
import type { AttackerProfile } from "./api";

interface MapViewProps {
  profiles: AttackerProfile[] | null;
  error: string | null;
}

// Marker size grows with activity, but with sqrt (not linear) so one very
// noisy attacker doesn't cover every other dot on the map.
function markerRadius(totalEvents: number): number {
  return Math.min(6 + Math.sqrt(totalEvents) * 2, 24);
}

// Every attacker whose IP resolved to a location (MaxMind GeoLite2, done
// in the pipeline's gold step), drawn on an OpenStreetMap base layer.
export default function MapView({ profiles, error }: MapViewProps) {
  if (error) return <p className="error">Could not load attacker profiles: {error}</p>;
  if (profiles === null) return <p className="hint">Loading map...</p>;

  // Private/reserved IPs and free-database gaps have no location - skip them.
  const located = profiles.filter(
    (p): p is AttackerProfile & { latitude: number; longitude: number } =>
      p.latitude !== null && p.longitude !== null,
  );

  return (
    <div className="view-stack">
      <p className="hint">
        {located.length} of {profiles.length} attacker IPs resolved to a real location.
      </p>
      <MapContainer center={[20, 10]} zoom={2} className="map-container">
        <TileLayer
          attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors'
          url="https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"
        />
        {located.map((a) => (
          <CircleMarker
            key={a.src_ip}
            center={[a.latitude, a.longitude]}
            radius={markerRadius(a.total_events)}
            pathOptions={{ color: "var(--amber)", fillColor: "var(--amber)", fillOpacity: 0.5 }}
          >
            <Popup>
              <strong>{a.src_ip}</strong>
              <br />
              {a.total_events} event{a.total_events === 1 ? "" : "s"}
            </Popup>
          </CircleMarker>
        ))}
      </MapContainer>
    </div>
  );
}

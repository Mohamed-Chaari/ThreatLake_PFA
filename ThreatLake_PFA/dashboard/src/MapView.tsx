// Map tab: one marker per attacker IP that has a known location.
import "leaflet/dist/leaflet.css";
import { CircleMarker, MapContainer, Popup, TileLayer } from "react-leaflet";
import type { AttackerProfile } from "./api";

type Located = AttackerProfile & { latitude: number; longitude: number };

// Square root, so one very busy IP doesn't hide everything around it.
const markerRadius = (events: number) => Math.min(4 + Math.sqrt(events), 22);

export default function MapView({ profiles }: { profiles: AttackerProfile[] | null }) {
  if (profiles === null) return <p className="message">Loading map…</p>;

  const located = profiles.filter((p): p is Located => p.latitude !== null && p.longitude !== null);

  return (
    <section className="card">
      <p className="card-note">
        {located.length} of {profiles.length} attacker IPs located · marker size = number of events
      </p>
      <MapContainer center={[25, 10]} zoom={2} minZoom={2} className="map" worldCopyJump>
        <TileLayer
          attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>'
          url="https://tile.openstreetmap.org/{z}/{x}/{y}.png"
        />
        {located.map((p) => (
          <CircleMarker
            key={p.src_ip}
            center={[p.latitude, p.longitude]}
            radius={markerRadius(p.total_events)}
            pathOptions={{ color: "#f5a524", weight: 1, fillColor: "#f5a524", fillOpacity: 0.45 }}
          >
            <Popup>
              <div className="popup">
                <strong className="mono">{p.src_ip}</strong>
                <span>{[p.city, p.country].filter(Boolean).join(", ") || "Unknown place"}</span>
                <span className="mono">{p.total_events} events</span>
              </div>
            </Popup>
          </CircleMarker>
        ))}
      </MapContainer>
    </section>
  );
}

import { useEffect, useMemo, useState } from "react";
import StationMap from "./StationMap.jsx";

const REFRESH_MS = 30_000;
// Identifiants du flux GBFS system_regions ; les autres stations n'ont pas de région.
const REGIONS = { 71: "New York", 70: "Jersey City", 311: "Hoboken" };
const ZONES = ["Toutes", ...Object.values(REGIONS), "Autre"];
const count = (n) => n.toLocaleString("fr-FR");

export default function App() {
  const [data, setData] = useState(null);
  const [error, setError] = useState(false);
  const [zone, setZone] = useState("Toutes");

  useEffect(() => {
    const load = async () => {
      try {
        const response = await fetch("/api/stations");
        if (!response.ok) throw new Error(response.status);
        setData({ ...(await response.json()), receivedAt: Date.now() });
        setError(false);
      } catch {
        setError(true);
      }
    };
    load();
    const timer = setInterval(load, REFRESH_MS);
    return () => clearInterval(timer);
  }, []);

  const stations = useMemo(
    () => (data?.stations ?? []).filter((s) => zone === "Toutes" || (REGIONS[s.region_id] ?? "Autre") === zone),
    [data, zone],
  );
  const empty = stations.filter((s) => s.is_empty).length;
  const full = stations.filter((s) => s.is_full).length;
  const updated = data?.updated_at && new Date(data.updated_at);
  const age = updated ? Math.round((data.receivedAt - updated) / 60_000) : 0;

  return (
    <main>
      <header>
        <h1>Stations Citi Bike en direct</h1>
        <label>
          Zone{" "}
          <select value={zone} onChange={(e) => setZone(e.target.value)}>
            {ZONES.map((z) => <option key={z}>{z}</option>)}
          </select>
        </label>
      </header>

      {error && <p role="alert">Le serveur ne répond pas. Nouvel essai dans 30 secondes.</p>}
      {data && !updated && <p role="status">Aucune station reçue pour l'instant. Le flux démarre en une à deux minutes.</p>}
      {age > 5 && <p role="alert">Les données datent de {age} minutes : la collecte ou le streaming est arrêté.</p>}

      <dl>
        <div><dt>Stations en service</dt><dd>{data ? count(stations.length) : "…"}</dd></div>
        <div className="empty"><dt>Vides</dt><dd>{data ? count(empty) : "…"}</dd></div>
        <div className="full"><dt>Pleines</dt><dd>{data ? count(full) : "…"}</dd></div>
        <div><dt>Vélos disponibles</dt><dd>{data ? count(stations.reduce((n, s) => n + s.bikes, 0)) : "…"}</dd></div>
      </dl>

      <StationMap stations={stations} label={`Carte de ${stations.length} stations : ${empty} vides, ${full} pleines`} />

      <footer>
        <span className="legend">Vide <i aria-hidden="true" /> Pleine</span>
        {updated && (
          <span>
            État à {updated.toLocaleTimeString("fr-FR", { timeZone: "America/New_York" })}, heure de New York
          </span>
        )}
      </footer>
    </main>
  );
}

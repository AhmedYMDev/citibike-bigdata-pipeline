import { useMemo, useState } from "react";
import { ERROR, percent, time } from "./format.js";
import LineChart from "./LineChart.jsx";
import useApi from "./useApi.js";

const REFRESH_MS = 30_000;
const SERIES = [
  { key: "bikes", name: "Vélos", color: "#1a65d6" },
  { key: "docks", name: "Places libres", color: "#e66100" },
];
const duration = (min) => (min < 60 ? `${min} min` : `${Math.floor(min / 60)} h ${String(min % 60).padStart(2, "0")}`);
const signed = (n) => (n > 0 ? "+" : "") + n.toLocaleString("fr-FR", { maximumFractionDigits: 1 });

function History({ station }) {
  const { data, error } = useApi(`/api/stations/${encodeURIComponent(station.id)}/history`, REFRESH_MS);
  const points = useMemo(() => data?.map((r) => ({ ...r, x: Date.parse(r.ts) })), [data]);
  if (error && !data) return <p role="alert">{ERROR}</p>;
  if (!points) return <p role="status">Chargement…</p>;
  if (points.length < 2) return <p role="status">{station.name} : pas de relevé sur les dernières 24 heures.</p>;
  return (
    <LineChart title={`${station.name}, dernières 24 heures`} points={points} series={SERIES} table={false}
      formatX={time} formatY={(n) => n.toLocaleString("fr-FR")} maxGap={10 * 60_000} />
  );
}

export default function AlertsPage({ stations }) {
  const alerts = useApi("/api/alerts", REFRESH_MS);
  const predictions = useApi("/api/predictions", REFRESH_MS);
  const [station, setStation] = useState(null);
  const names = useMemo(() => new Map(stations?.map((s) => [s.station_id, s.name])), [stations]);

  const button = (id, name) => (
    <button type="button" aria-pressed={station?.id === id} onClick={() => setStation({ id, name })}>{name}</button>
  );
  const updated = alerts.data?.updated_at;
  const age = updated ? Math.round((alerts.receivedAt - new Date(updated)) / 60_000) : 0;

  return (
    <>
      <header><h1>Alertes et prédictions</h1></header>
      {(alerts.error || predictions.error) && <p role="alert">{ERROR}</p>}
      {age > 20 && <p role="alert">Les alertes datent de {duration(age)} : la collecte ou le streaming est arrêté.</p>}

      {station ? <History station={station} /> : <p role="status">Choisissez une station pour voir ses dernières 24 heures.</p>}

      <div className="columns">
        <section>
          <h2>Dans 30 minutes</h2>
          {predictions.data?.length === 0 && <p role="status">Aucune prédiction : le modèle n'est pas encore branché au flux.</p>}
          {predictions.data?.length > 0 && (
            <div className="scroll"><table>
              <thead><tr><th scope="col">Station</th><th scope="col">Prévue</th><th scope="col">À</th><th scope="col">Probabilité</th></tr></thead>
              <tbody>
                {predictions.data.map((p) => (
                  <tr key={p.station_id}>
                    <th scope="row">{button(p.station_id, names.get(p.station_id) ?? p.station_id)}</th>
                    <td className={p.prediction}>{p.prediction}</td><td>{time(p.target_ts)}</td><td>{percent(p.probability)}</td>
                  </tr>
                ))}
              </tbody>
            </table></div>
          )}
        </section>

        <section>
          <h2>Bloquées depuis au moins 15 minutes</h2>
          {alerts.data?.alerts.length === 0 && <p role="status">Aucune alerte aujourd'hui ni hier.</p>}
          {alerts.data?.alerts.length > 0 && (
            <div className="scroll"><table>
              <thead><tr><th scope="col">Station</th><th scope="col">État</th><th scope="col">Depuis</th><th scope="col">Flux habituel (vélos/h)</th></tr></thead>
              <tbody>
                {alerts.data.alerts.map((a) => (
                  <tr key={a.station_id}>
                    <th scope="row">{button(a.station_id, a.name ?? a.station_id)}</th>
                    <td className={a.alert_type}>{a.alert_type}</td><td>{duration(a.minutes)}</td>
                    <td>{a.usual_net_flow === null ? "inconnu" : signed(a.usual_net_flow)}</td>
                  </tr>
                ))}
              </tbody>
            </table></div>
          )}
        </section>
      </div>
      {updated && <footer>Alertes calculées à {time(updated)}, heure de New York. Flux habituel : arrivées moins départs, en moyenne à cette heure.</footer>}
    </>
  );
}

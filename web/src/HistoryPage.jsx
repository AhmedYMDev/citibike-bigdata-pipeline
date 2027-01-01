import { useMemo, useState } from "react";
import { count, ERROR, monthName, percent } from "./format.js";
import LineChart from "./LineChart.jsx";
import useApi from "./useApi.js";

const BLUE = "#1a65d6", ORANGE = "#e66100";
const USERS = [{ key: "member", name: "Abonnés", color: BLUE }, { key: "casual", name: "Occasionnels", color: ORANGE }];
const SHARES = [{ key: "member", name: "Abonnés", color: BLUE }, { key: "electric", name: "Vélos électriques", color: ORANGE }];
// Mêmes tranches que jobs/batch/weather_analytics.py.
const BANDS = [["Moins de 5 °C", -Infinity, 5], ["5 à 15 °C", 5, 15], ["15 à 25 °C", 15, 25], ["25 °C et plus", 25, Infinity]];
const average = (rows) => rows.reduce((n, r) => n + r.trips, 0) / rows.length;

function byMonth(days) {
  const months = new Map();
  for (const d of days) {
    const ym = d.day.slice(0, 7);
    const m = months.get(ym) ?? { ym, trips: 0, member: 0, electric: 0 };
    m.trips += d.trips;
    m.member += d.trips * d.member_share; // parts pondérées par le nombre de trajets
    m.electric += d.trips * d.electric_share;
    months.set(ym, m);
  }
  return [...months.values()].map((m, x) => ({ ...m, x, member: m.member / m.trips, electric: m.electric / m.trips }));
}

function Weather({ days }) {
  const known = days.filter((d) => d.temperature_c !== null && d.precipitation_mm !== null);
  if (!known.length) return <p role="status">La météo n'est pas encore chargée.</p>;
  const rows = BANDS.map(([name, min, max]) => {
    const band = known.filter((d) => d.temperature_c >= min && d.temperature_c < max);
    return { name, dry: band.filter((d) => d.precipitation_mm < 1), wet: band.filter((d) => d.precipitation_mm >= 1) };
  });
  const max = Math.max(...rows.flatMap((r) => [r.dry, r.wet]).filter((g) => g.length).map(average));
  const cell = (group, color) => (
    <td>
      {group.length > 0 ? <>
        <span className="bar" style={{ width: `${(average(group) / max) * 60}%`, background: color }} aria-hidden="true" />
        {count(average(group))} <small>({group.length} j)</small>
      </> : "aucun jour"}
    </td>
  );
  return (
    <table className="weather">
      <thead><tr><th scope="col">Température moyenne</th><th scope="col">Jour sec</th><th scope="col">Jour de pluie (1 mm ou plus)</th></tr></thead>
      <tbody>{rows.map((r) => <tr key={r.name}><th scope="row">{r.name}</th>{cell(r.dry, ORANGE)}{cell(r.wet, BLUE)}</tr>)}</tbody>
    </table>
  );
}

function Month({ ym }) {
  const { data, error } = useApi(`/api/months/${ym}`);
  if (error) return <p role="alert">Ce mois n'a pas pu être lu. Rechargez la page.</p>;
  if (!data) return <p role="status">Chargement…</p>;
  return (
    <div className="columns">
      <section>
        {data.hours.length > 1
          ? <LineChart title="Trajets par heure de départ" points={data.hours.map((h) => ({ ...h, x: h.hour }))} series={USERS}
              formatX={(h) => `${h} h`} formatY={count} />
          : <p role="status">Les heures de pointe de ce mois ne sont pas encore chargées.</p>}
      </section>
      <section>
        <h3>Trajets les plus fréquentés</h3>
        {data.routes.length > 0 ? (
          <table>
            <thead><tr><th scope="col">Départ</th><th scope="col">Arrivée</th><th scope="col">Trajets</th></tr></thead>
            <tbody>{data.routes.map((r) => <tr key={r.rank}><th scope="row">{r.start_station_name}</th><td>{r.end_station_name}</td><td>{count(r.trips)}</td></tr>)}</tbody>
          </table>
        ) : <p role="status">Les trajets de ce mois ne sont pas encore chargés.</p>}
      </section>
    </div>
  );
}

export default function HistoryPage() {
  const { data: days, error } = useApi("/api/days");
  const months = useMemo(() => byMonth(days ?? []), [days]);
  const [chosen, setChosen] = useState(null);
  const ym = chosen ?? months.at(-1)?.ym;
  const label = (x) => monthName(months[x].ym);

  return (
    <>
      <header><h1>Analyses historiques</h1></header>
      {error && <p role="alert">Le serveur ne répond pas. Rechargez la page.</p>}
      {!days && !error && <p role="status">Chargement…</p>}
      {days?.length === 0 && <p role="status">Les résultats du batch ne sont pas encore chargés dans Cassandra.</p>}
      {months.length > 1 && (
        <div className="columns">
          <LineChart title="Trajets par mois" points={months} series={[{ key: "trips", name: "Trajets", color: BLUE }]} formatX={label} formatY={count} />
          <LineChart title="Part des trajets" points={months} series={SHARES} formatX={label} formatY={percent} />
        </div>
      )}
      {ym && <>
        <header>
          <h2>Un mois en détail</h2>
          <label>Mois{" "}
            <select value={ym} onChange={(e) => setChosen(e.target.value)}>
              {months.map((m) => <option key={m.ym} value={m.ym}>{monthName(m.ym)}</option>)}
            </select>
          </label>
        </header>
        <Month ym={ym} />
        <section><h2>Trajets par jour selon la météo</h2><Weather days={days} /></section>
      </>}
    </>
  );
}

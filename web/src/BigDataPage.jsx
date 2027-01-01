import { count } from "./format.js";
import LineChart from "./LineChart.jsx";
import useApi from "./useApi.js";

const COLORS = ["#1a65d6", "#e66100"];
const decimal = (n) => n.toLocaleString("fr-FR", { maximumFractionDigits: 3 });

export default function BigDataPage() {
  const { data, error } = useApi("/api/bigdata");
  const benchmark = data?.benchmark ?? [];
  const engines = [...new Set(benchmark.map((r) => r.engine))].sort();
  const seconds = (engine, months) => benchmark.find((r) => r.engine === engine && r.months === months)?.seconds;
  // La courbe compare les tailles réussies par tous les moteurs ; le tableau garde toutes les mesures.
  const common = [...new Set(benchmark.map((r) => r.months))]
    .filter((m) => engines.every((e) => seconds(e, m) != null))
    .map((m) => ({ x: m, ...Object.fromEntries(engines.map((e) => [e, seconds(e, m)])) }));

  return (
    <>
      <header><h1>Big Data</h1></header>
      {error && <p role="alert">Le serveur ne répond pas. Rechargez la page.</p>}
      {!data && !error && <p role="status">Chargement…</p>}
      {data && <>
        <section>
          <h2>Pandas et Spark sur la même agrégation</h2>
          {benchmark.length === 0 && <p role="status">Le benchmark n'est pas encore chargé dans Cassandra.</p>}
          {common.length > 1 && (
            <LineChart title="Temps de calcul selon le nombre de mois" points={common} table={false}
              series={engines.map((e, i) => ({ key: e, name: e, color: COLORS[i] }))}
              formatX={(m) => `${m} mois`} formatY={(s) => `${decimal(s)} s`} />
          )}
          {benchmark.length > 0 && (
            <table>
              <thead><tr><th scope="col">Moteur</th><th scope="col">Mois</th><th scope="col">Lignes</th><th scope="col">Temps</th><th scope="col">Mémoire maximale</th></tr></thead>
              <tbody>{benchmark.map((r) => (
                <tr key={`${r.engine}-${r.rows}`}>
                  <th scope="row">{r.engine}</th><td>{r.months}</td><td>{count(r.rows)}</td>
                  <td>{r.seconds === null ? "échec" : `${decimal(r.seconds)} s`}</td>
                  <td>{r.peak_memory_mb === null ? "non mesurée" : `${count(r.peak_memory_mb)} Mo`}</td>
                </tr>
              ))}</tbody>
            </table>
          )}
        </section>
        <section>
          <h2>Qualité des modèles</h2>
          {data.metrics.length === 0 ? <p role="status">Aucun modèle évalué pour l'instant.</p> : (
            <table>
              <thead><tr><th scope="col">Modèle</th><th scope="col">Algorithme</th><th scope="col">Métrique</th><th scope="col">Valeur</th></tr></thead>
              <tbody>{data.metrics.map((m) => (
                <tr key={`${m.model}-${m.algorithm}-${m.metric}`}><th scope="row">{m.model}</th><td>{m.algorithm}</td><td>{m.metric}</td><td>{decimal(m.value)}</td></tr>
              ))}</tbody>
            </table>
          )}
        </section>
      </>}
    </>
  );
}

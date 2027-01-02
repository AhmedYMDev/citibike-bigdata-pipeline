import { useEffect, useState } from "react";
import AlertsPage from "./AlertsPage.jsx";
import BigDataPage from "./BigDataPage.jsx";
import HistoryPage from "./HistoryPage.jsx";
import LivePage from "./LivePage.jsx";
import useApi from "./useApi.js";

const PAGES = { carte: "Carte en direct", alertes: "Alertes et prédictions", analyses: "Analyses historiques", bigdata: "Big Data" };
const current = () => (location.hash.slice(1) in PAGES ? location.hash.slice(1) : "carte");

export default function App() {
  const [page, setPage] = useState(current);
  const live = useApi("/api/stations", 30_000);

  useEffect(() => {
    const change = () => setPage(current());
    window.addEventListener("hashchange", change);
    return () => window.removeEventListener("hashchange", change);
  }, []);

  return (
    <main className={page}>
      <nav aria-label="Pages">
        {Object.entries(PAGES).map(([id, name]) => <a key={id} href={`#${id}`} aria-current={page === id ? "page" : undefined}>{name}</a>)}
      </nav>
      {page === "carte" && <LivePage {...live} />}
      {page === "alertes" && <AlertsPage stations={live.data?.stations} />}
      {page === "analyses" && <HistoryPage />}
      {page === "bigdata" && <BigDataPage />}
    </main>
  );
}

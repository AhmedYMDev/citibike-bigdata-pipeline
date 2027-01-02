import { useEffect, useState } from "react";

/** Lit une adresse de l'API ; la relit toutes les `refresh` ms si précisé. */
export default function useApi(url, refresh) {
  const [state, setState] = useState({});

  useEffect(() => {
    let active = true; // ignore une réponse arrivée après un changement d'adresse
    const load = async () => {
      try {
        const response = await fetch(url);
        if (!response.ok) throw new Error(response.status);
        const data = await response.json();
        if (active) setState({ url, data, receivedAt: Date.now() });
      } catch {
        if (active) setState((old) => ({ ...(old.url === url ? old : { url }), error: true }));
      }
    };
    load();
    const timer = refresh && setInterval(load, refresh);
    return () => { active = false; clearInterval(timer); };
  }, [url, refresh]);

  return state.url === url ? state : {};
}

import { Map, NavigationControl, Popup, setWorkerUrl } from "maplibre-gl";
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url";
import "maplibre-gl/dist/maplibre-gl.css";
import { useEffect, useRef, useState } from "react";

setWorkerUrl(workerUrl);

const toGeoJSON = (stations) => ({
  type: "FeatureCollection",
  features: stations.map((s) => ({
    type: "Feature",
    geometry: { type: "Point", coordinates: [s.lon, s.lat] },
    properties: s,
  })),
});

const describe = (s) => {
  const state = s.is_empty ? "vide" : s.is_full ? "pleine" : `remplie à ${Math.round(s.fill_ratio * 100)} %`;
  return `${s.name}\n${s.bikes} vélos, dont ${s.ebikes} électriques\n${s.docks} places libres\nStation ${state}`;
};

export default function StationMap({ stations, label }) {
  const container = useRef(null);
  const map = useRef(null);
  const [ready, setReady] = useState(false);

  useEffect(() => {
    const m = new Map({
      container: container.current,
      style: "https://tiles.openfreemap.org/styles/positron",
      center: [-73.96, 40.745],
      zoom: 11,
    });
    map.current = m;
    m.addControl(new NavigationControl());
    const popup = new Popup({ closeButton: false, className: "station-popup" });
    // setText et non setHTML : les noms viennent d'un flux externe.
    const show = (e) => {
      const f = e.features[0];
      popup.setLngLat(f.geometry.coordinates).setText(describe(f.properties)).addTo(m);
    };
    // style.load et non load : les stations s'affichent sans attendre le fond de carte.
    m.on("style.load", () => {
      m.addSource("stations", { type: "geojson", data: toGeoJSON([]) });
      m.addLayer({
        id: "stations",
        type: "circle",
        source: "stations",
        paint: {
          // Orange (vide), gris (équilibrée), bleu (pleine) : lisible par les daltoniens.
          "circle-color": ["interpolate", ["linear"], ["get", "fill_ratio"], 0, "#e66100", 0.5, "#a3a3a3", 1, "#1a65d6"],
          "circle-radius": ["interpolate", ["linear"], ["zoom"], 10, 2.5, 13, 6, 16, 13],
          "circle-stroke-color": "#ffffff",
          "circle-stroke-width": ["interpolate", ["linear"], ["zoom"], 10, 0.3, 13, 1],
        },
      });
      m.on("mousemove", "stations", show);
      m.on("click", "stations", show);
      m.on("mouseleave", "stations", () => popup.remove());
      setReady(true);
    });
    return () => m.remove();
  }, []);

  useEffect(() => {
    if (ready) map.current.getSource("stations").setData(toGeoJSON(stations));
  }, [ready, stations]);

  return <div ref={container} className="map" role="region" aria-label={label} />;
}

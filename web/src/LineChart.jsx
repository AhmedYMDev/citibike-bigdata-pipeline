import { useEffect, useRef, useState } from "react";

const HEIGHT = 240;
const LEFT = 64, RIGHT = 12, TOP = 10, BOTTOM = 28;

/** Plus petit nombre rond (1, 2, 5 × 10ⁿ) qui découpe l'axe en 4 pas au plus. */
const roundStep = (max) => {
  const unit = 10 ** Math.floor(Math.log10(max / 4));
  return [1, 2, 5, 10].map((k) => k * unit).find((step) => max / step <= 4);
};

/**
 * Courbes sur un seul axe. points : [{ x, ...valeurs }] triés ; series : [{ key, name, color }].
 * maxGap : au-delà de cet écart en x, la ligne est coupée (données manquantes).
 */
export default function LineChart({ title, points, series, formatX, formatY, maxGap = Infinity, table = true }) {
  const box = useRef(null);
  const [width, setWidth] = useState(640);
  const [hover, setHover] = useState(null);

  useEffect(() => {
    const observer = new ResizeObserver(([entry]) => setWidth(entry.contentRect.width));
    observer.observe(box.current);
    return () => observer.disconnect();
  }, []);

  const first = points[0].x, last = points.at(-1).x;
  const step = roundStep(Math.max(...points.flatMap((p) => series.map((s) => p[s.key]))) || 1);
  const top = step * Math.ceil(Math.max(...points.flatMap((p) => series.map((s) => p[s.key]))) / step || 1);
  const sx = (x) => LEFT + ((x - first) / (last - first || 1)) * (width - LEFT - RIGHT);
  const sy = (y) => TOP + (1 - y / top) * (HEIGHT - TOP - BOTTOM);
  const path = (key) =>
    points.map((p, i) => `${i && p.x - points[i - 1].x <= maxGap ? "L" : "M"}${sx(p.x).toFixed(1)},${sy(p[key]).toFixed(1)}`).join("");

  const labels = Math.max(2, Math.min(points.length, Math.floor(width / 110)));
  const ticks = [...new Set(Array.from({ length: labels }, (_, i) => Math.round((i * (points.length - 1)) / (labels - 1))))];
  const shown = points[Math.min(hover ?? points.length - 1, points.length - 1)];

  const move = (e) => {
    const x = first + ((e.clientX - box.current.getBoundingClientRect().left - LEFT) / (width - LEFT - RIGHT)) * (last - first);
    setHover(points.reduce((best, p, i) => (Math.abs(p.x - x) < Math.abs(points[best].x - x) ? i : best), 0));
  };

  return (
    <figure>
      <figcaption>
        <strong>{title}</strong>
        <span className="readout">
          {formatX(shown.x)}
          {series.map((s) => (
            <span key={s.key}><i style={{ background: s.color }} aria-hidden="true" /> {s.name} : {formatY(shown[s.key])}</span>
          ))}
        </span>
      </figcaption>
      <div ref={box}>
        <svg width={width} height={HEIGHT} role="img" aria-label={title} onPointerMove={move} onPointerLeave={() => setHover(null)}>
          {Array.from({ length: Math.round(top / step) + 1 }, (_, i) => i * step).map((y) => (
            <g key={y}>
              <line x1={LEFT} x2={width - RIGHT} y1={sy(y)} y2={sy(y)} className="grid" />
              <text x={LEFT - 8} y={sy(y) + 4} textAnchor="end">{formatY(y)}</text>
            </g>
          ))}
          {ticks.map((i, n) => (
            <text key={i} x={sx(points[i].x)} y={HEIGHT - 6} textAnchor={n === 0 ? "start" : n === ticks.length - 1 ? "end" : "middle"}>
              {formatX(points[i].x)}
            </text>
          ))}
          {series.map((s) => <path key={s.key} d={path(s.key)} stroke={s.color} className="line" />)}
          {hover !== null && <line x1={sx(shown.x)} x2={sx(shown.x)} y1={TOP} y2={HEIGHT - BOTTOM} className="cursor" />}
          {hover !== null && series.map((s) => <circle key={s.key} cx={sx(shown.x)} cy={sy(shown[s.key])} r="4" fill={s.color} />)}
        </svg>
      </div>
      {table && (
        <details>
          <summary>Voir les chiffres</summary>
          <table>
            <thead><tr><th scope="col"></th>{series.map((s) => <th scope="col" key={s.key}>{s.name}</th>)}</tr></thead>
            <tbody>
              {points.map((p) => (
                <tr key={p.x}><th scope="row">{formatX(p.x)}</th>{series.map((s) => <td key={s.key}>{formatY(p[s.key])}</td>)}</tr>
              ))}
            </tbody>
          </table>
        </details>
      )}
    </figure>
  );
}

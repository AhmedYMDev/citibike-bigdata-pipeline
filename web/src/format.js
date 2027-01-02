export const count = (n) => Math.round(n).toLocaleString("fr-FR");
export const percent = (x) => `${Math.round(x * 100)} %`;
export const time = (date) =>
  new Date(date).toLocaleTimeString("fr-FR", { timeZone: "America/New_York", hour: "2-digit", minute: "2-digit" });
export const monthName = (ym) =>
  new Date(`${ym}-15T12:00:00Z`).toLocaleDateString("fr-FR", { month: "short", year: "numeric" });
export const ERROR = "Le serveur ne répond pas. Nouvel essai dans 30 secondes.";

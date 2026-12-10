/**
 * A cron expression in words, for the few shapes this page can say with no
 * doubt. Anything else is `null`: a wrong sentence about when a pipeline runs
 * is worse than none, and the raw expression is on the page beside it.
 */

const DAYS = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
const SHORT_DAYS = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

function number(field: string, min: number, max: number): number | null {
  if (!/^\d+$/.test(field)) return null;
  const n = Number(field);
  return n >= min && n <= max ? n : null;
}

/** `*\/n` where `n` divides `size`, so every gap is the same. */
function step(field: string, size: number): number | null {
  const match = /^\*\/(\d+)$/.exec(field);
  if (match === null) return null;
  const n = Number(match[1]);
  return n > 1 && n < size && size % n === 0 ? n : null;
}

function day(field: string): string | null {
  const short = SHORT_DAYS.indexOf(field.toUpperCase());
  if (short >= 0) return DAYS[short];
  const n = number(field, 0, 7);
  return n === null ? null : DAYS[n % 7];
}

function weekdays(field: string): string | null {
  if (field === "1-5" || field.toUpperCase() === "MON-FRI") return "Monday to Friday";
  const single = day(field);
  return single === null ? null : `every ${single}`;
}

const clock = (hour: number, minute: number) =>
  `${String(hour).padStart(2, "0")}:${String(minute).padStart(2, "0")}`;

export function cronWords(expression: string): string | null {
  const fields = expression.trim().split(/\s+/);
  // Five fields only. A seconds field changes what every later field means.
  if (fields.length !== 5) return null;
  const [minute, hour, dayOfMonth, month, dayOfWeek] = fields;
  if (month !== "*") return null;
  const anyDay = dayOfMonth === "*" && dayOfWeek === "*";

  if (minute === "*") return hour === "*" && anyDay ? "every minute" : null;
  const everyMinutes = step(minute, 60);
  if (everyMinutes !== null) return hour === "*" && anyDay ? `every ${everyMinutes} minutes` : null;

  const m = number(minute, 0, 59);
  if (m === null) return null;
  const atMinute = `at minute ${m}`;
  if (hour === "*") return anyDay ? `every hour ${atMinute}` : null;
  const everyHours = step(hour, 24);
  if (everyHours !== null) return anyDay ? `every ${everyHours} hours ${atMinute}` : null;

  const h = number(hour, 0, 23);
  if (h === null) return null;
  const at = `at ${clock(h, m)}`;
  if (anyDay) return `every day ${at}`;
  if (dayOfMonth === "*") {
    const days = weekdays(dayOfWeek);
    return days === null ? null : `${days} ${at}`;
  }
  if (dayOfWeek !== "*") return null;
  const d = number(dayOfMonth, 1, 31);
  return d === null ? null : `on day ${d} of each month ${at}`;
}

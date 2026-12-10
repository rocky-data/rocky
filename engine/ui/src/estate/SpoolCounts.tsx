import type { ScheduleSpoolOutput } from "@rocky-types/schedule_spool";
import { StatusCard } from "../components";

/**
 * The webhook demands waiting in the spool, from `GET /api/v1/schedule/spool`
 * (#1900). `GET /api/v1/schedule` reports claims, which exist only once a
 * tick picks a demand up, so a demand still in the spool appears nowhere in
 * the claims snapshot. Without this, a scheduler whose ticks stopped looks
 * healthy while demands pile up.
 *
 * Only a spool that was read renders here. A refused or unreachable read is
 * shown as that error by the caller, never as 0 waiting.
 */
export function SpoolCounts({ spool }: { spool: ScheduleSpoolOutput }) {
  const { counts } = spool;
  return (
    <div className="grid gap-2 sm:grid-cols-3" role="group" aria-label="Queued webhook triggers">
      <StatusCard
        label="queued triggers"
        value={counts.pending}
        tone={counts.pending > 0 ? "pending" : "muted"}
        sub="accepted by the webhook, not yet picked up by the scheduler"
      />
      <StatusCard
        label="unreadable triggers"
        value={counts.skipped}
        tone={counts.skipped > 0 ? "risk" : "muted"}
        sub="in the spool, but could not be read"
      />
      <StatusCard
        label="quarantined"
        value={counts.corrupt}
        tone={counts.corrupt > 0 ? "risk" : "muted"}
        sub="set aside by the scheduler as corrupt"
      />
    </div>
  );
}

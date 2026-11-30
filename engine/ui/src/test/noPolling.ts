import { act } from "@testing-library/react";
import { vi } from "vitest";

/**
 * Render under fake timers, let the first read land, then let ten minutes
 * pass. A screen that polls, by an interval or a timeout chain, reads again
 * in that time. Returns once the timers are real again.
 */
export async function afterTenMinutes(renderScreen: () => void): Promise<void> {
  vi.useFakeTimers();
  try {
    renderScreen();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10 * 60_000);
    });
  } finally {
    vi.useRealTimers();
  }
}

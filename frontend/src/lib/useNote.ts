import { useCallback, useEffect, useRef, useState } from "react";

/** Short-lived status text ("Saved") shown next to what was just changed. */
export function useNote(duration = 2200): [string, (text: string) => void] {
  const [note, setNote] = useState("");
  const timer = useRef<number | undefined>(undefined);
  const say = useCallback(
    (text: string) => {
      setNote(text);
      window.clearTimeout(timer.current);
      timer.current = window.setTimeout(() => setNote(""), duration);
    },
    [duration],
  );
  useEffect(() => () => window.clearTimeout(timer.current), []);
  return [note, say];
}

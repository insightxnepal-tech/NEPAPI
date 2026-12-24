import { create } from "zustand";
import { createJSONStorage, persist } from "zustand/middleware";

export type TerminalSection = "overview" | "markets" | "watchlist" | "chart" | "settings";

interface TerminalState {
  section: TerminalSection;
  selectedSymbol: string;
  watchlist: string[];
  timeframeDays: number;
  compactMode: boolean;
  setSection: (section: TerminalSection) => void;
  setSelectedSymbol: (symbol: string) => void;
  setTimeframeDays: (days: number) => void;
  toggleCompactMode: () => void;
  toggleWatchlist: (symbol: string) => void;
}

export const useTerminalStore = create<TerminalState>()(
  persist(
    (set) => ({
      section: "overview",
      selectedSymbol: "NABIL",
      watchlist: ["NABIL"],
      timeframeDays: 90,
      compactMode: false,
      setSection: (section) => set({ section }),
      setSelectedSymbol: (selectedSymbol) => set({ selectedSymbol }),
      setTimeframeDays: (timeframeDays) => set({ timeframeDays }),
      toggleCompactMode: () =>
        set((state) => ({ compactMode: !state.compactMode })),
      toggleWatchlist: (symbol) =>
        set((state) => ({
          watchlist: state.watchlist.includes(symbol)
            ? state.watchlist.filter((item) => item !== symbol)
            : [...state.watchlist, symbol].slice(-30),
        })),
    }),
    {
      name: "sanish-terminal-pro",
      storage: createJSONStorage(() => localStorage),
      skipHydration: true,
      partialize: (state) => ({
        section: state.section,
        selectedSymbol: state.selectedSymbol,
        watchlist: state.watchlist,
        timeframeDays: state.timeframeDays,
        compactMode: state.compactMode,
      }),
    },
  ),
);

"use client";

import {
  Activity,
  ArrowUpRight,
  BarChart3,
  CircleAlert,
  Command,
  Compass,
  LayoutDashboard,
  ListPlus,
  LoaderCircle,
  Search,
  Settings2,
  Star,
  X,
} from "lucide-react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useCallback, useEffect, useState } from "react";
import MarketChart from "@/components/market-chart";
import {
  formatNumber,
  formatTimestamp,
  getApi,
  type HistoryResponse,
  type MarketSnapshot,
  type Quote,
  type QuoteResponse,
  type SearchResponse,
} from "@/lib/api";
import { useTerminalStore, type TerminalSection } from "@/lib/store";

const navigation: { id: TerminalSection; label: string; icon: typeof LayoutDashboard }[] = [
  { id: "overview", label: "Overview", icon: LayoutDashboard },
  { id: "markets", label: "Markets", icon: Compass },
  { id: "watchlist", label: "Watchlist", icon: Star },
  { id: "chart", label: "Charts", icon: BarChart3 },
  { id: "settings", label: "Settings", icon: Settings2 },
];

const timeframes = [
  { label: "1W", days: 7 },
  { label: "1M", days: 30 },
  { label: "3M", days: 90 },
  { label: "1Y", days: 365 },
];

export default function Terminal() {
  const queryClient = useQueryClient();
  const section = useTerminalStore((state) => state.section);
  const selectedSymbol = useTerminalStore((state) => state.selectedSymbol);
  const watchlist = useTerminalStore((state) => state.watchlist);
  const timeframeDays = useTerminalStore((state) => state.timeframeDays);
  const compactMode = useTerminalStore((state) => state.compactMode);
  const setSection = useTerminalStore((state) => state.setSection);
  const setSelectedSymbol = useTerminalStore((state) => state.setSelectedSymbol);
  const setTimeframeDays = useTerminalStore((state) => state.setTimeframeDays);
  const toggleWatchlist = useTerminalStore((state) => state.toggleWatchlist);
  const toggleCompactMode = useTerminalStore((state) => state.toggleCompactMode);
  const [queryText, setQueryText] = useState("");
  const [debouncedQuery, setDebouncedQuery] = useState("");
  const [searchOpen, setSearchOpen] = useState(false);
  const [clock, setClock] = useState("");

  const marketQuery = useQuery({
    queryKey: ["terminal-market"],
    queryFn: () => getApi<MarketSnapshot>("market"),
    refetchInterval: 30_000,
    staleTime: 15_000,
    retry: 1,
  });
  const quotesQuery = useQuery({
    queryKey: ["terminal-quotes", watchlist],
    queryFn: () =>
      getApi<QuoteResponse>(`quotes?symbols=${encodeURIComponent(watchlist.join(","))}`),
    enabled: watchlist.length > 0,
    refetchInterval: 30_000,
    staleTime: 15_000,
    retry: 1,
  });
  const historyQuery = useQuery({
    queryKey: ["terminal-history", selectedSymbol],
    queryFn: () => getApi<HistoryResponse>(`history/${encodeURIComponent(selectedSymbol)}`),
    staleTime: 60_000,
    retry: 1,
  });
  const searchQuery = useQuery({
    queryKey: ["terminal-symbol-search", debouncedQuery],
    queryFn: () => getApi<SearchResponse>(`symbols?q=${encodeURIComponent(debouncedQuery.trim())}`),
    enabled: searchOpen && debouncedQuery.trim().length > 0,
    staleTime: 300_000,
  });
  const quotes = quotesQuery.data?.quotes ?? [];
  const selectedQuote = quotes.find((quote) => quote.symbol === selectedSymbol);
  const isTracked = watchlist.includes(selectedSymbol);
  const providerUnavailable = marketQuery.isError && quotesQuery.isError && historyQuery.isError;

  useEffect(() => {
    void useTerminalStore.persist.rehydrate();
    const updateClock = () => setClock(new Date().toLocaleTimeString([], { hour12: false }));
    updateClock();
    const timer = window.setInterval(updateClock, 1000);
    return () => window.clearInterval(timer);
  }, []);

  useEffect(() => {
    const timer = window.setTimeout(() => setDebouncedQuery(queryText), 250);
    return () => window.clearTimeout(timer);
  }, [queryText]);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        setSearchOpen(true);
        document.getElementById("global-search")?.focus();
      }
      if (event.key === "Escape") setSearchOpen(false);
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const selectSymbol = useCallback(
    (symbol: string) => {
      setSelectedSymbol(symbol.toUpperCase());
      setSection("chart");
      setSearchOpen(false);
      setQueryText("");
    },
    [setSelectedSymbol, setSection],
  );

  const exportChart = useCallback(() => {
    const canvas = document.querySelector<HTMLCanvasElement>(".chart-area canvas");
    if (!canvas) return;
    const link = document.createElement("a");
    link.download = `${selectedSymbol.toLowerCase()}-chart.png`;
    link.href = canvas.toDataURL("image/png");
    link.click();
  }, [selectedSymbol]);

  const refreshData = () => {
    void queryClient.invalidateQueries({ queryKey: ["terminal-market"] });
    void queryClient.invalidateQueries({ queryKey: ["terminal-quotes"] });
    void queryClient.invalidateQueries({ queryKey: ["terminal-history", selectedSymbol] });
  };

  const handleSearchSubmit = () => {
    const symbol = queryText.trim().toUpperCase();
    if (!symbol) return;
    const match = searchQuery.data?.results.find((result) => result.symbol === symbol);
    if (match) selectSymbol(match.symbol);
    else if (/^[A-Z0-9.-]{1,20}$/.test(symbol)) selectSymbol(symbol);
  };

  return (
    <main className={`terminal ${compactMode ? "compact" : ""}`}>
      <header className="topbar">
        <div className="brand">
          <div className="brand-mark"><Activity size={19} strokeWidth={2.4} /></div>
          <div className="brand-copy"><strong>SANISH</strong><span>TERMINAL PRO</span></div>
        </div>
        <div className="global-search-wrap">
          <div className={`global-search ${searchOpen ? "focused" : ""}`}>
            <Search size={16} />
            <input
              id="global-search"
              aria-label="Search symbols"
              placeholder="Search symbol or company"
              value={queryText}
              onFocus={() => setSearchOpen(true)}
              onChange={(event) => {
                setQueryText(event.target.value);
                setSearchOpen(true);
              }}
              onKeyDown={(event) => {
                if (event.key === "Enter") handleSearchSubmit();
              }}
            />
            {queryText ? (
              <button className="search-clear" aria-label="Clear search" onClick={() => setQueryText("")}><X size={14} /></button>
            ) : (
              <span className="shortcut"><Command size={11} /> K</span>
            )}
          </div>
          {searchOpen && queryText.trim() && (
            <div className="search-results">
              {searchQuery.isFetching && <div className="search-hint"><LoaderCircle size={13} className="spin" /> Searching provider symbols…</div>}
              {searchQuery.data?.results.map((company) => (
                <button key={company.symbol} onClick={() => selectSymbol(company.symbol)} className="search-result">
                  <span className="symbol-cell">{company.symbol}</span>
                  <span className="result-company">{company.name}</span>
                  <span className="result-sector">{company.sector}</span>
                </button>
              ))}
              {searchQuery.isError && <div className="search-hint error-text">{searchQuery.error.message}</div>}
              {!searchQuery.isFetching && searchQuery.data?.results.length === 0 && (
                <div className="search-hint">No provider-listed symbols match “{queryText}”. Press Enter to open a ticker directly.</div>
              )}
            </div>
          )}
        </div>
        <div className="topbar-right">
          <div className="connection">
            <span className={`status-dot ${providerUnavailable ? "offline" : ""}`} />
            <span>{providerUnavailable ? "Provider unavailable" : "NEPSE data"}</span>
          </div>
          <div className="clock"><span>NPT</span>{clock || "—"}</div>
          <div className="workspace-button"><span>Research desk</span><span className="workspace-status">LOCAL</span></div>
        </div>
      </header>

      <div className="app-body">
        <aside className="sidebar">
          <div className="sidebar-label">WORKSPACE</div>
          <nav aria-label="Main navigation">
            {navigation.map(({ id, label, icon: Icon }) => (
              <button key={id} className={`nav-item ${section === id ? "active" : ""}`} onClick={() => setSection(id)}>
                <Icon size={16} strokeWidth={1.8} /><span>{label}</span>
                {id === "watchlist" && <span className="nav-count">{watchlist.length}</span>}
              </button>
            ))}
          </nav>
          <div className="sidebar-divider" />
          <div className="sidebar-label">PINNED</div>
          <button className="pinned-symbol" onClick={() => selectSymbol(selectedSymbol)}>
            <span className="mini-ticker">●</span><span>{selectedSymbol}</span><span className="pin-arrow">↗</span>
          </button>
          <div className="sidebar-bottom">
            <div className="provider-card">
              <span className={`status-dot ${providerUnavailable ? "offline" : ""}`} />
              <span>Market data</span>
              <strong>{providerUnavailable ? "Unavailable" : marketQuery.data?.stale ? "Cached" : marketQuery.isLoading ? "Connecting" : "Connected"}</strong>
            </div>
            <div className="sidebar-version">LOCAL WORKSPACE <span>v0.1 · MILESTONE 1</span></div>
          </div>
        </aside>

        <section className="workspace">
          <div className="workspace-toolbar">
            <div className="breadcrumbs"><span>Terminal</span><span className="crumb-separator">/</span><strong>{navigation.find((item) => item.id === section)?.label}</strong></div>
            <div className="toolbar-actions">
              <span className="data-freshness">
                {marketQuery.data?.stale ? "Cached · " : ""}
                {marketQuery.data ? formatTimestamp(marketQuery.data.retrieved_at) : "Awaiting provider snapshot"}
              </span>
              <button className="text-button" onClick={refreshData}><Activity size={14} /> Refresh</button>
              <button className="icon-button" aria-label="Open settings" onClick={() => setSection("settings")}><Settings2 size={15} /></button>
            </div>
          </div>

          {section === "settings" ? (
            <SettingsView compactMode={compactMode} toggleCompactMode={toggleCompactMode} />
          ) : (
            <div className="content-scroll">
              {section === "overview" && (
                <div className="page-heading">
                  <div><div className="eyebrow">NEPAL STOCK EXCHANGE · MARKET SNAPSHOT</div><h1>Market overview</h1><p>Provider-sourced market data, with source time and cache state shown.</p></div>
                  <div className="session-badge"><span className="status-dot" /> Provider snapshot</div>
                </div>
              )}
              {section === "markets" && (
                <div className="page-heading compact-heading">
                  <div><div className="eyebrow">MARKET MONITOR</div><h1>Markets</h1><p>NEPSE index levels and exchange summary.</p></div>
                  <div className="session-badge"><span className="status-dot" /> Snapshot data</div>
                </div>
              )}
              {section === "watchlist" && (
                <div className="page-heading compact-heading">
                  <div><div className="eyebrow">LOCAL · SAVED IN THIS BROWSER</div><h1>Watchlist</h1><p>Quotes are fetched from the NEPSE provider; list membership persists locally.</p></div>
                  <div className="session-badge"><Star size={13} /> {watchlist.length} symbols</div>
                </div>
              )}

              {section !== "watchlist" && section !== "chart" && (
                <SummaryStrip items={marketQuery.data?.summary ?? []} loading={marketQuery.isLoading} />
              )}
              {marketQuery.isError && <ErrorBanner title="Market snapshot unavailable" message={marketQuery.error.message} />}
              {marketQuery.data?.errors.map((error) => <ErrorBanner key={error.section} title={`${error.section} unavailable`} message={error.message} />)}

              {(section === "overview" || section === "chart") && (
                <div className="instrument-bar">
                  <div className="instrument-identity">
                    <div className="instrument-symbol">{selectedSymbol.slice(0, 1)}</div>
                    <div><div className="instrument-name">{selectedQuote?.name || selectedSymbol}</div><div className="instrument-meta">{selectedSymbol} · NEPSE listed equity · {selectedQuote?.as_of ? `Updated ${formatTimestamp(selectedQuote.as_of)}` : "Quote timestamp not supplied"}</div></div>
                  </div>
                  <div className="instrument-price">
                    <strong>{selectedQuote ? formatNumber(selectedQuote.price) : quotesQuery.isLoading ? "Loading…" : "—"}</strong>
                    {selectedQuote?.change_percent !== null && selectedQuote?.change_percent !== undefined && (
                      <span className={selectedQuote.change_percent >= 0 ? "positive" : "negative"}>
                        {selectedQuote.change_percent >= 0 ? "+" : ""}{selectedQuote.change_percent.toFixed(2)}%
                      </span>
                    )}
                  </div>
                  <button className={`track-button ${isTracked ? "tracked" : ""}`} onClick={() => toggleWatchlist(selectedSymbol)}>
                    {isTracked ? <Star size={14} fill="currentColor" /> : <ListPlus size={14} />}
                    {isTracked ? "Watching" : "Add to watchlist"}
                  </button>
                </div>
              )}

              {(section === "overview" || section === "chart") && (
                <div className="chart-controls">
                  <div className="chart-controls-left"><span className="section-tag">CHART</span><span className="control-separator" /><span className="chart-kind">Close · Line</span></div>
                  <div className="timeframe-group" role="group" aria-label="Chart time range">
                    {timeframes.map((timeframe) => (
                      <button key={timeframe.days} className={timeframeDays === timeframe.days ? "selected" : ""} onClick={() => setTimeframeDays(timeframe.days)}>{timeframe.label}</button>
                    ))}
                  </div>
                </div>
              )}

              {(section === "overview" || section === "chart") && (
                <>
                  {historyQuery.isError && <ErrorBanner title={`Price history unavailable for ${selectedSymbol}`} message={historyQuery.error.message} />}
                  <MarketChart symbol={selectedSymbol} observations={historyQuery.data?.observations ?? []} timeframeDays={timeframeDays} loading={historyQuery.isLoading} onExport={exportChart} />
                  {historyQuery.data && <DataFootnote provider={historyQuery.data.provider} timestamp={historyQuery.data.retrieved_at} stale={historyQuery.data.stale} />}
                  <div className="lower-grid">
                    <QuoteTable title="Watchlist" quotes={quotes.slice(0, 6)} symbols={watchlist.slice(0, 6)} loading={quotesQuery.isLoading} error={quotesQuery.error?.message || (quotesQuery.data?.unavailable_symbols.length ? `No provider quote is available for ${quotesQuery.data.unavailable_symbols.join(", ")}.` : undefined)} selectedSymbol={selectedSymbol} onSelect={selectSymbol} onRemove={toggleWatchlist} />
                    <IndexPanel indices={marketQuery.data?.indices ?? []} loading={marketQuery.isLoading} onSelect={() => setSection("markets")} />
                  </div>
                </>
              )}

              {section === "markets" && (
                <div className="market-grid">
                  <IndexPanel indices={marketQuery.data?.indices ?? []} loading={marketQuery.isLoading} large />
                  <div className="panel market-status-panel">
                    <div className="panel-heading"><div><div className="eyebrow">DATA COVERAGE</div><h2>Provider status</h2></div><span className={`status-pill ${marketQuery.isError ? "pill-error" : ""}`}>{marketQuery.isError ? "Unavailable" : marketQuery.data?.stale ? "Cached" : "Snapshot"}</span></div>
                    <div className="coverage-line"><span>Market summary</span><strong>{marketQuery.data?.summary.length ? "Available" : marketQuery.isLoading ? "Loading" : "No data"}</strong></div>
                    <div className="coverage-line"><span>Index series</span><strong>{marketQuery.data?.indices.length ? "Available" : marketQuery.isLoading ? "Loading" : "No data"}</strong></div>
                    <div className="coverage-line"><span>Quotes in watchlist</span><strong>{quotes.length} / {watchlist.length}</strong></div>
                    <div className="coverage-line"><span>Data provider</span><strong>NEPSE API</strong></div>
                    <p className="panel-note">Data coverage is limited to fields supplied by the existing NEPSE provider. No missing values are estimated.</p>
                  </div>
                </div>
              )}

              {section === "watchlist" && (
                <div className="panel watchlist-panel">
                  <div className="panel-heading"><div><div className="eyebrow">PERSONAL TRACKING</div><h2>Saved instruments</h2></div><button className="text-button" onClick={() => { setSearchOpen(true); document.getElementById("global-search")?.focus(); }}><ListPlus size={14} /> Add symbol</button></div>
                  <QuoteTable title="" quotes={quotes} symbols={watchlist} loading={quotesQuery.isLoading} error={quotesQuery.error?.message || (quotesQuery.data?.unavailable_symbols.length ? `No provider quote is available for ${quotesQuery.data.unavailable_symbols.join(", ")}.` : undefined)} selectedSymbol={selectedSymbol} onSelect={selectSymbol} onRemove={toggleWatchlist} emptyText="No symbols saved. Use the search field to add a NEPSE listing." />
                  {quotesQuery.data && <DataFootnote provider={quotesQuery.data.provider} timestamp={quotesQuery.data.retrieved_at} stale={quotesQuery.data.stale} />}
                </div>
              )}

              <footer className="disclaimer">For educational and research use. The existing NEPSE integration is unofficial; data availability, accuracy and timeliness are not guaranteed. Not investment advice.</footer>
            </div>
          )}
        </section>
      </div>
    </main>
  );
}

function SummaryStrip({ items, loading }: { items: MarketSnapshot["summary"]; loading: boolean }) {
  const preferred = ["Total Turnover Rs:", "Total Traded Shares", "Total Transactions", "Total Scrips Traded"];
  const selected = preferred.map((label) => items.find((item) => item.label === label)).filter((item): item is NonNullable<typeof item> => Boolean(item));
  const display = selected.length ? selected : items.slice(0, 4);
  return (
    <div className="summary-grid">
      {display.map((item) => (
        <div key={item.label} className="summary-card"><div className="summary-label">{item.label}</div><strong>{formatNumber(item.value, 0)}</strong><span className="summary-caption">Provider reported</span></div>
      ))}
      {loading && display.length === 0 && [0, 1, 2, 3].map((item) => <div className="summary-card loading-card" key={item}><div className="skeleton" /><div className="skeleton wide" /></div>)}
      {!loading && display.length === 0 && <div className="summary-empty">No exchange summary values were returned.</div>}
    </div>
  );
}

function QuoteTable({
  title,
  quotes,
  symbols = [],
  loading,
  error,
  selectedSymbol,
  onSelect,
  onRemove,
  emptyText = "No quote data returned by the provider.",
}: {
  title: string;
  quotes: Quote[];
  symbols?: string[];
  loading: boolean;
  error?: string;
  selectedSymbol: string;
  onSelect: (symbol: string) => void;
  onRemove: (symbol: string) => void;
  emptyText?: string;
}) {
  const rows: (Pick<Quote, "symbol" | "name"> & Partial<Pick<Quote, "price" | "change_percent" | "volume">>)[] =
    loading && !error
      ? quotes
      : [
          ...quotes,
          ...symbols
            .filter((symbol) => !quotes.some((quote) => quote.symbol === symbol))
            .map((symbol) => ({ symbol, name: symbol })),
        ];
  return (
    <section className="panel quote-panel">
      {title && <div className="panel-heading"><div><div className="eyebrow">LOCAL TRACKING</div><h2>{title}</h2></div><span className="table-status"><span className="status-dot" /> Provider quotes</span></div>}
      {error && <div className="inline-error">{error}</div>}
      <div className="quote-table-wrap">
        <table>
          <thead><tr><th>Instrument</th><th className="align-right">Last price</th><th className="align-right">Change</th><th className="align-right">Volume</th><th aria-label="Actions" /></tr></thead>
          <tbody>
            {rows.map((quote) => (
              <tr key={quote.symbol} className={selectedSymbol === quote.symbol ? "row-selected" : ""}>
                <td><button className="quote-symbol" onClick={() => onSelect(quote.symbol)}><span className="symbol-cell">{quote.symbol}</span><span className="quote-name">{quote.name}</span></button></td>
                <td className="align-right number-cell">{formatNumber(quote.price)}</td>
                <td className={`align-right number-cell ${quote.change_percent == null ? "" : quote.change_percent >= 0 ? "positive" : "negative"}`}>
                  {quote.change_percent == null ? "—" : `${quote.change_percent >= 0 ? "+" : ""}${quote.change_percent.toFixed(2)}%`}
                </td>
                <td className="align-right number-cell secondary-cell">{formatNumber(quote.volume, 0)}</td>
                <td className="row-action-cell"><button className="row-action" title={`Remove ${quote.symbol}`} aria-label={`Remove ${quote.symbol} from watchlist`} onClick={() => onRemove(quote.symbol)}><X size={13} /></button></td>
              </tr>
            ))}
            {loading && quotes.length === 0 && <tr><td colSpan={5} className="empty-table"><LoaderCircle size={15} className="spin" /> Fetching provider quotes…</td></tr>}
            {!loading && !error && quotes.length === 0 && <tr><td colSpan={5} className="empty-table">{emptyText}</td></tr>}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function IndexPanel({
  indices,
  loading,
  large = false,
  onSelect,
}: {
  indices: MarketSnapshot["indices"];
  loading: boolean;
  large?: boolean;
  onSelect?: () => void;
}) {
  return (
    <section className={`panel index-panel ${large ? "index-panel-large" : ""}`}>
      <div className="panel-heading"><div><div className="eyebrow">EXCHANGE INDICES</div><h2>NEPSE indices</h2></div>{!large && <button className="panel-link" onClick={onSelect}>View all <ArrowUpRight size={13} /></button>}</div>
      <div className="index-list">
        {indices.map((index) => (
          <div key={index.name} className="index-row"><span>{index.name}</span><strong>{formatNumber(index.value)}</strong><span className={index.change_percent === null ? "muted" : index.change_percent >= 0 ? "positive" : "negative"}>{index.change_percent === null ? "—" : `${index.change_percent >= 0 ? "+" : ""}${index.change_percent.toFixed(2)}%`}</span></div>
        ))}
        {loading && indices.length === 0 && <div className="panel-loading"><LoaderCircle size={14} className="spin" /> Fetching index snapshot…</div>}
        {!loading && indices.length === 0 && <div className="panel-empty">Index levels are not available from the provider.</div>}
      </div>
      {large && <p className="panel-note">Index fields and percentage changes are shown only when supplied by the provider.</p>}
    </section>
  );
}

function SettingsView({ compactMode, toggleCompactMode }: { compactMode: boolean; toggleCompactMode: () => void }) {
  return (
    <div className="content-scroll settings-view">
      <div className="page-heading"><div><div className="eyebrow">LOCAL PREFERENCES</div><h1>Settings</h1><p>Preferences and data-source information for this browser.</p></div></div>
      <section className="panel settings-panel">
        <div className="panel-heading"><div><div className="eyebrow">DISPLAY</div><h2>Workspace density</h2></div></div>
        <div className="settings-row"><div><strong>Compact tables</strong><p>Reduce row spacing in the watchlist.</p></div><button className={`toggle ${compactMode ? "on" : ""}`} role="switch" aria-checked={compactMode} onClick={toggleCompactMode}><span /></button></div>
      </section>
      <section className="panel settings-panel">
        <div className="panel-heading"><div><div className="eyebrow">DATA & PRIVACY</div><h2>Provider configuration</h2></div></div>
        <div className="settings-row"><div><strong>NEPSE market data</strong><p>Served by the repository's existing unofficial API integration.</p></div><span className="status-pill">No API key required</span></div>
        <div className="settings-row"><div><strong>Watchlist and display preferences</strong><p>Persist in browser local storage; not uploaded to a service.</p></div><span className="status-pill">Local only</span></div>
        <div className="settings-row"><div><strong>Additional asset classes</strong><p>Global equities, crypto, FX, bonds and economic feeds are not connected yet.</p></div><span className="status-pill">Not available</span></div>
      </section>
      <div className="settings-disclaimer">NEPSE market data is unofficial and subject to the project’s educational and research-use disclaimer. This terminal does not submit or execute trades.</div>
    </div>
  );
}

function DataFootnote({ provider, timestamp, stale }: { provider: string; timestamp: string; stale: boolean }) {
  return <div className="data-footnote">Source: {provider} · Retrieved {formatTimestamp(timestamp)}{stale ? " · showing cached data" : ""}</div>;
}

function ErrorBanner({ title, message }: { title: string; message: string }) {
  return <div className="error-banner"><CircleAlert size={16} /><div><strong>{title}</strong><span>{message}</span></div></div>;
}

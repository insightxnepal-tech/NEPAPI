export interface Quote {
  symbol: string;
  name: string;
  price: number;
  change_percent: number | null;
  previous_close: number | null;
  volume: number | null;
  as_of: string | null;
}

export interface Observation {
  time: string;
  value: number;
  high: number | null;
  low: number | null;
  volume: number | null;
}

export interface Company {
  symbol: string;
  name: string;
  sector: string;
}

export interface SummaryItem {
  label: string;
  value: string | number | null;
}

export interface MarketIndex {
  name: string;
  value: number | null;
  change_percent: number | null;
}

export interface MarketSnapshot {
  provider: string;
  classification: string;
  retrieved_at: string;
  stale: boolean;
  summary: SummaryItem[];
  indices: MarketIndex[];
  errors: { section: string; message: string }[];
}

export interface QuoteResponse {
  provider: string;
  retrieved_at: string;
  stale: boolean;
  quotes: Quote[];
  unavailable_symbols: string[];
}

export interface SearchResponse {
  provider: string;
  retrieved_at: string;
  stale: boolean;
  results: Company[];
}

export interface HistoryResponse {
  symbol: string;
  provider: string;
  classification: string;
  retrieved_at: string;
  stale: boolean;
  observations: Observation[];
}

export async function getApi<T>(path: string): Promise<T> {
  const response = await fetch(`/api/terminal/${path}`, { cache: "no-store" });
  const body = await response.json().catch(() => null);
  if (!response.ok) {
    const detail = body?.detail;
    const message = typeof detail === "string" ? detail : detail?.message;
    throw new Error(message || `Market data request failed (${response.status}).`);
  }
  return body as T;
}

export function formatNumber(value: number | string | null | undefined, digits = 2): string {
  if (value === null || value === undefined || value === "") return "—";
  const number = Number(value);
  return Number.isFinite(number)
    ? new Intl.NumberFormat("en-US", { maximumFractionDigits: digits }).format(number)
    : String(value);
}

export function formatTimestamp(value?: string | null): string {
  if (!value) return "Timestamp not supplied";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
}

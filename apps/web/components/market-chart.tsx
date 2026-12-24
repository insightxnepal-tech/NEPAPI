"use client";

import { useEffect, useMemo, useRef } from "react";
import {
  ColorType,
  createChart,
  LineSeries,
  type IChartApi,
  type ISeriesApi,
  type Time,
} from "lightweight-charts";
import type { Observation } from "@/lib/api";

interface MarketChartProps {
  symbol: string;
  observations: Observation[];
  timeframeDays: number;
  loading: boolean;
  onExport: () => void;
}

export default function MarketChart({
  symbol,
  observations,
  timeframeDays,
  loading,
  onExport,
}: MarketChartProps) {
  const container = useRef<HTMLDivElement>(null);
  const chart = useRef<IChartApi | null>(null);
  const lineSeries = useRef<ISeriesApi<"Line"> | null>(null);
  const data = useMemo(() => {
    const cutoff = Date.now() - timeframeDays * 24 * 60 * 60 * 1000;
    return observations.filter((item) => new Date(item.time).getTime() >= cutoff);
  }, [observations, timeframeDays]);

  useEffect(() => {
    if (!container.current) return;
    const instance = createChart(container.current, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: "#0b1018" },
        textColor: "#8693a7",
        fontFamily: "Inter, ui-sans-serif, system-ui, sans-serif",
        fontSize: 11,
      },
      grid: {
        vertLines: { color: "#18212d" },
        horzLines: { color: "#18212d" },
      },
      rightPriceScale: { borderColor: "#253041" },
      timeScale: { borderColor: "#253041", timeVisible: false, rightOffset: 4 },
      crosshair: { mode: 1 },
    });
    chart.current = instance;
    lineSeries.current = instance.addSeries(LineSeries, {
      color: "#53a8ff",
      lineWidth: 2,
      priceLineVisible: true,
      lastValueVisible: true,
      crosshairMarkerRadius: 3,
    });
    return () => {
      lineSeries.current = null;
      chart.current = null;
      instance.remove();
    };
  }, []);

  useEffect(() => {
    if (!chart.current || !lineSeries.current) return;
    const points = data.map((item) => ({ time: item.time as Time, value: item.value }));
    lineSeries.current.setData(points);
    if (points.length) chart.current.timeScale().fitContent();
  }, [data]);

  const latest = data.at(-1);
  const first = data[0];
  const change = first && latest ? ((latest.value - first.value) / first.value) * 100 : null;

  return (
    <section className="panel chart-panel">
      <div className="panel-heading chart-heading">
        <div>
          <div className="eyebrow">PRICE HISTORY · NEPSE</div>
          <div className="chart-title-row">
            <h2>{symbol}</h2>
            {latest ? (
              <strong className="chart-last">{latest.value.toLocaleString("en-US", { maximumFractionDigits: 2 })}</strong>
            ) : (
              <span className="muted">{loading ? "Loading…" : "No history available"}</span>
            )}
            {change !== null && (
              <span className={change >= 0 ? "positive" : "negative"}>
                {change >= 0 ? "+" : ""}{change.toFixed(2)}% in view
              </span>
            )}
          </div>
        </div>
        <button className="icon-button export-button" onClick={onExport} aria-label="Export chart image" title="Export chart image">
          <span>Export PNG</span>
        </button>
      </div>
      <div className="chart-area" ref={container} />
      {!loading && data.length === 0 && (
        <div className="chart-empty">The provider did not return dated closing prices for {symbol}.</div>
      )}
      <div className="chart-legend">
        <span className="legend-dot" /> Daily closing price
        <span className="chart-coverage">Historical observations · source dates shown in chart</span>
      </div>
    </section>
  );
}

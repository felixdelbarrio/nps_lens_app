import { useEffect, useRef } from "react";

import type { PlotlyFigureSpec } from "../api";
import { mountChart, type PlotlyRenderer } from "../design/filters.js";
import { beginLoading } from "../design/loading.js";

let plotlyModulePromise: Promise<PlotlyRenderer> | null = null;

function loadPlotlyRenderer() {
  if (!plotlyModulePromise) {
    plotlyModulePromise = import("plotly.js-cartesian-dist-min").then(
      (module) => (module.default ?? module) as PlotlyRenderer
    ).catch(error => {
      plotlyModulePromise = null;
      throw error;
    });
  }
  return plotlyModulePromise;
}

type PlotFigureProps = {
  figure?: PlotlyFigureSpec | null;
  emptyMessage: string;
  testId?: string;
};

export function PlotFigure({ figure, emptyMessage, testId }: PlotFigureProps) {
  const rootRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!rootRef.current || !figure?.data) {
      return undefined;
    }
    const root = rootRef.current!;
    const currentFigure = figure!;

    const finishLoading = beginLoading(root, "replace", "Preparando visualización…");
    let cancelled = false;
    let dispose: (() => void) | undefined;
    void loadPlotlyRenderer().then(plotly => {
      if (!cancelled) { finishLoading(); dispose = mountChart(root, plotly, currentFigure); }
    }).catch(() => {
      if (!cancelled) {
        finishLoading();
        root.textContent = "No se ha podido cargar la visualización.";
      }
    });
    return () => { cancelled = true; finishLoading(); dispose?.(); };
  }, [figure]);

  if (!figure?.data || figure.data.length === 0) {
    return <p className="empty-state">{emptyMessage}</p>;
  }

  return <div className="chart" data-testid={testId} ref={rootRef} />;
}

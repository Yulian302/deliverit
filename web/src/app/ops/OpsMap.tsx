"use client";

import "maplibre-gl/dist/maplibre-gl.css";
import { Map as MapLibre, setWorkerUrl, type GeoJSONSource, type StyleSpecification } from "maplibre-gl";
import { useEffect, useRef } from "react";
import type { CourierCollection } from "@/lib/ops/fleet";

// OpenFreeMap: free vector tiles from OpenStreetMap data, no API key.
const STYLE_URL = "https://tiles.openfreemap.org/styles/liberty";
// Kyiv, matching the simulator's box (50.40,30.42 – 50.50,30.64).
const CENTER: [number, number] = [30.53, 50.45];
const SOURCE = "couriers";
// Used when the tile host is unreachable: no basemap, just a background.
const BLANK_STYLE: StyleSpecification = {
  version: 8,
  sources: {},
  layers: [{ id: "background", type: "background", paint: { "background-color": "#eef1f4" } }],
};

// The worker is served from public/ (scripts/copy-maplibre-worker.mjs).
setWorkerUrl("/maplibre-gl-worker.mjs");

export type OpsMapProps = {
  data: CourierCollection;
  onError: (message: string) => void;
};

// OpsMap draws couriers as dots coloured by state. The map is made once;
// a new `data` is one setData call (one redraw), however many couriers.
export default function OpsMap({ data, onError }: OpsMapProps) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<MapLibre | null>(null);
  const ready = useRef(false);
  const latest = useRef(data);
  const onErrorRef = useRef(onError);

  useEffect(() => {
    onErrorRef.current = onError;
  }, [onError]);

  useEffect(() => {
    if (!container.current) return;
    const m = new MapLibre({ container: container.current, style: STYLE_URL, center: CENTER, zoom: 11 });
    map.current = m;
    // The couriers layer is added whenever a style finishes loading: the
    // OpenFreeMap one, or the blank fallback below.
    let styleLoaded = false;
    m.on("style.load", () => {
      styleLoaded = true;
      if (!m.getSource(SOURCE)) m.addSource(SOURCE, { type: "geojson", data: latest.current });
      if (!m.getLayer(SOURCE)) {
        m.addLayer({
          id: SOURCE,
          type: "circle",
          source: SOURCE,
          paint: {
            "circle-radius": 5,
            "circle-color": ["match", ["get", "state"], "live", "#16a34a", "suspect", "#f59e0b", "#9ca3af"],
            "circle-stroke-color": "#ffffff",
            "circle-stroke-width": 1,
          },
        });
      }
      ready.current = true;
    });
    // Tiles or the style couldn't load (offline, provider down). The page
    // shows a banner. If the style itself never loaded, there's no map to
    // draw on at all: switch to a plain background so the couriers, the
    // live data, are still drawn.
    m.on("error", () => {
      onErrorRef.current("Map tiles unavailable");
      if (!styleLoaded) {
        styleLoaded = true; // fall back once
        m.setStyle(BLANK_STYLE, { diff: false });
      }
    });
    return () => {
      ready.current = false;
      map.current = null;
      m.remove();
    };
  }, []);

  useEffect(() => {
    latest.current = data;
    if (!ready.current) return; // the load handler adds the latest data
    map.current?.getSource<GeoJSONSource>(SOURCE)?.setData(data);
  }, [data]);

  return <div ref={container} style={{ position: "absolute", inset: 0 }} />;
}
